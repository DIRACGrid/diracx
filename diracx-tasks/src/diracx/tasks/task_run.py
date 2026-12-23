"""CLI entry point for interactive task execution.

Usage:
    diracx-tasks call <entry_point> [--args JSON] [--kwargs JSON] [--debugger {none,before,exception}]
    diracx-tasks submit <entry_point> [--args JSON] [--kwargs JSON] [--redis-url URL]
    diracx-tasks worker [--max-concurrent-tasks N] [--redis-url URL]
    diracx-tasks scheduler [--redis-url URL]
"""

from __future__ import annotations

__all__ = []

import argparse
import asyncio
import json
import signal
import sys
import traceback
from contextlib import AsyncExitStack
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Iterable, NoReturn

from redis.asyncio import Redis

from diracx.core.logs import configure_logging
from diracx.core.settings import FactorySettings

if TYPE_CHECKING:
    from diracx.db.sql import TaskDB

    from .plumbing._redis_types import LockCoordinator
    from .plumbing.base_task import BaseTask

DEFAULT_REDIS_URL = "redis://localhost"
_factory_settings = FactorySettings()


class DebugOptions(StrEnum):
    """When ``call`` drops into the debugger."""

    NONE = "none"
    BEFORE = "before"
    ON_ERROR = "exception"


def _get_redis_url(args: argparse.Namespace) -> str:
    """Resolve Redis URL from CLI arg, env var, or default."""
    if hasattr(args, "redis_url") and args.redis_url:
        return args.redis_url

    return _factory_settings.tasks_redis_url


def _task_db_from_env() -> TaskDB | None:
    """The TaskDB (dead letter queue), if ``DIRACX_DB_URL_TASKDB`` is set."""
    task_db_url = FactorySettings().sql_dbs.get("TaskDB")
    if not task_db_url:
        return None
    from diracx.db.sql import TaskDB

    return TaskDB(task_db_url)


def _configure_otel(component: str) -> None:
    """Send the OpenTelemetry data of a long running process, if enabled."""
    from diracx.core.otel import configure_otel
    from diracx.db.sql import instrument_sqlalchemy

    providers = configure_otel(component)
    if providers is not None:
        instrument_sqlalchemy(providers.tracer_provider, providers.meter_provider)


def main() -> None:
    """Parse arguments and dispatch to the appropriate subcommand."""
    configure_logging()

    parser = argparse.ArgumentParser(description="DiracX tasks CLI", allow_abbrev=False)
    subparsers = parser.add_subparsers(dest="command", required=True)

    # call subcommand
    call_parser = subparsers.add_parser("call", help="Execute a task interactively")
    call_parser.add_argument("entry_point", help="Task entry point name")
    call_parser.add_argument(
        "--args",
        default=[],
        type=json.loads,
        help="JSON list of positional arguments (default: '[]')",
    )
    call_parser.add_argument(
        "--kwargs",
        default={},
        type=json.loads,
        help="JSON dict of keyword arguments (default: '{}')",
    )
    call_parser.add_argument(
        "--debugger",
        type=DebugOptions,
        default=DebugOptions.NONE,
        help="Drop into debugger: 'before' or 'exception'",
    )
    call_parser.set_defaults(
        func=lambda args: asyncio.run(
            call_task(
                args.entry_point,
                args=args.args,
                kwargs=args.kwargs,
                debugger=args.debugger,
            )
        )
    )

    # submit subcommand
    submit_parser = subparsers.add_parser(
        "submit", help="Submit a task to the broker for worker execution"
    )
    submit_parser.add_argument("entry_point", help="Task entry point name")
    submit_parser.add_argument(
        "--args",
        default=[],
        type=json.loads,
        help="JSON list of positional arguments (default: '[]')",
    )
    submit_parser.add_argument(
        "--kwargs",
        default={},
        type=json.loads,
        help="JSON dict of keyword arguments (default: '{}')",
    )
    submit_parser.add_argument(
        "--redis-url",
        type=str,
        default=None,
        help=f"Redis URL (default: ${{REDIS_URL_ENV_VAR}} or {DEFAULT_REDIS_URL})",
    )
    submit_parser.set_defaults(
        func=lambda args: asyncio.run(
            submit_task_cli(
                args.entry_point,
                args=args.args,
                kwargs=args.kwargs,
                redis_url=_get_redis_url(args),
            )
        )
    )

    # worker subcommand
    worker_parser = subparsers.add_parser("worker", help="Start a task worker")
    worker_parser.add_argument(
        "--max-concurrent-tasks",
        type=int,
        required=True,
        help="Maximum number of tasks to run concurrently (default: 10)",
    )
    worker_parser.add_argument(
        "--redis-url",
        type=str,
        default=None,
        help=f"Redis URL (default: ${{REDIS_URL_ENV_VAR}} or {DEFAULT_REDIS_URL})",
    )
    worker_parser.add_argument(
        "--worker-size",
        type=str,
        required=True,
        choices=["small", "medium", "large"],
        help="Worker size determining which task streams to listen on (default: medium)",
    )
    worker_parser.set_defaults(
        func=lambda args: asyncio.run(
            start_worker(
                redis_url=_get_redis_url(args),
                max_concurrent_tasks=args.max_concurrent_tasks,
                worker_size=args.worker_size,
            )
        )
    )

    # scheduler subcommand
    scheduler_parser = subparsers.add_parser(
        "scheduler", help="Start the task scheduler"
    )
    scheduler_parser.add_argument(
        "--redis-url",
        type=str,
        default=None,
        help=f"Redis URL (default: ${{REDIS_URL_ENV_VAR}} or {DEFAULT_REDIS_URL})",
    )
    scheduler_parser.set_defaults(
        func=lambda args: asyncio.run(start_scheduler(redis_url=_get_redis_url(args)))
    )

    parsed = parser.parse_args()

    # Only the long running processes: the short lived commands (call, submit)
    # would create new metric series at each invocation
    if parsed.command in ("worker", "scheduler"):
        _configure_otel(f"tasks-{parsed.command}")

    parsed.func(parsed)


async def start_worker(
    redis_url: str,
    max_concurrent_tasks: int,
    worker_size: str,
) -> None:
    """Start a worker to execute tasks from the broker.

    Args:
        redis_url: Redis connection URL of the broker.
        max_concurrent_tasks: Maximum number of tasks run concurrently.
        worker_size: Size of the worker (``small``, ``medium`` or ``large``),
            which selects the task streams it listens to.
    """
    from diracx.db.exceptions import MissingDBURLError
    from diracx.db.os.utils import BaseOSDB
    from diracx.db.sql.utils import BaseSQLDB

    from .plumbing.broker import RedisStreamBroker
    from .plumbing.enums import Size
    from .plumbing.factory import (
        BaseTask,
        create_task_bindings,
        find_missing_db_env_vars,
        load_task_registry,
        setup_dependency_overrides,
    )
    from .plumbing.worker import Worker

    size = Size(worker_size)
    broker = RedisStreamBroker(url=redis_url, worker_size=size)
    task_classes = load_task_registry()
    task_bindings, wrapped_registry = create_task_bindings(broker, task_classes)

    # The registry holds only the tasks of enabled systems
    database_urls = BaseSQLDB.available_urls()
    os_database_conn_kwargs = BaseOSDB.available_urls()
    missing_by_task = {
        task_name: env_vars
        for task_name, wrapped in wrapped_registry.items()
        if hasattr(wrapped, "_dependant")
        and (
            env_vars := find_missing_db_env_vars(
                wrapped._dependant, database_urls, os_database_conn_kwargs
            )
        )
    }
    if missing_by_task:
        raise MissingDBURLError(
            "Installed tasks use DBs without a URL, please set:\n "
            + "\n ".join(
                f"{task_name}: {', '.join(sorted(env_vars))}"
                for task_name, env_vars in sorted(missing_by_task.items())
            ),
            sorted(set().union(*missing_by_task.values())),
        )
    BaseTask.bind_broker(task_bindings)

    # Collect all task dependants for settings discovery
    dependants = [
        f._dependant for f in wrapped_registry.values() if hasattr(f, "_dependant")
    ]

    async with setup_dependency_overrides(
        task_dependants=dependants,
        database_urls=database_urls,
        os_database_conn_kwargs=os_database_conn_kwargs,
    ) as overrides:
        broker.dependency_overrides.update(overrides)

        task_db = _task_db_from_env()

        finish_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, finish_event.set)

        if task_db:
            async with task_db.engine_context():
                worker = Worker(
                    broker=broker,
                    task_registry=wrapped_registry,
                    task_class_registry=task_classes,
                    max_concurrent_tasks=max_concurrent_tasks,
                    task_db=task_db,
                )
                await worker.listen(finish_event)
        else:
            worker = Worker(
                broker=broker,
                task_registry=wrapped_registry,
                task_class_registry=task_classes,
                max_concurrent_tasks=max_concurrent_tasks,
            )
            await worker.listen(finish_event)


async def start_scheduler(redis_url: str) -> None:
    """Start the task scheduler process.

    Args:
        redis_url: Redis connection URL of the broker.
    """
    from .plumbing.broker import RedisStreamBroker
    from .plumbing.factory import load_task_registry
    from .plumbing.scheduler import TaskScheduler

    broker = RedisStreamBroker(url=redis_url)
    task_classes = load_task_registry()

    config = None
    config_url = _factory_settings.config_backend_url
    if config_url:
        from diracx.core.config import ConfigSource

        config_source = ConfigSource.create_from_url(backend_url=config_url)
        config = config_source.read()

    # Used to report the size of the dead letter queue
    task_db = _task_db_from_env()

    scheduler = TaskScheduler(
        broker=broker,
        redis_url=redis_url,
        task_registry=task_classes,
        config=config,
        task_db=task_db,
    )

    async with AsyncExitStack() as stack:
        if task_db is not None:
            await stack.enter_async_context(task_db.engine_context())
        await scheduler.startup()
        finish_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, finish_event.set)
        try:
            await scheduler.run_forever(finish_event)
        finally:
            await scheduler.shutdown()


def _exit_task_not_found(
    entry_point: str, registry: dict[str, type[BaseTask]]
) -> NoReturn:
    """Explain why a task is not in the registry, and exit with status 1.

    Args:
        entry_point: Name of the task that was asked for.
        registry: The tasks of the enabled systems.
    """
    from diracx.core.systems import system_env_name

    from .plumbing.factory import load_task_registry

    if entry_point in load_task_registry(include_disabled=True):
        system = entry_point.split(":", 1)[0]
        print(
            f"Task {entry_point!r} belongs to the disabled system {system!r}, "
            f"enabled with {system_env_name(system)}=true"
        )
    else:
        print(f"Task {entry_point!r} not found. Available: {sorted(registry)}")
    sys.exit(1)


async def submit_task_cli(
    entry_point: str,
    args: Iterable[Any],
    kwargs: dict[str, Any],
    redis_url: str,
) -> None:
    """Submit a task to the broker for execution by workers.

    Exits with status 1 if the task is not found.

    Args:
        entry_point: Name of the task in the registry.
        args: Positional arguments for the task.
        kwargs: Keyword arguments for the task.
        redis_url: Redis connection URL of the broker.
    """
    from .plumbing.broker import RedisStreamBroker
    from .plumbing.broker.models import submit_task
    from .plumbing.factory import load_task_registry

    registry = load_task_registry()

    task_cls = registry.get(entry_point)
    if task_cls is None:
        _exit_task_not_found(entry_point, registry)

    broker = RedisStreamBroker(url=redis_url)
    await broker.startup()

    try:
        task_id = await submit_task(
            broker=broker,
            task_name=entry_point,
            task_args=list(args),
            task_kwargs=kwargs or None,
            labels={
                "priority": task_cls.priority,
                "size": task_cls.size,
            },
        )
        print(f"Submitted task {entry_point!r} with ID: {task_id}")
    finally:
        await broker.shutdown()


async def call_task(
    entry_point: str,
    args: Iterable[Any],
    kwargs: dict[str, Any],
    debugger: DebugOptions,
) -> None:
    """Execute a task interactively, in this process rather than on a worker.

    Uses ``task_wrapper`` with ``_interactive=True`` so that structural
    locks (Mutex, RW) are acquired, while limiters (rate/concurrency)
    are skipped.

    The tasks are bound to the broker, so that the tasks this one schedules
    are submitted to the workers.

    Dependency injection (databases, config, settings) is resolved
    automatically from environment variables via
    ``setup_dependency_overrides``.

    Exits with status 1 if the task is not found or its dependencies cannot
    be resolved.

    Args:
        entry_point: Name of the task in the registry.
        args: Positional arguments for the task.
        kwargs: Keyword arguments for the task, merged over the resolved
            dependencies.
        debugger: When to drop into the debugger.
    """
    from .plumbing.broker import RedisStreamBroker
    from .plumbing.factory import (
        BaseTask,
        create_task_bindings,
        find_missing_overrides,
        load_task_registry,
        setup_dependency_overrides,
        task_wrapper,
        wrap_task,
    )
    from .plumbing.worker.di_resolver import solve_task_dependencies

    registry = load_task_registry()

    task_cls = registry.get(entry_point)
    if task_cls is None:
        _exit_task_not_found(entry_point, registry)

    # Connect to Redis for lock acquisition
    redis: LockCoordinator = Redis.from_url(_factory_settings.tasks_redis_url)

    wrapped = wrap_task(task_cls)

    async with setup_dependency_overrides(
        task_dependants=[wrapped._dependant],  # type: ignore[attr-defined]
    ) as overrides:
        missing = find_missing_overrides(
            wrapped._dependant,  # type: ignore[attr-defined]
            overrides,
        )
        if missing:
            print(
                f"Cannot resolve dependencies for task {entry_point!r}.\n"
                "Set the following environment variables:"
            )
            for m in missing:
                print(f"  {m}")
            sys.exit(1)

        dep_kwargs, async_exit_stack = await solve_task_dependencies(
            call=wrapped,
            dependency_overrides=overrides,
        )

        broker = RedisStreamBroker(url=_factory_settings.tasks_redis_url)
        task_bindings, _ = create_task_bindings(broker, registry)
        BaseTask.bind_broker(task_bindings)

        try:
            await broker.startup()
            all_kwargs = {**dep_kwargs, **kwargs}

            if debugger == DebugOptions.BEFORE:
                breakpoint()  # noqa: T100

            result = await task_wrapper(
                task_cls, *args, _redis=redis, _interactive=True, **all_kwargs
            )
            print(f"Result: {result}")
        except Exception:
            if debugger != DebugOptions.ON_ERROR:
                raise
            import pdb

            traceback_info = sys.exc_info()
            traceback.print_exception(*traceback_info)
            pdb.post_mortem(traceback_info[2])
        finally:
            await async_exit_stack.aclose()
            await broker.shutdown()
            await redis.aclose()
