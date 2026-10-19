"""Build the task registry, wrapped task callables and dependency overrides."""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import AsyncIterator, Collection, Iterable
from contextlib import AsyncExitStack, asynccontextmanager
from functools import partial
from importlib.metadata import entry_points
from inspect import Parameter, signature
from typing import Any, Callable, Protocol, TypeVar

from fastapi.dependencies.models import Dependant
from fastapi.dependencies.utils import get_dependant

from diracx.core.extensions import DiracEntryPoint, select_from_extension
from diracx.core.settings import FactorySettings
from diracx.core.systems import system_name

from ._redis_types import LockCoordinator
from .base_task import BaseTask
from .broker.models import TaskBinding
from .depends import auto_inject_depends
from .locks import BaseLimiter, BaseLock

T = TypeVar("T")


class _AsyncContextManager(Protocol):
    async def __aenter__(self) -> Any: ...
    async def __aexit__(self, *args: Any) -> Any: ...


_T_DB = TypeVar("_T_DB", bound=_AsyncContextManager)

logger = logging.getLogger(__name__)

# Entry-point groups under ``diracx.tasks.`` that do not contain task classes
NON_TASK_GROUPS = frozenset({DiracEntryPoint.LOCK_OBJECT_TYPES})


async def _lock_watchdog(
    held_locks: list[tuple[BaseLock, LockCoordinator]],
    stop_event: asyncio.Event,
    interval: float = 10.0,
) -> None:
    """Periodically extend lock TTLs while a task is running."""
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
            return
        except asyncio.TimeoutError:
            pass
        for lock, redis_conn in held_locks:
            try:
                await lock.extend(redis_conn)
            except Exception:
                logger.warning(
                    "Failed to extend lock %s", lock.redis_key, exc_info=True
                )


async def task_wrapper(
    cls: type[BaseTask],
    *args: Any,
    _redis: LockCoordinator,
    _interactive: bool = False,
    **kwargs: Any,
) -> Any:
    """Instantiate a task, acquire locks, and execute it.

    Args:
        cls: The task class to instantiate.
        *args: The task's constructor arguments (from serialization).
        _redis: Redis connection for lock acquisition.
        _interactive: When True, ``BaseLimiter`` subclasses (rate limiters,
            concurrency limiters) are skipped entirely — only hard locks
            (mutex, RW) are acquired.
        **kwargs: Resolved dependency injection dependencies for ``execute()``.

    Returns:
        The value returned by the task's ``execute()``.

    Raises:
        UnableToAcquireLockError: If a lock could not be acquired.
    """
    task = cls(*args)
    held_locks: list[tuple[BaseLock, LockCoordinator]] = []
    watchdog_task: asyncio.Task[None] | None = None
    try:
        for lock in task.execution_locks:
            # In interactive mode, skip limiters entirely
            if _interactive and isinstance(lock, BaseLimiter):
                continue

            acquired = await lock.acquire(_redis)
            if acquired:
                held_locks.append((lock, _redis))
            else:
                from .exceptions import UnableToAcquireLockError

                raise UnableToAcquireLockError(
                    f"Could not acquire lock {lock.redis_key}"
                )

        # Start watchdog to extend lock TTLs during execution
        stop_event = asyncio.Event()
        if held_locks:
            watchdog_task = asyncio.create_task(_lock_watchdog(held_locks, stop_event))

        # Subclasses define execute() with varying signatures for dependency
        # injection, so it can't be declared on BaseTask without LSP violations.
        result = await task.execute(**kwargs)  # type: ignore[attr-defined]
        return result
    finally:
        if watchdog_task is not None:
            stop_event.set()
            watchdog_task.cancel()
            try:
                await watchdog_task
            except asyncio.CancelledError:
                pass
        for lock, conn in held_locks:
            await lock.release(conn)


def wrap_task(cls: type[BaseTask]) -> Callable[..., Any]:
    """Create a wrapped callable from a BaseTask class.

    The wrapper has a modified signature that includes:
    - Positional args for task construction
    - Keyword-only params from ``execute()`` (for dependency injection resolution)

    Also attaches ``_dependant`` for FastAPI dependency resolution.

    Args:
        cls: The task class to wrap.

    Returns:
        The wrapped callable.
    """
    # Subclasses define execute() with varying signatures for dependency
    # injection, so it can't be declared on BaseTask without LSP violations.
    execute_sig = signature(cls.execute, eval_str=True)  # type: ignore[attr-defined]
    execute_params = list(execute_sig.parameters.values())
    if execute_params and execute_params[0].name == "self":
        execute_params = execute_params[1:]
    # Filter out VAR_KEYWORD (**kwargs) and VAR_POSITIONAL (*args) as these
    # are handled by the wrapper's own positional args/kwargs
    execute_params = [
        p
        for p in execute_params
        if p.kind not in (Parameter.VAR_KEYWORD, Parameter.VAR_POSITIONAL)
    ]
    execute_params = auto_inject_depends(execute_params)

    parameters = [
        Parameter("args", Parameter.POSITIONAL_ONLY, default=()),
        Parameter("kwargs", Parameter.POSITIONAL_ONLY, default={}),
        *(p.replace(kind=Parameter.KEYWORD_ONLY) for p in execute_params),
    ]

    wrapped = partial(task_wrapper, cls)
    wrapped.__name__ = cls.__name__  # type: ignore[attr-defined]
    wrapped.__qualname__ = cls.__qualname__  # type: ignore[attr-defined]
    wrapped.__signature__ = execute_sig.replace(  # type: ignore[attr-defined]
        parameters=parameters,
        return_annotation=execute_sig.return_annotation,
    )

    wrapped._dependant = get_dependant(path="/", call=wrapped)  # type: ignore[attr-defined]

    return wrapped


def load_task_registry(
    groups: list[str] | None = None,
    *,
    include_disabled: bool = False,
) -> dict[str, type[BaseTask]]:
    """Load task classes from entry points.

    Entry points are in groups like ``diracx.tasks.transformations``,
    ``diracx.tasks.jobs``, etc. When the last part of the group names a
    system, the tasks are left out if that system is disabled (see
    `diracx.core.systems`).

    Args:
        groups: Entry point groups to load; all ``diracx.tasks.*`` groups if
            omitted.
        include_disabled: Also load the tasks of disabled systems.

    Returns:
        A dict of ``"group:ClassName" -> TaskClass``.
    """
    registry: dict[str, type[BaseTask]] = {}
    enabled_systems = FactorySettings().enabled_systems

    if groups is None:
        # Discover all diracx.tasks.* groups, skipping the non-task groups
        # that also live under the tasks namespace (e.g. lock object types)
        all_eps = entry_points()
        groups = [
            g
            for g in (all_eps.groups if hasattr(all_eps, "groups") else [])
            if g.startswith("diracx.tasks.") and g not in NON_TASK_GROUPS
        ]

    for group in groups:
        key = group.rsplit(".", 1)[-1]  # e.g. "transformations"
        if not include_disabled and not enabled_systems.get(system_name(key), True):
            logger.info("Not loading the tasks of the disabled system %r", key)
            continue
        for ep in select_from_extension(group=group):
            task_cls: type[BaseTask] = ep.load()
            task_name = f"{key}:{task_cls.__name__}"
            if task_name not in registry:  # Extension priority: first wins
                registry[task_name] = task_cls
                logger.debug("Loaded task: %s", task_name)

    return registry


def create_task_bindings(
    broker: Any,
    task_registry: dict[str, type[BaseTask]],
) -> tuple[dict[type[BaseTask], TaskBinding], dict[str, Callable[..., Any]]]:
    """Create task bindings and wrapped function registry.

    Args:
        broker: Broker the bindings submit tasks to.
        task_registry: Task classes by task name.

    Returns:
        Tuple of (task_bindings, wrapped_registry)

    """
    task_bindings: dict[type[BaseTask], TaskBinding] = {}
    wrapped_registry: dict[str, Callable[..., Any]] = {}

    for task_name, task_cls in task_registry.items():
        wrapped_func = wrap_task(task_cls)

        binding = TaskBinding(
            broker=broker,
            task_name=task_name,
        )

        task_bindings[task_cls] = binding
        wrapped_registry[task_name] = wrapped_func

    return task_bindings, wrapped_registry


def find_missing_overrides(
    dependant: Dependant,
    overrides: dict[Callable, Callable],
) -> list[str]:
    """Check a dependency tree for unresolved dependencies.

    Args:
        dependant: Root of the dependency tree to inspect.
        overrides: Available dependency overrides.

    Returns:
        Human-readable messages describing the missing environment variables
        for each unresolved dependency.
    """
    from diracx.db.os.utils import BaseOSDB
    from diracx.db.sql.utils import BaseSQLDB

    missing: list[str] = []
    for sub in dependant.dependencies:
        if sub.call not in overrides:
            bound = getattr(sub.call, "__self__", None)
            if inspect.isclass(bound) and issubclass(bound, (BaseSQLDB, BaseOSDB)):
                if db_name := bound.entry_point_name():
                    env_var = (
                        FactorySettings.sql_db_env_var
                        if issubclass(bound, BaseSQLDB)
                        else FactorySettings.os_db_env_var
                    )
                    missing.append(f"{env_var(db_name)} (for {bound.__name__})")
                else:
                    missing.append(
                        f"{bound.__name__} (not registered as an entry point)"
                    )
        missing.extend(find_missing_overrides(sub, overrides))
    return missing


def find_missing_db_env_vars(
    dependant: Dependant,
    sql_db_names: Collection[str],
    os_db_names: Collection[str],
) -> set[str]:
    """Return the variables to set for the DBs a task uses to have a URL.

    Args:
        dependant: Dependency tree of the task.
        sql_db_names: Names of the SQL DBs that have a URL.
        os_db_names: Names of the OpenSearch DBs that have a URL.
    """
    from diracx.db.os.utils import BaseOSDB
    from diracx.db.sql.utils import BaseSQLDB

    return BaseSQLDB.missing_env_vars(
        _find_dependents(dependant, BaseSQLDB), sql_db_names
    ) | BaseOSDB.missing_env_vars(
        _find_dependents(dependant, BaseOSDB),  # type: ignore[type-abstract]
        os_db_names,
    )


def _find_dependents(dependant: Dependant, cls: type[T]) -> set[type[T]]:
    """Walk a Dependant tree and find all bound classes that are subclasses of *cls*."""
    found: set[type[T]] = set()
    for sub in dependant.dependencies:
        bound_class = getattr(sub.call, "__self__", None)
        if inspect.isclass(bound_class) and issubclass(bound_class, cls):
            found.add(bound_class)
        found |= _find_dependents(sub, cls)
    return found


async def _db_context(db: _T_DB) -> AsyncIterator[_T_DB]:
    """Yield a DB instance within its connection/transaction context."""
    async with db:
        yield db


async def _db_no_transaction(db: _T_DB) -> AsyncIterator[_T_DB]:
    """Yield a DB instance without entering a transaction."""
    yield db


@asynccontextmanager
async def setup_dependency_overrides(
    task_dependants: Iterable[Dependant] = (),
    database_urls: dict[str, str] | None = None,
    os_database_conn_kwargs: dict[str, dict[str, Any]] | None = None,
) -> AsyncIterator[dict[Callable, Callable]]:
    """Build dependency_overrides for task execution from environment variables.

    Sets up:
    - SQL databases (from ``DIRACX_DB_URL_*`` env vars)
    - OS databases (from ``DIRACX_OS_DB_*`` env vars)
    - Config (from ``DIRACX_CONFIG_BACKEND_URL`` env var)
    - Settings (pydantic models reading from env vars, discovered by
      scanning *task_dependants* for ``ServiceSettingsBase`` subclasses)

    Args:
        task_dependants: Dependency trees of the tasks, scanned to discover
            the settings classes to instantiate.
        database_urls: SQL DB URLs by name, by default
            ``BaseSQLDB.available_urls()``.
        os_database_conn_kwargs: OpenSearch connection parameters by name, by
            default ``BaseOSDB.available_urls()``.

    Yields:
        The dependency overrides, valid while the database connections and
        settings lifetimes are open.
    """
    from diracx.db.os.utils import BaseOSDB
    from diracx.db.sql.utils import BaseSQLDB

    factory_settings = FactorySettings()

    overrides: dict[Callable, Callable] = {}
    async with AsyncExitStack() as stack:
        # --- SQL databases ---
        if database_urls is None:
            database_urls = BaseSQLDB.available_urls()
        for db_name, db_url in database_urls.items():
            sql_db_classes = BaseSQLDB.available_implementations(db_name)
            sql_db = sql_db_classes[0](
                db_url=db_url,
                pool_size=factory_settings.sql_db_pool_size,
                max_overflow=factory_settings.sql_db_max_overflow,
                pool_timeout=factory_settings.sql_db_pool_timeout,
            )
            await stack.enter_async_context(sql_db.engine_context())
            for sql_db_class in sql_db_classes:
                overrides[sql_db_class.transaction] = partial(_db_context, sql_db)
                overrides[sql_db_class.no_transaction] = partial(
                    _db_no_transaction, sql_db
                )

        # --- OS databases ---
        os_global_prefix = factory_settings.os_global_prefix
        if os_database_conn_kwargs is None:
            os_database_conn_kwargs = BaseOSDB.available_urls()
        for db_name, conn_kwargs in os_database_conn_kwargs.items():
            os_db_classes = BaseOSDB.available_implementations(db_name)
            os_db = os_db_classes[0](
                connection_kwargs=conn_kwargs, global_prefix=os_global_prefix
            )
            await stack.enter_async_context(os_db.client_context())
            for os_db_class in os_db_classes:
                overrides[os_db_class.session] = partial(_db_context, os_db)

        # --- Config ---
        config_url = factory_settings.config_backend_url
        if config_url:
            from diracx.core.config import ConfigSource

            config_source = ConfigSource.create_from_url(backend_url=config_url)
            overrides[ConfigSource.create] = config_source.read

        # --- Settings ---
        # Scan task dependency trees to find which ServiceSettingsBase
        # subclasses are needed, then instantiate (pydantic reads env vars).
        from diracx.core.settings import ServiceSettingsBase

        settings_classes: set[type[ServiceSettingsBase]] = set()
        for dep in task_dependants:
            settings_classes |= _find_dependents(dep, ServiceSettingsBase)
        for settings_cls in settings_classes:
            try:
                instance = settings_cls()
                await stack.enter_async_context(instance.lifetime_function())
                overrides[settings_cls.create] = partial(lambda x: x, instance)
            except Exception:
                logger.debug(
                    "Settings %s not available, skipping",
                    settings_cls.__name__,
                    exc_info=True,
                )

        yield overrides
