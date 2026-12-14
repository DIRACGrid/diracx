"""Message models and submission helpers for the Redis-streams task broker."""

from __future__ import annotations

import dataclasses
import logging
import traceback
from collections.abc import Sequence
from dataclasses import asdict, is_dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Generic, TypeVar

import msgpack
from opentelemetry import metrics, propagate, trace
from pydantic import BaseModel, ConfigDict, Field, PrivateAttr

from ..exceptions import SendTaskError

if TYPE_CHECKING:
    from .redis_streams import RedisStreamBroker

logger = logging.getLogger(__name__)

_tracer = trace.get_tracer(__name__)
_meter = metrics.get_meter(__name__)
_tasks_submitted = _meter.create_counter(
    "tasks_submitted_total",
    description="Total number of tasks submitted to the broker",
)

_ReturnType = TypeVar("_ReturnType")


class TaskMessage(BaseModel):
    """Wire-protocol message for the task system.

    Serialized directly to msgpack for the broker — no intermediate wrapper.
    """

    task_id: str
    task_name: str
    labels: dict[str, Any]
    task_args: list[Any]
    task_kwargs: dict[str, Any]
    # W3C trace context of the submitter (``traceparent``/``tracestate``),
    # so that the trace of the execution of the task is linked to it.
    trace_context: dict[str, str] = Field(default_factory=dict)

    def dumpb(self) -> bytes:
        """Serialize the message to msgpack.

        Returns:
            The msgpack-encoded message.
        """
        return msgpack.packb(self.model_dump(), datetime=True)

    @classmethod
    def loadb(cls, data: bytes) -> TaskMessage:
        """Deserialize a message from msgpack.

        Args:
            data: The msgpack-encoded message.

        Returns:
            The decoded and validated message.
        """
        return cls.model_validate(msgpack.unpackb(data, timestamp=3))


class TaskResult(BaseModel, Generic[_ReturnType]):
    """Result of task execution."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    is_err: bool
    return_value: _ReturnType
    execution_time: float
    error: dict[str, str] | None = None
    labels: dict[str, Any] = Field(default_factory=dict)

    # Not a field, so never serialised: only the process that ran the task has it
    _exception: BaseException | None = PrivateAttr(default=None)

    @property
    def exception(self) -> BaseException | None:
        """The exception the task raised, if it was raised in this process."""
        return self._exception

    @classmethod
    def from_exception(
        cls,
        exc: BaseException,
        execution_time: float,
        labels: dict[str, Any] | None = None,
    ) -> TaskResult[None]:
        """Build a failed result from an exception.

        Args:
            exc: The exception raised by the task.
            execution_time: Execution time in seconds.
            labels: Optional labels to attach to the result.

        Returns:
            A result with ``is_err`` set and the error type, message and
            traceback recorded. The exception itself is kept as ``exception``.
        """
        result = TaskResult[None](
            is_err=True,
            return_value=None,
            execution_time=execution_time,
            error={
                "type": type(exc).__name__,
                "message": str(exc),
                "traceback": "".join(
                    traceback.format_exception(type(exc), exc, exc.__traceback__)
                ),
            },
            labels=labels or {},
        )
        result._exception = exc
        return result

    @classmethod
    def from_value(
        cls,
        value: _ReturnType,
        execution_time: float,
        labels: dict[str, Any] | None = None,
    ) -> TaskResult[_ReturnType]:
        """Build a successful result.

        Args:
            value: The value returned by the task.
            execution_time: Execution time in seconds.
            labels: Optional labels to attach to the result.

        Returns:
            A result with ``is_err`` unset and ``return_value`` set to ``value``.
        """
        return cls(
            is_err=False,
            return_value=value,
            execution_time=execution_time,
            error=None,
            labels=labels or {},
        )

    def raise_for_error(self) -> TaskResult[_ReturnType]:
        """Raise if the task failed.

        Returns:
            This result, if the task succeeded.

        Raises:
            Exception: If the task failed, with the original error type and
                message.
        """
        if self.is_err and self.error:
            raise Exception(f"[{self.error['type']}] {self.error['message']}")
        return self


class ReceivedMessage(BaseModel):
    """Message that can be acknowledged after processing."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    data: bytes
    ack: Callable[[], Awaitable[None]]
    renew: Callable[[], Awaitable[None]]
    # Where the message comes from, used for observability only
    stream: str | None = None
    message_id: str | None = None
    # True if the message was reclaimed from another (presumably dead) consumer
    reclaimed: bool = False

    @property
    def enqueued_at(self) -> float | None:
        """Unix timestamp at which the message was added to the stream.

        Redis stream IDs are ``<milliseconds>-<sequence>``.
        """
        if self.message_id is None:
            return None
        try:
            return int(self.message_id.split("-", 1)[0]) / 1000
        except ValueError:
            return None


def _prepare_arg(arg: Any) -> Any:
    """Convert BaseModel/dataclass arguments to dicts for serialization."""
    if isinstance(arg, BaseModel):
        arg = arg.model_dump()
    if is_dataclass(arg) and not isinstance(arg, type):
        arg = asdict(arg)
    return arg


def _build_task_message(
    broker: RedisStreamBroker,
    task_name: str,
    task_args: Sequence[Any],
    task_kwargs: dict[str, Any],
    labels: dict[str, Any],
    task_id: str | None,
) -> TaskMessage:
    """Build a TaskMessage from the given arguments."""
    formatted_args = [_prepare_arg(arg) for arg in task_args]
    formatted_kwargs = {k: _prepare_arg(v) for k, v in task_kwargs.items()}

    if task_id is None:
        task_id = broker.id_generator()

    return TaskMessage(
        task_id=task_id,
        task_name=task_name,
        labels=labels,
        task_args=formatted_args,
        task_kwargs=formatted_kwargs,
    )


async def submit_task(
    broker: RedisStreamBroker,
    task_name: str,
    task_args: Sequence[Any] = (),
    task_kwargs: dict[str, Any] | None = None,
    *,
    labels: dict[str, Any] | None = None,
    task_id: str | None = None,
    run_at: datetime | None = None,
) -> str:
    """Send a task to the broker for execution.

    When ``run_at`` is provided, the task is added to the delayed ZSET
    and will be promoted to a stream when the time arrives.

    Args:
        broker: The broker to submit the task to.
        task_name: Name of the task to run.
        task_args: Positional arguments for the task.
        task_kwargs: Keyword arguments for the task.
        labels: Labels attached to the message (e.g. priority, size).
        task_id: Explicit task ID; generated by the broker if omitted.
        run_at: Time at which to run the task; submitted immediately if omitted.

    Returns:
        The task ID.

    Raises:
        SendTaskError: If the message could not be sent or scheduled.
    """
    task_message = _build_task_message(
        broker=broker,
        task_name=task_name,
        task_args=task_args,
        task_kwargs=task_kwargs or {},
        labels=labels or {},
        task_id=task_id,
    )

    priority = str(task_message.labels.get("priority", "normal"))
    size = str(task_message.labels.get("size", "medium"))
    span_attrs: dict[str, str | bool] = {
        "task.name": task_name,
        "task.id": task_message.task_id,
        "task.priority": priority,
        "task.size": size,
        "task.delayed": run_at is not None,
    }
    if run_at is not None:
        span_attrs["task.run_at"] = run_at.isoformat()

    with _tracer.start_as_current_span(
        f"task.submit {task_name}",
        kind=trace.SpanKind.PRODUCER,
        attributes=span_attrs,
    ):
        # Propagate the submit span to the worker executing the task
        propagate.inject(task_message.trace_context)
        await _send_task_message(broker, task_message, run_at)

    _tasks_submitted.add(
        1,
        attributes={
            "task_name": task_name,
            "priority": priority,
            "size": size,
            "delayed": run_at is not None,
        },
    )
    return task_message.task_id


async def _send_task_message(
    broker: RedisStreamBroker,
    task_message: TaskMessage,
    run_at: datetime | None,
) -> None:
    """Add the message either to the delayed ZSET or to its stream."""
    task_name = task_message.task_name
    if run_at is not None:
        from redis.asyncio import Redis

        from ..scheduler.scheduler import schedule_delayed

        try:
            redis = Redis(connection_pool=broker.connection_pool)
            async with redis:
                await schedule_delayed(redis, task_message, run_at)
        except Exception as exc:
            raise SendTaskError(f"Failed to schedule delayed task {task_name}") from exc
    else:
        try:
            await broker.enqueue(task_message)
        except Exception as exc:
            raise SendTaskError(f"Failed to send task {task_name} to broker") from exc


@dataclasses.dataclass
class TaskBinding:
    """Maps a task class to its broker for submission."""

    broker: RedisStreamBroker
    task_name: str
    labels: dict[str, Any] = dataclasses.field(default_factory=dict)

    async def submit(
        self,
        *args: Any,
        labels: dict[str, Any] | None = None,
        run_at: datetime | None = None,
        **kwargs: Any,
    ) -> str:
        """Submit the bound task to the broker.

        Args:
            *args: Positional arguments for the task.
            labels: Labels merged over the binding's labels.
            run_at: Time at which to run the task; submitted immediately if omitted.
            **kwargs: Keyword arguments for the task.

        Returns:
            The task ID.
        """
        merged_labels = {**self.labels}
        if labels:
            merged_labels.update(labels)
        return await submit_task(
            broker=self.broker,
            task_name=self.task_name,
            task_args=args,
            task_kwargs=kwargs or None,
            labels=merged_labels,
            run_at=run_at,
        )
