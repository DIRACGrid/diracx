"""Tests for broker message serialization and models."""

from __future__ import annotations

from diracx.tasks.plumbing.broker.models import (
    TaskMessage,
    TaskResult,
)


def test_task_message_roundtrip():
    msg = TaskMessage(
        task_id="abc123",
        task_name="test:MyTask",
        labels={"priority": "normal", "size": "medium"},
        task_args=[1, "hello", {"nested": True}],
        task_kwargs={},
    )

    # Serialize and deserialize
    data = msg.dumpb()
    recovered = TaskMessage.loadb(data)
    assert recovered.task_id == msg.task_id
    assert recovered.task_name == msg.task_name
    assert recovered.task_args == msg.task_args
    assert recovered.labels == msg.labels


def test_task_result_from_value():
    result = TaskResult.from_value(value=42, execution_time=1.5)
    assert not result.is_err
    assert result.return_value == 42
    assert result.execution_time == 1.5
    assert result.error is None


def test_task_result_from_exception():
    try:
        raise ValueError("something went wrong")
    except ValueError as exc:
        result = TaskResult.from_exception(exc=exc, execution_time=0.1)

    assert result.is_err
    assert result.return_value is None
    assert result.error is not None
    assert result.error["type"] == "ValueError"
    assert "something went wrong" in result.error["message"]
    assert "traceback" in result.error
    assert isinstance(result.exception, ValueError)
    assert str(result.exception) == "something went wrong"


def test_task_result_does_not_serialise_the_exception():
    result = TaskResult.from_exception(exc=ValueError("boom"), execution_time=0.0)

    dumped = result.model_dump()
    assert "exception" not in dumped
    assert "_exception" not in dumped
    # A result read back from storage has the error, but not the exception
    assert TaskResult.model_validate(dumped).exception is None


def test_task_result_raise_for_error():
    result = TaskResult.from_value(value="ok", execution_time=0.0)
    assert result.raise_for_error() is result

    import pytest

    error_result = TaskResult.from_exception(
        exc=RuntimeError("boom"), execution_time=0.0
    )
    with pytest.raises(Exception, match=r"\[RuntimeError\] boom"):
        error_result.raise_for_error()
