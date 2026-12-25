"""Tests for TaskQueue reliability + observability (retries, DLQ, metrics)."""

from __future__ import annotations

import logging
import sys

import pytest
from prometheus_client import CollectorRegistry
from taskiq import Context, InMemoryBroker, TaskiqDepends
from tempest_common.metrics import SINK_LOGGER_NAME, RecordingSink

from tempest_workers.tasks import (
    DeadLetter,
    RetryPolicy,
    TaskMetrics,
    TaskQueue,
)
from tempest_workers.tasks.observability import _is_terminal_failure
from tests.tasks.test_scheduler_lease import wait_until


class _CollectingSink:
    """A dead-letter sink that records every call, for assertions."""

    def __init__(self) -> None:
        self.letters: list[DeadLetter] = []

    async def __call__(self, dead_letter: DeadLetter) -> None:
        self.letters.append(dead_letter)


class TestRetryPolicy:
    def test_as_labels(self) -> None:
        assert RetryPolicy(max_retries=5).as_labels() == {
            "retry_on_error": True,
            "max_retries": 5,
        }

    def test_disabled(self) -> None:
        assert RetryPolicy(on_error=False).as_labels()["retry_on_error"] is False


class TestIsTerminalFailure:
    def test_no_retry_is_terminal_immediately(self) -> None:
        assert _is_terminal_failure({}, 3) is True

    def test_retry_not_exhausted_is_not_terminal(self) -> None:
        labels = {"retry_on_error": True, "max_retries": 3, "_retries": 0}
        assert _is_terminal_failure(labels, 3) is False

    def test_retry_exhausted_is_terminal(self) -> None:
        labels = {"retry_on_error": True, "max_retries": 3, "_retries": 2}
        assert _is_terminal_failure(labels, 3) is True

    def test_string_label_coerced(self) -> None:
        assert _is_terminal_failure({"retry_on_error": "false"}, 3) is True


class TestTaskMetrics:
    async def test_records_success_run(self) -> None:
        registry = CollectorRegistry()
        metrics = TaskMetrics(registry=registry)
        tq = TaskQueue(InMemoryBroker())
        tq.enable_metrics(metrics)

        @tq.task(name="jobs:ok")
        async def ok() -> str:
            return "done"

        await tq.connect()
        await (await ok.enqueue()).wait_result()
        await tq.disconnect()

        assert (
            registry.get_sample_value(
                "tasks_runs_total", {"task": "jobs:ok", "status": "success"}
            )
            == 1.0
        )
        assert (
            registry.get_sample_value(
                "tasks_duration_seconds_count", {"task": "jobs:ok"}
            )
            == 1.0
        )

    async def test_records_error_status(self) -> None:
        registry = CollectorRegistry()
        metrics = TaskMetrics(registry=registry)
        tq = TaskQueue(InMemoryBroker())
        tq.enable_metrics(metrics)

        @tq.task(name="jobs:boom")
        async def boom() -> None:
            raise ValueError("nope")

        await tq.connect()
        await (await boom.enqueue()).wait_result()
        await tq.disconnect()

        assert (
            registry.get_sample_value(
                "tasks_runs_total", {"task": "jobs:boom", "status": "error"}
            )
            == 1.0
        )


class TestTaskMetricsSink:
    async def test_records_into_the_sink_and_prometheus(self) -> None:
        registry = CollectorRegistry()
        sink = RecordingSink()
        tq = TaskQueue(InMemoryBroker())
        tq.enable_metrics(TaskMetrics(registry=registry, sink=sink))

        @tq.task(name="jobs:ok")
        async def ok() -> str:
            return "done"

        @tq.task(name="jobs:boom")
        async def boom() -> None:
            raise ValueError("nope")

        await tq.connect()
        await (await ok.enqueue()).wait_result()
        await (await boom.enqueue()).wait_result()
        await tq.disconnect()

        assert [(r.key, r.outcome) for r in sink.records] == [
            ("tasks.jobs:ok", "ok"),
            ("tasks.jobs:boom", "error"),
        ]
        assert all(r.duration_ms >= 0.0 for r in sink.records)
        assert (
            registry.get_sample_value(
                "tasks_runs_total", {"task": "jobs:ok", "status": "success"}
            )
            == 1.0
        )

    async def test_sink_only_needs_no_prometheus(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setitem(sys.modules, "prometheus_client", None)
        sink = RecordingSink()
        tq = TaskQueue(InMemoryBroker())
        tq.enable_metrics(TaskMetrics(sink=sink, prometheus=False, namespace="jobs"))

        @tq.task(name="slow")
        async def slow() -> None:
            raise TimeoutError

        await tq.connect()
        await (await slow.enqueue()).wait_result()
        await tq.disconnect()

        assert [(r.key, r.outcome) for r in sink.records] == [
            ("jobs.slow", "timeout"),
        ]

    async def test_a_retried_attempt_keeps_the_outcome_it_had(self) -> None:
        """The retry replaces ``result.error`` before the metric reads it."""
        sink = RecordingSink()
        tq = TaskQueue(InMemoryBroker())
        tq.enable_retries()
        tq.enable_metrics(TaskMetrics(sink=sink, prometheus=False))

        @tq.task(name="jobs:slow", retry=RetryPolicy(max_retries=3))
        async def slow() -> None:
            raise TimeoutError

        await tq.connect()
        await (await slow.enqueue()).wait_result()
        await tq.disconnect()

        assert [r.outcome for r in sink.records] == ["timeout", "timeout", "timeout"]

    async def test_a_requeued_call_is_not_an_error(self) -> None:
        """It put itself back on the queue; counting it would inflate the rate."""
        registry = CollectorRegistry()
        sink = RecordingSink()
        runs: list[int] = []
        tq = TaskQueue(InMemoryBroker())
        tq.enable_metrics(TaskMetrics(registry=registry, sink=sink))

        @tq.task(name="jobs:later")
        async def later(context: Context = TaskiqDepends()) -> None:
            runs.append(1)
            if len(runs) == 1:
                await context.requeue()

        await tq.connect()
        await later.enqueue()
        assert await wait_until(lambda: len(sink.records) == 2)
        await tq.disconnect()

        assert [r.outcome for r in sink.records] == ["ok", "ok"]
        assert (
            registry.get_sample_value(
                "tasks_runs_total", {"task": "jobs:later", "status": "error"}
            )
            is None
        )

    def test_prometheus_off_without_a_sink_is_refused(self) -> None:
        with pytest.raises(ValueError, match="needs a sink"):
            TaskMetrics(prometheus=False)

    def test_a_broken_sink_never_reaches_the_worker(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        class _Broken(RecordingSink):
            def record(self, *args: object, **kwargs: object) -> None:
                raise RuntimeError("store down")

        metrics = TaskMetrics(sink=_Broken(), prometheus=False)
        with caplog.at_level(logging.WARNING, logger=SINK_LOGGER_NAME):
            metrics.record("t", status="success", duration_seconds=0.1)
        assert [r.name for r in caplog.records] == [SINK_LOGGER_NAME]

    def test_record_without_error_follows_status(self) -> None:
        sink = RecordingSink()
        metrics = TaskMetrics(sink=sink, prometheus=False)
        metrics.record("t", status="success", duration_seconds=0.5)
        metrics.record("t", status="error", duration_seconds=0.25)
        assert [(r.outcome, r.duration_ms) for r in sink.records] == [
            ("ok", 500.0),
            ("error", 250.0),
        ]


class TestDeadLetter:
    async def test_no_retry_dead_letters_on_first_failure(self) -> None:
        sink = _CollectingSink()
        tq = TaskQueue(InMemoryBroker())
        tq.dead_letter(sink)

        @tq.task(name="jobs:fail")
        async def fail(x: int) -> None:
            raise RuntimeError("kaput")

        await tq.connect()
        await (await fail.enqueue(7)).wait_result()
        await tq.disconnect()

        assert len(sink.letters) == 1
        letter = sink.letters[0]
        assert letter.task_name == "jobs:fail"
        assert letter.args == [7]
        assert isinstance(letter.exception, RuntimeError)

    async def test_retries_then_dead_letters_once(self) -> None:
        sink = _CollectingSink()
        attempts: list[int] = []
        tq = TaskQueue(InMemoryBroker())
        tq.enable_retries(default_max_retries=3)
        tq.dead_letter(sink, default_max_retries=3)

        @tq.task(name="jobs:flaky", retry=RetryPolicy(max_retries=3))
        async def flaky() -> None:
            attempts.append(1)
            raise ValueError("still failing")

        await tq.connect()
        await (await flaky.enqueue()).wait_result()
        await tq.disconnect()

        assert len(attempts) == 3
        assert len(sink.letters) == 1
        assert sink.letters[0].retries == 3

    async def test_a_policy_nobody_honours_dead_letters_the_only_run(self) -> None:
        """Without ``enable_retries()`` the policy is a label nothing reads."""
        sink = _CollectingSink()
        attempts: list[int] = []
        tq = TaskQueue(InMemoryBroker())
        tq.dead_letter(sink)

        @tq.task(name="jobs:unretried", retry=RetryPolicy(max_retries=3))
        async def unretried() -> None:
            attempts.append(1)
            raise RuntimeError("down")

        await tq.connect()
        await (await unretried.enqueue()).wait_result()
        await tq.disconnect()

        assert len(attempts) == 1
        assert [letter.retries for letter in sink.letters] == [1]

    async def test_an_exception_outside_the_retried_types_is_terminal(self) -> None:
        """``types_of_exceptions`` narrows the retries, not the report."""
        sink = _CollectingSink()
        attempts: list[str] = []
        tq = TaskQueue(InMemoryBroker())
        tq.enable_retries()
        tq.dead_letter(sink)

        @tq.task(
            name="jobs:narrow",
            retry=RetryPolicy(max_retries=3),
            types_of_exceptions=(OSError,),
        )
        async def narrow(kind: str) -> None:
            attempts.append(kind)
            raise OSError("down") if kind == "outage" else ValueError("bad input")

        await tq.connect()
        await (await narrow.enqueue("bad")).wait_result()
        await (await narrow.enqueue("outage")).wait_result()
        await tq.disconnect()

        assert attempts == ["bad", "outage", "outage", "outage"]
        assert [
            (type(letter.exception), letter.retries) for letter in sink.letters
        ] == [
            (ValueError, 1),
            (OSError, 3),
        ]

    async def test_a_requeued_call_is_not_a_failure(self) -> None:
        """``Context.requeue()`` puts the call back, then raises to stop here."""
        sink = _CollectingSink()
        attempts: list[int] = []
        broker = InMemoryBroker()
        tq = TaskQueue(broker)
        tq.dead_letter(sink)

        @tq.task(name="jobs:later")
        async def later(context: Context = TaskiqDepends()) -> None:
            attempts.append(1)
            if len(attempts) == 1:
                await context.requeue()

        await tq.connect()
        await later.enqueue()
        assert await wait_until(lambda: len(attempts) == 2)
        await broker.wait_all()
        await tq.disconnect()

        assert sink.letters == []

    async def test_sink_failure_does_not_crash(self) -> None:
        class _BrokenSink:
            async def __call__(self, dead_letter: DeadLetter) -> None:
                raise OSError("sink down")

        tq = TaskQueue(InMemoryBroker())
        tq.dead_letter(_BrokenSink())

        @tq.task(name="jobs:fail2")
        async def fail() -> None:
            raise RuntimeError("boom")

        await tq.connect()
        result = await (await fail.enqueue()).wait_result()
        await tq.disconnect()
        assert result.is_err is True


class TestEnableRetriesSuccess:
    async def test_retry_recovers_before_exhaustion(self) -> None:
        sink = _CollectingSink()
        attempts: list[int] = []
        tq = TaskQueue(InMemoryBroker())
        tq.enable_retries(default_max_retries=5)
        tq.dead_letter(sink, default_max_retries=5)

        @tq.task(name="jobs:recovers", retry=RetryPolicy(max_retries=5))
        async def recovers() -> str:
            attempts.append(1)
            if len(attempts) < 3:
                raise ValueError("not yet")
            return "ok"

        await tq.connect()
        await (await recovers.enqueue()).wait_result()
        await tq.disconnect()

        assert len(attempts) == 3
        assert sink.letters == []
