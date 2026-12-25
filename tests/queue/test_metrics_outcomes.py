"""What ``QueueMetrics`` counts when the handler is not the whole story.

A copy that ``deduplicate()`` held back and then skipped ran no handler, and a
handler that a shutdown cancelled did not finish. Both counted as ``ok``.
"""

from __future__ import annotations

import asyncio
import sys
from types import SimpleNamespace
from typing import Any

import pytest
from faststream._internal.context.repository import ContextRepo
from prometheus_client import CollectorRegistry
from tempest_common.metrics import RecordingSink

from tempest_workers.queue import PUBLISHED_AT_HEADER, MemoryDedupStore, QueueMetrics
from tempest_workers.queue import dedup as dedup_module
from tempest_workers.queue.dedup import make_dedup_middleware

CHANNEL: str = "orders.paid"
"""Where every message here arrives."""


@pytest.fixture(autouse=True)
def quick_polls(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make a waiting copy ask every 10 ms instead of every second.

    Args:
        monkeypatch (pytest.MonkeyPatch): Restores the interval.
    """
    monkeypatch.setattr(dedup_module, "_WAIT_POLL_SECONDS", 0.01)


class _Consumer:
    """A subscriber with metrics, then deduplication, then a handler."""

    def __init__(self, *, measure_lag: bool = False) -> None:
        """Build both middlewares over one store, registry and sink.

        Args:
            measure_lag (bool): Whether the publish-to-consume lag is read.
        """
        self.registry: CollectorRegistry = CollectorRegistry()
        self.sink: RecordingSink = RecordingSink()
        self.metrics: Any = QueueMetrics(
            self.registry, sink=self.sink, measure_lag=measure_lag
        ).middleware()
        self.dedup: Any = make_dedup_middleware(MemoryDedupStore())

    def deliver(
        self, handler: Any, headers: dict[str, Any] | None = None
    ) -> asyncio.Task[Any]:
        """Deliver message ``m-1`` once, in a task of its own.

        Args:
            handler (Any): The async handler.
            headers (dict[str, Any] | None): The message headers.

        Returns:
            asyncio.Task[Any]: The delivery.
        """
        message = SimpleNamespace(
            message_id="m-1", queue=CHANNEL, headers=headers or {}, correlation_id=None
        )
        context = ContextRepo()

        async def inner(msg: Any) -> Any:
            return await self.dedup(msg, context=context).consume_scope(handler, msg)

        scope = self.metrics(message, context=context).consume_scope(inner, message)
        return asyncio.create_task(scope)

    def count(self, status: str) -> float:
        """Return how many messages ended with ``status``.

        Args:
            status (str): The label.

        Returns:
            float: The counter, ``0`` when the series does not exist.
        """
        labels = {"channel": CHANNEL, "status": status}
        value = self.registry.get_sample_value("queue_messages_total", labels)
        return value or 0.0

    def seconds(self) -> float:
        """Return the handler time summed over every message.

        Returns:
            float: Seconds.
        """
        name = "queue_message_duration_seconds_sum"
        return self.registry.get_sample_value(name, {"channel": CHANNEL}) or 0.0


async def test_a_copy_skipped_after_waiting_is_a_duplicate() -> None:
    consumer = _Consumer()

    async def slow(_: Any) -> None:
        await asyncio.sleep(0.3)

    first = consumer.deliver(slow)
    await asyncio.sleep(0.05)
    copy = consumer.deliver(slow)
    await asyncio.gather(first, copy)

    assert (consumer.count("ok"), consumer.count("duplicate")) == (1, 1)
    assert [record.outcome for record in consumer.sink.records] == ["ok"]
    assert 0.3 <= consumer.seconds() < 0.45


async def test_the_wait_is_not_handler_time() -> None:
    """The first delivery failed, so the copy ran after waiting for it."""
    consumer = _Consumer()

    async def fails(_: Any) -> None:
        await asyncio.sleep(0.3)
        raise ValueError("handler bug")

    async def works(_: Any) -> None:
        """End at once."""

    first = consumer.deliver(fails)
    await asyncio.sleep(0.05)
    copy = consumer.deliver(works)
    await asyncio.gather(first, copy, return_exceptions=True)

    assert (consumer.count("error"), consumer.count("ok")) == (1, 1)
    assert 0.3 <= consumer.seconds() < 0.45


async def test_a_cancelled_handler_is_not_ok() -> None:
    """A shutdown cancels it, and the broker offers the message again."""
    consumer = _Consumer()

    async def forever(_: Any) -> None:
        await asyncio.sleep(60)

    delivery = consumer.deliver(forever)
    await asyncio.sleep(0.05)
    delivery.cancel()
    with pytest.raises(asyncio.CancelledError):
        await delivery

    assert (consumer.count("ok"), consumer.count("cancelled")) == (0, 1)
    assert [record.outcome for record in consumer.sink.records] == ["cancelled"]


async def test_a_timeout_is_an_error_here_and_a_timeout_in_the_sink() -> None:
    consumer = _Consumer()

    async def late(_: Any) -> None:
        raise TimeoutError("too slow")

    with pytest.raises(TimeoutError):
        await consumer.deliver(late)
    assert (consumer.count("error"), consumer.count("timeout")) == (1, 0)
    assert [record.outcome for record in consumer.sink.records] == ["timeout"]


async def test_a_publish_time_before_the_epoch_records_no_lag() -> None:
    """One such header made the sum of the histogram useless for good."""
    consumer = _Consumer(measure_lag=True)

    async def handler(_: Any) -> None:
        """End at once."""

    await consumer.deliver(handler, {PUBLISHED_AT_HEADER: "-1e308"})
    name = "queue_message_lag_seconds_count"
    assert not consumer.registry.get_sample_value(name, {"channel": CHANNEL})


def test_the_missing_extra_is_asked_for_by_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """It used to say that "this transport" needed ``prometheus``."""
    monkeypatch.setitem(sys.modules, "prometheus_client", None)
    with pytest.raises(ImportError, match=r"^QueueMetrics requires .*\[prometheus\]"):
        QueueMetrics()
