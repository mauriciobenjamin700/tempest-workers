"""A ``connect()`` that fails leaves nothing behind, and can be tried again.

A service started next to its broker calls it in a loop until the broker is
up. Measured on a real RabbitMQ and a real Redis before the fix: a queue the
broker refused left its connection open and hid the reason from the second
try behind ``ChannelInvalidStateError``; and with Redis down, the second try
**returned**, reporting itself connected, with no channel subscribed, then or
after Redis came back. The servers' half is in ``test_failed_connect_live.py``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any
from unittest.mock import AsyncMock

import pytest
from faststream.rabbit import RabbitBroker
from faststream.redis import RedisBroker
from redis.exceptions import ConnectionError as RedisConnectionError

from tempest_workers.queue import AsyncQueueManager, MessageBroker
from tests._containers import free_port

Facade = Callable[[Any], MessageBroker | AsyncQueueManager]


@pytest.mark.parametrize("facade", [MessageBroker, AsyncQueueManager])
class TestAFailedStart:
    async def test_every_try_says_that_redis_is_down(self, facade: Facade) -> None:
        broker = RedisBroker(f"redis://127.0.0.1:{free_port()}/0")

        @broker.subscriber("orders")
        async def handle(body: str) -> None:
            """Never runs: nothing listens on the port."""

        mq = facade(broker)

        for _ in range(3):
            with pytest.raises(RedisConnectionError):
                await mq.connect()
            assert not mq.is_connected

    async def test_what_it_opened_is_closed_and_the_reason_kept(
        self, facade: Facade, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Closing fails as well, and that is not the error to report."""
        broker = RabbitBroker()
        stop = AsyncMock(side_effect=RuntimeError("already gone"))
        monkeypatch.setattr(broker, "start", AsyncMock(side_effect=OSError("refused")))
        monkeypatch.setattr(broker, "connect", AsyncMock())
        monkeypatch.setattr(broker, "stop", stop)

        with pytest.raises(OSError, match="refused"):
            await facade(broker).connect()

        stop.assert_awaited_once()

    async def test_a_cancelled_connect_is_closed_too(
        self, facade: Facade, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """What ``asyncio.timeout`` does to a broker that accepts and hangs."""

        async def hang() -> None:
            await asyncio.sleep(60)

        broker = RabbitBroker()
        stop = AsyncMock()
        monkeypatch.setattr(broker, "start", hang)
        monkeypatch.setattr(broker, "connect", AsyncMock())
        monkeypatch.setattr(broker, "stop", stop)

        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await facade(broker).connect()

        stop.assert_awaited_once()
