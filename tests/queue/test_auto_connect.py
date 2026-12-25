"""``auto_connect`` and ``reset()``, with FastStream doubled.

What the real clients do on a loop that is gone is in
``test_auto_connect_live.py``.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Awaitable, Callable
from unittest.mock import AsyncMock

import pytest
from faststream.rabbit import RabbitBroker

from tempest_workers.queue import AsyncQueueManager, MessageBroker

URL = "amqp://guest:guest@localhost:5672/"


def pausing(seconds: float) -> Callable[[], Awaitable[None]]:
    """Return a network call that takes a while.

    Args:
        seconds (float): How long.

    Returns:
        Callable[[], Awaitable[None]]: The call.
    """

    async def pause() -> None:
        await asyncio.sleep(seconds)

    return pause


class Calls:
    """A ``RabbitBroker`` whose network calls are counted."""

    def __init__(self) -> None:
        """Double the calls, with a start slow enough to be raced."""
        self.broker: RabbitBroker = RabbitBroker(URL, logger=None)
        self.start: AsyncMock = AsyncMock(side_effect=pausing(0.02))
        self.stop: AsyncMock = AsyncMock()
        self.publish: AsyncMock = AsyncMock()
        self.broker.start = self.start  # type: ignore[method-assign]
        self.broker.stop = self.stop  # type: ignore[method-assign]
        self.broker.publish = self.publish  # type: ignore[method-assign]

    def facade(self, *, auto_connect: bool = True) -> MessageBroker:
        """Wrap the double.

        Args:
            auto_connect (bool): Passed on.

        Returns:
            MessageBroker: The facade, which declares nothing.
        """
        return MessageBroker(
            self.broker, declare_topology=False, auto_connect=auto_connect
        )


async def test_concurrent_publishes_start_once() -> None:
    calls = Calls()
    mq = calls.facade()
    await asyncio.gather(*(mq.publish("orders", {}) for _ in range(20)))
    assert calls.start.await_count == 1
    assert calls.publish.await_count == 20


async def test_concurrent_connects_start_once() -> None:
    """Also with ``auto_connect`` off."""
    calls = Calls()
    mq = calls.facade(auto_connect=False)
    await asyncio.gather(*(mq.connect() for _ in range(5)))
    assert calls.start.await_count == 1


async def test_the_manager_does_the_same() -> None:
    calls = Calls()
    queue = AsyncQueueManager(calls.broker, auto_connect=True)
    await asyncio.gather(*(queue.publish({}, "orders") for _ in range(20)))
    assert calls.start.await_count == 1


async def test_it_is_off_by_default() -> None:
    calls = Calls()
    with pytest.raises(RuntimeError, match="must be called before publishing"):
        await calls.facade(auto_connect=False).publish("orders", {})
    with pytest.raises(RuntimeError, match="must be called before publishing"):
        await AsyncQueueManager(calls.broker).publish({}, "orders")
    calls.start.assert_not_awaited()


async def test_a_failed_connect_lets_the_next_publish_try_again() -> None:
    calls = Calls()
    calls.start.side_effect = [ConnectionError("down"), None]
    mq = calls.facade()
    with pytest.raises(ConnectionError):
        await mq.publish("orders", {})
    await mq.publish("orders", {})
    assert calls.start.await_count == 2


def test_another_loop_opens_its_own_connection() -> None:
    calls = Calls()
    mq = calls.facade()

    asyncio.run(mq.publish("orders", {}))
    assert not mq.is_connected
    asyncio.run(mq.publish("orders", {}))

    assert calls.start.await_count == 2


def test_without_it_the_loop_is_not_looked_at() -> None:
    """What ``connect()`` did before stays as it was."""
    calls = Calls()
    mq = calls.facade(auto_connect=False)

    asyncio.run(mq.connect())
    asyncio.run(mq.connect())

    assert mq.is_connected
    assert calls.start.await_count == 1


async def test_reset_forgets_a_connection_that_will_not_close() -> None:
    calls = Calls()
    mq = calls.facade(auto_connect=False)
    await mq.connect()
    calls.stop.side_effect = pausing(60)

    async with asyncio.timeout(5):
        await mq.reset(timeout=0.05)
    assert not mq.is_connected

    await mq.connect()
    assert calls.start.await_count == 2


async def test_reset_swallows_what_disconnect_raises() -> None:
    calls = Calls()
    mq = calls.facade()
    await mq.connect()
    calls.stop.side_effect = OSError("gone")

    with pytest.raises(OSError, match="gone"):
        await mq.disconnect()
    assert mq.is_connected
    await mq.reset()
    assert not mq.is_connected


async def test_reset_before_connect_does_nothing() -> None:
    calls = Calls()
    await calls.facade().reset()
    calls.stop.assert_not_awaited()


def test_a_running_loop_stops_its_own_broker() -> None:
    """The old connection is closed on its loop, not on the one that asks."""
    calls = Calls()
    stopped_on: list[asyncio.AbstractEventLoop] = []

    async def stop() -> None:
        stopped_on.append(asyncio.get_running_loop())

    calls.stop.side_effect = stop
    mq = calls.facade()
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever)
    thread.start()
    try:
        asyncio.run_coroutine_threadsafe(mq.publish("orders", {}), loop).result(5)
        asyncio.run(mq.publish("orders", {}))
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join()
        loop.close()

    assert stopped_on == [loop]
    assert calls.start.await_count == 2


async def test_health_check_never_connects() -> None:
    calls = Calls()
    assert await calls.facade().health_check() is False
    calls.start.assert_not_awaited()


async def test_a_subclass_with_the_old_signature_still_builds() -> None:
    class Mine(MessageBroker):
        def __init__(
            self, broker: RabbitBroker, *, declare_topology: bool = True
        ) -> None:
            super().__init__(broker, declare_topology=declare_topology)

    assert Mine.rabbitmq(URL).is_connected is False
