"""Async FastStream broker manager mirroring AsyncRedisManager."""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

from tempest_common.lifecycle import AsyncResourceLifecycle

from tempest_workers.queue._connection import _LoopConnectionMixin

if TYPE_CHECKING:
    from faststream.broker.core.usecase import BrokerUsecase

    from tempest_workers.queue.broker import PublishResult

logger = logging.getLogger(__name__)


def _require_faststream() -> Any:
    """Import the ``faststream`` package or raise a helpful error.

    Returns:
        Any: The ``faststream`` module.

    Raises:
        ImportError: When the optional ``[queue]`` extra was not
            installed (``pip install tempest-workers[queue]``).
    """
    try:
        import faststream
    except ImportError as exc:
        raise ImportError(
            "FastStream support requires the optional [queue] extra. "
            "Install with: pip install tempest-workers[queue]",
        ) from exc
    return faststream


class AsyncQueueManager(
    _LoopConnectionMixin,
    AsyncResourceLifecycle["BrokerUsecase[Any, Any]"],
):
    """Manage the lifecycle of an injected FastStream broker.

    A minimal wrapper: it wraps any FastStream broker (RabbitBroker,
    KafkaBroker, NatsBroker, RedisBroker, etc.) with a uniform connect /
    disconnect / health-check surface matching the other managers of this package,
    and forwards ``publish``. Reach for it when you already build your own
    broker and only want lifecycle management.

    For the batteries-included experience — transport constructors, a
    typed ``@on(channel)`` consumer decorator, class-based consumers and
    channel-first ``publish`` — use
    :class:`~tempest_workers.queue.MessageBroker` instead.

    The broker is injected so consumers stay free to choose the
    transport without forcing FastStream to import every backend.

    Typical usage::

        from faststream.rabbit import RabbitBroker
        from tempest_workers.queue import AsyncQueueManager

        broker = RabbitBroker("amqp://guest:guest@localhost:5672/")
        queue = AsyncQueueManager(broker)

        @queue.broker.subscriber("orders")
        async def handle(msg: OrderMessage) -> None:
            ...

        # FastAPI lifespan
        await queue.connect()
        ...
        await queue.disconnect()

    Attributes:
        broker (BrokerUsecase[Any, Any]): The wrapped broker instance.
    """

    def __init__(
        self,
        broker: BrokerUsecase[Any, Any],
        *,
        auto_connect: bool = False,
    ) -> None:
        """Initialize the manager.

        Args:
            broker (BrokerUsecase[Any, Any]): A FastStream broker
                instance. Construct it with whatever transport-specific
                configuration the application needs.
            auto_connect (bool): Whether :meth:`publish` connects by itself
                when there is no connection on the running event loop. For a
                process with no lifespan to call :meth:`connect` in: a task,
                a script. Concurrent publishes share one connection. The
                facade holds a single one, owned by the loop that opened it;
                a publish from another loop closes it and opens its own, so
                two threads that publish all the time need a facade each.
                Connecting is the whole :meth:`connect`: it also starts the
                consumers registered on the broker.
        """
        _require_faststream()
        self.broker: BrokerUsecase[Any, Any] = broker
        self._init_connection(auto_connect=auto_connect)

    async def connect(self) -> None:
        """Start the broker so subscribers and publishers are live.

        Safe to call multiple times — subsequent calls are no-ops while
        the same broker is alive, and concurrent ones open a single
        connection. With ``auto_connect``, a connection opened on another
        event loop is closed first. A start that fails closes what it opened,
        so it can be tried again.
        """
        await super().connect()

    async def publish(
        self,
        message: object,
        *args: Any,
        **kwargs: Any,
    ) -> PublishResult:
        """Publish ``message`` through the underlying broker.

        Args:
            message (object): The payload to publish. Forwarded as-is.
            *args (Any): Positional broker-specific arguments (queue,
                exchange, topic, etc.).
            **kwargs (Any): Keyword broker-specific arguments.

        Returns:
            PublishResult: Whatever the broker's ``publish`` returns
            (often ``None``; AMQP returns a confirmation when enabled).

        Raises:
            RuntimeError: When :meth:`connect` was not called yet and
                ``auto_connect`` is off.
        """
        await self._ensure_connected(
            "AsyncQueueManager.connect() must be called before publishing.",
        )
        result: PublishResult = await self.broker.publish(message, *args, **kwargs)
        return result

    @asynccontextmanager
    async def lifespan(self) -> AsyncGenerator[BrokerUsecase[Any, Any], None]:
        """Yield the broker inside an ``async with`` block.

        Connects on entry, disconnects on exit. In a web app, enter it once
        in the application lifespan.

        Yields:
            BrokerUsecase[Any, Any]: The connected broker.
        """
        await self.connect()
        try:
            yield self.broker
        finally:
            await self.disconnect()

    async def broker_dependency(self) -> AsyncIterator[BrokerUsecase[Any, Any]]:
        """Async generator dependency, e.g. for FastAPI's ``Depends``.

        Yields:
            BrokerUsecase[Any, Any]: The connected broker.

        Raises:
            RuntimeError: When :meth:`connect` was not called yet and
                ``auto_connect`` is off.
        """
        await self._ensure_connected(
            "AsyncQueueManager.connect() must be called before use.",
        )
        yield self.broker


__all__: list[str] = [
    "AsyncQueueManager",
]
