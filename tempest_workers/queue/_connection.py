"""Who owns the connection of a broker facade, and how it is let go.

Internal mixin shared by :class:`~tempest_workers.queue.MessageBroker` and
:class:`~tempest_workers.queue.AsyncQueueManager`. The client of every
transport belongs to the event loop that opened it, so the facade remembers
that loop: with ``auto_connect`` a publish from another one drops the old
connection and opens its own.
"""

from __future__ import annotations

import asyncio
import gc
import logging
import threading
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Final

from tempest_workers.queue._broker_support import (
    _close_failed_start,
    _forget_subscriptions,
)

if TYPE_CHECKING:
    from faststream.broker.core.usecase import BrokerUsecase

logger = logging.getLogger("tempest_workers.queue")

DEFAULT_RESET_TIMEOUT_SECONDS: Final[float] = 5.0
"""How long the old connection may take to close before it is abandoned."""

_ABANDON_TIMEOUT_SECONDS: Final[float] = 0.5
"""Ceiling of the clean-up of a connection whose loop no longer runs.

Nothing on the network can answer there; what remains is state of the client,
so a call that has not returned by then is waiting for the dead loop.
"""

_GATE_POLL_SECONDS: Final[float] = 0.005
"""How often a caller looks again while another one opens or closes."""


async def _stop_within(broker: Any, timeout: float) -> bool:
    """Stop ``broker``, giving up after ``timeout``.

    Args:
        broker (Any): The FastStream broker.
        timeout (float): Seconds to wait.

    Returns:
        bool: Whether it stopped without raising and in time.
    """
    try:
        async with asyncio.timeout(timeout):
            await broker.stop()
    except Exception as error:
        logger.debug("broker did not stop cleanly: %s", type(error).__name__)
        return False
    return True


async def _stop_on(
    broker: Any, owner: asyncio.AbstractEventLoop, timeout: float
) -> bool:
    """Stop ``broker`` on the loop that opened it, running in another thread.

    Args:
        broker (Any): The FastStream broker.
        owner (asyncio.AbstractEventLoop): The loop the connection is on.
        timeout (float): Seconds to wait.

    Returns:
        bool: Whether it stopped. ``False`` also when ``owner`` ends first.
    """
    stopping = _stop_within(broker, timeout)
    try:
        future = asyncio.run_coroutine_threadsafe(stopping, owner)
    except RuntimeError:
        stopping.close()
        return False
    try:
        async with asyncio.timeout(timeout + _ABANDON_TIMEOUT_SECONDS):
            return await asyncio.wrap_future(future)
    except (TimeoutError, RuntimeError):
        return False


async def _abandon(broker: Any) -> None:
    """Make ``broker`` forget a connection that cannot be closed any more.

    FastStream's ``stop`` first says goodbye to the server and only then
    clears its state. On a connection of a dead loop the goodbye waits for a
    reply nobody will read, so the connection is taken away from the broker
    before ``stop`` runs. The second call finishes what the first one left:
    a subscriber raises on the dead loop once, and FastStream then skips the
    rest.

    The collection is what closes the socket. A transport of a closed loop
    refuses ``close()``, and it sits in a reference cycle, so without this the
    server would keep the connection until the collector happened to run.

    Args:
        broker (Any): The FastStream broker.
    """
    for name in ("_channel", "_connection"):
        if getattr(broker, name, None) is not None:
            setattr(broker, name, None)
    for _ in range(2):
        if await _stop_within(broker, _ABANDON_TIMEOUT_SECONDS):
            break
    _forget_subscriptions(broker)
    gc.collect()


class _LoopConnectionMixin:
    """The connection of one broker, tied to the event loop that opened it."""

    broker: BrokerUsecase[Any, Any]

    def _init_connection(self, *, auto_connect: bool) -> None:
        """Start with no connection.

        The gate is a thread lock taken without blocking, not an
        ``asyncio.Lock``: that one belongs to a single loop, and here two of
        them may ask at once.

        Args:
            auto_connect (bool): Whether using the facade connects it.
        """
        self._auto_connect: bool = auto_connect
        self._started: bool = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._gate: threading.Lock = threading.Lock()

    @asynccontextmanager
    async def _exclusive(self) -> AsyncGenerator[None, None]:
        """Let one caller at a time open or close the connection.

        Yields:
            None: While this caller is the one.
        """
        while not self._gate.acquire(blocking=False):
            await asyncio.sleep(_GATE_POLL_SECONDS)
        try:
            yield
        finally:
            self._gate.release()

    def _usable(self) -> bool:
        """Return whether the connection serves the running loop.

        Without ``auto_connect`` the loop is not looked at: there, calling
        from another one is the caller's business, as it always was.

        Returns:
            bool: ``True`` when nothing has to be opened.
        """
        if not self._started:
            return False
        return not self._auto_connect or self._loop is asyncio.get_running_loop()

    async def _ensure_connected(self, message: str) -> None:
        """Connect when ``auto_connect`` allows it, or refuse.

        Args:
            message (str): What the error says.

        Raises:
            RuntimeError: When there is no connection and ``auto_connect`` is
                off.
        """
        if self._usable():
            return
        if not self._auto_connect:
            raise RuntimeError(message)
        await self.connect()

    async def _open(self) -> None:
        """Start the broker. Overridden when there is more to do."""
        await self.broker.start()

    def _on_disconnected(self) -> None:
        """Drop what was only true of the connection that is gone."""

    async def connect(self) -> None:
        """Start the broker, once, on the running event loop."""
        if self._usable():
            return
        async with self._exclusive():
            if self._usable():
                return
            if self._started:
                await self._drop(DEFAULT_RESET_TIMEOUT_SECONDS)
            try:
                await self._open()
            except BaseException:
                await _close_failed_start(self.broker)
                raise
            self._loop = asyncio.get_running_loop()
            self._started = True

    async def disconnect(self) -> None:
        """Stop the broker and release its connections."""
        if not (self._started or self._auto_connect):
            return
        async with self._exclusive():
            if not self._started:
                return
            if not self._usable():
                await self._drop(DEFAULT_RESET_TIMEOUT_SECONDS)
                return
            await self.broker.stop()
            self._forget()

    async def reset(self, *, timeout: float = DEFAULT_RESET_TIMEOUT_SECONDS) -> None:
        """Forget the current connection, whatever state it is in.

        The next :meth:`connect`, or the next ``publish`` with
        ``auto_connect``, opens a new one. Unlike :meth:`disconnect` it does
        not raise when the old connection refuses to close, and it works when
        the event loop that opened it is already closed. A loop still running
        in another thread closes its own connection. A no-op when there is
        none.

        Args:
            timeout (float): Seconds the old connection may take to close
                before it is abandoned.
        """
        async with self._exclusive():
            if self._started:
                await self._drop(timeout)

    async def _drop(self, timeout: float) -> None:
        """Close the connection on the loop it belongs to, or abandon it.

        Args:
            timeout (float): Seconds to wait for a loop that is running.
        """
        owner = self._loop
        try:
            if owner is None or owner is asyncio.get_running_loop():
                closed = await _stop_within(self.broker, timeout)
            elif owner.is_running():
                closed = await _stop_on(self.broker, owner, timeout)
            else:
                await _abandon(self.broker)
                return
            if not closed:
                logger.warning(
                    "the broker connection did not close in %.1fs; abandoned",
                    timeout,
                )
                await _abandon(self.broker)
        finally:
            self._forget()

    def _forget(self) -> None:
        """Say that there is no connection."""
        self._started = False
        self._loop = None
        self._on_disconnected()

    @property
    def is_connected(self) -> bool:
        """Return ``True`` once :meth:`connect` has succeeded.

        With ``auto_connect``, a connection whose event loop was closed does
        not count.

        Returns:
            bool: ``True`` while the broker is started.
        """
        if self._auto_connect and self._loop is not None and self._loop.is_closed():
            return False
        return self._started

    async def health_check(self, timeout: float = 2.0) -> bool:
        """Report whether the broker connection is alive right now.

        Delegates to the FastStream broker's own ``ping(timeout)``, which
        every transport implements: RabbitMQ and NATS read the live
        connection state, Redis sends a ``PING`` and Kafka asks the
        cluster for its metadata. A connection that dropped after
        :meth:`connect` therefore reports ``False``. Before
        :meth:`connect` (or after :meth:`disconnect`) it returns
        ``False`` without touching the network, and so does it, with
        ``auto_connect``, on a loop other than the connection's: asking never
        connects. Wire it into a readiness probe of your web app, with a
        ``timeout`` below that probe's own.

        Args:
            timeout (float): Seconds the ping may take before it gives up
                and reports ``False``.

        Returns:
            bool: ``True`` when the broker is started and its ping
            answered within ``timeout``.
        """
        if not self._usable():
            return False
        return bool(await self.broker.ping(timeout=timeout))
