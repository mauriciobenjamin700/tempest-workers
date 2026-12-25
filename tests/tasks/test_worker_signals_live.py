"""What becomes of a running task when its worker stops, or is too slow.

A real ``taskiq worker`` against a real broker, because each answer belongs to
one of the two: the process decides whether it waits for the task, and the
broker decides who gets the message next. ``docs/recipes/production.md`` and
``docs/recipes/tasks-reliability.md`` state the results.
"""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
from collections.abc import AsyncIterator
from pathlib import Path

import aio_pika
import pytest
import pytest_asyncio
from redis.asyncio import Redis

from tempest_workers.tasks import TaskQueue, enqueue_by_name
from tests._containers import RABBITMQ_IMAGE, RABBITMQ_READY, running
from tests.tasks.test_scheduler_lease import wait_until

pytestmark = pytest.mark.docker

WORKER_MODULE: str = """
import asyncio
import os
from pathlib import Path

from tempest_workers.tasks import TaskQueue

url = os.environ["PROBE_URL"]
idle = int(os.environ["PROBE_IDLE_MS"])
if url.startswith("redis"):
    tq = TaskQueue.redis(url, idle_timeout=idle)
else:
    tq = TaskQueue.rabbitmq(url)


def note(text: str) -> None:
    with Path(os.environ["PROBE_LOG"]).open("a", encoding="utf-8") as handle:
        handle.write(text + "\\n")


@tq.on_startup
def ready() -> None:
    note("ready")


@tq.task(name="probe:work")
async def work(label: str, seconds: float) -> None:
    note(f"start {label}")
    await asyncio.sleep(seconds)
    note(f"end {label}")


broker = tq.broker
"""

WORKER_ARGUMENTS: tuple[str, ...] = ("probe_signals:broker", "--workers", "1")
"""What every worker of these tests is started with."""


class Probe:
    """The workers one test started, and what their tasks wrote.

    Attributes:
        url (str): The broker URL.
    """

    def __init__(self, folder: Path, url: str) -> None:
        """Write the module the workers import.

        Args:
            folder (Path): A directory of this test alone.
            url (str): The broker URL.
        """
        (folder / "probe_signals.py").write_text(WORKER_MODULE)
        self.url: str = url
        self._folder: Path = folder
        self._log: Path = folder / "events.log"
        self._workers: list[subprocess.Popen[bytes]] = []

    def events(self) -> list[str]:
        """Return what the tasks wrote, without the start-up lines.

        Returns:
            list[str]: ``start <label>`` and ``end <label>`` lines, in order.
        """
        return [line for line in self._lines() if line != "ready"]

    def _lines(self) -> list[str]:
        """Return every line the workers wrote."""
        return self._log.read_text().splitlines() if self._log.exists() else []

    async def worker(self, *arguments: str, idle_ms: int = 600_000) -> int:
        """Start a ``taskiq worker`` and wait until it is consuming.

        Args:
            *arguments (str): Extra arguments of the command.
            idle_ms (int): ``idle_timeout`` of the Redis broker.

        Returns:
            int: Its position, for :meth:`stop`.
        """
        started = self._lines().count("ready")
        environment = {
            **os.environ,
            "PROBE_URL": self.url,
            "PROBE_LOG": str(self._log),
            "PROBE_IDLE_MS": str(idle_ms),
            "PYTHONPATH": str(self._folder),
        }
        command = str(Path(sys.executable).with_name("taskiq"))
        with (self._folder / f"worker{len(self._workers)}.log").open("w") as sink:
            process = subprocess.Popen(
                [command, "worker", *WORKER_ARGUMENTS, *arguments],
                cwd=self._folder,
                env=environment,
                stdout=sink,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        self._workers.append(process)
        assert await wait_until(
            lambda: self._lines().count("ready") > started, timeout=30
        )
        await asyncio.sleep(0.5)
        return len(self._workers) - 1

    async def send(self, label: str, seconds: float) -> None:
        """Enqueue one task from this process.

        Args:
            label (str): What the task writes.
            seconds (float): How long it runs.
        """
        redis = self.url.startswith("redis")
        tq = TaskQueue.redis(self.url) if redis else TaskQueue.rabbitmq(self.url)
        async with tq.lifespan():
            await enqueue_by_name(tq.broker, "probe:work", label, seconds)

    async def seen(self, line: str, *, times: int = 1, timeout: float = 20) -> bool:
        """Wait for a line.

        Args:
            line (str): The line.
            times (int): How many of it.
            timeout (float): For how long.

        Returns:
            bool: Whether it came.
        """
        return await wait_until(
            lambda: self.events().count(line) >= times, timeout=timeout
        )

    def terminate(self, worker: int) -> int:
        """Send ``SIGTERM`` the way an orchestrator does and wait.

        Args:
            worker (int): What :meth:`worker` returned.

        Returns:
            int: The exit code.
        """
        self._workers[worker].send_signal(signal.SIGTERM)
        return self._workers[worker].wait(timeout=60)

    def kill(self, worker: int) -> None:
        """Send ``SIGKILL`` to the command and every process it started.

        Args:
            worker (int): What :meth:`worker` returned.
        """
        process = self._workers[worker]
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
        process.wait()

    def close(self) -> None:
        """Kill whatever still runs."""
        for index in range(len(self._workers)):
            self.kill(index)


async def _forget_tasks(url: str) -> None:
    """Drop the queue the previous test left, with whatever it still held.

    Args:
        url (str): The broker URL.
    """
    if url.startswith("redis"):
        redis: Redis = Redis.from_url(url)
        await redis.flushdb()
        await redis.aclose()
        return
    connection = await aio_pika.connect(url)
    async with connection:
        channel = await connection.channel()
        await channel.queue_delete("taskiq")


@pytest_asyncio.fixture(params=["amqp_url", "redis_url"])
async def probe(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[Probe]:
    """Run the test once per broker, on a queue of its own.

    Yields:
        Probe: The workers of the test, killed at the end.
    """
    url = request.getfixturevalue(request.param)
    await _forget_tasks(url)
    probe = Probe(tmp_path, url)
    yield probe
    probe.close()


async def test_sigterm_waits_for_the_running_task(probe: Probe) -> None:
    worker = await probe.worker()
    await probe.send("long", 3)
    assert await probe.seen("start long")

    started = time.monotonic()
    code = await asyncio.to_thread(probe.terminate, worker)

    assert code == 0
    assert time.monotonic() - started > 2
    assert probe.events() == ["start long", "end long"]


async def test_a_task_the_stop_did_not_wait_for_runs_again(probe: Probe) -> None:
    """``--wait-tasks-timeout`` cuts the task, and the message was never acked.

    The task outlasts the timeout by far on purpose: the broker then gets
    ``--shutdown-timeout`` (5 s) to close, and the task runs on meanwhile.
    """
    worker = await probe.worker("--wait-tasks-timeout", "1", idle_ms=1000)
    await probe.send("long", 60)
    assert await probe.seen("start long")

    code = await asyncio.to_thread(probe.terminate, worker)
    assert code == 0
    assert probe.events() == ["start long"]

    await probe.worker(idle_ms=1000)
    await probe.send("next", 0)
    assert await probe.seen("start long", times=2)


@pytest.mark.parametrize("probe", ["amqp_url"], indirect=True)
async def test_rabbitmq_hands_the_task_of_a_killed_worker_on(probe: Probe) -> None:
    worker = await probe.worker()
    await probe.send("long", 2)
    assert await probe.seen("start long")
    probe.kill(worker)

    await probe.worker()

    assert await probe.seen("end long")
    assert probe.events() == ["start long", "start long", "end long"]


@pytest.mark.parametrize("probe", ["redis_url"], indirect=True)
async def test_redis_waits_for_idle_timeout_and_another_message(probe: Probe) -> None:
    """Nothing moves on a quiet stream, however long the message is idle."""
    worker = await probe.worker(idle_ms=1000)
    await probe.send("long", 1)
    assert await probe.seen("start long")
    probe.kill(worker)

    await probe.worker(idle_ms=1000)
    await asyncio.sleep(4)
    assert probe.events() == ["start long"]

    await probe.send("next", 0)
    assert await probe.seen("end long")


@pytest.mark.parametrize("probe", ["redis_url"], indirect=True)
async def test_redis_runs_a_task_longer_than_idle_timeout_again(probe: Probe) -> None:
    """The worker is alive and still running it; the message only looks idle."""
    await probe.worker(idle_ms=1000)
    await probe.send("long", 4)
    assert await probe.seen("start long")
    await asyncio.sleep(1.5)
    await probe.send("next", 0)

    assert await probe.seen("start long", times=2, timeout=5)
    assert "end long" not in probe.events()


async def test_rabbitmq_runs_a_task_longer_than_consumer_timeout_again(
    tmp_path: Path,
) -> None:
    """The server's own limit, half an hour by default, and one minute to see it.

    Both are lowered here, on a RabbitMQ of this test alone. The worker is
    alive and consuming, and it is the one that gets the message back.
    """
    with running(RABBITMQ_IMAGE, 5672, ready=RABBITMQ_READY) as (name, port):

        def ctl(expression: str) -> str:
            done = subprocess.run(
                ["docker", "exec", name, "rabbitmqctl", "eval", expression],
                capture_output=True,
                text=True,
                check=True,
            )
            return done.stdout.strip()

        assert ctl("application:get_env(rabbit, consumer_timeout).") == "{ok,1800000}"
        ctl("application:set_env(rabbit, consumer_timeout, 2000).")
        ctl("application:set_env(rabbit, channel_tick_interval, 500).")
        probe = Probe(tmp_path, f"amqp://guest:guest@127.0.0.1:{port}/")
        try:
            await probe.worker()
            await probe.send("long", 30)

            assert await probe.seen("start long", times=2)
            assert "end long" not in probe.events()
        finally:
            probe.close()
