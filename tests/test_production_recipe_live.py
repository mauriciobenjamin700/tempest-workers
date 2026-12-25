"""The processes of ``docs/recipes/production.md``, run the way the page says.

Each case takes a block out of the page, writes it to the file the page names
and starts it with the page's command, against a real Redis or RabbitMQ. That
is the half ``test_docs_examples_guard.py`` cannot see: what a process does
when it is told to stop, when it hangs, and what it serves in the meantime.

The last cases are about docker, because the page tells the reader what a
container does with a process that is slow, unhealthy, or deaf to its signal.
"""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
import urllib.request
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import suppress
from pathlib import Path

import aio_pika
import pytest
import pytest_asyncio
from redis.asyncio import Redis

from tempest_workers.queue import MessageBroker
from tempest_workers.tasks import TaskQueue
from tests import _containers
from tests.tasks.test_scheduler_lease import wait_until
from tests.test_docs_examples_guard import ROOT, all_blocks

pytestmark = pytest.mark.docker

BODY: str = '    """Handle one paid order."""\n'
"""The body of the page's consumer, which the cases give something to do."""

WORKER: str = "taskiq worker app.tasks:broker --workers 1"
"""The page's command for the worker."""

SCHEDULER: str = "taskiq scheduler app.tasks:scheduler"
"""The page's command for the scheduler."""

KILLED: int = 128 + signal.SIGKILL
"""The exit code of a container docker had to kill."""


def _block(marker: str) -> str:
    """Return the page's block that contains ``marker``, the same in both languages.

    Args:
        marker (str): Text only that block has.

    Returns:
        str: The block.
    """
    pages = [
        ROOT / "docs/recipes" / name for name in ("production.md", "production.en.md")
    ]
    found = [source for _, source in all_blocks(pages, ROOT) if marker in source]
    assert len(found) == 2, marker
    assert found[0] == found[1]
    return found[0]


def _installed_here(command: str) -> list[str]:
    """Return the command with the program of this environment.

    Args:
        command (str): A ``taskiq`` or a ``python`` command.

    Returns:
        list[str]: Its arguments, the full path of the program first.
    """
    program, *arguments = command.split()
    return [str(Path(sys.executable).with_name(program)), *arguments]


class Processes:
    """The processes one case started, in a folder of its own.

    Attributes:
        folder (Path): Where ``app/`` is, and every log.
    """

    def __init__(self, folder: Path) -> None:
        """Create the ``app`` package.

        Args:
            folder (Path): A directory of this case alone.
        """
        self.folder: Path = folder
        self._started: list[subprocess.Popen[bytes]] = []
        (folder / "app").mkdir()
        (folder / "app" / "__init__.py").touch()

    def write(self, name: str, source: str) -> None:
        """Write one module of the ``app`` package.

        Args:
            name (str): Its file name.
            source (str): Its content.
        """
        (self.folder / "app" / name).write_text(source, encoding="utf-8")

    def start(self, command: str, **environment: str) -> subprocess.Popen[bytes]:
        """Start a process in the folder, in a session of its own.

        Args:
            command (str): The command, as the page writes it.
            **environment (str): What to add to the environment.

        Returns:
            subprocess.Popen[bytes]: The process.
        """
        with self.log(len(self._started)).open("wb") as sink:
            process = subprocess.Popen(
                _installed_here(command),
                cwd=self.folder,
                env={**os.environ, "PYTHONPATH": str(self.folder), **environment},
                stdout=sink,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        self._started.append(process)
        return process

    def log(self, index: int) -> Path:
        """Return the file with the output of the ``index``-th process.

        Args:
            index (int): Its position, in the order they started.

        Returns:
            Path: The file.
        """
        return self.folder / f"process-{index}.log"

    async def said(self, index: int, text: str, *, timeout: float = 30) -> bool:
        """Wait until a process prints ``text``.

        Args:
            index (int): Its position, in the order they started.
            text (str): What to wait for.
            timeout (float): For how long.

        Returns:
            bool: Whether it did.
        """
        return await wait_until(
            lambda: text in self.log(index).read_text(), timeout=timeout
        )

    def close(self) -> None:
        """Kill whatever is still running, children included."""
        for process in self._started:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            process.wait()


@pytest.fixture
def processes(tmp_path: Path) -> Iterator[Processes]:
    """Hold the processes of one case and kill what is left of them.

    Yields:
        Processes: With nothing started.
    """
    started = Processes(tmp_path)
    yield started
    started.close()


@pytest_asyncio.fixture
async def clean_redis(redis_url: str) -> AsyncIterator[str]:
    """Empty the Redis of this module before a case uses it.

    Yields:
        str: Its URL.
    """
    async with Redis.from_url(redis_url) as client:
        await client.flushdb()
    yield redis_url


async def _stop(process: subprocess.Popen[bytes]) -> int:
    """Send ``SIGTERM``, as ``docker stop`` does, and wait for the exit.

    Args:
        process (subprocess.Popen[bytes]): The process.

    Returns:
        int: Its exit code.
    """
    process.send_signal(signal.SIGTERM)
    return await asyncio.to_thread(process.wait, 60)


async def test_the_module_serves_a_worker_and_a_scheduler(
    processes: Processes, clean_redis: str
) -> None:
    """Both commands start, and the worker runs the page's task."""
    processes.write("tasks.py", _block("scheduler: TaskiqScheduler"))
    worker = processes.start(WORKER, REDIS_URL=clean_redis)
    processes.start(SCHEDULER, REDIS_URL=clean_redis)
    assert await processes.said(0, "Listening started")
    assert await processes.said(1, "Startup completed")

    async with TaskQueue.redis(clean_redis).lifespan() as sender:
        handle = await sender.enqueue_by_name("app.tasks:close_day")
        result = await handle.wait_result(timeout=20)

    assert not result.is_err
    assert await _stop(worker) == 0


async def test_the_command_takes_a_name_of_the_module_only(
    processes: Processes, clean_redis: str
) -> None:
    """The workers die, and the command goes on starting others."""
    processes.write("tasks.py", _block("scheduler: TaskiqScheduler"))

    command = processes.start(
        WORKER.replace("app.tasks:broker", "app.tasks:tq.broker"),
        REDIS_URL=clean_redis,
    )

    error = "AttributeError: module 'app.tasks' has no attribute 'tq.broker'"
    assert await wait_until(
        lambda: processes.log(0).read_text().count(error) >= 3, timeout=30
    )
    assert command.poll() is None


def test_the_consumer_type_checks(processes: Processes) -> None:
    """``test_docs_examples_guard.py`` skips this block, types included."""
    processes.write("consumer.py", _block("add_signal_handler"))
    settings = ["--config-file", str(ROOT / "pyproject.toml"), "--no-error-summary"]

    checked = subprocess.run(
        [sys.executable, "-m", "mypy", *settings, str(processes.folder / "app")],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )

    assert checked.returncode == 0, checked.stdout + checked.stderr


async def _consume_one(
    processes: Processes, url: str, *, seconds: float, grace: int = 60
) -> subprocess.Popen[bytes]:
    """Start the page's consumer and give it a message to work on.

    Args:
        processes (Processes): Where to start it.
        url (str): The RabbitMQ URL.
        seconds (float): How long the message takes.
        grace (int): The ``graceful_timeout``.

    Returns:
        subprocess.Popen[bytes]: The consumer, in the middle of the message.
    """
    body = f'    print("HANDLING", flush=True)\n    await asyncio.sleep({seconds})\n'
    source = _block("add_signal_handler").replace(
        BODY, body + '    print("HANDLED", flush=True)\n'
    )
    assert "graceful_timeout=60" in source
    processes.write(
        "consumer.py",
        source.replace("graceful_timeout=60", f"graceful_timeout={grace}"),
    )
    consumer = processes.start("python -m app.consumer", RABBITMQ_URL=url)
    assert await processes.said(0, "waiting for messages")
    async with MessageBroker.rabbitmq(url, logger=None).lifespan() as producer:
        await producer.publish("orders.paid", {"order_id": 7})
    assert await processes.said(0, "HANDLING")
    return consumer


async def _waiting(url: str) -> int:
    """Return how many messages wait in ``orders.paid``, and drop them.

    Args:
        url (str): The RabbitMQ URL.

    Returns:
        int: The number of messages.
    """
    async with await aio_pika.connect(url) as connection:
        channel = await connection.channel()
        queue = await channel.declare_queue("orders.paid", passive=True)
        count = queue.declaration_result.message_count or 0
        await queue.purge()
        return count


async def test_the_consumer_finishes_what_it_started(
    processes: Processes, amqp_url: str
) -> None:
    consumer = await _consume_one(processes, amqp_url, seconds=3)

    assert await _stop(consumer) == 0
    assert "HANDLED" in processes.log(0).read_text()
    assert await _waiting(amqp_url) == 0


async def test_a_handler_past_the_grace_goes_back_to_the_queue(
    processes: Processes, amqp_url: str
) -> None:
    consumer = await _consume_one(processes, amqp_url, seconds=30, grace=1)
    asked_at = time.monotonic()

    await _stop(consumer)

    assert time.monotonic() - asked_at < 10
    assert "HANDLED" not in processes.log(0).read_text()
    assert await _waiting(amqp_url) == 1


def _check(file: Path, max_age: int) -> int:
    """Run the page's healthcheck command.

    Args:
        file (Path): The heartbeat file.
        max_age (int): The oldest it may be, in seconds.

    Returns:
        int: The exit code.
    """
    command = [sys.executable, "-m", "tempest_workers.tasks.heartbeat", str(file)]
    done = subprocess.run(
        [*command, "--max-age", str(max_age)], cwd=ROOT, capture_output=True
    )
    return done.returncode


async def test_a_blocked_worker_stops_being_healthy(
    processes: Processes, clean_redis: str
) -> None:
    """The process is up and connected; its event loop is what hangs."""
    source = (
        _block("enable_heartbeat")
        .replace('"/tmp/', f'"{processes.folder}/')
        .replace("seconds=30", "seconds=1")
        .replace("redis://localhost:6379/0", clean_redis)
    )
    processes.write(
        "tasks.py",
        f"{source}\nimport time\n\n@tq.task(name='block')\n"
        "async def block(seconds):\n    time.sleep(seconds)\n\n"
        "broker = tq.broker\nscheduler = tq.scheduler\n",
    )
    processes.start(WORKER)
    processes.start(SCHEDULER)
    worker_file = processes.folder / "worker.heartbeat"
    scheduler_file = processes.folder / "scheduler.heartbeat"
    assert await wait_until(worker_file.exists, timeout=30)
    assert await wait_until(scheduler_file.exists, timeout=30)
    assert (_check(worker_file, 3), _check(scheduler_file, 3)) == (0, 0)

    async with TaskQueue.redis(clean_redis).lifespan() as sender:
        await sender.enqueue_by_name("block", 8)
    await asyncio.sleep(5)

    assert (_check(worker_file, 3), _check(scheduler_file, 3)) == (1, 0)
    await asyncio.sleep(5)
    assert _check(worker_file, 3) == 0


def _metrics(port: int) -> str:
    """Read the metrics page of a process, ``""`` while it is not up.

    Args:
        port (int): Its port.

    Returns:
        str: The page.
    """
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics") as page:
            return str(page.read().decode())
    except OSError:
        return ""


def _counts(port: int, metric: str) -> Callable[[], bool]:
    """Return a condition: the process at ``port`` recorded ``metric``.

    Args:
        port (int): Its port.
        metric (str): The sample's name.

    Returns:
        Callable[[], bool]: The condition.
    """
    return lambda: any(
        line.startswith(metric) and float(line.rsplit(" ", 1)[1]) > 0
        for line in _metrics(port).splitlines()
    )


TICK: str = (
    "\n@tq.interval(seconds=1, name='tick')\nasync def tick():\n    pass\n\n"
    "broker = tq.broker\nscheduler = tq.scheduler\n"
)
"""What the page's metrics block needs to have something to measure."""


def _measured(url: str) -> str:
    """Return the page's metrics block, sending to ``url`` once a second.

    The port comes from the environment: here the processes share a machine
    instead of having a container each.

    Args:
        url (str): The Redis URL.

    Returns:
        str: The module.
    """
    block = _block("measure_schedule_delay")
    assert "(9100, " in block
    source = block.replace("(9100, ", '(int(os.environ["METRICS_PORT"]), ')
    return "import os\n" + source.replace("redis://localhost:6379/0", url) + TICK


async def test_each_process_serves_its_own_metrics(
    processes: Processes, clean_redis: str
) -> None:
    processes.write("tasks.py", _measured(clean_redis))
    worker, scheduler = _containers.free_port(), _containers.free_port()
    processes.start(WORKER, METRICS_PORT=str(worker))
    processes.start(SCHEDULER, METRICS_PORT=str(scheduler))

    for metric in ("runs_total", "duration_seconds_count", "wait_seconds_count"):
        assert await wait_until(_counts(worker, f"tasks_{metric}"), timeout=30), metric
    late = "tasks_schedule_delay_seconds_count"
    assert await wait_until(_counts(scheduler, late), timeout=30)
    assert not _counts(worker, late)()


async def test_two_workers_in_a_container_fight_for_the_port(
    processes: Processes, clean_redis: str
) -> None:
    processes.write("tasks.py", _measured(clean_redis))
    processes.start(
        WORKER.replace("--workers 1", "--workers 2"),
        METRICS_PORT=str(_containers.free_port()),
    )

    refused = "Address already in use"
    assert await wait_until(
        lambda: processes.log(0).read_text().count(refused) >= 2, timeout=30
    )


def _inspect(name: str, field: str) -> str:
    """Read one field of a container's state.

    Args:
        name (str): The container.
        field (str): A Go template.

    Returns:
        str: The value.
    """
    done = subprocess.run(
        ["docker", "inspect", "--format", field, name], capture_output=True, text=True
    )
    return done.stdout.strip()


async def test_docker_leaves_an_unhealthy_container_running() -> None:
    """``--restart`` answers to a process that exits, not to a healthcheck."""
    health = ["--health-cmd", "exit 1", "--health-interval", "1s"]
    options = [*health, "--health-retries", "1", "--restart", "unless-stopped"]
    image, ready = _containers.REDIS_IMAGE, _containers.REDIS_READY

    with _containers.running(image, 6379, ready=ready, options=options) as (name, _):
        status = "{{.State.Health.Status}}"
        assert await wait_until(lambda: _inspect(name, status) == "unhealthy")
        await asyncio.sleep(5)
        state = _inspect(name, "{{.State.Status}} {{.RestartCount}}")

    assert state == "running 0"


async def test_docker_stop_waits_ten_seconds() -> None:
    """Then it kills, whatever the process was still doing."""
    busy = "trap '' TERM; echo working; while true; do sleep 1; done"

    with _containers.running(
        _containers.REDIS_IMAGE, 6379, ready="working", arguments=["sh", "-c", busy]
    ) as (name, _):
        asked_at = time.monotonic()
        await asyncio.to_thread(
            subprocess.run, ["docker", "stop", name], capture_output=True, check=True
        )

    assert 10 <= time.monotonic() - asked_at < 15


async def _docker_stop(
    folder: Path, command: str, *, ready: str, stop_signal: str, env: dict[str, str]
) -> tuple[int, str]:
    """Run a command as the main process of a container, and stop the container.

    It finds this checkout, its virtual environment and the Python behind it
    at the paths they have here, so it needs no image of its own.

    Args:
        folder (Path): Where ``app/`` is.
        command (str): The command, as the page writes it.
        ready (str): What it prints once it is up.
        stop_signal (str): What ``docker stop`` sends first.
        env (dict[str, str]): Its environment.

    Returns:
        tuple[int, str]: The exit code, and what it printed.
    """
    mounts = (str(ROOT), sys.base_prefix, str(folder))
    volumes = [item for path in mounts for item in ("-v", f"{path}:{path}:ro")]
    with _containers.running(
        _containers.PYTHON_IMAGE,
        9100,
        ready=ready,
        env={"PYTHONPATH": str(folder), **env},
        options=["--network", "host", "--stop-signal", stop_signal, *volumes],
        arguments=_installed_here(command),
    ) as (name, _):
        await asyncio.to_thread(
            subprocess.run, ["docker", "stop", "-t", "3", name], check=True
        )
        logs = subprocess.run(["docker", "logs", name], capture_output=True, text=True)
        return int(_inspect(name, "{{.State.ExitCode}}")), logs.stdout


@pytest.mark.parametrize(
    ("command", "ready", "stop_signal", "exit_code"),
    [
        (WORKER, "Listening started", "SIGTERM", 0),
        (SCHEDULER, "Startup completed", "SIGINT", 0),
        (SCHEDULER, "Startup completed", "SIGTERM", KILLED),
    ],
    ids=["worker", "scheduler-sigint", "scheduler-sigterm"],
)
async def test_docker_stop_reaches_the_shutdown_hooks(
    processes: Processes,
    clean_redis: str,
    command: str,
    ready: str,
    stop_signal: str,
    exit_code: int,
) -> None:
    """The kernel drops a signal the main process of a container does not handle."""
    hook = "def closed():\n    print('CLOSED', flush=True)\n"
    processes.write(
        "tasks.py",
        f"{_block('scheduler: TaskiqScheduler')}\n"
        f"@tq.on_shutdown(scope='both')\n{hook}",
    )

    code, printed = await _docker_stop(
        processes.folder,
        command,
        ready=ready,
        stop_signal=stop_signal,
        env={"REDIS_URL": clean_redis},
    )

    assert (code, "CLOSED" in printed) == (exit_code, exit_code == 0)


@pytest.mark.parametrize("handles", [True, False], ids=["handler", "no-handler"])
async def test_docker_stop_needs_the_handler_of_the_consumer(
    processes: Processes, amqp_url: str, handles: bool
) -> None:
    line = (
        "    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)\n"
    )
    source = _block("add_signal_handler")
    assert line in source
    processes.write("consumer.py", source if handles else source.replace(line, ""))

    code, _ = await _docker_stop(
        processes.folder,
        "python -m app.consumer",
        ready="waiting for messages",
        stop_signal="SIGTERM",
        env={"RABBITMQ_URL": amqp_url},
    )

    assert code == (0 if handles else KILLED)
