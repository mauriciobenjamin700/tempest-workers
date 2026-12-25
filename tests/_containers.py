"""The containers behind the ``docker`` tests: private, and always removed.

Every container gets a name and a host port of its own. Fixed ones broke the
suite in silence: two pytest-xdist workers sharing a module, or two checkouts
running at once, removed each other's broker, and the half that could not
start was reported as skipped.

Each container also gets a watchdog, a shell that waits for the pytest
process to be gone and then removes it. ``finally`` is not enough: on a
timeout ``pytest-timeout`` ends the process with ``os._exit``, which runs no
cleanup at all. The watchdog is an orphan on purpose: as a child of pytest it
died with it whenever somebody stopped the whole process tree, and the
container stayed.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from uuid import uuid4

import pytest

NAME_PREFIX: str = "tempest-workers-test"
"""What the name of every container started here begins with."""

READY_SECONDS: float = 120.0
"""How long a broker may take to accept clients."""

RABBITMQ_IMAGE: str = "rabbitmq:4-alpine"
"""The RabbitMQ under test."""

RABBITMQ_READY: str = "Server startup complete"
"""What RabbitMQ logs once it accepts connections.

Read from the logs rather than probed with ``docker exec
rabbitmq-diagnostics``: measured on ``rabbitmq:4-alpine``, an exec issued
while the node is still booting takes the container down, and with ``--rm``
it is gone before the next probe.
"""

REDIS_IMAGE: str = "redis:7-alpine"
"""The Redis under test."""

REDIS_READY: str = "Ready to accept connections"
"""What Redis logs once it accepts connections."""

PYTHON_IMAGE: str = "python:3.12-slim"
"""What the processes of a reader's application run in."""

KAFKA_IMAGE: str = "apache/kafka:3.9.1"
"""The Kafka under test: Apache's own image, KRaft, no ZooKeeper."""

KAFKA_READY: str = "Kafka Server started"
"""What Kafka logs once it accepts clients."""

NATS_IMAGE: str = "nats:2-alpine"
"""The NATS under test."""

NATS_READY: str = "Server is ready"
"""What NATS logs once it accepts clients."""

WATCHDOG: str = (
    '( while kill -0 "$0" 2>/dev/null; do sleep 0.5; done; docker rm -f "$1" ) &'
)
"""Remove container ``$1`` once process ``$0`` is gone.

The outer shell exits at once and leaves the loop to ``init``.
"""


def free_port() -> int:
    """Return a TCP port nothing listens on right now.

    Returns:
        int: The port number.
    """
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


def require_docker() -> None:
    """Skip the test when this machine has no docker daemon to ask."""
    if shutil.which("docker") is None:
        pytest.skip("docker CLI not installed")
    if subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        pytest.skip("docker daemon not reachable")


def _logs(name: str) -> str:
    """Return everything the container has logged.

    Args:
        name (str): The container.

    Returns:
        str: Its stdout followed by its stderr.
    """
    logs = subprocess.run(["docker", "logs", name], capture_output=True, text=True)
    return logs.stdout + logs.stderr


@contextmanager
def running(
    image: str,
    container_port: int,
    *,
    ready: str,
    host_port: int | None = None,
    env: Mapping[str, str] | None = None,
    options: Sequence[str] = ("--rm",),
    arguments: Sequence[str] = (),
) -> Iterator[tuple[str, int]]:
    """Run ``image`` while the block is open and remove it afterwards.

    A container that does not start, or never gets ready, fails the test. It
    used to skip, and a skip is how eleven tests that never ran looked fine.

    Args:
        image (str): The image to run.
        container_port (int): The port the broker listens on inside.
        ready (str): The log line that says it accepts clients.
        host_port (int | None): The port on ``127.0.0.1``. A free one when
            omitted.
        env (Mapping[str, str] | None): Environment of the container.
        options (Sequence[str]): What else to tell ``docker run``. The block
            removes the container either way; ``--rm`` only covers the case
            where docker outlives the watchdog, and it excludes ``--restart``.
        arguments (Sequence[str]): What to pass to the image's entrypoint.

    Yields:
        tuple[str, int]: The container name and the host port.
    """
    require_docker()
    port = free_port() if host_port is None else host_port
    name = f"{NAME_PREFIX}-{os.getpid()}-{uuid4().hex[:8]}"
    flags = [item for pair in (env or {}).items() for item in ("-e", "=".join(pair))]
    publish = f"127.0.0.1:{port}:{container_port}"
    subprocess.run(
        ["sh", "-c", WATCHDOG, str(os.getpid()), name],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        check=True,
    )
    try:
        settings = [*options, "--name", name, "-p", publish, *flags]
        started = subprocess.run(
            ["docker", "run", "-d", *settings, image, *arguments],
            capture_output=True,
            text=True,
        )
        if started.returncode != 0:
            pytest.fail(f"could not start {image}: {started.stderr.strip()}")
        deadline = time.monotonic() + READY_SECONDS
        while ready not in _logs(name):
            if time.monotonic() > deadline:
                pytest.fail(f"{image} never logged {ready!r}:\n{_logs(name)[-2000:]}")
            time.sleep(0.2)
        yield name, port
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)


@contextmanager
def rabbitmq() -> Iterator[str]:
    """Run a RabbitMQ.

    Yields:
        str: Its AMQP URL.
    """
    with running(RABBITMQ_IMAGE, 5672, ready=RABBITMQ_READY) as (_, port):
        yield f"amqp://guest:guest@127.0.0.1:{port}/"


@contextmanager
def redis() -> Iterator[str]:
    """Run a Redis.

    Yields:
        str: Its URL, on database 0.
    """
    with running(REDIS_IMAGE, 6379, ready=REDIS_READY) as (_, port):
        yield f"redis://127.0.0.1:{port}/0"


@contextmanager
def kafka(host_port: int | None = None) -> Iterator[str]:
    """Run a single-node Kafka.

    The advertised listener has to be the **host** port: the client
    bootstraps on it and then reconnects to whatever the broker advertises,
    so the image's default (``localhost:9092``) would send it to a port
    nothing listens on.

    Args:
        host_port (int | None): The port on ``127.0.0.1``. A free one when
            omitted.

    Yields:
        str: Its bootstrap address.
    """
    port = free_port() if host_port is None else host_port
    env = {
        "KAFKA_NODE_ID": "1",
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
        "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://127.0.0.1:{port}",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": (
            "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"
        ),
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
    }
    with running(KAFKA_IMAGE, 9092, ready=KAFKA_READY, host_port=port, env=env):
        yield f"127.0.0.1:{port}"


@contextmanager
def nats() -> Iterator[str]:
    """Run a NATS with JetStream on.

    Yields:
        str: Its URL.
    """
    with running(NATS_IMAGE, 4222, ready=NATS_READY, arguments=["-js"]) as (_, port):
        yield f"nats://127.0.0.1:{port}"
