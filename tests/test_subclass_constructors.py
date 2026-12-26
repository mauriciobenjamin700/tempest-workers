"""A constructor called on a subclass returns, and is typed as, that subclass.

``tempest-fastapi-sdk`` adds its FastAPI adapter by subclassing both facades.
With a constructor annotated ``-> TaskQueue``, a type checker would take the
adapter away from ``MyQueue.redis(...)``.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from tempest_workers.queue import MessageBroker
from tempest_workers.tasks import TaskQueue

SNIPPET: str = """
from typing import assert_type

from tempest_workers.queue import MessageBroker
from tempest_workers.tasks import TaskQueue


class MyQueue(TaskQueue):
    pass


class MyBroker(MessageBroker):
    pass


assert_type(MyQueue.redis("redis://x"), MyQueue)
assert_type(MyQueue.rabbitmq("amqp://x"), MyQueue)
assert_type(MyQueue.memory(), MyQueue)
assert_type(MyBroker.redis("redis://x"), MyBroker)
assert_type(MyBroker.rabbitmq("amqp://x"), MyBroker)
assert_type(MyBroker.kafka("x:9092"), MyBroker)
assert_type(MyBroker.nats("nats://x"), MyBroker)
assert_type(TaskQueue.memory(), TaskQueue)


async def opened() -> None:
    async with MyQueue.memory().lifespan() as tq:
        assert_type(tq, MyQueue)
    async with MyBroker.redis("redis://x").lifespan() as mq:
        assert_type(mq, MyBroker)


assert_type(MyQueue.memory(), TaskQueue)  # the control: must be refused
"""


class _Queue(TaskQueue):
    """A subclass with nothing of its own."""


class _Broker(MessageBroker):
    """A subclass with nothing of its own."""


def test_the_instance_is_of_the_subclass() -> None:
    assert type(_Queue.memory()) is _Queue
    assert type(_Queue.redis("redis://localhost")) is _Queue
    assert type(_Broker.redis("redis://localhost")) is _Broker
    assert type(_Broker.redis("redis://localhost", auto_connect=True)) is _Broker


def test_the_type_is_the_subclass(tmp_path: Path) -> None:
    source = tmp_path / "consumer.py"
    source.write_text(SNIPPET)
    result = subprocess.run(
        [sys.executable, "-m", "mypy", "--strict", "--config-file=", str(source)],
        capture_output=True,
        text=True,
        check=False,
    )
    errors = [line for line in result.stdout.splitlines() if ": error:" in line]
    control = SNIPPET.splitlines().index(
        "assert_type(MyQueue.memory(), TaskQueue)  # the control: must be refused"
    )

    assert len(errors) == 1, result.stdout + result.stderr
    assert f"consumer.py:{control + 1}:" in errors[0]
