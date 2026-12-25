"""The brokers the ``docker`` tests share: one container per module.

Module scope keeps what one file leaves in a broker out of the next one. It
also means every pytest-xdist worker starts its own container, which is why
``make test-docker`` passes ``--dist loadfile``: a file stays on one worker.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from tests import _containers


@pytest.fixture(scope="module")
def amqp_url() -> Iterator[str]:
    """Run a RabbitMQ for this module.

    Yields:
        str: Its AMQP URL, on ``127.0.0.1``.
    """
    with _containers.rabbitmq() as url:
        yield url


@pytest.fixture(scope="module")
def redis_url() -> Iterator[str]:
    """Run a Redis for this module.

    Yields:
        str: Its URL, on ``127.0.0.1`` and database 0.
    """
    with _containers.redis() as url:
        yield url


@pytest.fixture(scope="module")
def kafka_servers() -> Iterator[str]:
    """Run a single-node Kafka for this module.

    Yields:
        str: Its bootstrap address, on ``127.0.0.1``.
    """
    with _containers.kafka() as servers:
        yield servers


@pytest.fixture(scope="module")
def nats_url() -> Iterator[str]:
    """Run a NATS with JetStream for this module.

    Yields:
        str: Its URL, on ``127.0.0.1``.
    """
    with _containers.nats() as url:
        yield url
