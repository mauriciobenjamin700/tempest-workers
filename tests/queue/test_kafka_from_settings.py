"""`MessageBroker.kafka_from_settings` — the broker a settings object describes.

Read off the connection builder FastStream keeps on the broker: those are the
keywords ``aiokafka`` receives on ``connect()``, so no cluster is needed.
"""

from __future__ import annotations

from typing import Any

import pytest
from faststream.kafka import KafkaBroker
from faststream.security import SASLScram512

from tempest_workers.queue import MessageBroker, TransportEnum
from tests._settings import KafkaQueueSettings


def _connection_kwargs(mq: MessageBroker) -> dict[str, Any]:
    """Return the keywords FastStream will hand ``AIOKafkaProducer``.

    Args:
        mq (MessageBroker): A facade over a ``KafkaBroker``.

    Returns:
        dict[str, Any]: The builder's bound keywords.
    """
    keywords: dict[str, Any] = mq.broker.config.broker_config.builder.keywords
    return keywords


def test_default_settings_build_a_plaintext_broker() -> None:
    mq = MessageBroker.kafka_from_settings(KafkaQueueSettings())
    kwargs = _connection_kwargs(mq)

    assert isinstance(mq.broker, KafkaBroker)
    assert mq.transport is TransportEnum.KAFKA
    assert kwargs["bootstrap_servers"] == ["localhost:9092"]
    assert "security_protocol" not in kwargs


def test_seeds_client_id_and_security_reach_the_connection() -> None:
    settings = KafkaQueueSettings(
        KAFKA_BOOTSTRAP_SERVERS=["k1:9093", "k2:9093"],
        client_id="billing-api",
        protocol="SASL_SSL",
    )

    mq = MessageBroker.kafka_from_settings(settings)
    kwargs = _connection_kwargs(mq)

    assert kwargs["bootstrap_servers"] == ["k1:9093", "k2:9093"]
    assert kwargs["client_id"] == "billing-api"
    assert kwargs["security_protocol"] == "SASL_SSL"
    assert kwargs["sasl_mechanism"] == "SCRAM-SHA-512"
    assert kwargs["sasl_plain_username"] == "billing"
    assert kwargs["sasl_plain_password"] == "s3cret"
    assert kwargs["ssl_context"] is not None
    assert isinstance(mq.broker.specification.security, SASLScram512)


def test_options_win_over_the_settings() -> None:
    mq = MessageBroker.kafka_from_settings(
        KafkaQueueSettings(client_id="from-settings"),
        client_id="from-call",
    )

    assert _connection_kwargs(mq)["client_id"] == "from-call"


def test_declare_topology_is_forwarded() -> None:
    mq = MessageBroker.kafka_from_settings(KafkaQueueSettings(), declare_topology=False)

    assert mq._declare_topology is False


def test_splatting_kwargs_alone_is_refused() -> None:
    """The seeds are positional on ``kafka``; a splat alone would carry none.

    Before the refusal FastStream took the empty list and the broker failed
    only on ``connect()``.
    """
    settings = KafkaQueueSettings(KAFKA_BOOTSTRAP_SERVERS=["k1:9093"])

    with pytest.raises(ValueError, match="kafka_from_settings"):
        MessageBroker.kafka(**settings.kafka_kwargs())


@pytest.mark.parametrize("protocol", ["SSL", "SASL_SSL"])
def test_tls_protocols_carry_a_context(protocol: str) -> None:
    settings = KafkaQueueSettings(protocol=protocol)

    kwargs = _connection_kwargs(MessageBroker.kafka_from_settings(settings))

    assert kwargs["security_protocol"] == protocol
    assert kwargs["ssl_context"] is not None
