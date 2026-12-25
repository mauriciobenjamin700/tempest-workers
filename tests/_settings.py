"""Settings objects shaped like the mixins a service composes.

``tempest-fastapi-sdk`` ships the real mixins (``TaskIQSettings``,
``KafkaSettings``) and tests this package against them; here the protocols
are what is under test, so a frozen dataclass stands in.
"""

from __future__ import annotations

import ssl
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from faststream.security import BaseSecurity, SASLScram512


@dataclass(frozen=True)
class TaskQueueSettings:
    """Every field ``TaskQueue.from_settings`` reads, heartbeat included."""

    TASKIQ_BROKER_URL: str = ""
    TASKIQ_RESULT_BACKEND_URL: str | None = None
    TASKIQ_STORE_RESULTS: bool = True
    TASKIQ_RESULT_TTL_SECONDS: int = 86_400
    TASKIQ_WORKER_HEARTBEAT_FILE: str = ""
    TASKIQ_SCHEDULER_HEARTBEAT_FILE: str = ""
    TASKIQ_HEARTBEAT_SECONDS: int = 30


@dataclass(frozen=True)
class KafkaQueueSettings:
    """The two members ``MessageBroker.kafka_from_settings`` reads.

    Attributes:
        KAFKA_BOOTSTRAP_SERVERS (Sequence[str]): The seeds.
        client_id (str | None): Goes into :meth:`kafka_kwargs` when set.
        protocol (str): ``PLAINTEXT``, ``SSL`` or ``SASL_SSL``.
    """

    KAFKA_BOOTSTRAP_SERVERS: Sequence[str] = ("localhost:9092",)
    client_id: str | None = None
    protocol: str = "PLAINTEXT"

    def kafka_kwargs(self) -> Mapping[str, object]:
        """Return ``security`` for the protocol, plus ``client_id`` when set.

        Returns:
            Mapping[str, object]: The ``KafkaBroker`` keywords.
        """
        security: BaseSecurity | None = None
        if self.protocol == "SSL":
            security = BaseSecurity(ssl_context=ssl.create_default_context())
        elif self.protocol == "SASL_SSL":
            security = SASLScram512(
                "billing", "s3cret", ssl_context=ssl.create_default_context()
            )
        kwargs: dict[str, object] = {"security": security}
        if self.client_id is not None:
            kwargs["client_id"] = self.client_id
        return kwargs
