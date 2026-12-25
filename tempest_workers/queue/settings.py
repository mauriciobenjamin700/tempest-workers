"""The shape of the settings object :meth:`MessageBroker.kafka_from_settings` reads.

A protocol instead of a settings class: this package ships no settings
mixins, so any object with these two members works -- a pydantic-settings
class, a dataclass, or ``tempest-fastapi-sdk``'s ``KafkaSettings``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol


class KafkaSettingsLike(Protocol):
    """The two members :meth:`MessageBroker.kafka_from_settings` reads.

    ``KAFKA_BOOTSTRAP_SERVERS`` is a read-only ``@property`` so a frozen
    settings object satisfies the protocol, for the reason
    :class:`~tempest_workers.tasks.TaskIQSettingsLike` gives.

    Attributes:
        KAFKA_BOOTSTRAP_SERVERS (Sequence[str]): The seed ``host:port``
            entries.
    """

    @property
    def KAFKA_BOOTSTRAP_SERVERS(self) -> Sequence[str]:  # noqa: N802
        """Return the seed ``host:port`` entries."""
        ...

    def kafka_kwargs(self) -> Mapping[str, object]:
        """Return the keyword arguments for :meth:`MessageBroker.kafka`.

        Returns:
            Mapping[str, object]: ``security``, ``client_id`` and any other
            ``faststream.kafka.KafkaBroker`` keyword, without the seeds.
        """
        ...


__all__: list[str] = ["KafkaSettingsLike"]
