"""FastStream-backed message queue primitives.

Imports the optional ``faststream`` package lazily so this package
stays importable when the ``[queue]`` extra is not installed.

``MessageBroker`` is the recommended typed, transport-agnostic facade
(constructors, ``@on`` / class-based consumers, channel-first publish).
``AsyncQueueManager`` is a minimal lifecycle wrapper around an injected
broker.
"""

from tempest_workers.queue.broker import MessageBroker as MessageBroker
from tempest_workers.queue.broker import PublishResult as PublishResult
from tempest_workers.queue.broker import QueuePublisher as QueuePublisher
from tempest_workers.queue.consumer import Consumer as Consumer
from tempest_workers.queue.consumer import Subscription as Subscription
from tempest_workers.queue.consumer import subscribe as subscribe
from tempest_workers.queue.dedup import (
    ConcurrentDeliveryError as ConcurrentDeliveryError,
)
from tempest_workers.queue.dedup import DedupStateEnum as DedupStateEnum
from tempest_workers.queue.dedup import DedupStore as DedupStore
from tempest_workers.queue.dedup import MemoryDedupStore as MemoryDedupStore
from tempest_workers.queue.dedup import RedisDedupStore as RedisDedupStore
from tempest_workers.queue.dedup import RenewableDedupStore as RenewableDedupStore
from tempest_workers.queue.manager import AsyncQueueManager as AsyncQueueManager
from tempest_workers.queue.publisher import Publisher as Publisher
from tempest_workers.queue.reliability import (
    PUBLISHED_AT_HEADER as PUBLISHED_AT_HEADER,
)
from tempest_workers.queue.reliability import (
    ConsumerRetryPolicy as ConsumerRetryPolicy,
)
from tempest_workers.queue.reliability import QueueMetrics as QueueMetrics
from tempest_workers.queue.reliability import RetryTopology as RetryTopology
from tempest_workers.queue.reliability import (
    delivery_attempt as delivery_attempt,
)
from tempest_workers.queue.reliability import retry_queues as retry_queues
from tempest_workers.queue.settings import KafkaSettingsLike as KafkaSettingsLike
from tempest_workers.queue.topology import DeadLetterSpec as DeadLetterSpec
from tempest_workers.queue.topology import ExchangeBinding as ExchangeBinding
from tempest_workers.queue.topology import ExchangeKindEnum as ExchangeKindEnum
from tempest_workers.queue.topology import ExchangeSpec as ExchangeSpec
from tempest_workers.queue.topology import OffsetResetEnum as OffsetResetEnum
from tempest_workers.queue.topology import QueueSpec as QueueSpec
from tempest_workers.queue.topology import QueueTypeEnum as QueueTypeEnum
from tempest_workers.queue.topology import TransportEnum as TransportEnum
from tempest_workers.queue.topology import (
    UnsupportedTopologyError as UnsupportedTopologyError,
)
from tempest_workers.queue.tracing import consume_span as consume_span
from tempest_workers.queue.tracing import extract_context as extract_context
from tempest_workers.queue.tracing import inject_context as inject_context

__all__: list[str] = [
    "PUBLISHED_AT_HEADER",
    "AsyncQueueManager",
    "ConcurrentDeliveryError",
    "Consumer",
    "ConsumerRetryPolicy",
    "DeadLetterSpec",
    "DedupStateEnum",
    "DedupStore",
    "ExchangeBinding",
    "ExchangeKindEnum",
    "ExchangeSpec",
    "KafkaSettingsLike",
    "MemoryDedupStore",
    "MessageBroker",
    "OffsetResetEnum",
    "PublishResult",
    "Publisher",
    "QueueMetrics",
    "QueuePublisher",
    "QueueSpec",
    "QueueTypeEnum",
    "RedisDedupStore",
    "RenewableDedupStore",
    "RetryTopology",
    "Subscription",
    "TransportEnum",
    "UnsupportedTopologyError",
    "consume_span",
    "delivery_attempt",
    "extract_context",
    "inject_context",
    "retry_queues",
    "subscribe",
]
