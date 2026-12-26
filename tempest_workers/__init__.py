"""Message queues and background tasks without a web framework.

Three subpackages, whose transport libraries are imported only when a
constructor needs them:

* :mod:`tempest_workers.queue`: typed events over FastStream (RabbitMQ,
  Kafka, NATS, Redis), with retry topology, dead letters, deduplication,
  tracing and lag metrics.
* :mod:`tempest_workers.tasks`: background and periodic tasks over TaskIQ,
  with a leased scheduler, heartbeat files, retries, dead letters, progress
  and cooperative cancellation.
* :mod:`tempest_workers.alerts`: the dead-letter sink that alerts the admins.

``import tempest_workers`` loads none of them.
"""

__version__: str = "0.2.0"

__all__: list[str] = ["__version__"]
