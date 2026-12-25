---
description: "MessageBroker: publicar e consumir eventos no RabbitMQ, Kafka, NATS ou Redis, a receita de cada assunto e as métricas do consumo."
---

# Filas de mensagens

`MessageBroker` publica e consome eventos no RabbitMQ, no Kafka, no NATS ou no
Redis. O consumidor é uma função com `@mq.on(canal)`; quem publica chama
`await mq.publish(canal, dados)`. O primeiro exemplo inteiro está no
[início](index.md).

## Cada assunto na sua receita

| Para | Leia |
| --- | --- |
| escolher o transporte, tipar o evento, dividir as mensagens entre réplicas | [Broker e eventos tipados](recipes/broker.md) |
| publicar de um script ou de uma task, sem lifespan | [Broker e eventos tipados](recipes/broker.md#publicar-sem-lifespan) |
| tentar de novo com espera, guardar o que falhou, limitar a fila | [Retentativa e fila morta](recipes/topology.md) |
| pular a mensagem que chega duas vezes, publicar sem perder | [Entrega repetida](recipes/dedup.md) |
| parar o consumidor sem perder mensagem, ligar a mensagem à requisição | [Produção](recipes/production.md) |

## Medir o consumo

`QueueMetrics` conta as mensagens e o tempo delas no Prometheus. Precisa do
extra `prometheus`, e vem antes de conectar:

```python
import asyncio

from faststream.rabbit import RabbitBroker, TestRabbitBroker
from prometheus_client import CollectorRegistry

from tempest_workers.queue import MessageBroker, QueueMetrics

broker: RabbitBroker = RabbitBroker("amqp://guest:guest@localhost:5672/", logger=None)
mq: MessageBroker = MessageBroker(broker)
registry: CollectorRegistry = CollectorRegistry()
mq.enable_metrics(QueueMetrics(registry=registry, measure_lag=True))


@mq.on("orders.paid")
async def charge(event: dict[str, int]) -> None:
    """Handle one paid order."""


async def main() -> None:
    """Publish two events."""
    async with TestRabbitBroker(broker), mq.lifespan():
        await mq.publish("orders.paid", {"order_id": 7})
        await mq.publish("orders.paid", {"order_id": 8})


asyncio.run(main())
labels = {"channel": "orders.paid", "status": "ok"}
print(registry.get_sample_value("queue_messages_total", labels))  # 2.0
```

| Métrica | O que diz |
| --- | --- |
| `queue_messages_total` | quantas chegaram, por canal e por `status` |
| `queue_message_duration_seconds` | quanto a função levou |
| `queue_message_lag_seconds` | do `publish` ao início da função, com `measure_lag=True` |

| `status` | Quando |
| --- | --- |
| `ok` | a função terminou, ou a cópia chegou depois de tudo pronto |
| `error` | a função levantou exceção, tempo esgotado incluído |
| `cancelled` | o worker desligou com a função no meio |
| `duplicate` | a cópia esperou a primeira entrega e foi pulada ([Entrega repetida](recipes/dedup.md)) |

`tests/queue/test_metrics_outcomes.py` mede os quatro. O tempo que a cópia
esperou não entra na duração, desde que `enable_metrics` venha antes de
`deduplicate`.

A hora do `publish` vai num header que o `mq.publish` escreve. Mensagem
publicada por outra biblioteca não tem o header, e fica fora da terceira
métrica (`tests/queue/test_lag_metrics.py`).

Para o Prometheus ler as três, abra uma porta no processo do consumidor, como
na receita de [Produção](recipes/production.md#medir-a-espera-e-o-atraso).

## Recapitulando

- `MessageBroker.<transporte>(url)`, `@mq.on(canal)`, `await mq.publish(canal, dados)`.
- Cada assunto tem uma receita; comece por
  [Broker e eventos tipados](recipes/broker.md).
- `mq.enable_metrics(QueueMetrics(...))` antes de conectar.
- [Referência completa](reference/queue.md).
