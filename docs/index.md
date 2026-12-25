---
description: "Filas de mensagens (FastStream) e tarefas em segundo plano (TaskIQ) sem framework web, para FastAPI, Django ou script."
---

# tempest-workers

**Filas de mensagens e tarefas em segundo plano, sem framework web.**

Um worker não precisa de FastAPI nem de SQLAlchemy. Este pacote é o `queue/` e
o núcleo de `tasks/` do `tempest-fastapi-sdk`, com os mesmos nomes, para
instalar só no processo que consome.

```python
import asyncio

from faststream.rabbit import RabbitBroker, TestRabbitBroker

from tempest_workers.queue import MessageBroker

broker: RabbitBroker = RabbitBroker("amqp://guest:guest@localhost:5672/")
mq: MessageBroker = MessageBroker(broker)
received: list[dict[str, int]] = []


@mq.on("orders.paid")
async def charge(event: dict[str, int]) -> None:
    """Handle one paid order."""
    received.append(event)


async def main() -> None:
    """Publish one event against the in-memory test broker."""
    async with TestRabbitBroker(broker), mq.lifespan():
        await mq.publish("orders.paid", {"order_id": 7})


asyncio.run(main())
print(received)  # [{'order_id': 7}]
```

`TestRabbitBroker` é do FastStream: a mensagem passa pelo consumidor de
verdade, sem RabbitMQ no ar.

## Três subpacotes

| Subpacote | O que tem |
| --- | --- |
| [`tempest_workers.queue`](queue.md) | eventos sobre RabbitMQ, Kafka, NATS e Redis: retentativa, dead letter, deduplicação, trace |
| [`tempest_workers.tasks`](tasks.md) | tarefas e agendamento sobre TaskIQ: retentativa, dead letter, lease do agendador, heartbeat, progresso |
| [`tempest_workers.alerts`](alerts.md) | o destino de dead letter que avisa os administradores |

`import tempest_workers` não carrega nenhum deles.

## Por onde seguir

- Um evento que outro serviço escuta:
  [Broker e eventos tipados](recipes/broker.md).
- Trabalho que não pode segurar a resposta:
  [Tarefas em segundo plano](tasks.md), e
  [Tarefas periódicas](recipes/periodic.md) para o que roda sozinho.
- Quando algo falha: [Retentativa e fila morta](recipes/topology.md) e
  [Entrega repetida](recipes/dedup.md) nas filas,
  [Confiabilidade das tarefas](recipes/tasks-reliability.md) nas tarefas.
- Antes de publicar o serviço: [Produção](recipes/production.md).

## Recapitulando

- Evento que vários serviços consomem: `queue`. Trabalho do próprio serviço: `tasks`.
- Cada transporte é um extra: veja a [instalação](installation.md).
