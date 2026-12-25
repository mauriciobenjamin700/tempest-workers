---
description: "No RabbitMQ: fila morta por consumidor, retentativa com espera feita pelo broker, devolução do que morreu e limites da fila."
---

# Retentativa e fila morta

No RabbitMQ, a mensagem de uma função que levantou exceção é recusada e, sem
fila morta, some: a função roda uma vez e a fila fica vazia
(`test_a_failure_without_a_dead_letter_queue_is_gone`). Esta página acrescenta
uma coisa por vez: um lugar para o que falhou, um aviso, e uma nova tentativa
depois de uma espera.

## Uma fila morta

```python
from pydantic import BaseModel

from tempest_workers.queue import ExchangeSpec, MessageBroker, QueueSpec


class OrderPaid(BaseModel):
    """A payment that landed."""

    order_id: int


EVENTS: ExchangeSpec = ExchangeSpec("orders")
BILLING: QueueSpec = QueueSpec.consumer(
    "billing",
    "orders.paid",
    exchange=EVENTS,
    dead_letter_exchange="orders.dead",
)
mq: MessageBroker = MessageBroker.rabbitmq("amqp://guest:guest@localhost:5672/")


@mq.on(BILLING)
async def charge(event: OrderPaid) -> None:
    """Handle one paid order."""


async def pay(order_id: int) -> None:
    """Publish the event to the exchange, for every consumer of it."""
    await mq.publish("orders.paid", OrderPaid(order_id=order_id), exchange=EVENTS)


assert BILLING.dead_letter is not None
print(BILLING.name)  # billing.orders.paid
print(BILLING.dead_letter.queue)  # billing.orders.paid.dlq
```

- `QueueSpec.consumer` dá a `billing` uma fila só dela, ligada ao exchange
  `orders` pela chave `orders.paid`. Outro consumidor, `"mail"`, teria a
  própria fila e a própria cópia do evento.
- O que `charge` não conseguir tratar vai para `billing.orders.paid.dlq`. A
  fila morta também é do consumidor: a falha de `billing` não aparece na de
  `mail`.
- Ao conectar, o worker declara o exchange de mortos e a fila morta antes de
  receber a primeira mensagem.

`tests/queue/test_fanout_live.py` mede os três pontos num RabbitMQ 4.

## Avisar alguém

`mq.dead_letter(destino)`, chamado antes de conectar, entrega ao destino cada
mensagem que falhou de vez. Numa fila como a de cima a primeira falha já é a
última, porque nada devolve a mensagem para `charge`
(`TestRetryChainWithoutManualSteps`, no mesmo arquivo).

O destino recebe um `DeadLetter`: `task_name` é a fila, `task_id` é o
`message_id`, `exception` é o erro e `kwargs["body"]` é o corpo. Para avisar
pessoas, use o [destino de alertas](../alerts.md).

## Tentar de novo, com espera

Repetir na hora não ajuda quando o banco está reiniciando. `retry_queues`
descreve três filas, e quem espera é o broker:

```python
from tempest_workers.queue import (
    ConsumerRetryPolicy,
    MessageBroker,
    RetryTopology,
    retry_queues,
)
from tempest_workers.tasks import DeadLetter

POLICY: ConsumerRetryPolicy = ConsumerRetryPolicy(max_attempts=3, delay_ms=30_000)
PAYMENTS: RetryTopology = retry_queues(
    "payments",
    POLICY,
    main_exchange="payments.main",
    retry_exchange="payments.retry",
    dead_exchange="payments.dead",
)


async def report(letter: DeadLetter) -> None:
    """Say what failed for good."""
    print(letter.task_name, letter.task_id, letter.exception)


mq: MessageBroker = MessageBroker.rabbitmq("amqp://guest:guest@localhost:5672/")
mq.dead_letter(report, max_attempts=POLICY.max_attempts)


@mq.on(PAYMENTS)
async def settle(event: dict[str, int]) -> None:
    """Settle one payment."""


print(PAYMENTS.main.name)  # payments
print(PAYMENTS.retry.name)  # payments.retry
print(PAYMENTS.dead.name)  # payments.dead
```

```text
payments ── falhou ──> payments.retry ── 30 s ──> payments
    └──── falhou pela terceira vez ────> payments.dead
```

- A mensagem que falha fica 30 segundos em `payments.retry` e volta. O worker
  continua livre, e reiniciá-lo não zera a contagem.
- `max_attempts` conta as falhas, incluindo a primeira. Na terceira a mensagem
  vai para `payments.dead` e `report` é chamada uma vez. A entrega em que o
  processo morreu no meio não conta.
- Assine a topologia, `@mq.on(PAYMENTS)`, e não `PAYMENTS.main`: é por ela que
  o worker sabe onde fica a fila morta.

Publique com `await mq.publish("payments", dados)`. O worker declara as três
filas ao conectar; um processo que só publica chama antes
`await mq.declare_retry_topology(PAYMENTS)`.

!!! warning "Quem encerra a cadeia é o `dead_letter`"
    O RabbitMQ conta as falhas, mas não para sozinho. Sem `mq.dead_letter(...)`
    a mensagem que nunca dá certo volta para sempre, e o que vale é o
    `max_attempts` passado ali. Por isso o exemplo usa `POLICY` nos dois
    lugares.

Se alguém apagar `payments.dead`, nada se perde: a mensagem continua na cadeia,
o log mostra um erro com o nome da fila, e `report` é chamada a cada tentativa.
Reiniciar o worker recria a fila
(`test_a_message_the_dead_queue_did_not_take_stays_in_the_chain`).

`tests/queue/test_fanout_live.py` e `test_rabbit_limits_live.py` medem a cadeia
com `dead_letter`, sem ele, e com o worker reiniciado ou morto no meio.

## Devolver o que morreu

Depois de corrigir a função, mande as mensagens de volta:

```python
from tempest_workers.queue import ExchangeSpec, MessageBroker, QueueSpec

BILLING: QueueSpec = QueueSpec.consumer(
    "billing",
    "orders.paid",
    exchange=ExchangeSpec("orders"),
    dead_letter_exchange="orders.dead",
)


async def replay(mq: MessageBroker) -> int:
    """Send up to a hundred dead messages back to the billing queue."""
    async with mq.lifespan():
        return await mq.replay_dead_letters(BILLING, limit=100)
```

Elas voltam para a fila do consumidor que falhou, e para nenhuma outra, com a
contagem zerada; a resposta é quantas voltaram (`TestReplay`, em
`test_fanout_live.py`). Passe `PAYMENTS` no lugar de `BILLING` para esvaziar
`payments.dead`. Se a conexão cair no meio, uma mensagem pode voltar duas
vezes: veja [Entrega repetida](dedup.md).

## Limites da fila

```python
from tempest_workers.queue import DeadLetterSpec, MessageBroker, QueueSpec

THUMBNAILS: QueueSpec = QueueSpec(
    "thumbnails",
    max_length=10_000,
    message_ttl_ms=600_000,
    max_priority=5,
    dead_letter=DeadLetterSpec(
        "thumbnails.dead",
        routing_key="thumbnails",
        queue="thumbnails.dlq",
    ),
)
mq: MessageBroker = MessageBroker.rabbitmq("amqp://guest:guest@localhost:5672/")


@mq.on(THUMBNAILS, prefetch=4)
async def render(event: dict[str, str]) -> None:
    """Render one thumbnail."""


async def ask(path: str, *, urgent: bool) -> None:
    """Ask for a thumbnail, ahead of the others when it is urgent."""
    await mq.publish(THUMBNAILS, {"path": path}, priority=5 if urgent else 0)
```

| Limite | O que acontece |
| --- | --- |
| `max_length=10_000` | fila cheia: a mensagem mais **antiga** sai para a fila morta |
| `message_ttl_ms=600_000` | quem espera mais de dez minutos sai para a fila morta |
| `max_priority=5` | `priority=5` passa na frente das mensagens que esperam |
| `prefetch=4` | até quatro `render` ao mesmo tempo em cada réplica |

Sem `prefetch` não há teto: com doze mensagens na fila, as doze rodaram ao
mesmo tempo. Sem `dead_letter`, o que sai por limite some.
`tests/queue/test_rabbit_limits_live.py` mede a tabela inteira.

!!! note "Uma fila que existe não muda de limite"
    O worker que sobe com outro valor falha ao conectar, com
    `ChannelPreconditionFailed`. Dê outro nome à fila, ou esvazie e apague a
    antiga.

## Fora do RabbitMQ

Fila morta, espera e limites são recursos do RabbitMQ. Nos outros transportes
o `@mq.on` recusa, em vez de ignorar:

```python
from tempest_workers.queue import MessageBroker, QueueSpec, UnsupportedTopologyError

mq: MessageBroker = MessageBroker.redis("redis://localhost:6379/0")


async def render(event: dict[str, str]) -> None:
    """Render one thumbnail."""


try:
    mq.on(QueueSpec("thumbnails", max_length=10_000))(render)
except UnsupportedTopologyError as error:
    print(type(error).__name__)  # UnsupportedTopologyError
```

`mq.dead_letter(destino)` funciona nos quatro. No Kafka, no NATS e no Redis
nada conta as falhas, e o destino é chamado em cada uma.

A exceção, também no RabbitMQ, é `ack_policy=AckPolicy.NACK_ON_ERROR`: no Kafka,
no JetStream e no RabbitMQ a mensagem volta na hora, até a função dar certo, e o
destino não é chamado (`tests/queue/test_dead_letter_live.py`,
`test_kafka_live.py`). Uma mensagem que nunca dá certo gira para sempre, sem
aviso: prefira `retry_queues`.

## Recapitulando

- `QueueSpec.consumer(...)` dá uma fila e uma fila morta a cada consumidor.
- `mq.dead_letter(destino)` avisa; `retry_queues(...)` faz o broker esperar e
  tentar de novo. Use os dois juntos.
- `mq.replay_dead_letters(...)` devolve as mensagens depois do conserto.
- Fila cheia perde a mais antiga; `prefetch` é o teto de execuções simultâneas.
