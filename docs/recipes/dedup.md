---
description: "Por que a mesma mensagem chega duas vezes, como o consumidor pula a cópia com MemoryDedupStore ou RedisDedupStore, e como publicar de novo sem duplicar."
---

# Entrega repetida

A mesma mensagem pode chegar duas vezes: quando quem publicou ficou sem resposta
e publicou outra vez, e, no RabbitMQ, quando o worker morre antes de
confirmá-la. `mq.deduplicate` faz o consumidor pular a cópia:

```python
import asyncio

from faststream.rabbit import RabbitBroker, TestRabbitBroker

from tempest_workers.queue import MemoryDedupStore, MessageBroker

broker: RabbitBroker = RabbitBroker("amqp://guest:guest@localhost:5672/", logger=None)
mq: MessageBroker = MessageBroker(broker)
mq.deduplicate(MemoryDedupStore())
charged: list[int] = []


@mq.on("orders.paid")
async def charge(event: dict[str, int]) -> None:
    """Charge one order."""
    charged.append(event["order_id"])


async def main() -> None:
    """Deliver one message twice, and then another one."""
    async with TestRabbitBroker(broker), mq.lifespan():
        await mq.publish("orders.paid", {"order_id": 7}, message_id="paid-7")
        await mq.publish("orders.paid", {"order_id": 7}, message_id="paid-7")
        await mq.publish("orders.paid", {"order_id": 8}, message_id="paid-8")
    print(charged)  # [7, 8]


asyncio.run(main())
```

O que aconteceu:

- As duas primeiras mensagens têm o mesmo `message_id`. `charge` rodou para a
  primeira, e a segunda foi confirmada sem rodar.
- `paid-8` é outro id, então rodou.
- Só o que terminou bem é pulado. Se `charge` levantar exceção, a próxima
  entrega roda.

`tests/queue/test_dedup.py` mede as três frases, e também que os quatro
transportes levam o `message_id` até o consumidor.

!!! warning "Sem `message_id`, duas publicações são duas mensagens"
    `mq.publish` cria um id novo a cada chamada. Para publicar de novo o mesmo
    evento, repita o id: use algo que venha do evento, como
    `f"paid-{order_id}"`.

!!! warning "Nem toda fila devolve a mensagem de um worker morto"
    O RabbitMQ entrega **pelo menos uma vez**. No Kafka a mensagem se perde,
    porque a posição é gravada a cada cinco segundos, terminada a função ou não.
    Para recebê-la de volta, use `ack_policy=AckPolicy.ACK` e um `group_id`. No
    NATS e no Redis, sem um stream, não há confirmação, e a mensagem se perde
    (`tests/queue/test_killed_worker_live.py`).

## Mais de uma réplica

`MemoryDedupStore` vive no processo: a segunda réplica não vê o que a primeira
fez. Com mais de uma réplica, guarde no Redis:

```python
from redis.asyncio import Redis

from tempest_workers.queue import MessageBroker, RedisDedupStore

store: RedisDedupStore = RedisDedupStore(Redis.from_url("redis://localhost:6379/1"))
mq: MessageBroker = MessageBroker.rabbitmq("amqp://guest:guest@localhost:5672/")
mq.deduplicate(store, ttl_seconds=86_400, claim_ttl_seconds=60)


@mq.on("orders.paid")
async def charge(event: dict[str, int]) -> None:
    """Charge one order."""
```

Enquanto a função roda, a mensagem fica marcada no Redis. A cópia encontra a
marca, e o que ela faz depende da primeira entrega:

| A primeira entrega | A cópia |
| --- | --- |
| terminou bem nas últimas 24 horas (`ttl_seconds`) | é confirmada sem rodar |
| falhou | roda |
| ainda está rodando | espera: é pulada se a primeira terminar bem, e roda se ela falhar |
| morreu junto com o worker | roda quando a marca vence, até 60 segundos depois (`claim_ttl_seconds`) |

`tests/queue/test_dedup_claims.py` mede cada linha.
`tests/queue/test_dedup_live.py` repete a espera e a morte do worker num
RabbitMQ 4 com Redis 7.

A função pode demorar mais que `claim_ttl_seconds`: o worker renova a marca
enquanto ela roda (`test_a_handler_may_outlast_the_claim_ttl`). Um valor menor
só faz o próximo worker assumir mais cedo o que um worker morto deixou.

Dois limites:

- **A cópia que espera ocupa uma vaga do `prefetch`.** Com `prefetch=2`, uma
  mensagem lenta e a cópia dela param a fila até a primeira terminar
  (`test_a_waiting_copy_takes_a_place_in_the_prefetch`). Deixe folga.
- **Código síncrono que trava o worker impede a renovação.** Se a função passar
  de `claim_ttl_seconds` sem devolver o controle ao laço de eventos, a cópia roda
  ao mesmo tempo (`test_a_blocked_event_loop_loses_the_claim`). Use
  `asyncio.to_thread` para o trabalho pesado, ou um valor maior.

**Se o Redis cair**, nenhuma mensagem se perde. A que chega espera, sem ser
confirmada, e roda quando ele volta. A que já rodou é confirmada, com um aviso
no log de que a marca não foi gravada (`tests/queue/test_dedup_store_down.py`).
`tests/queue/test_dedup_live.py` para o Redis no meio de 200 mensagens, e as 200
rodam.

Cada consumidor tem a própria marca. Se `billing` e `mail` assinam o mesmo
evento, os dois rodam (`tests/queue/test_dedup_scope.py`).

## O efeito ainda pode se repetir

O "terminou bem" é gravado depois que a função termina. Se o processo morre
entre a cobrança e essa gravação, a mensagem roda outra vez, e a cobrança
também (`test_a_message_outlives_the_worker_that_was_running_it`). Quem
resolve isso é o efeito, quando repeti-lo não muda nada:

```python
import sqlite3

db: sqlite3.Connection = sqlite3.connect(":memory:")
db.execute("CREATE TABLE charges (order_id INTEGER PRIMARY KEY, amount_cents INTEGER)")


def charge(order_id: int, amount_cents: int) -> bool:
    """Write the charge once, and say whether this call wrote it."""
    with db:
        written = db.execute(
            "INSERT INTO charges VALUES (?, ?) ON CONFLICT DO NOTHING",
            (order_id, amount_cents),
        )
    return written.rowcount == 1


print(charge(7, 990), charge(7, 990))  # True False
```

A chave primária é o pedido, e a segunda gravação não faz nada. Se o efeito é
uma chamada a outro sistema, mande o mesmo id como chave de idempotência, se
ele aceitar uma.

`deduplicate` poupa trabalho; é a chave que garante o resultado.

## Publicar sem perder nem duplicar

No RabbitMQ, quatro coisas no lado de quem publica:

```python
import asyncio

from faststream.rabbit import Channel

from tempest_workers.queue import MessageBroker

mq: MessageBroker = MessageBroker.rabbitmq(
    "amqp://guest:guest@localhost:5672/",
    default_channel=Channel(on_return_raises=True),
)


async def pay(order_id: int) -> None:
    """Publish one event, and raise unless RabbitMQ has it in a queue."""
    async with asyncio.timeout(10):
        await mq.publish(
            "orders.paid",
            {"order_id": order_id},
            message_id=f"paid-{order_id}",
            persist=True,
        )
```

| Sem | O que acontece |
| --- | --- |
| `message_id` próprio | a segunda tentativa é outra mensagem |
| `persist=True` | o RabbitMQ reinicia e a mensagem some, mesmo numa fila durável |
| `on_return_raises=True` | publicar onde não há fila não dá erro, e a mensagem some |
| `asyncio.timeout(10)` | com o broker congelado, `publish` não volta |

`tests/queue/test_rabbit_limits_live.py` mede as três últimas num RabbitMQ 4.
Numa fila `QueueTypeEnum.QUORUM` a mensagem sobrevive ao reinício sem
`persist=True`.

!!! note "O prazo venceu: a mensagem chegou ou não?"
    Não dá para saber. No teste, `publish` estourou o prazo e a mensagem
    estava na fila quando o broker voltou. Publique de novo com o mesmo
    `message_id`: se a primeira chegou, o consumidor pula a segunda.

Quando o evento só pode sair se uma linha do banco foi gravada, grave os dois
na mesma transação e publique depois. Esse padrão é o outbox, e ele fica no
`tempest-fastapi-sdk`: veja
[Transporte por settings e outbox](https://mauriciobenjamin700.github.io/tempest-fastapi-sdk/recipes/queue-tasks/from-settings/).

## Recapitulando

- A fila repete; `mq.deduplicate(store)` pula o que já terminou bem.
- `MemoryDedupStore` para um processo, `RedisDedupStore` para réplicas.
- Quem publica de novo repete o `message_id`.
- O efeito precisa de uma chave própria: a cópia ainda pode rodar se o
  processo morrer na hora errada.
