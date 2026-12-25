---
description: "Um MessageBroker por transporte (RabbitMQ, Kafka, NATS, Redis), evento tipado com Pydantic e quem recebe cada mensagem."
---

# Broker e eventos tipados

`MessageBroker` liga uma função a um canal. Anote o evento com um modelo do
Pydantic e a função recebe o modelo pronto:

```python
import asyncio

from faststream.rabbit import RabbitBroker, TestRabbitBroker
from pydantic import BaseModel, ValidationError

from tempest_workers.queue import MessageBroker


class OrderPaid(BaseModel):
    """What the orders service says when a payment lands."""

    order_id: int
    amount_cents: int


broker: RabbitBroker = RabbitBroker("amqp://guest:guest@localhost:5672/", logger=None)
mq: MessageBroker = MessageBroker(broker)


@mq.on("orders.paid")
async def charge(event: OrderPaid) -> None:
    """Handle one paid order."""
    print(event.order_id + 1, event.amount_cents)  # 8 990


async def main() -> None:
    """Publish one good event and one that does not fit the type."""
    async with TestRabbitBroker(broker), mq.lifespan():
        await mq.publish("orders.paid", OrderPaid(order_id=7, amount_cents=990))
        try:
            await mq.publish("orders.paid", {"order_id": "seven"})
        except ValidationError as error:
            print(error.error_count(), "errors")  # 2 errors


asyncio.run(main())
```

O que aconteceu:

- `@mq.on("orders.paid")` assinou a fila `orders.paid`.
- `mq.lifespan()` conectou na entrada do bloco e desconectou na saída.
  Publicar antes de conectar levanta `RuntimeError`
  (`tests/queue/test_broker.py`).
- O primeiro evento chegou como `OrderPaid`. O segundo não cabe no tipo, e
  `charge` nem rodou.

`TestRabbitBroker` é o dublê do FastStream: consome no próprio processo, e o
erro do consumidor sai do `publish`. O processo contra um broker no ar está em
[Produção](production.md).

!!! warning "No broker de verdade quem publica não fica sabendo"
    O RabbitMQ confirma o evento malformado como qualquer outro. A mensagem é
    recusada no consumidor e vai para a fila morta, se a fila tiver uma; se
    não, some. O teste `test_a_malformed_message_is_dead_lettered_unseen`
    mede isso num RabbitMQ 4. A fila morta está em
    [Retentativa e fila morta](topology.md).

## Um broker por transporte

Em produção, use o construtor do transporte. O consumidor e o `publish` não
mudam, e construir não conecta:

```python
from tempest_workers.queue import MessageBroker


async def charge(event: dict[str, int]) -> None:
    """Handle one paid order."""


brokers: list[MessageBroker] = [
    MessageBroker.rabbitmq("amqp://guest:guest@localhost:5672/"),
    MessageBroker.kafka("localhost:9092"),
    MessageBroker.nats("nats://localhost:4222"),
    MessageBroker.redis("redis://localhost:6379/0"),
]
for mq in brokers:
    mq.on("orders.paid")(charge)
print([mq.transport.value for mq in brokers])  # ['rabbitmq', 'kafka', 'nats', 'redis']
```

O código é igual; **a entrega não é**. Isso é do servidor, e o pacote não
esconde:

| | RabbitMQ | Kafka | NATS | Redis |
| --- | --- | --- | --- | --- |
| Extra | `queue` | `queue-kafka` | `queue-nats` | `queue-redis` |
| O canal é | fila | tópico | subject | canal pub/sub |
| Duas réplicas do serviço | dividem a fila | cada uma recebe tudo | cada uma recebe tudo | cada uma recebe tudo |
| Para dividir | nada | `group_id="billing"` | `queue="billing"` | use [tarefas](../tasks.md) |
| Publicado sem ninguém ouvindo | espera, se a fila já existe | fica no tópico | some | some |

As opções da linha "para dividir" vão no `@mq.on`. A tabela foi medida em
RabbitMQ 4, Kafka 3.9, NATS 2 e Redis 7, por
`tests/queue/test_transport_delivery_live.py`.

!!! tip "Serviço com mais de uma réplica"
    Sem grupo, duas réplicas cobram o mesmo pedido duas vezes. No Kafka e no
    NATS, dê um grupo a todo consumidor cujo efeito não pode repetir.

## Kafka: chave e grupo

No Kafka, `key=` decide a ordem e `group_id=` decide quem divide:

```python
from pydantic import BaseModel

from tempest_workers.queue import MessageBroker, OffsetResetEnum


class OrderPaid(BaseModel):
    """What the orders service says when a payment lands."""

    order_id: int


mq: MessageBroker = MessageBroker.kafka("localhost:9092")


@mq.on("orders.paid", group_id="billing", auto_offset_reset=OffsetResetEnum.EARLIEST)
async def charge(event: OrderPaid) -> None:
    """Handle one paid order."""


async def pay(order_id: int, customer: int) -> None:
    """Publish one event under the customer's key."""
    await mq.publish("orders.paid", OrderPaid(order_id=order_id), key=str(customer))
```

- Mesma `key`, mesma partição, lida na ordem em que foi publicada.
- Um grupo reparte os registros entre as réplicas; outro grupo recebe a
  própria cópia.
- `auto_offset_reset` só vale para um grupo que nunca leu o tópico:
  `EARLIEST` começa do início, e o padrão começa do que for publicado dali em
  diante.

`tests/queue/test_kafka_live.py` e `test_transport_delivery_live.py` medem as
três frases. Fora do Kafka, `key`, `group_id` e `auto_offset_reset` levantam
`UnsupportedTopologyError` (`tests/queue/test_kafka.py`).

## A partir das settings

`kafka_from_settings` e `TaskQueue.from_settings` leem os campos do objeto de
configuração do serviço. Serve qualquer objeto que os tenha:

```python
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from tempest_workers.queue import MessageBroker
from tempest_workers.tasks import TaskQueue


@dataclass(frozen=True)
class Settings:
    """What this service reads from its environment."""

    KAFKA_BOOTSTRAP_SERVERS: Sequence[str] = ("kafka-1:9092", "kafka-2:9092")
    TASKIQ_BROKER_URL: str = "redis://localhost:6379/0"
    TASKIQ_RESULT_BACKEND_URL: str | None = None
    TASKIQ_STORE_RESULTS: bool = True
    TASKIQ_RESULT_TTL_SECONDS: int = 3600

    def kafka_kwargs(self) -> Mapping[str, object]:
        """Return the other options of the Kafka broker."""
        return {"client_id": "billing"}


settings: Settings = Settings()
mq: MessageBroker = MessageBroker.kafka_from_settings(settings)
tq: TaskQueue = TaskQueue.from_settings(settings)
print(mq.transport.value)  # kafka
print(type(tq.broker).__name__)  # RedisStreamBroker
```

Para RabbitMQ, NATS e Redis basta a URL:
`MessageBroker.rabbitmq(settings.RABBITMQ_URL)`.

`TaskQueue.from_settings` escolhe o broker pelo esquema de `TASKIQ_BROKER_URL`
(`tests/tasks/test_queue_from_settings.py`):

| `TASKIQ_BROKER_URL` | Broker | Resultado das tarefas |
| --- | --- | --- |
| vazio | em memória, com um aviso no log | em memória |
| `redis://`, `rediss://`, `unix://` | Redis Streams | no mesmo Redis |
| `amqp://`, `amqps://` | RabbitMQ | só com `TASKIQ_RESULT_BACKEND_URL` |
| outro | `ValueError` | — |

As classes prontas de settings ficaram no `tempest-fastapi-sdk`: veja
[Transporte por settings e outbox](https://mauriciobenjamin700.github.io/tempest-fastapi-sdk/recipes/queue-tasks/from-settings/).

## Publicar com tipo

`mq.publish` aceita qualquer corpo. Uma subclasse de `Publisher` prende o
canal ao modelo:

```python
from pydantic import BaseModel

from tempest_workers.queue import MessageBroker, Publisher


class OrderPaid(BaseModel):
    """What the orders service says when a payment lands."""

    order_id: int


class OrdersPaid(Publisher[OrderPaid]):
    """Publishes to ``orders.paid``, and nothing else."""

    channel = "orders.paid"
    schema = OrderPaid


mq: MessageBroker = MessageBroker.rabbitmq("amqp://guest:guest@localhost:5672/")
paid: OrdersPaid = mq.publisher_for(OrdersPaid)


async def pay(order_id: int) -> None:
    """Publish one event through the class."""
    await paid.publish(OrderPaid(order_id=order_id))
```

`paid.publish(...)` com outro modelo é erro no type checker e `TypeError` na
execução, antes de sair do processo (`tests/queue/test_publisher.py`).

## Publicar sem lifespan

Um script ou uma task não tem onde chamar `connect()`. Com `auto_connect=True`,
o primeiro `publish` conecta:

```python
import asyncio

from tempest_workers.queue import MessageBroker

mq: MessageBroker = MessageBroker.rabbitmq(
    "amqp://guest:guest@localhost:5672/", auto_connect=True
)


async def notify(order_id: int) -> None:
    """Publish from a script, with no lifespan around it."""
    await mq.publish("orders.paid", {"order_id": order_id})


def run() -> None:
    """Publish in two event loops, one after the other."""
    asyncio.run(notify(7))
    asyncio.run(notify(8))
    asyncio.run(mq.reset())
```

- Vários `publish` ao mesmo tempo abrem uma conexão só.
- Cada `asyncio.run` é um event loop novo, e a conexão do anterior não serve
  mais. O `publish` percebe, larga a antiga e abre outra.
- `reset()` esquece a conexão atual, mesmo que ela não feche. Vale com e sem
  `auto_connect`, e não levanta erro da conexão velha. Com o loop dela ainda no
  ar, espera até `timeout` segundos (5) antes de abandoná-la.

`tests/queue/test_auto_connect_live.py` mede os três: dois `asyncio.run`
seguidos em RabbitMQ, Redis, Kafka e NATS, e a contagem de conexões no servidor
em RabbitMQ e Redis. `AsyncQueueManager` tem os mesmos `auto_connect` e
`reset()`.

!!! tip "Fechar no fim de cada execução"
    Um `asyncio.run` que acaba com a conexão do RabbitMQ aberta deixa no log
    linhas como `Task was destroyed but it is pending!`, com ou sem
    `auto_connect`. A mensagem já foi. Para não vê-las, termine cada execução
    com `await mq.disconnect()`; o próximo `publish` conecta de novo.

!!! warning "Conectar também consome"
    `auto_connect` faz o `connect()` inteiro: se este processo registrou
    funções com `@mq.on`, elas começam a receber mensagens. Em quem só publica,
    não importe os consumidores.

!!! note "Uma conexão por vez"
    O broker guarda uma conexão só. Duas threads que publicam o tempo todo, cada
    uma no seu event loop, tomariam a conexão uma da outra: dê um
    `MessageBroker` a cada uma. Loop parado sem `close()` segura a conexão
    antiga até ser fechado.

## Recapitulando

- `@mq.on(canal)` com o evento anotado; `mq.lifespan()` em volta do processo.
- Evento malformado não chega à função, e quem publica não recebe erro.
- Trocar de transporte troca só o construtor, mas muda quem recebe: confira a
  tabela antes de subir a segunda réplica.
- `kafka_from_settings` e `TaskQueue.from_settings` leem a configuração;
  `Publisher` prende canal e modelo.
- `auto_connect=True` para publicar sem lifespan; `reset()` larga a conexão.
