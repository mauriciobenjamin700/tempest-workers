---
description: "Tarefas por intervalo e por cron, quem envia quando há duas réplicas, e o que o agendador perde ou repete num reinício."
---

# Tarefas periódicas

`@tq.interval` e `@tq.cron` põem uma tarefa no relógio:

```python
import asyncio

from tempest_workers.tasks import TaskQueue

tq: TaskQueue = TaskQueue.memory()
runs: list[str] = []


@tq.interval(seconds=1)
async def refresh_rates() -> None:
    """Fetch the exchange rates again."""
    runs.append("rates")


async def main() -> None:
    """Keep the scheduler running for two and a half seconds."""
    async with tq.lifespan(scheduler=True):
        await asyncio.sleep(2.5)
    print(len(runs) >= 2)  # True


asyncio.run(main())
```

O que aconteceu:

- `tq.lifespan(scheduler=True)` conectou a fila e ligou o agendador, que enviou
  a tarefa a cada segundo.
- O agendador só **envia**. Quem executa é o worker. Com `TaskQueue.memory()`
  o worker é o próprio processo; com Redis ou RabbitMQ, suba um
  ([Produção](production.md)). Sem worker, as mensagens se acumulam na fila.

## Num horário, com cron

```python
from tempest_workers.tasks import (
    CronOffsetEnum,
    TaskQueue,
    WeekdayEnum,
    daily,
    every_n_minutes,
    monthly,
    weekdays,
    weekly,
)

tq: TaskQueue = TaskQueue.redis("redis://localhost:6379/0")


@tq.cron(daily(hour=3), cron_offset=CronOffsetEnum.BRASILIA)
async def close_day() -> None:
    """Close yesterday's books, at three in the morning in Brasília."""


print(daily(hour=3))  # 0 3 * * *
print(every_n_minutes(15))  # */15 * * * *
print(weekdays(hour=8, minute=30))  # 30 8 * * MON-FRI
print(weekly(WeekdayEnum.MON, hour=9))  # 0 9 * * MON
print(monthly(day=1, hour=6))  # 0 6 1 * *
```

- As funções devolvem a expressão de cinco campos. Escrever a expressão à mão
  também vale: `@tq.cron("*/15 * * * *")`.
- Sem `cron_offset`, o horário é em UTC. `CronOffsetEnum` traz os fusos do
  Brasil: `BRASILIA`, `FERNANDO_DE_NORONHA`, `MANAUS` e `ACRE`.
- Expressão que nunca casaria (`"60 * * * *"`) levanta `ValueError` na linha do
  decorador, e não de madrugada.

`tests/tasks/test_cron.py` mede as três.

## Duas réplicas

Suba o serviço duas vezes, cada réplica com `tq.lifespan(scheduler=True)`, e
cada horário continua saindo uma vez só. As réplicas disputam uma marca no
Redis: quem a tem envia, e as outras esperam.

Com `TaskQueue.redis(url)` não há o que configurar, porque a marca fica no
mesmo Redis. O RabbitMQ não tem onde guardá-la, e `lifespan(scheduler=True)`
levanta `ValueError` até você indicar um Redis:

```python
import asyncio

from tempest_workers.tasks import RedisSchedulerLock, TaskQueue

tq: TaskQueue = TaskQueue.rabbitmq("amqp://guest:guest@localhost:5672/")


async def serve(stop: asyncio.Event) -> None:
    """Run one replica of the service, scheduler included."""
    lock = RedisSchedulerLock.from_url(
        "redis://localhost:6379/0", name="billing:scheduler"
    )
    async with tq.lifespan(scheduler=True, scheduler_lock=lock):
        await stop.wait()
```

| O que acontece | Quem envia |
| --- | --- |
| duas réplicas no ar | uma delas |
| a que envia para de forma limpa | ela devolve a marca, e outra assume em até 10 segundos |
| a que envia é morta | outra assume quando a marca vence, em até 40 segundos |
| o Redis cai | ninguém, até ele voltar |
| o loop do agendador morre com um erro | ela registra o erro no log e devolve a marca; outra assume, ou ela mesma recomeça |

`tests/tasks/test_scheduler_lease.py` e `test_scheduler_lease_live.py` medem as
quatro primeiras linhas, a quarta com o Redis fora do ar por alguns segundos;
`TestALoopThatDies` mede a última. A marca
vale 30 segundos e é renovada a cada 10. Mude com `lease_ttl_seconds=` ou, se
você passou um `RedisSchedulerLock`, com o `ttl_seconds=` dele: a renovação
acompanha o menor dos dois (`TestAShortLeaseOfTheCaller`).

!!! warning "Dois serviços no mesmo Redis"
    O nome padrão da marca é o mesmo para todo serviço. Se dois dividem um
    Redis, um deles nunca envia. Dê um nome a cada um:
    `tq.lifespan(scheduler=True, lease_name="billing:scheduler")`.

## Num processo separado

O agendador também roda sozinho, com `taskiq scheduler`. O módulo e o comando
estão em [Produção](production.md).

Esse processo não disputa a marca, então mantenha **um só**. Dois deles enviam
cada horário duas vezes
(`test_two_scheduler_processes_send_every_tick_twice`).

## O que se perde e o que se repete

O agendador guarda na memória o que já enviou, e não olha para trás:

| Situação | O que acontece |
| --- | --- |
| nenhum agendador no ar no minuto do cron | aquele horário não roda, nem depois |
| o agendador reinicia dentro do minuto do cron | o mesmo horário é enviado de novo |
| o agendador inicia, com um `interval` | a tarefa roda logo, seja qual for o intervalo |

`tests/tasks/test_scheduler_ticks.py` mede as três linhas.

Para o que se perde, escreva a tarefa para processar **tudo o que está
pendente**, e não só o de hoje: a próxima execução recupera a anterior.

Para o que se repete, a tarefa sabe para que horário foi enviada:

```python
import asyncio
from datetime import UTC, datetime

from taskiq import Context, TaskiqDepends

from tempest_workers.tasks import SCHEDULED_FOR_LABEL, TaskQueue, every_minute

tq: TaskQueue = TaskQueue.memory()


@tq.cron(every_minute())
async def close_minute(context: Context = TaskiqDepends()) -> None:
    """Close the minute this run is for."""
    due = float(context.message.labels[SCHEDULED_FOR_LABEL])
    print(datetime.fromtimestamp(due, UTC).second)  # 0


async def main() -> None:
    """Run the scheduler long enough to send the current minute."""
    async with tq.lifespan(scheduler=True):
        await asyncio.sleep(1.5)


asyncio.run(main())
```

`SCHEDULED_FOR_LABEL` traz o instante marcado, em segundos. As duas cópias do
mesmo horário têm o mesmo valor: grave-o como chave única junto do efeito, como
em [Entrega repetida](dedup.md#o-efeito-ainda-pode-se-repetir).

A label só existe no que o agendador envia. `close_minute.enqueue()`, chamado
à mão, não a traz, nem o primeiro envio de um `interval`: nesses casos, use
`labels.get(SCHEDULED_FOR_LABEL)`.

!!! tip "Uma vez por dia é cron"
    `interval` conta a partir do início do processo. Com um deploy por dia,
    `@tq.interval(seconds=86_400)` roda no deploy, e não no horário que você
    queria. Use `daily(hour=3)`.

## Recapitulando

- `@tq.interval` e `@tq.cron` declaram; o agendador envia; o worker executa.
- `tq.lifespan(scheduler=True)` pode rodar em toda réplica: só uma envia.
- `taskiq scheduler` é um processo só.
- Um horário pode se perder ou se repetir num reinício: processe o que está
  pendente e use `SCHEDULED_FOR_LABEL` como chave.
