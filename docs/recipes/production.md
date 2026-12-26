---
description: "O worker, o agendador e o consumidor como processos: como param, como o container sabe que estão vivos, e o que medir."
---

# Produção

Em desenvolvimento tudo roda num processo só. Em produção são três: o worker,
que executa tarefas; o agendador, que envia as periódicas; e o consumidor, que
trata as mensagens da fila.

Os processos desta página rodam contra um Redis 7 e um RabbitMQ 4 em
`tests/test_production_recipe_live.py`, que mede o que ela diz deles.

## O worker e o agendador

```python title="app/tasks.py"
import os

from taskiq import AsyncBroker, TaskiqScheduler

from tempest_workers.tasks import TaskQueue, daily

tq: TaskQueue = TaskQueue.redis(os.environ.get("REDIS_URL", "redis://localhost:6379/0"))


@tq.cron(daily(hour=3))
async def close_day() -> None:
    """Close yesterday's books."""


broker: AsyncBroker = tq.broker
scheduler: TaskiqScheduler = tq.scheduler
```

```console
$ taskiq worker app.tasks:broker --workers 1
$ taskiq scheduler app.tasks:scheduler
```

- `broker` e `scheduler` são nomes do módulo porque o comando só aceita
  `módulo:nome`. Com `app.tasks:tq.broker` cada worker morre com
  `AttributeError`, e o comando fica subindo outro.
- Suba quantos workers quiser, e um agendador só
  ([Tarefas periódicas](periodic.md#num-processo-separado)).
- `--workers 1` põe um processo em cada container. O padrão do TaskIQ 0.13 são
  2.

## Parar sem perder tarefa

| O worker recebe | A tarefa em andamento |
| --- | --- |
| `SIGTERM` | termina, e só então o processo sai |
| `SIGTERM`, com `--wait-tasks-timeout 30`, e a tarefa passa disso | é abandonada, e roda de novo em outro worker |
| `SIGKILL` | roda de novo: na hora no RabbitMQ; no Redis, depois de `idle_timeout` e só quando chegar outra mensagem |

`tests/tasks/test_worker_signals_live.py` mede as três linhas. Como uma tarefa
pode rodar de novo, o efeito dela não pode se repetir: veja
[Entrega repetida](dedup.md#o-efeito-ainda-pode-se-repetir).

O `docker stop` manda `SIGTERM`, espera 10 segundos e manda `SIGKILL`. Aumente
a espera (`stop_grace_period` no Compose) para mais que a sua tarefa mais
longa.

O agendador só obedece a `SIGINT` (TaskIQ 0.13). Num container ele ignora o
`SIGTERM`, e o Docker o mata no fim da espera, sem rodar `tq.on_shutdown`. Peça
o outro sinal, com `stop_signal: SIGINT`.

## O consumidor

```python title="app/consumer.py"
# docs-example: skip (consumes from a live RabbitMQ until SIGTERM)
import asyncio
import os
import signal

from tempest_workers.queue import MessageBroker

mq: MessageBroker = MessageBroker.rabbitmq(
    os.environ["RABBITMQ_URL"], prefetch=10, graceful_timeout=60
)


@mq.on("orders.paid")
async def charge(event: dict[str, int]) -> None:
    """Handle one paid order."""


async def main() -> None:
    """Consume until the process is asked to stop."""
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    async with mq.lifespan():
        await stop.wait()


asyncio.run(main())
```

!!! note "Este bloco não roda com os outros exemplos"
    Ele consome até receber `SIGTERM`. O teste do começo da página o executa.

- `add_signal_handler` faz o processo obedecer: ele para de receber, espera as
  funções em andamento e sai. Sem isso, num container, ele ignora o `SIGTERM`
  até ser morto.
- `graceful_timeout=60` é quanto ele espera; o padrão do FastStream 0.7 são 15
  segundos. A função que passa disso é interrompida, e a mensagem volta para a
  fila.
- Com o RabbitMQ fora do ar, `mq.lifespan()` levanta exceção. Deixe o processo
  sair e o orquestrador subi-lo de novo, ou repita o `mq.connect()`: ele
  recomeça do zero (`tests/queue/test_failed_connect_live.py`).

## Saber se está vivo

O worker e o agendador não têm porta HTTP para um healthcheck. Eles escrevem a
hora num arquivo, e um comando confere a idade dele:

```python
from datetime import timedelta

from tempest_workers.tasks import TaskQueue

tq: TaskQueue = TaskQueue.redis("redis://localhost:6379/0")
tq.enable_heartbeat(
    worker_file="/tmp/worker.heartbeat",
    scheduler_file="/tmp/scheduler.heartbeat",
    every=timedelta(seconds=30),
)
```

```yaml title="compose.yaml"
services:
  worker:
    build: .
    command: taskiq worker app.tasks:broker --workers 1
    stop_grace_period: 2m
    healthcheck:
      test: ["CMD", "python", "-m", "tempest_workers.tasks.heartbeat",
             "/tmp/worker.heartbeat", "--max-age", "90"]
      interval: 30s
      start_period: 30s
  scheduler:
    build: .
    command: taskiq scheduler app.tasks:scheduler
    stop_signal: SIGINT
```

- Use três vezes o período em `--max-age`. O agendador leva o mesmo
  `healthcheck`, com `/tmp/scheduler.heartbeat`.
- Quem escreve é o laço de eventos. Código síncrono demorado dentro de uma
  tarefa `async` o trava, e o arquivo envelhece: é o worker parado que você
  quer descobrir.

!!! warning "O Docker não reinicia um container `unhealthy`"
    `restart:` responde a um processo que sai, e não ao healthcheck. O
    container travado continua no ar, marcado como `unhealthy`: crie um alerta
    para esse estado. No Kubernetes, use o mesmo comando num `livenessProbe`.

## Medir a espera e o atraso

Cada processo mede a sua parte, então cada um abre a sua porta:

```python title="app/tasks.py"
from prometheus_client import CollectorRegistry, start_http_server

from tempest_workers.tasks import TaskMetrics, TaskQueue

registry: CollectorRegistry = CollectorRegistry()
tq: TaskQueue = TaskQueue.redis("redis://localhost:6379/0")
tq.enable_metrics(
    TaskMetrics(registry=registry, measure_wait=True, measure_schedule_delay=True)
)


@tq.on_startup(scope="both")
def expose_metrics() -> None:
    """Serve the metrics of this process, worker or scheduler."""
    start_http_server(9100, registry=registry)
```

| Métrica | Processo | O que diz |
| --- | --- | --- |
| `tasks_runs_total` | worker | quantas rodaram, por `status` |
| `tasks_duration_seconds` | worker | quanto levaram |
| `tasks_wait_seconds` | worker | do envio ao início: sobe quando falta worker |
| `tasks_schedule_delay_seconds` | agendador | do horário marcado ao envio |

- `scope="both"` roda a função também no agendador.
- Um processo por container: com `--workers 2`, o segundo não consegue abrir a
  porta, e o TaskIQ o reinicia sem parar.
- O consumidor mede com `QueueMetrics`
  ([Filas de mensagens](../queue.md#medir-o-consumo)). O tamanho da fila de
  tarefas vem do `QueueBacklogProbe` ([referência](../reference/tasks.md)).
  Com `history=True`, cada leitura vai também para o `record()` do sink, para guardar
  média e pico por janela; ali o valor é a leitura, não milissegundos.

## Seguir uma mensagem

`mq.enable_tracing()` cria um span do OpenTelemetry para cada mensagem
consumida, ligado a quem a publicou. Precisa do extra `otel`. O extra traz só a
API, e quem grava e envia os spans é o SDK do OpenTelemetry, que o exemplo usa:

```bash
uv add "tempest-workers[queue,otel]" opentelemetry-sdk
```

```python
import asyncio

from faststream.rabbit import RabbitBroker, TestRabbitBroker
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from tempest_workers.queue import MessageBroker

spans: InMemorySpanExporter = InMemorySpanExporter()
provider: TracerProvider = TracerProvider()
provider.add_span_processor(SimpleSpanProcessor(spans))
trace.set_tracer_provider(provider)

broker: RabbitBroker = RabbitBroker("amqp://guest:guest@localhost:5672/", logger=None)
mq: MessageBroker = MessageBroker(broker)
mq.enable_tracing()


@mq.on("orders.paid")
async def charge(event: dict[str, int]) -> None:
    """Handle one paid order."""


async def main() -> None:
    """Publish from inside the span of a request."""
    async with TestRabbitBroker(broker), mq.lifespan():
        with trace.get_tracer("web").start_as_current_span("POST /orders"):
            await mq.publish("orders.paid", {"order_id": 7})


asyncio.run(main())
by_name = {span.name: span for span in spans.get_finished_spans()}
request, consumed = by_name["POST /orders"], by_name["orders.paid process"]
print(consumed.links[0].context.trace_id == request.context.trace_id)  # True
```

O span do consumidor tem um **link** para o da requisição, e não é filho dele: a
mensagem pode rodar muito depois. O `x-request-id` também viaja, e
`tempest_common.context.get_request_id()` o devolve dentro da função.
`tests/queue/test_tracing.py` mede os dois.

## Recapitulando

- Um container para cada processo, com `--workers 1` e um agendador só.
- O worker termina a tarefa antes de sair: dê a ele mais tempo que a sua tarefa
  mais longa, e ao agendador, `stop_signal: SIGINT`.
- `tq.enable_heartbeat` com o healthcheck, e um alerta para `unhealthy`.
- `tasks_wait_seconds` diz quando falta worker; `mq.enable_tracing()` liga a
  mensagem à requisição.
