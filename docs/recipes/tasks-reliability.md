---
description: "Retentativa, dead letter, tarefa que o worker não conhece, cancelamento, progresso e tarefa mais longa que o limite do broker."
---

# Confiabilidade das tarefas

Uma tarefa falha, chega a um worker que não a conhece, é cancelada ou demora
demais. Uma seção para cada caso.

## Tentar de novo e saber o que falhou

```python
import asyncio

from tempest_workers.tasks import DeadLetter, RetryPolicy, TaskQueue

tq: TaskQueue = TaskQueue.memory()
attempts: list[int] = []


async def report(letter: DeadLetter) -> None:
    """Say what failed for good."""
    print(letter.task_name, letter.args, letter.exception)  # charge [7] bank is away


tq.enable_retries()
tq.dead_letter(report)


@tq.task(name="charge", retry=RetryPolicy(max_retries=3))
async def charge(order_id: int) -> None:
    """Charge one order; the bank never answers."""
    attempts.append(order_id)
    raise ConnectionError("bank is away")


async def main() -> None:
    """Enqueue one charge and give the attempts time to run."""
    async with tq.lifespan():
        await charge.enqueue(7)
        await asyncio.sleep(0.5)
    print(len(attempts))  # 3


asyncio.run(main())
```

O que aconteceu:

- `enable_retries()` instala quem repete, e `RetryPolicy` diz quais tarefas. Sem
  a primeira, a segunda não faz nada, e a tarefa roda uma vez.
- `max_retries=3` são três execuções **ao todo**, contando a primeira.
- Só depois da última `report` foi chamada, uma vez. Ela recebe um
  `DeadLetter` com o nome, os argumentos e o erro.

Registre os dois antes de conectar. `tests/tasks/test_observability.py` mede as
três frases.

!!! warning "As tentativas não esperam"
    A segunda começa logo depois da primeira: num Redis 7 e num RabbitMQ 4, as
    três couberam em menos de um segundo (`tests/tasks/test_retry_live.py`).
    Isso resolve uma falha de instante, e não um banco fora do ar por um
    minuto. Para esperar, use uma fila com `retry_queues`
    ([Retentativa e fila morta](topology.md)) ou uma
    [tarefa periódica](periodic.md) que processe o que ficou pendente.

O que chega ao destino:

| O que aconteceu | O destino recebe |
| --- | --- |
| a última tentativa falhou | o erro dela |
| a tarefa tem `RetryPolicy`, e faltou `enable_retries()` | o erro da única execução |
| o worker não conhece a tarefa | `UnknownTaskError`, com o nome pedido |
| o corpo da mensagem não pôde ser lido | um `DeadLetter` com `task_name` vazio |

As duas últimas são medidas por `tests/tasks/test_undeliverable.py`. Se o
próprio destino falhar, o worker registra no log e segue. Para guardar as
falhas numa tabela, com tela de administração, o `tempest-fastapi-sdk` tem o
`DbDeadLetterSink`:
[Confiabilidade e observabilidade das tarefas](https://mauriciobenjamin700.github.io/tempest-fastapi-sdk/recipes/queue-tasks/tasks-reliability/).

## Tarefa que o worker não conhece

Acontece num deploy: a versão nova do serviço envia `reports:build`, e o worker
no ar ainda é o antigo.

- Com `tq.dead_letter(...)`, a mensagem sai da fila e vai para o destino.
- Sem ele, a mensagem fica pendente no worker antigo, que avisa no log uma vez
  por nome.

!!! warning "No RabbitMQ, registre sempre um destino"
    A mensagem pendente ocupa um dos dez lugares que o worker reserva para o que
    está em andamento. Com dez delas ele para, até para as tarefas que conhece.
    O worker novo, ao lado dele, só as recebe quando o antigo sai
    (`tests/tasks/test_undeliverable_live.py`).

Nos dois casos nada é executado (`tests/tasks/test_undeliverable.py`,
`tests/tasks/test_enqueue_by_name_live.py`). O melhor é evitar: atualize o
worker antes de quem envia.

## Cancelar

O usuário clicou em "cancelar", e a tarefa já está rodando. `run_cancellable`
executa o trabalho e pergunta, de tempos em tempos, se é para parar:

```python
import asyncio

from tempest_workers.tasks import StageInterruptedError, run_cancellable

cancelled: set[str] = set()


async def render(video: str) -> str:
    """Take a minute to render."""
    await asyncio.sleep(60)
    return f"{video}.mp4"


async def main() -> None:
    """Start a render and cancel it a moment later."""

    async def is_cancelled() -> bool:
        return "video-1" in cancelled

    asyncio.get_running_loop().call_later(0.2, cancelled.add, "video-1")
    try:
        await run_cancellable(
            render("video-1"), interrupted=is_cancelled, poll_seconds=0.1
        )
    except StageInterruptedError:
        print("stopped")  # stopped


asyncio.run(main())
```

- `is_cancelled` é sua: num serviço, ela lê a linha do trabalho no banco. A
  pergunta é feita a cada 2 segundos, ou a cada `poll_seconds`.
- O trabalho é interrompido de verdade: a corrotina recebe `CancelledError`, e
  não fica rodando sem ninguém esperar.
- Se `is_cancelled` levantar exceção, o trabalho continua. Um banco que não
  responde não é um pedido de cancelamento.

`tests/tasks/test_cancellation.py` mede as três. Código que roda numa thread
não recebe o `CancelledError`: passe `stop_event=` e confira o evento dentro da
thread (`test_a_thread_stops_only_through_the_event`).

## Mostrar o progresso

Uma barra de progresso precisa saber quanto dura cada fase. Meça uma vez e
descreva em segundos:

```python
import asyncio
from uuid import UUID, uuid4

from tempest_workers.tasks import PhasePlan, ProgressTracker

PLAN: PhasePlan = PhasePlan.from_seconds({"download": 5, "transcribe": 45})


class Screen:
    """Where the progress goes; a service writes it to the job's row."""

    def __init__(self) -> None:
        """Start with nothing shown."""
        self.shown: list[str] = []

    async def report_progress(
        self, job_id: UUID, *, progress: float, stage: str | None = None
    ) -> bool:
        """Show one update."""
        self.shown.append(f"{stage} {progress:.0%}")
        return True

    async def is_cancelled(self, job_id: UUID) -> bool:
        """Say whether somebody asked to stop."""
        return False


async def transcribe(tracker: ProgressTracker) -> str:
    """Transcribe two pages, reporting each one."""
    for page in (1, 2):
        await tracker.report("transcribe", done=page / 2)
    return "text"


async def main() -> None:
    """Run the two phases of one job."""
    screen = Screen()
    tracker = ProgressTracker(screen, uuid4(), plan=PLAN)
    await tracker.run("download", asyncio.sleep(0))
    await tracker.run("transcribe", transcribe(tracker))
    print(screen.shown[:3])  # ['download 0%', 'transcribe 10%', 'transcribe 55%']


asyncio.run(main())
```

- Cada fase ocupa a sua parte da barra: `download` vai de 0 a 10%,
  `transcribe` de 10 a 100%.
- `tracker.report` usa a contagem do próprio trabalho. Sem ela, a barra anda
  pelo relógio e para um pouco antes do fim da fase, até a fase terminar.
- `tracker.run` também consulta `is_cancelled`, e levanta o mesmo
  `StageInterruptedError`.

`tests/tasks/test_progress.py` mede as três. Quem usa o `tempest-fastapi-sdk`
tem o `JobStore`, que grava o progresso e o cancelamento numa tabela:
[Jobs (trabalho longo com status)](https://mauriciobenjamin700.github.io/tempest-fastapi-sdk/recipes/jobs/).

## Tarefa longa

O broker espera um tempo pela confirmação da tarefa. Passou dele, entrega a
mensagem de novo, sem saber se o worker morreu ou só está demorando. A tarefa
**roda outra vez em paralelo**, com a primeira ainda no ar:

| Broker | Limite | Padrão |
| --- | --- | --- |
| Redis | `idle_timeout`, no `TaskQueue.redis` | 10 minutos (taskiq-redis 1.2) |
| RabbitMQ | `consumer_timeout`, na configuração do servidor | 30 minutos (RabbitMQ 4) |

`tests/tasks/test_worker_signals_live.py` mede os dois. Ponha o limite acima da
sua tarefa mais longa; no Redis, em milissegundos:

```python
from tempest_workers.tasks import TaskQueue

tq: TaskQueue = TaskQueue.redis("redis://localhost:6379/0", idle_timeout=3_600_000)
```

No Redis, esse limite é também quanto a mensagem de um worker que morreu
espera por outro. O RabbitMQ percebe a conexão cair e entrega na hora.

## Recapitulando

- `enable_retries()` com `RetryPolicy(max_retries=3)`: três execuções, sem
  espera entre elas.
- `tq.dead_letter(destino)` recebe o que falhou de vez, o que ninguém conhece e
  o que não pôde ser lido.
- `run_cancellable` para o trabalho; `ProgressTracker` mostra onde ele está.
- O limite do broker (`idle_timeout` ou `consumer_timeout`) fica acima da
  tarefa mais longa.
