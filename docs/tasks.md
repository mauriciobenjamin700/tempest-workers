---
description: "TaskQueue: mandar uma função para outro processo, com resultado tipado, chamar uma tarefa pelo nome, e a receita de cada assunto."
---

# Tarefas em segundo plano

`TaskQueue` manda uma função para outro processo:

```python
import asyncio

from tempest_workers.tasks import TaskQueue

tq: TaskQueue = TaskQueue.memory()


@tq.task(name="math:add")
async def add(a: int, b: int) -> int:
    """Add two numbers in a worker."""
    return a + b


async def main() -> None:
    """Enqueue a call and read its result."""
    async with tq.lifespan():
        handle = await add.enqueue(2, 3)
        result = await handle.wait_result()
        print(result.return_value)  # 5


asyncio.run(main())
```

`add.enqueue(2, 3)` enviou a chamada, e `wait_result()` esperou por ela. Quem só
quer mandar não espera: basta o `enqueue`.

`TaskQueue.memory()` roda tudo neste processo, sem broker. Em produção, use
`TaskQueue.redis(url)`, `TaskQueue.rabbitmq(url)` ou
`TaskQueue.from_settings(settings)`, e suba o worker num processo próprio
([Produção](recipes/production.md)).

## Chamar pelo nome

O serviço que envia não precisa importar o módulo da tarefa, nem as
dependências dela. Basta o nome:

```python
import asyncio

from tempest_workers.tasks import TaskQueue

tq: TaskQueue = TaskQueue.memory()


@tq.task(name="reports:build")
async def build(month: str) -> str:
    """Build one report."""
    return f"report of {month}"


async def main() -> None:
    """Send the call by name, as another service would."""
    async with tq.lifespan():
        handle = await tq.enqueue_by_name("reports:build", "2026-12")
        result = await handle.wait_result()
        print(result.return_value)  # report of 2026-12


asyncio.run(main())
```

No serviço que envia, a fila é a mesma e a tarefa não aparece. A `RetryPolicy`
dela continua valendo, porque quem a aplica é o worker
(`tests/tasks/test_enqueue_by_name_live.py`).

No Redis e no RabbitMQ o envio não confere o nome. Se ele estiver errado, quem
descobre é o worker: veja
[Tarefa que o worker não conhece](recipes/tasks-reliability.md#tarefa-que-o-worker-nao-conhece).

## Cada assunto na sua receita

| Para | Leia |
| --- | --- |
| tentar de novo, saber o que falhou de vez, cancelar, mostrar o progresso | [Confiabilidade das tarefas](recipes/tasks-reliability.md) |
| limitar quantos jobs cada usuário tem na fila | [Limite por dono](recipes/slots.md) |
| rodar num horário ou de tempos em tempos | [Tarefas periódicas](recipes/periodic.md) |
| o worker e o agendador no ar, healthcheck, métricas | [Produção](recipes/production.md) |

## Recapitulando

- `@tq.task`, `await tarefa.enqueue(...)`, `await handle.wait_result()`.
- `tq.enqueue_by_name(nome, ...)` para chamar sem importar.
- Antes de ir para produção, registre um destino para o que falhar:
  [Confiabilidade das tarefas](recipes/tasks-reliability.md).
- [Referência completa](reference/tasks.md).
