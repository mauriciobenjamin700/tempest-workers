---
description: "OwnerSlotLimiter: quantos jobs o mesmo usuário ou IP pode ter na fila, com um slot por job que expira sozinho no Redis."
---

# Limite por dono

Um job caro, como uma exportação ou uma transcrição, precisa de um limite por
usuário. Sem ele, uma pessoa enche a fila de todo mundo. `OwnerSlotLimiter`
conta no Redis quantos jobs cada dono tem:

```python
import asyncio

from fakeredis import FakeAsyncRedis

from tempest_workers.tasks import OwnerSlotLimiter

slots: OwnerSlotLimiter = OwnerSlotLimiter(FakeAsyncRedis(), limit=2, ttl_seconds=600)


async def main() -> None:
    """Take the two slots of one user, and give one back."""
    first = await slots.acquire("user:7")
    second = await slots.acquire("user:7")
    print(first is not None, second is not None)  # True True
    print(await slots.acquire("user:7"))  # None
    print(await slots.acquire("user:8") is not None)  # True

    if first is not None:
        await slots.release(first)
    print(await slots.acquire("user:7") is not None)  # True


asyncio.run(main())
```

- `acquire(dono)` devolve o **token** do slot, ou `None` quando o dono já está
  no limite. Não espera.
- `release(token)` devolve aquele slot. Chamar duas vezes libera um só.
- O dono é um texto seu. Use formas diferentes para usuário e IP: `user:7`,
  `ip:198.51.100.7`.

`FakeAsyncRedis` é o dublê, para o exemplo rodar aqui. Em produção, passe
`redis.asyncio.Redis.from_url(url)`, com o extra `redis`.

## Do pedido ao worker

Quem aceita o pedido pega o slot. Quem faz o trabalho o devolve. O token viaja
com a tarefa:

```python
import asyncio

from fakeredis import FakeAsyncRedis

from tempest_workers.tasks import OwnerSlotLimiter, TaskQueue

tq: TaskQueue = TaskQueue.memory()
slots: OwnerSlotLimiter = OwnerSlotLimiter(FakeAsyncRedis(), limit=1, ttl_seconds=600)


@tq.task(name="report:export")
async def export(month: str, slot: str) -> str:
    """Build one report, keeping the slot while it runs."""
    async with slots.hold(slot):
        return f"report of {month}"


async def request_export(user_id: int, month: str) -> str:
    """Accept a report, or say why not."""
    slot = await slots.acquire(f"user:{user_id}")
    if slot is None:
        return "wait for the one that is running"
    try:
        handle = await export.enqueue(month, slot)
    except Exception:
        await slots.release(slot)
        raise
    return str((await handle.wait_result()).return_value)


async def main() -> None:
    """Ask for two reports, one after the other."""
    async with tq.lifespan():
        print(await request_export(7, "2026-11"))  # report of 2026-11
        print(await request_export(7, "2026-12"))  # report of 2026-12


asyncio.run(main())
```

`hold(token)` renova o slot enquanto o bloco roda, e devolve no fim, também
quando a função falha. O `except` cobre o caso em que a fila não aceitou a
tarefa: ninguém mais devolveria o slot.

!!! warning "Tarefa com retentativa"
    `hold` devolve o slot a cada falha, e a próxima tentativa roda sem ele. Se
    isso importa, chame `renew(token)` na tarefa e `release(token)` só na falha
    de vez, em [`tq.dead_letter`](tasks-reliability.md).

## Quando ninguém devolve

O worker morreu no meio. O slot dele acaba sozinho, `ttl_seconds` depois da
última renovação, e os outros slots do mesmo dono continuam como estavam.

Escolha `ttl_seconds` contando também a **espera na fila**: o slot começa
quando o pedido é aceito, e só é renovado quando o worker começa. Slot que
acabou não volta, porque outro job pode ter entrado no lugar. O job roda mesmo
assim, e `hold` avisa no log.

`tests/tasks/test_slots_live.py` mede isso num Redis 7: 200 pedidos de quatro
processos para 5 slots dão 5 aceitos, e uma máquina com o relógio uma hora
adiantado conta igual, porque a hora é a do servidor.

!!! note "Redis fora do ar"
    `acquire` levanta o erro do cliente. Aceitar o job sem contar ou recusá-lo
    é decisão do seu serviço.

## Num registro de jobs

Quem guarda os jobs numa tabela guarda o token na linha e chama `release`
quando o job termina. Anote a dependência como `SlotLimiter`, o `Protocol` com
`acquire`, `renew` e `release`: o teste passa um dublê, sem Redis.

!!! tip "O token fica no servidor"
    Ele contém o dono em texto. Não o mande para o navegador: use o id do job.

## Recapitulando

- `acquire(dono)` no pedido; `None` é a recusa.
- `async with slots.hold(token)` no worker: renova e devolve.
- `ttl_seconds` acima da espera na fila; slot esquecido acaba sozinho.
