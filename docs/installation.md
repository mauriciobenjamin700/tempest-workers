---
description: "Como instalar o tempest-workers, qual extra cada transporte pede e como conferir que nenhum framework veio junto."
---

# Instalação

```bash
uv add "tempest-workers[queue,tasks]"
```

Python 3.12 ou mais novo. A base depende de `pydantic` e `tempest-common`; cada
transporte é um extra:

| Extra | Instala | Para |
| --- | --- | --- |
| `queue` | `faststream[rabbit]` | `MessageBroker.rabbitmq` |
| `queue-kafka` | `faststream[kafka]`, `aiokafka` | `MessageBroker.kafka` |
| `queue-nats` | `faststream[nats]` | `MessageBroker.nats` |
| `queue-redis` | `faststream[redis]` | `MessageBroker.redis` |
| `tasks` | `taskiq`, `taskiq-aio-pika` | `TaskQueue.rabbitmq`, `TaskQueue.memory` |
| `tasks-redis` | `taskiq`, `taskiq-redis` | `TaskQueue.redis` |
| `redis` | `redis` | `RedisSchedulerLock.from_url` |
| `prometheus` | `prometheus-client` | `TaskMetrics`, `QueueMetrics` |
| `otel` | `opentelemetry-api` | contexto de trace nas mensagens |
| `all` | tudo acima | |

Chamar um construtor sem o extra levanta `ImportError` com o comando de
instalação.

## Conferindo

```python
import sys

import tempest_workers.queue
import tempest_workers.tasks

print(sorted({"fastapi", "sqlalchemy", "faststream", "taskiq"} & set(sys.modules)))  # []
```

Os subpacotes importam sem extra nenhum: a biblioteca do transporte só entra
quando você chama o construtor dela.

## Recapitulando

- Instale o extra do transporte que você usa, e só ele.
- Nenhum framework web vem junto.
