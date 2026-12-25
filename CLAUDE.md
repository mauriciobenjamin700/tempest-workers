# CLAUDE.md — tempest-workers

Pacote PyPI público com o **`queue/` e o núcleo de `tasks/`** do
`tempest-fastapi-sdk`, sem framework web (issue #1236 do SDK). Segue as regras
do SDK (`CLAUDE.md`, `tests/CLAUDE.md` e `docs/CLAUDE.md` de lá) e o global.
Aqui fica só o que difere. Base: `tempest-common`.

## O que é diferente do SDK

- **Nenhum import de framework**, nem do próprio `tempest_fastapi_sdk`: a
  dependência aponta de lá para cá. Guard:
  `tests/test_no_framework_import_guard.py`.
- **Os nomes públicos são os do SDK**, e ele vai reexportar estes objetos.
  Renomear aqui quebra o SDK.
- **A raiz exporta só `__version__`.** Os nomes saem de
  `tempest_workers.queue`, `.tasks` e `.alerts`, um subpacote por import do
  SDK. Guard: `tests/test_import_surface.py`.
- **Extra é preguiçoso.** `faststream`, `taskiq`, `redis`,
  `prometheus_client` e `opentelemetry` só entram dentro de função.
- **Settings é `Protocol`** (`TaskIQSettingsLike`, `KafkaSettingsLike`). Os
  mixins ficam no SDK; `tests/_settings.py` tem os substitutos de teste.
- **O que é borda fica no SDK:** `tasks/jobs.py`, `tasks/dead_letter.py`,
  `LifespanDependencyMixin`, `cli/queue.py` e os alertas de HTTP.

## Privados que outro repositório lê

`tempest-rust-sdk/scripts/python_tasks_fixtures.py` importa
`tasks.observability._is_terminal_failure`, e `python_queue_fixtures.py`
importa `queue._broker_support._replay_route` e `_subscriber_ack_policy`.
Mudou um deles? Atualize lá.

## Testes

- `make check` não toca broker nenhum. `make test-docker` sobe RabbitMQ, Redis,
  Kafka e NATS (marker `docker`). Todo container sai de `tests/_containers.py`,
  com nome e porta próprios, e some mesmo se o pytest morrer.
- `fakeredis` é fixado em 2.42 ou mais novo porque
  `tests/tasks/test_scheduler_lease.py` troca o relógio de um módulo interno
  dele (`fakeredis._socket._base`).

## Release

Igual ao `tempest-common`, local: `make release VERSION=X.Y.Z SUBJECT="..."` →
push da `main` e da tag → `make publish VERSION=X.Y.Z` → `make docs-deploy`. O
token do PyPI é digitado no prompt ou chega pelo stdin, nunca exportado.
