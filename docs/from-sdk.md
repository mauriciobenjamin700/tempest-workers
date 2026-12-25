---
description: "O que saiu do tempest-fastapi-sdk para o tempest-workers, o que ficou lá e o que muda no comportamento."
---

# Vindo do tempest-fastapi-sdk

Os nomes são os mesmos; muda o pacote:

| Antes | Agora |
| --- | --- |
| `tempest_fastapi_sdk.queue` | `tempest_workers.queue` |
| `tempest_fastapi_sdk.tasks` | `tempest_workers.tasks` |
| `tempest_fastapi_sdk.alerts.AlertingDeadLetterSink` | `tempest_workers.alerts` |

## O que ficou no SDK

- `JobStore`, `BaseJobModel`, `make_job_model` e o resto de `tasks/jobs.py`.
- `DbDeadLetterSink`, `BaseDeadLetterModel` e as telas de admin, com o `TaskInfo`
  e o `task_inventory` que elas usam.
- `TaskIQSettings` e `KafkaSettings`. Aqui `from_settings` e
  `kafka_from_settings` aceitam qualquer objeto com os mesmos campos
  (`TaskIQSettingsLike`, `KafkaSettingsLike`). As checagens desses mixins ficaram
  com eles: com um objeto seu, `TASKIQ_BROKER_URL` vazia em produção não impede o
  serviço de subir, e as tarefas rodam na memória do processo, com um aviso no
  log. TLS e SASL do Kafka também não são conferidos. Num serviço que usa o SDK,
  continue passando as classes dele.
- `.lifespan_dependency`, o atalho do FastAPI. Aqui use `lifespan()`.

## O que muda nas filas

Em relação ao `tempest-fastapi-sdk` 1.9.0:

- **A cópia espera.** Com `deduplicate()`, a cópia que chega enquanto a primeira
  entrega ainda roda espera o desfecho dela, em vez de levantar
  `ConcurrentDeliveryError`. Enquanto espera, ela ocupa uma vaga do `prefetch`.
- **`claim_ttl_seconds=60`** é novo em `deduplicate()`: quanto tempo a marca de
  uma mensagem em andamento vale sem ser renovada. O worker a renova, e por isso
  o cliente do `RedisDedupStore` precisa do comando `EVAL`. Uma store sua que
  não tenha `renew()` continua levantando `ConcurrentDeliveryError`
  ([Entrega repetida](recipes/dedup.md#mais-de-uma-replica)).
- **Uma função que trava o laço de eventos por mais de 60 segundos** perde a
  marca, e a cópia roda ao mesmo tempo. No SDK a marca durava 24 horas. Mude o
  limite com `claim_ttl_seconds`.
- **Ao migrar, dê outro `prefix` à store.** A marca que um worker do SDK deixou
  ao morrer vale 24 horas, e a cópia esperaria tudo isso. Com
  `RedisDedupStore(client, prefix="billing:dedup:")` ela roda na hora. O preço: o
  que o SDK marcou como feito também não é visto, e uma cópia dessas roda de novo
  (`test_a_mark_left_by_the_sdk_waits_for_another_prefix`).
- **Redis da deduplicação fora do ar não descarta mensagem.** Ela espera o Redis
  voltar. No SDK, cada uma contava como falha da função, e ia para a fila morta
  ou sumia ([Entrega repetida](recipes/dedup.md#mais-de-uma-replica)).
- **`dead_letter(destino)` vale nos quatro transportes.** No Kafka, no NATS e no
  Redis o destino é chamado em cada falha
  ([Retentativa e fila morta](recipes/topology.md#fora-do-rabbitmq)).
- **Com `NACK_ON_ERROR` no RabbitMQ, o destino não é mais chamado.** A mensagem
  volta na hora, então nenhuma falha é a última. No SDK ele era chamado a cada
  volta: 3297 vezes em 2 segundos, numa medição.
- **Fila morta apagada não perde mensagem.** Ela continua na cadeia de
  `retry_queues`, com um erro no log. No SDK ela era confirmada sem estar em fila
  nenhuma ([Retentativa e fila morta](recipes/topology.md#tentar-de-novo-com-espera)).
- **Os nomes nas métricas e nos traces.** No Kafka e no NATS, o rótulo `channel`
  e o nome do span são o tópico e o subject
  (`tests/queue/test_kafka_nats_channel.py`). `messaging.system` diz qual é o
  transporte (`tests/queue/test_tracing.py`). Confira os seus painéis.
- **Cabeçalho ilegível não derruba a mensagem.** Com `enable_tracing()`, um
  `traceparent` que não é texto é ignorado. O id da requisição também, quando não
  é texto, tem quebra de linha ou outro caractere de controle, ou passa de 1024
  caracteres. No SDK a função nem rodava, ou recebia o id como veio
  (`tests/queue/test_tracing.py`).
- **`status` novo em `queue_messages_total`.** O handler interrompido pelo
  desligamento conta como `cancelled`, e não mais como `ok`. `duplicate` é a
  cópia que esperou e foi pulada
  ([Medir o consumo](queue.md#medir-o-consumo)).

## O que muda nas tarefas

- **`AsyncTaskScheduler(broker, manage_broker=False)`** usa um broker que outro
  manager do processo já abre e fecha. `tq.lifespan(scheduler=True)` faz isso
  sozinho: o broker abre e fecha uma vez, e cada `on_startup` roda uma vez
  (`tests/tasks/test_scheduler_resilience.py`).
- **O agendador para quando não alcança o Redis** em que guarda a marca de quem
  envia, e volta sozinho com ele
  ([Tarefas periódicas](recipes/periodic.md#duas-replicas)).
- **`ttl_seconds` menor no seu `RedisSchedulerLock` basta.** A renovação passa a
  acompanhá-lo. No SDK era preciso baixar também o `lease_ttl_seconds`, ou duas
  réplicas enviavam ao mesmo tempo (`tests/tasks/test_scheduler_lease.py`).
- **`dead_letter(destino)` olha quem vai repetir a chamada.** Uma tarefa com
  `RetryPolicy`, sem `enable_retries()`, chega ao destino na primeira falha
  ([Confiabilidade das tarefas](recipes/tasks-reliability.md)).
- **O que `TaskMetrics` conta como erro.** Cada tentativa que estoura o tempo
  conta, mesmo a que será repetida: `error` no Prometheus e `timeout` no
  `MetricSink`. `Context.requeue()` não é erro
  (`tests/tasks/test_observability.py`).
- **Label ilegível não prende a mensagem.** Um horário ou uma contagem que não dá
  para ler conta como ausente. No SDK, dez mensagens assim paravam o worker do
  RabbitMQ (`tests/tasks/test_corrupted_labels.py`).

## O que muda nos dois

- **`connect()` pode ser repetido.** Se ele falha, fecha o que abriu e repassa o
  erro. Chamar de novo recomeça do zero, até o servidor subir
  (`tests/queue/test_failed_connect_live.py`).
- **Valor recusado não sai no trace nem no log.** O erro do pydantic cita o valor
  que recusou. O span do consumo e o aviso de mensagem ilegível agora mostram só
  o campo e o motivo (`tests/queue/test_tracing.py`,
  `tests/tasks/test_undeliverable.py`). O destino do `dead_letter` continua
  recebendo a exceção inteira.
- Os loggers se chamam `tempest_workers.queue`, `tempest_workers.tasks` e
  `tempest_workers.alerts`.
- `redact_exception` do alerta usa `safe_exc_info` do `tempest-common` por
  padrão: veja o aviso em [alertas](alerts.md).
