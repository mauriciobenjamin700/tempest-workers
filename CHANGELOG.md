# Changelog

Todas as mudanças relevantes deste pacote. O formato segue o
[Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/) e o versionamento,
o [SemVer](https://semver.org/lang/pt-BR/).

## [Unreleased]

## [0.3.0] — 2026-12-26

### Adicionado

- `QueueBacklogProbe(history=True)`: passa cada leitura também ao
  `sink.record()`, para um rollup guardar média e máximo da fila por janela. O
  padrão continua só com gauges
  (`tests/tasks/test_backlog.py::TestRedisStreams::test_history_also_records_each_reading`).

### Alterado

- Os construtores e o `lifespan()` de `TaskQueue` e `MessageBroker` são anotados
  com `Self`: numa subclasse, o type-checker vê a subclasse, que é o que eles já
  devolviam (`tests/test_subclass_constructors.py`).

## [0.2.0] — 2026-12-26

### Adicionado

- `auto_connect=True` em `MessageBroker` (e nos construtores `rabbitmq`,
  `redis`, `kafka`, `kafka_from_settings` e `nats`) e em `AsyncQueueManager`: o
  primeiro `publish` conecta, publicações simultâneas abrem uma conexão só, e
  publicar de outro event loop larga a conexão antiga e abre outra. Desligado
  por padrão ([tempest-fastapi-sdk#1210](https://github.com/mauriciobenjamin700/tempest-fastapi-sdk/issues/1210),
  `tests/queue/test_auto_connect_live.py`).
- `MessageBroker.reset()` e `AsyncQueueManager.reset()`: esquecem a conexão
  atual, com limite de tempo e sem levantar o erro dela, mesmo com o event loop
  dela já fechado.
- `OwnerSlotLimiter`: limite de jobs por dono no Redis, com um token por slot,
  que expira sozinho pelo relógio do servidor; `renew` e `hold` para o job mais
  longo que o prazo. `SlotLimiter` é o `Protocol` para um registro de jobs
  depender ([tempest-fastapi-sdk#1218](https://github.com/mauriciobenjamin700/tempest-fastapi-sdk/issues/1218),
  `tests/tasks/test_slots_live.py`).

### Alterado

- Chamadas simultâneas de `connect()` abrem uma conexão só: a segunda espera a
  primeira (`test_concurrent_connects_start_once`).

### Corrigido

- O loop do agendador que morre aparece no log, em nível `ERROR`, pelo logger
  `tempest_common.lifecycle`. Antes nada era dito, e `disconnect()` descartava o
  erro (`tests/tasks/test_scheduler_resilience.py::TestALoopThatDies`).
- A réplica cujo loop morreu devolve a marca de quem agenda e a pede de novo.
  Antes ela renovava a marca para sempre, e réplica nenhuma agendava.
- As exceções que a marca do agendador põe no log passam por `safe_exc_info`: o
  valor que o pydantic recusou não aparece mais.

## [0.1.0] — 2026-12-25

Primeira versão. O código saiu do `tempest-fastapi-sdk`
([#1236](https://github.com/mauriciobenjamin700/tempest-fastapi-sdk/issues/1236)),
com os mesmos nomes públicos.

### Adicionado

- `tempest_workers.queue`: o `tempest_fastapi_sdk.queue` inteiro, mais
  `KafkaSettingsLike`, o `Protocol` que `MessageBroker.kafka_from_settings`
  recebe no lugar do `KafkaSettings` do SDK.
- `tempest_workers.tasks`: o `tempest_fastapi_sdk.tasks` sem o que depende de
  SQLAlchemy (`jobs.py`, `dead_letter.py` e os nomes deles ficaram no SDK).
- `tempest_workers.alerts`: `AlertingDeadLetterSink`, `dead_letter_alert` e as
  constantes e funções que ele usa.
- Um extra por transporte (`queue`, `queue-kafka`, `queue-nats`,
  `queue-redis`, `tasks`, `tasks-redis`), mais `redis`, `prometheus`, `otel` e
  `all`. Nenhum subpacote carrega a biblioteca de um extra ao ser importado
  (`tests/test_import_surface.py`).

### Diferente do SDK

- Os loggers se chamam `tempest_workers.*`, e os erros de extra ausente citam
  `tempest-workers[...]`.
- Os managers herdam de `AsyncResourceLifecycle` (`tempest-common`), sem o
  `.lifespan_dependency` do FastAPI.
- O `redact_exception` padrão do alerta é o `safe_exc_info` do
  `tempest-common`: cobre `pydantic.ValidationError`, e erro de driver de banco
  só depois de `register_exception_describer`.
- `AsyncTaskScheduler` ganhou `manage_broker=False`, para usar um broker que
  outro manager do mesmo processo já abre e fecha.
- `MessageBroker.deduplicate` ganhou `claim_ttl_seconds=60`, e os dois stores,
  `renew()` (`RenewableDedupStore`): o worker renova a marca da mensagem
  enquanto o handler roda, e a cópia que chega nesse intervalo espera o
  desfecho.
- A store de `deduplicate()` que não responde não descarta mensagem: o worker
  pede a marca de novo até ela responder, sem confirmar a mensagem, e só avisa
  no log quando o handler terminou e o "feito" não pôde ser gravado. No SDK as
  duas falhas contavam como falha do handler.
- `RedisSchedulerLock` que não responde não encerra a eleição do agendador:
  quem agenda para quando não consegue renovar a marca, e a eleição continua
  quando o Redis volta.
- `TaskQueue.lifespan(scheduler=True)` renova a marca pelo `ttl_seconds` do
  `scheduler_lock` quando ele é menor que `lease_ttl_seconds`. No SDK a marca
  vencia entre duas renovações, e duas réplicas agendavam.
- No Kafka e no NATS, o rótulo `channel` das métricas, o nome do span e o canal
  do dead letter são o tópico e o subject. `messaging.system` é o transporte da
  mensagem.
- `MessageBroker.dead_letter` chama o sink em cada falha no Kafka, no NATS e no
  Redis, que não contam falhas na mensagem. Com `NACK_ON_ERROR` no RabbitMQ, no
  Kafka e no JetStream a mensagem volta sozinha, e ele não é chamado.
- Mensagem esgotada que nenhuma fila morta recebeu (`Basic.Return`) continua na
  cadeia de `retry_queues`, com um erro no log, em vez de ser confirmada.
- `enable_tracing()` ignora o `traceparent` que não é texto e o id de requisição
  que não é texto, tem caractere de controle ou passa de 1024 caracteres, em vez
  de falhar a mensagem ou repassar o id. Um id não passa mais para a mensagem
  seguinte quando o span não abre.
- O span do consumo e o log de mensagem ilegível passam a exceção pelo
  `safe_exc_info`: o valor que o pydantic recusou não aparece mais. O span grava
  a exceção uma vez, e não duas. O id da mensagem aparece no log entre aspas, com
  a quebra de linha escapada, e `TASKIQ_BROKER_URL` sem esquema dá um erro que
  não mostra a senha.
- `QueueMetrics`: o handler cancelado conta como `cancelled`, e não como `ok`; a
  cópia que esperou e foi pulada conta como `duplicate`; o tempo de espera não
  entra na duração; e hora de `publish` negativa não entra no atraso.
- `DeadLetter.task_id` é o `message_id` do `publish` também no Kafka, e não o
  deslocamento do registro.
- `TaskQueue.dead_letter` olha quem vai repetir a chamada, e não só as labels
  dela: chama o sink quando nenhum middleware de retentativa está instalado e
  quando a exceção está fora de `types_of_exceptions`. `NoResultError`, que é o
  que `Context.requeue()` levanta, não é falha.
- `TaskMetrics` classifica cada execução pela exceção que a tarefa levantou: a
  tentativa que estoura o tempo e será repetida conta como erro (`error` no
  Prometheus, `timeout` no `MetricSink`), e
  `Context.requeue()` não conta como erro.
- Label ilegível não prende a mensagem: `tempest_enqueued_at` e
  `tempest_scheduled_for` grandes demais para um `float` contam como ausentes, e
  `_retries` e `max_retries` que não são número voltam ao padrão. No SDK a
  exceção no middleware deixava a mensagem sem confirmação, e dez delas paravam o
  worker do RabbitMQ.
- `connect()` que falha ou é cancelado fecha o que abriu antes de repassar o
  erro, em `MessageBroker`, `AsyncQueueManager`, `TaskQueue`,
  `AsyncTaskBrokerManager` e `AsyncTaskScheduler`. Chamar de novo recomeça do
  zero, então o serviço pode repetir a chamada até o servidor subir.
- A docstring de `install_undeliverable_guard` descreve o taskiq 0.13.0, que
  passou a confirmar sozinho a mensagem que o worker não sabe executar
  (`tests/tasks/test_undeliverable.py::TestReceiverAlone`, rodado no 0.12.6 e
  no 0.13.0).
