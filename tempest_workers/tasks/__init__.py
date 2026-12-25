"""TaskIQ-backed background task primitives.

Imports the optional ``taskiq`` package lazily so this package stays
importable when the ``[tasks]`` extra is not installed.

``TaskQueue`` is the recommended typed facade (tasks + scheduler folded
into one object); ``AsyncTaskBrokerManager`` / ``AsyncTaskScheduler`` are
the older lifecycle-only wrappers, kept for backward compatibility. The
``cron`` helpers (``CronEnum`` / ``CronOffsetEnum`` / ``WeekdayEnum`` + builder
functions) have no third-party dependency and import without the extra.
"""

from tempest_workers.tasks._queue_scheduling import RollupLike as RollupLike
from tempest_workers.tasks.backlog import BACKLOG_KEY as BACKLOG_KEY
from tempest_workers.tasks.backlog import (
    DEFAULT_BACKLOG_INTERVAL_SECONDS as DEFAULT_BACKLOG_INTERVAL_SECONDS,
)
from tempest_workers.tasks.backlog import OLDEST_AGE_KEY as OLDEST_AGE_KEY
from tempest_workers.tasks.backlog import PENDING_KEY as PENDING_KEY
from tempest_workers.tasks.backlog import (
    QueueBacklogProbe as QueueBacklogProbe,
)
from tempest_workers.tasks.backlog import (
    QueueBacklogSample as QueueBacklogSample,
)
from tempest_workers.tasks.by_name import enqueue_by_name as enqueue_by_name
from tempest_workers.tasks.cancellation import (
    DEFAULT_POLL_SECONDS as DEFAULT_POLL_SECONDS,
)
from tempest_workers.tasks.cancellation import (
    StageInterruptedError as StageInterruptedError,
)
from tempest_workers.tasks.cancellation import (
    run_cancellable as run_cancellable,
)
from tempest_workers.tasks.consumer_cleanup import (
    DEFAULT_CONSUMER_CLEANUP_INTERVAL as DEFAULT_CONSUMER_CLEANUP_INTERVAL,
)
from tempest_workers.tasks.consumer_cleanup import (
    DEFAULT_STALE_CONSUMER_IDLE as DEFAULT_STALE_CONSUMER_IDLE,
)
from tempest_workers.tasks.cron import (
    CronEnum as CronEnum,
)
from tempest_workers.tasks.cron import (
    CronOffsetEnum as CronOffsetEnum,
)
from tempest_workers.tasks.cron import (
    WeekdayEnum as WeekdayEnum,
)
from tempest_workers.tasks.cron import (
    daily as daily,
)
from tempest_workers.tasks.cron import (
    every_minute as every_minute,
)
from tempest_workers.tasks.cron import (
    every_n_minutes as every_n_minutes,
)
from tempest_workers.tasks.cron import (
    hourly as hourly,
)
from tempest_workers.tasks.cron import (
    monthly as monthly,
)
from tempest_workers.tasks.cron import (
    normalize_cron_offset as normalize_cron_offset,
)
from tempest_workers.tasks.cron import (
    normalize_schedule as normalize_schedule,
)
from tempest_workers.tasks.cron import (
    validate_cron as validate_cron,
)
from tempest_workers.tasks.cron import (
    weekdays as weekdays,
)
from tempest_workers.tasks.cron import (
    weekends as weekends,
)
from tempest_workers.tasks.cron import (
    weekly as weekly,
)
from tempest_workers.tasks.heartbeat import (
    DEFAULT_HEARTBEAT_EVERY as DEFAULT_HEARTBEAT_EVERY,
)
from tempest_workers.tasks.heartbeat import (
    HEARTBEAT_FILE_MODE as HEARTBEAT_FILE_MODE,
)
from tempest_workers.tasks.heartbeat import (
    HEARTBEAT_FUTURE_TOLERANCE_SECONDS as HEARTBEAT_FUTURE_TOLERANCE_SECONDS,
)
from tempest_workers.tasks.heartbeat import (
    HEARTBEAT_SCHEDULE_ID as HEARTBEAT_SCHEDULE_ID,
)
from tempest_workers.tasks.heartbeat import (
    HEARTBEAT_TASK_NAME as HEARTBEAT_TASK_NAME,
)
from tempest_workers.tasks.heartbeat import (
    HeartbeatLoop as HeartbeatLoop,
)
from tempest_workers.tasks.heartbeat import (
    HeartbeatWriter as HeartbeatWriter,
)
from tempest_workers.tasks.heartbeat import (
    heartbeat_age as heartbeat_age,
)
from tempest_workers.tasks.heartbeat import (
    is_heartbeat_fresh as is_heartbeat_fresh,
)
from tempest_workers.tasks.heartbeat import (
    read_heartbeat as read_heartbeat,
)
from tempest_workers.tasks.heartbeat import (
    validate_max_age as validate_max_age,
)
from tempest_workers.tasks.heartbeat import (
    write_heartbeat as write_heartbeat,
)
from tempest_workers.tasks.lock import (
    DEFAULT_LOCK_NAME as DEFAULT_LOCK_NAME,
)
from tempest_workers.tasks.lock import (
    DEFAULT_LOCK_TTL_SECONDS as DEFAULT_LOCK_TTL_SECONDS,
)
from tempest_workers.tasks.lock import (
    RedisLockClient as RedisLockClient,
)
from tempest_workers.tasks.lock import (
    RedisLockHandle as RedisLockHandle,
)
from tempest_workers.tasks.lock import (
    RedisSchedulerLock as RedisSchedulerLock,
)
from tempest_workers.tasks.lock import (
    SchedulerLock as SchedulerLock,
)
from tempest_workers.tasks.manager import (
    AsyncTaskBrokerManager as AsyncTaskBrokerManager,
)
from tempest_workers.tasks.observability import (
    ENQUEUED_AT_LABEL as ENQUEUED_AT_LABEL,
)
from tempest_workers.tasks.observability import (
    SCHEDULED_FOR_LABEL as SCHEDULED_FOR_LABEL,
)
from tempest_workers.tasks.observability import (
    DeadLetter as DeadLetter,
)
from tempest_workers.tasks.observability import (
    DeadLetterSink as DeadLetterSink,
)
from tempest_workers.tasks.observability import (
    RetryLabelsDict as RetryLabelsDict,
)
from tempest_workers.tasks.observability import (
    RetryPolicy as RetryPolicy,
)
from tempest_workers.tasks.observability import (
    TaskMetrics as TaskMetrics,
)
from tempest_workers.tasks.observability import (
    make_dead_letter_middleware as make_dead_letter_middleware,
)
from tempest_workers.tasks.observability import (
    make_registered_labels_middleware as make_registered_labels_middleware,
)
from tempest_workers.tasks.oop import TaskBinding as TaskBinding
from tempest_workers.tasks.oop import TaskDef as TaskDef
from tempest_workers.tasks.oop import task_method as task_method
from tempest_workers.tasks.progress import Phase as Phase
from tempest_workers.tasks.progress import PhasePlan as PhasePlan
from tempest_workers.tasks.progress import ProgressSink as ProgressSink
from tempest_workers.tasks.progress import ProgressTracker as ProgressTracker
from tempest_workers.tasks.queue import (
    DEFAULT_RESULT_PREFIX as DEFAULT_RESULT_PREFIX,
)
from tempest_workers.tasks.queue import (
    DEFAULT_RESULT_SERIALIZER as DEFAULT_RESULT_SERIALIZER,
)
from tempest_workers.tasks.queue import (
    DEFAULT_RESULT_TTL_SECONDS as DEFAULT_RESULT_TTL_SECONDS,
)
from tempest_workers.tasks.queue import Hook as Hook
from tempest_workers.tasks.queue import LifecycleResource as LifecycleResource
from tempest_workers.tasks.queue import LifecycleScope as LifecycleScope
from tempest_workers.tasks.queue import ResultSerializer as ResultSerializer
from tempest_workers.tasks.queue import Task as Task
from tempest_workers.tasks.queue import (
    TaskIQSettingsLike as TaskIQSettingsLike,
)
from tempest_workers.tasks.queue import TaskQueue as TaskQueue
from tempest_workers.tasks.scheduler import AsyncTaskScheduler as AsyncTaskScheduler
from tempest_workers.tasks.slots import DEFAULT_SLOT_PREFIX as DEFAULT_SLOT_PREFIX
from tempest_workers.tasks.slots import OwnerSlotLimiter as OwnerSlotLimiter
from tempest_workers.tasks.slots import RedisSlotClient as RedisSlotClient
from tempest_workers.tasks.slots import SlotLimiter as SlotLimiter
from tempest_workers.tasks.stages import (
    RUNNING_STAGE_STATUSES as RUNNING_STAGE_STATUSES,
)
from tempest_workers.tasks.stages import (
    TERMINAL_STAGE_STATUSES as TERMINAL_STAGE_STATUSES,
)
from tempest_workers.tasks.stages import StageColumns as StageColumns
from tempest_workers.tasks.stages import StageMap as StageMap
from tempest_workers.tasks.stages import StageStatusEnum as StageStatusEnum
from tempest_workers.tasks.undeliverable import (
    UnknownTaskError as UnknownTaskError,
)
from tempest_workers.tasks.undeliverable import (
    install_undeliverable_guard as install_undeliverable_guard,
)

__all__: list[str] = [
    "BACKLOG_KEY",
    "DEFAULT_BACKLOG_INTERVAL_SECONDS",
    "DEFAULT_CONSUMER_CLEANUP_INTERVAL",
    "DEFAULT_HEARTBEAT_EVERY",
    "DEFAULT_LOCK_NAME",
    "DEFAULT_LOCK_TTL_SECONDS",
    "DEFAULT_POLL_SECONDS",
    "DEFAULT_RESULT_PREFIX",
    "DEFAULT_RESULT_SERIALIZER",
    "DEFAULT_RESULT_TTL_SECONDS",
    "DEFAULT_SLOT_PREFIX",
    "DEFAULT_STALE_CONSUMER_IDLE",
    "ENQUEUED_AT_LABEL",
    "HEARTBEAT_FILE_MODE",
    "HEARTBEAT_FUTURE_TOLERANCE_SECONDS",
    "HEARTBEAT_SCHEDULE_ID",
    "HEARTBEAT_TASK_NAME",
    "OLDEST_AGE_KEY",
    "PENDING_KEY",
    "RUNNING_STAGE_STATUSES",
    "SCHEDULED_FOR_LABEL",
    "TERMINAL_STAGE_STATUSES",
    "AsyncTaskBrokerManager",
    "AsyncTaskScheduler",
    "CronEnum",
    "CronOffsetEnum",
    "DeadLetter",
    "DeadLetterSink",
    "HeartbeatLoop",
    "HeartbeatWriter",
    "Hook",
    "LifecycleResource",
    "LifecycleScope",
    "OwnerSlotLimiter",
    "Phase",
    "PhasePlan",
    "ProgressSink",
    "ProgressTracker",
    "QueueBacklogProbe",
    "QueueBacklogSample",
    "RedisLockClient",
    "RedisLockHandle",
    "RedisSchedulerLock",
    "RedisSlotClient",
    "ResultSerializer",
    "RetryLabelsDict",
    "RetryPolicy",
    "RollupLike",
    "SchedulerLock",
    "SlotLimiter",
    "StageColumns",
    "StageInterruptedError",
    "StageMap",
    "StageStatusEnum",
    "Task",
    "TaskBinding",
    "TaskDef",
    "TaskIQSettingsLike",
    "TaskMetrics",
    "TaskQueue",
    "UnknownTaskError",
    "WeekdayEnum",
    "daily",
    "enqueue_by_name",
    "every_minute",
    "every_n_minutes",
    "heartbeat_age",
    "hourly",
    "install_undeliverable_guard",
    "is_heartbeat_fresh",
    "make_dead_letter_middleware",
    "make_registered_labels_middleware",
    "monthly",
    "normalize_cron_offset",
    "normalize_schedule",
    "read_heartbeat",
    "run_cancellable",
    "task_method",
    "validate_cron",
    "validate_max_age",
    "weekdays",
    "weekends",
    "weekly",
    "write_heartbeat",
]
