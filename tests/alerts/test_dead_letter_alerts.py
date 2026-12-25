"""Tests for the worker alert: a task or a consumer that failed terminally (#1053).

The end-to-end cases go through a real ``TaskQueue`` over TaskIQ's in-memory
broker and a real ``MessageBroker`` over FastStream's ``TestRabbitBroker``,
because the alert rides the dead-letter middleware and that is the path a
service gets.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

import pytest
from faststream.rabbit import RabbitBroker, TestRabbitBroker
from pydantic import BaseModel, Field, ValidationError
from taskiq import InMemoryBroker
from tempest_common.alerts import (
    AlertNotifier,
    AlertSchema,
    AlertSourceEnum,
    EmailAlertChannel,
)
from tempest_common.testing import FakeEmailUtils

from tempest_workers.alerts import (
    UNNAMED_DEAD_LETTER,
    AlertingDeadLetterSink,
    dead_letter_alert,
)
from tempest_workers.queue import MessageBroker
from tempest_workers.tasks import DeadLetter, TaskQueue

SECRET_MESSAGE: str = "falhou para ana@example.com token=abc123secret"


class MemorySink:
    """A dead-letter sink that keeps the records in a list.

    Attributes:
        rows (list[DeadLetter]): What was stored, in order.
    """

    def __init__(self) -> None:
        """Start empty."""
        self.rows: list[DeadLetter] = []

    async def __call__(self, dead_letter: DeadLetter, /) -> None:
        """Keep ``dead_letter``.

        Args:
            dead_letter (DeadLetter): The terminal failure.
        """
        self.rows.append(dead_letter)


async def _recipients() -> Sequence[str]:
    """Answer the one address every alert goes to.

    Returns:
        Sequence[str]: The address.
    """
    return ["ops@example.test"]


def _notifier(mailer: FakeEmailUtils, *, max_per_window: int = 20) -> AlertNotifier:
    """Build a notifier that e-mails ``mailer``.

    Args:
        mailer (FakeEmailUtils): Collects the alerts.
        max_per_window (int): Ceiling per source.

    Returns:
        AlertNotifier: The notifier.
    """
    return AlertNotifier(
        EmailAlertChannel(mailer),
        _recipients,
        max_per_window=max_per_window,
    )


def _failed(name: str = "jobs:fail", message: str = SECRET_MESSAGE) -> DeadLetter:
    """Build a dead letter whose exception carries a real traceback.

    Args:
        name (str): Task name.
        message (str): Exception message.

    Returns:
        DeadLetter: The record.
    """
    try:
        raise RuntimeError(message)
    except RuntimeError as exc:
        return DeadLetter(
            task_name=name,
            task_id="t-1",
            exception=exc,
            retries=3,
            args=["ana@example.com"],
            kwargs={"content": "texto do aluno"},
        )


class TestDeadLetterAlert:
    """What :func:`dead_letter_alert` puts in, and what it leaves out."""

    def test_task_title_fingerprint_and_details(self) -> None:
        """A task alert names the task, the id, the attempts and the type."""
        alert = dead_letter_alert(_failed())
        assert alert.source == AlertSourceEnum.TASK_FAILURE
        assert alert.title == "Task jobs:fail failed: RuntimeError"
        assert alert.details == {
            "task_name": "jobs:fail",
            "task_id": "t-1",
            "retries": "3",
            "exception": "RuntimeError",
        }
        assert alert.traceback
        assert alert.traceback[-1].endswith(" in _failed")

    def test_consumer_labels_channel_and_message_id(self) -> None:
        """A consumer alert reads ``task_name`` as the channel."""
        alert = dead_letter_alert(
            _failed("orders.paid"), source=AlertSourceEnum.CONSUMER_FAILURE
        )
        assert alert.title == "Consumer orders.paid failed: RuntimeError"
        assert alert.details["channel"] == "orders.paid"
        assert alert.details["message_id"] == "t-1"

    def test_the_fingerprint_splits_by_source_name_and_type(self) -> None:
        """Same task + type deduplicates; another task or source does not."""
        same = dead_letter_alert(_failed(message="other text")).fingerprint
        assert dead_letter_alert(_failed()).fingerprint == same
        assert dead_letter_alert(_failed("jobs:other")).fingerprint != same
        consumer = dead_letter_alert(
            _failed(), source=AlertSourceEnum.CONSUMER_FAILURE
        ).fingerprint
        assert consumer != same

    def test_the_message_is_redacted_and_arguments_stay_out(self) -> None:
        """No e-mail, no token, no argument, no body in the alert."""
        text = dead_letter_alert(_failed()).model_dump_json()
        assert "ana@example.com" not in text
        assert "abc123secret" not in text
        assert "texto do aluno" not in text

    def test_a_validation_error_does_not_quote_the_refused_value(self) -> None:
        """``str(ValidationError)`` prints the input; the alert does not."""

        class Login(BaseModel):
            """A schema that refuses the value below."""

            password: str = Field(max_length=5)

        with pytest.raises(ValidationError) as caught:
            Login(password="hunter2-is-too-long")
        alert = dead_letter_alert(
            DeadLetter(task_name="t", task_id="1", exception=caught.value, retries=0)
        )
        assert "hunter2" in str(caught.value)
        assert "hunter2" not in alert.model_dump_json()

    def test_an_unnamed_dead_letter_still_alerts(self) -> None:
        """An undecodable message has no task name; the label stands in."""
        alert = dead_letter_alert(
            DeadLetter(task_name="", task_id="", exception=ValueError("x"), retries=0)
        )
        assert UNNAMED_DEAD_LETTER in alert.title
        assert alert.details["task_id"] == "-"

    def test_a_request_source_is_refused(self) -> None:
        """The API and app sources are not a dead letter's."""
        with pytest.raises(ValueError, match="TASK_FAILURE or CONSUMER_FAILURE"):
            dead_letter_alert(_failed(), source=AlertSourceEnum.API_SERVER_ERROR)
        with pytest.raises(ValueError, match="TASK_FAILURE or CONSUMER_FAILURE"):
            AlertingDeadLetterSink(
                _notifier(FakeEmailUtils()), source=AlertSourceEnum.APP_ERROR
            )


class TestTaskPath:
    """A real task that exhausts its attempts."""

    async def test_one_mail_per_fingerprint_and_the_row_is_written(self) -> None:
        """Three failures of one task: three rows, one e-mail, no secret."""
        mailer = FakeEmailUtils()
        store = MemorySink()
        tq = TaskQueue(InMemoryBroker())
        tq.dead_letter(
            AlertingDeadLetterSink(
                _notifier(mailer),
                source=AlertSourceEnum.TASK_FAILURE,
                inner=store,
            )
        )

        @tq.task(name="jobs:fail")
        async def fail(email: str) -> None:
            """Fail with personal data in the message.

            Args:
                email (str): Goes into the message.

            Raises:
                RuntimeError: Always.
            """
            raise RuntimeError(f"falhou para {email} token=abc123secret")

        await tq.connect()
        for _ in range(3):
            await (await fail.enqueue("ana@example.com")).wait_result()
        await tq.disconnect()

        assert len(store.rows) == 3
        assert len(mailer.outbox) == 1
        sent = mailer.outbox[0]
        assert sent.subject == "[ALERT] Task jobs:fail failed: RuntimeError"
        assert "ana@example.com" not in sent.subject + sent.body
        assert "abc123secret" not in sent.subject + sent.body
        assert "in fail" in sent.body

    async def test_a_task_flood_cannot_silence_an_api_alert(self) -> None:
        """Twenty task failures spend the task ceiling, not the API's."""
        mailer = FakeEmailUtils()
        notifier = _notifier(mailer, max_per_window=3)
        sink = AlertingDeadLetterSink(notifier)
        for index in range(20):
            await sink(_failed(f"jobs:{index}"))
        delivered = await notifier.notify(
            AlertSchema(
                source=AlertSourceEnum.API_SERVER_ERROR,
                fingerprint="api-500",
                title="500 GET /x: RuntimeError",
                summary="boom",
            )
        )
        assert delivered is True
        assert len(mailer.outbox) == 4


class TestConsumerPath:
    """A real FastStream consumer that fails terminally."""

    async def test_consumer_failure_alerts_and_is_stored(self) -> None:
        """One terminal failure: one row, one e-mail, no body, no secret.

        ``TestRabbitBroker`` hands the handler's exception back to
        ``publish``; a real broker settles the message instead.
        """
        mailer = FakeEmailUtils()
        store = MemorySink()
        broker = RabbitBroker("amqp://guest:guest@localhost:5672/")
        mq = MessageBroker(broker)
        mq.dead_letter(
            AlertingDeadLetterSink(
                _notifier(mailer),
                source=AlertSourceEnum.CONSUMER_FAILURE,
                inner=store,
            ),
            max_attempts=1,
        )
        handled = asyncio.Event()

        @mq.on("orders.paid")
        async def handle(event: dict[str, str]) -> None:
            """Fail with personal data in the message.

            Args:
                event (dict[str, str]): The event.

            Raises:
                RuntimeError: Always.
            """
            handled.set()
            raise RuntimeError(f"falhou para {event['email']} token=abc123secret")

        async with TestRabbitBroker(broker):
            await mq.connect()
            with pytest.raises(RuntimeError):
                await mq.publish("orders.paid", {"email": "ana@example.com"})
            await asyncio.wait_for(handled.wait(), timeout=1.0)
            await mq.disconnect()

        assert len(store.rows) == 1
        assert store.rows[0].task_name == "orders.paid"
        assert len(mailer.outbox) == 1
        sent = mailer.outbox[0]
        assert sent.subject.startswith("[ALERT] Consumer orders.paid failed")
        assert "source: consumer_failure" in sent.body
        assert "ana@example.com" not in sent.subject + sent.body
        assert "abc123secret" not in sent.subject + sent.body


class TestNeitherStepStopsTheOther:
    """Storing and alerting fail independently."""

    async def test_an_inner_failure_still_alerts_and_re_raises(self) -> None:
        """The row could not be written; the admin still hears of it."""
        mailer = FakeEmailUtils()

        async def broken(dead_letter: DeadLetter, /) -> None:
            """Fail to store.

            Args:
                dead_letter (DeadLetter): Ignored.

            Raises:
                ConnectionError: Always.
            """
            raise ConnectionError("db down")

        sink = AlertingDeadLetterSink(_notifier(mailer), inner=broken)
        with pytest.raises(ConnectionError):
            await sink(_failed())
        assert len(mailer.outbox) == 1

    async def test_a_mail_failure_still_writes_the_row(self) -> None:
        """The SMTP server is down; the row is written and nothing raises."""
        mailer = FakeEmailUtils()
        store = MemorySink()
        mailer.fail_next(ConnectionError("smtp down"))
        sink = AlertingDeadLetterSink(_notifier(mailer), inner=store)
        await sink(_failed())
        assert len(store.rows) == 1
        assert mailer.outbox == []
