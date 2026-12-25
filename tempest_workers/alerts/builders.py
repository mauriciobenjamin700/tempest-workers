"""Build the alert for a task or a consumer that failed terminally.

What goes in is decided here, and so is what stays out: never the ``args``,
the ``kwargs`` or the message body, because those are the user's data. The
exception message is scrubbed, with
:class:`~tempest_common.br.BrazilianRedactionPolicy` by default, and
``include_message=False`` leaves it out.
"""

from __future__ import annotations

import hashlib
import traceback as traceback_module
from collections.abc import Callable
from typing import TYPE_CHECKING, Final

from tempest_common.alerts import AlertSchema, AlertSourceEnum
from tempest_common.br import BrazilianRedactionPolicy
from tempest_common.redaction import RedactionPolicy, dotted_type_name, safe_exc_info

if TYPE_CHECKING:
    from tempest_workers.tasks.observability import DeadLetter

ALERT_SUMMARY_MAX_LENGTH: Final[int] = 2000
"""Longest summary an alert carries; a stack trace sent as message is cut."""

ALERT_TRACEBACK_MAX_FRAMES: Final[int] = 20
"""Frames kept from the innermost end of a traceback."""

UNNAMED_DEAD_LETTER: Final[str] = "<unknown>"
"""Name label when a dead letter carries no task name (an undecodable message)."""

OMITTED_MESSAGE: Final[str] = "Message omitted from this alert; read it in the log."
"""Summary of an alert built with ``include_message=False``."""

_DEFAULT_POLICY: Final[RedactionPolicy] = BrazilianRedactionPolicy()

_DEAD_LETTER_LABELS: Final[dict[AlertSourceEnum, tuple[str, str, str, str]]] = {
    AlertSourceEnum.TASK_FAILURE: ("task", "Task", "task_name", "task_id"),
    AlertSourceEnum.CONSUMER_FAILURE: ("consumer", "Consumer", "channel", "message_id"),
}


def fingerprint_of(*parts: str) -> str:
    """Hash ``parts`` into a short, stable deduplication key.

    Args:
        *parts (str): What identifies "the same failure".

    Returns:
        str: The first 16 hex digits of the parts' SHA-256.
    """
    return hashlib.sha256("\x1f".join(parts).encode()).hexdigest()[:16]


def _cut(text: str, limit: int = ALERT_SUMMARY_MAX_LENGTH) -> str:
    """Shorten ``text`` to ``limit`` characters, marking the cut.

    Args:
        text (str): The text.
        limit (int): Maximum length.

    Returns:
        str: ``text``, or its head followed by ``...[truncated]``.
    """
    if len(text) <= limit:
        return text
    return f"{text[:limit]}...[truncated]"


def frames_of(exc: BaseException, limit: int = ALERT_TRACEBACK_MAX_FRAMES) -> list[str]:
    """Summarize a traceback as ``file:line in function`` frames.

    Args:
        exc (BaseException): The exception.
        limit (int): Frames kept, counted from the innermost.

    Returns:
        list[str]: The frames, innermost last. No source line, no locals.
    """
    extracted = traceback_module.extract_tb(exc.__traceback__)
    return [
        f"{frame.filename}:{frame.lineno} in {frame.name}"
        for frame in extracted[-limit:]
    ]


def dead_letter_alert(
    dead_letter: DeadLetter,
    *,
    source: AlertSourceEnum = AlertSourceEnum.TASK_FAILURE,
    policy: RedactionPolicy | None = None,
    redact_exception: Callable[[BaseException], BaseException] = safe_exc_info,
    include_message: bool = True,
) -> AlertSchema:
    """Build the alert for a task or a consumer that failed terminally.

    The fingerprint is source + task name (the channel, for a consumer) +
    exception type: one defect in one task. The task's ``args`` and
    ``kwargs`` and the message's body never go in, for the same reason a
    request's headers, query string and body stay out of the API alert —
    they are the user's data, not the failure's.

    The record is the one a
    :class:`~tempest_workers.tasks.DeadLetterSink` receives. For a
    consumer, :meth:`MessageBroker.dead_letter
    <tempest_workers.queue.MessageBroker.dead_letter>` puts the channel
    in ``task_name`` and the broker's message id in ``task_id``; the alert
    labels them ``channel`` and ``message_id``.

    Args:
        dead_letter (DeadLetter): The terminal failure.
        source (AlertSourceEnum): :attr:`AlertSourceEnum.TASK_FAILURE`
            (default) or :attr:`AlertSourceEnum.CONSUMER_FAILURE`. Each has
            its own ceiling in the :class:`AlertNotifier`.
        policy (RedactionPolicy | None): Scrubs the message; ``None`` uses
            :class:`~tempest_common.br.BrazilianRedactionPolicy`
            (e-mail, bearer, JWT, ``key=value`` secrets, CPF, CNPJ, phone).
        redact_exception (Callable[[BaseException], BaseException]):
            Replaces the text of an exception that quotes data before it
            is read. The default,
            :func:`~tempest_common.redaction.safe_exc_info`, covers
            ``pydantic.ValidationError`` and every type declared with
            :func:`~tempest_common.redaction.register_exception_describer`;
            a database driver's error is covered only once declared there.
        include_message (bool): ``False`` leaves the exception message out
            of the alert, which then says to read it in the log.

    Returns:
        AlertSchema: The alert.

    Raises:
        ValueError: When ``source`` is not one of the two worker sources.
    """
    labels = _DEAD_LETTER_LABELS.get(AlertSourceEnum(source))
    if labels is None:
        raise ValueError(
            "dead_letter_alert source must be TASK_FAILURE or CONSUMER_FAILURE"
        )
    prefix, noun, name_key, id_key = labels
    scrub = policy if policy is not None else _DEFAULT_POLICY
    exc = dead_letter.exception
    kind = dotted_type_name(exc)
    name = dead_letter.task_name or UNNAMED_DEAD_LETTER
    message = (
        scrub.redact_text(str(redact_exception(exc)))
        if include_message
        else OMITTED_MESSAGE
    )
    details: dict[str, str] = {
        name_key: name,
        id_key: dead_letter.task_id or "-",
        "retries": str(dead_letter.retries),
        "exception": kind,
    }
    return AlertSchema(
        source=AlertSourceEnum(source),
        fingerprint=fingerprint_of(prefix, name, kind),
        title=f"{noun} {name} failed: {kind}",
        summary=_cut(message or kind),
        details=details,
        traceback=frames_of(exc),
    )


__all__: list[str] = [
    "ALERT_SUMMARY_MAX_LENGTH",
    "ALERT_TRACEBACK_MAX_FRAMES",
    "OMITTED_MESSAGE",
    "UNNAMED_DEAD_LETTER",
    "dead_letter_alert",
    "fingerprint_of",
    "frames_of",
]
