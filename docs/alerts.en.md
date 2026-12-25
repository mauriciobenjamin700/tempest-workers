---
description: "AlertingDeadLetterSink: tell the admins when a task or a consumer fails for good, without leaking personal data."
---

# Dead-letter alerts

`AlertingDeadLetterSink` is a dead-letter sink that tells somebody:

```python
import asyncio
from collections.abc import Sequence

from tempest_common.alerts import AlertNotifier, AlertSchema, AlertSourceEnum

from tempest_workers.alerts import AlertingDeadLetterSink
from tempest_workers.tasks import DeadLetter


class PrintChannel:
    """Deliver the alert to the terminal."""

    async def send(self, alert: AlertSchema, recipients: Sequence[str], /) -> None:
        """Print the title and the summary."""
        print(alert.title)
        print(alert.summary)


async def on_call() -> Sequence[str]:
    """Answer who is on call."""
    return ["ops@example.com"]


async def main() -> None:
    """Send the same failure twice; one alert goes out."""
    sink = AlertingDeadLetterSink(
        AlertNotifier(PrintChannel(), on_call),
        source=AlertSourceEnum.TASK_FAILURE,
    )
    letter = DeadLetter(
        task_name="mail:welcome",
        task_id="t-1",
        exception=RuntimeError("bounced: ana@example.com"),
        retries=3,
    )
    await sink(letter)
    await sink(letter)


asyncio.run(main())
```

Two equal failures, a single alert, and the e-mail address is hidden:

```text
Task mail:welcome failed: RuntimeError
bounced: [REDACTED]
```

In production, swap `PrintChannel` for `EmailAlertChannel` from
`tempest_common.alerts` and register it with `tq.dead_letter(sink)` or
`mq.dead_letter(sink)`. `inner=` takes the sink that stores the record.

!!! danger "A database error quotes the refused row"
    The default hides the text of `pydantic.ValidationError`. The text of a
    database driver's error is only summarized after you declare the type with
    `tempest_common.redaction.register_exception_describer`. Until then, use
    `include_message=False`.

## Recap

- One alert per defect, not one per failure.
- `args`, `kwargs` and the message body never go into the alert.
- [Full reference](reference/alerts.md).
