"""Alert the admins when a task or a consumer fails terminally.

:class:`AlertingDeadLetterSink` is a dead-letter sink that builds the alert
with :func:`dead_letter_alert` and hands it to a
:class:`tempest_common.alerts.AlertNotifier`, which deduplicates and delivers.
"""

from tempest_workers.alerts.builders import (
    ALERT_SUMMARY_MAX_LENGTH as ALERT_SUMMARY_MAX_LENGTH,
)
from tempest_workers.alerts.builders import (
    ALERT_TRACEBACK_MAX_FRAMES as ALERT_TRACEBACK_MAX_FRAMES,
)
from tempest_workers.alerts.builders import OMITTED_MESSAGE as OMITTED_MESSAGE
from tempest_workers.alerts.builders import UNNAMED_DEAD_LETTER as UNNAMED_DEAD_LETTER
from tempest_workers.alerts.builders import dead_letter_alert as dead_letter_alert
from tempest_workers.alerts.builders import fingerprint_of as fingerprint_of
from tempest_workers.alerts.builders import frames_of as frames_of
from tempest_workers.alerts.dead_letter import (
    AlertingDeadLetterSink as AlertingDeadLetterSink,
)

__all__: list[str] = [
    "ALERT_SUMMARY_MAX_LENGTH",
    "ALERT_TRACEBACK_MAX_FRAMES",
    "OMITTED_MESSAGE",
    "UNNAMED_DEAD_LETTER",
    "AlertingDeadLetterSink",
    "dead_letter_alert",
    "fingerprint_of",
    "frames_of",
]
