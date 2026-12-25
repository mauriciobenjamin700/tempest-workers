---
description: "AlertingDeadLetterSink: avisar os administradores quando uma tarefa ou um consumidor falha de vez, sem vazar dado pessoal."
---

# Alertas de dead letter

`AlertingDeadLetterSink` é um destino de dead letter que avisa alguém:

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

Duas falhas iguais, um alerta só, e o e-mail sai escondido:

```text
Task mail:welcome failed: RuntimeError
bounced: [REDACTED]
```

Em produção, troque `PrintChannel` pelo `EmailAlertChannel` do
`tempest_common.alerts` e registre com `tq.dead_letter(sink)` ou
`mq.dead_letter(sink)`. O `inner=` recebe o destino que guarda o registro.

!!! danger "Erro de banco cita a linha recusada"
    O padrão esconde o texto de `pydantic.ValidationError`. O texto de um erro
    de driver de banco só é resumido depois que você declara o tipo com
    `tempest_common.redaction.register_exception_describer`. Até lá, use
    `include_message=False`.

## Recapitulando

- Um alerta por defeito, não um por falha.
- `args`, `kwargs` e corpo da mensagem nunca entram no alerta.
- [Referência completa](reference/alerts.md).
