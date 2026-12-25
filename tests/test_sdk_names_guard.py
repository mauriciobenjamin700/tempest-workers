"""Guard: a docstring that names something of the SDK says it is the SDK's.

The code came from ``tempest-fastapi-sdk``, and its docstrings kept talking
about classes that stayed there, versions of that package and numbers of its
issues. Here ``JobStore`` does not exist, ``v0.282.0`` is not a version of this
package and ``#1029`` is not an issue of it.

Blind spot: a name of the SDK that is not in :data:`SDK_ONLY`.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

PACKAGE: Path = Path(__file__).resolve().parent.parent / "tempest_workers"

SDK_ONLY: tuple[str, ...] = (
    "AsyncDatabaseManager",
    "AsyncS3Client",
    "BaseAppSettings",
    "BaseOutboxModel",
    "DbDeadLetterSink",
    "JobStore",
    "KafkaSettings",
    "LatencyRollup",
    "RequestIDMiddleware",
    "TaskIQSettings",
    "TextGenerator",
    "chat_structured",
    "genai_span",
)
"""Names of the SDK, or of a package it re-exports, that do not exist here."""

_NAME_RE: re.Pattern[str] = re.compile(rf"\b(?:{'|'.join(SDK_ONLY)})\b")
_REFERENCE_RE: re.Pattern[str] = re.compile(r"\(#\d+\)|\bv?0\.\d{3}\.\d+\b")


def unattributed(source: str) -> list[str]:
    """Return the docstrings that name the SDK's things without naming it.

    Args:
        source (str): A Python module.

    Returns:
        list[str]: ``<line>: <what it names>``, in order.
    """
    found: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if not (isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)):
            continue
        text = node.value.value
        if not isinstance(text, str) or "tempest-fastapi-sdk" in text:
            continue
        for match in (*_NAME_RE.finditer(text), *_REFERENCE_RE.finditer(text)):
            found.append(f"{node.lineno}: {match.group()}")
    return found


def test_every_docstring_says_whose_it_is() -> None:
    offenders = {
        str(path.relative_to(PACKAGE)): lines
        for path in sorted(PACKAGE.rglob("*.py"))
        if (lines := unattributed(path.read_text(encoding="utf-8")))
    }
    assert offenders == {}


@pytest.mark.parametrize(
    "text", ["Usually a ``JobStore``.", "Never reported (#1029).", "Until v0.282.0."]
)
def test_it_fires(text: str) -> None:
    assert unattributed(f'"""{text}"""') != []
    assert unattributed(f'"""{text} That is ``tempest-fastapi-sdk``."""') == []
