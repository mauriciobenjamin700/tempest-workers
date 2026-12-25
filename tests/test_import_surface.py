"""Importing a part of the package loads that part and no transport library.

Measured in a fresh interpreter, because ``sys.modules`` of the test process
already holds everything another test imported.
"""

from __future__ import annotations

import subprocess
import sys

import pytest

OPTIONAL: tuple[str, ...] = (
    "faststream",
    "taskiq",
    "taskiq_aio_pika",
    "taskiq_redis",
    "redis",
    "prometheus_client",
    "opentelemetry",
)
"""Top-level packages an extra installs; importing this package loads none."""


def loaded_after(statement: str) -> set[str]:
    """Run ``statement`` in a fresh interpreter and list its modules.

    Args:
        statement (str): The Python statement to run.

    Returns:
        set[str]: Every name in ``sys.modules`` afterwards.
    """
    result = subprocess.run(
        [sys.executable, "-c", f"import sys; {statement}; print(*sys.modules)"],
        capture_output=True,
        text=True,
        check=True,
    )
    return set(result.stdout.split())


def test_the_root_loads_no_submodule() -> None:
    """``import tempest_workers`` is the version and nothing else."""
    loaded = loaded_after("import tempest_workers")
    assert [name for name in loaded if name.startswith("tempest_workers.")] == []


@pytest.mark.parametrize("sub", ["queue", "tasks", "alerts"])
def test_a_subpackage_loads_no_optional_library(sub: str) -> None:
    """Each extra is imported when a constructor needs it, not at import."""
    loaded = {
        name.split(".", 1)[0] for name in loaded_after(f"import tempest_workers.{sub}")
    }
    assert sorted(loaded & set(OPTIONAL)) == []
