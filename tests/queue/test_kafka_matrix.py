"""``test_kafka_live.py`` under the FastStream and aiokafka floors.

``[queue-kafka]`` declares ``faststream[kafka]`` and ``aiokafka`` with a floor
and no ceiling, and the lock resolves newer releases of both. So the live
module, run directly, measures what a new install gets, and says nothing about
an install at the floor. The facade reads FastStream's Kafka surface by name
(``group_id``, ``auto_offset_reset``, ``key``, the ``message_id`` it lacks and
the ``headers`` it has), so a floor that is too low breaks it at runtime.

The ``aiokafka`` floor is this package's own. FastStream itself accepts
``aiokafka>=0.9``, and under 0.9.0 every subscriber fails to start
(``AIOKafkaConsumer.__init__() got an unexpected keyword argument
'group_instance_id'``).

The live module reruns in a subprocess with ``uv run --no-sync --with``, as
``python -m pytest`` (the ``pytest`` script's shebang would import the lock's
versions), after a probe confirms the overlaid versions.
"""

from __future__ import annotations

import re
import subprocess
import tomllib
from pathlib import Path

import pytest

from tests._containers import require_docker

ROOT: Path = Path(__file__).resolve().parents[2]
LIVE_MODULE: str = "tests/queue/test_kafka_live.py"
PACKAGES: tuple[str, ...] = ("faststream", "aiokafka")
"""What is overlaid at its floor; everything else comes from the lock."""


def _declared_floor(package: str) -> str:
    """Return the floor the ``[queue-kafka]`` extra declares for ``package``.

    Read rather than copied, so raising a floor moves this test with it.

    Args:
        package (str): ``"faststream"`` or ``"aiokafka"``.

    Returns:
        str: The version after ``>=``.

    Raises:
        AssertionError: When the extra declares no floor for it.
    """
    extras = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"][
        "optional-dependencies"
    ]
    for requirement in extras["queue-kafka"]:
        match = re.fullmatch(rf"{package}(?:\[[^\]]*\])?>=([\w.]+)", requirement)
        if match:
            return match.group(1)
    raise AssertionError(f"[queue-kafka] declares no {package} floor")


def _run_at_floor(*command: str) -> subprocess.CompletedProcess[str]:
    """Run ``command`` with the floors overlaid on the project.

    Args:
        *command (str): The command, starting with ``python``.

    Returns:
        subprocess.CompletedProcess[str]: The finished process.
    """
    overlays: list[str] = []
    for package in PACKAGES:
        overlays += ["--with", f"{package}=={_declared_floor(package)}"]
    return subprocess.run(
        ["uv", "run", "--no-sync", *overlays, *command],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=280,
    )


@pytest.mark.docker
def test_the_live_kafka_suite_passes_at_the_floor() -> None:
    """Every live Kafka assertion holds under the declared floors.

    The inner run passes ``-n 0``: the project's default of one xdist worker
    per core would start one Kafka per worker.
    """
    require_docker()
    probe = _run_at_floor(
        "python",
        "-c",
        "from importlib.metadata import version; "
        f"print(*(version(p) for p in {PACKAGES!r}))",
    )
    assert probe.returncode == 0, probe.stderr
    assert probe.stdout.split() == [_declared_floor(package) for package in PACKAGES]

    run = _run_at_floor(
        *("python", "-m", "pytest", LIVE_MODULE),
        *("-m", "docker", "-n", "0", "-p", "no:cacheprovider", "-q"),
    )
    assert run.returncode == 0, f"{run.stdout}\n{run.stderr}"
    assert " passed" in run.stdout
    assert "skipped" not in run.stdout, run.stdout
