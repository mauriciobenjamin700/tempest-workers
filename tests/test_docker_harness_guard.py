"""The ``docker`` tests start containers one way, and ``make`` runs them so.

The first ``make test-docker`` of this package reported 16 passed and 11
skipped: the two pytest-xdist workers split one module, each ran ``docker run``
under the same fixed name, and the module's fixture turned the refusal into a
skip. The Kafka module lost its broker to the other worker halfway through and
hung until the timeout.

Blind spot: a container started by something other than a ``docker run``
argument list (a library, a shell string) is not seen here.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

TESTS: Path = Path(__file__).resolve().parent
MAKEFILE: Path = TESTS.parent / "Makefile"
HARNESS: Path = TESTS / "_containers.py"


def _starts_a_container(source: str) -> bool:
    """Say whether the module builds a ``docker run`` argument list.

    Args:
        source (str): The module's source.

    Returns:
        bool: ``True`` when a list or tuple begins with ``docker``, ``run``.
    """
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.List | ast.Tuple):
            continue
        head = [getattr(item, "value", None) for item in node.elts[:2]]
        if " ".join(map(str, head)) == "docker run":
            return True
    return False


def test_the_detector_sees_the_form_that_collided() -> None:
    """The list the live modules used to build is caught, a removal is not."""
    fixture = 'subprocess.run(["docker", "run", "-d", "--name", CONTAINER, IMAGE])'

    assert _starts_a_container(fixture)
    assert not _starts_a_container('subprocess.run(["docker", "rm", "-f", NAME])')


@pytest.mark.parametrize(
    "path",
    [path for path in sorted(TESTS.rglob("*.py")) if path != HARNESS],
    ids=lambda path: str(path.relative_to(TESTS)),
)
def test_containers_come_from_the_harness(path: Path) -> None:
    """A test asks for a fixture; only ``_containers.py`` runs ``docker run``.

    Args:
        path (Path): The test module.
    """
    assert not _starts_a_container(path.read_text(encoding="utf-8")), (
        "use a fixture of tests/conftest.py, or tests/_containers.py"
    )


def test_make_keeps_a_module_on_one_worker() -> None:
    """Module-scoped containers are only shared inside one xdist worker."""
    recipe = re.search(
        r"^test-docker:.*\n((?:\t.*\n)+)", MAKEFILE.read_text(encoding="utf-8"), re.M
    )

    assert recipe is not None
    assert "-m docker" in recipe.group(1)
    assert "--dist loadfile" in recipe.group(1)
