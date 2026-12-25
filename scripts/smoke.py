"""Smoke test of an installed wheel, run by ``make smoke`` in a clean venv.

Run it with ``python -I`` from the venv the wheel went into, so the checkout
is not on ``sys.path`` and every import resolves from the installed copy.

Checks, in order: FastAPI, Starlette, SQLAlchemy and Alembic are refused at
import and none of them is installed; ``import tempest_workers`` loads no
submodule; every module of the wheel that needs no extra imports with neither
FastStream nor TaskIQ installed; every name of the three subpackages resolves;
the cron helpers answer.
"""

from __future__ import annotations

import importlib
import importlib.abc
import importlib.machinery
import importlib.util
import pkgutil
import sys
from collections.abc import Sequence
from types import ModuleType

BLOCKED: frozenset[str] = frozenset({"fastapi", "starlette", "sqlalchemy", "alembic"})
"""Top-level packages refused at import and required to be absent."""

MIN_MODULES: int = 40
"""Fewest modules the wheel must carry (the 0.1.0 count, measured)."""

NEEDS_TASKS_EXTRA: frozenset[str] = frozenset(
    {
        "tempest_workers.tasks._schedule_stamp",
        "tempest_workers.tasks.heartbeat.source",
        "tempest_workers.tasks.heartbeat.__main__",
    }
)
"""Modules the import walk skips: two subclass TaskIQ types and are imported
only after the ``[tasks]`` extra was checked; ``__main__`` runs a command."""


class Refuse(importlib.abc.MetaPathFinder):
    """Meta-path finder that refuses every :data:`BLOCKED` package."""

    def find_spec(
        self,
        fullname: str,
        path: Sequence[str] | None,
        target: ModuleType | None = None,
    ) -> importlib.machinery.ModuleSpec | None:
        """Refuse a blocked package, let anything else through.

        Args:
            fullname (str): Dotted name being imported.
            path (Sequence[str] | None): Parent package path.
            target (ModuleType | None): Module being reloaded.

        Returns:
            importlib.machinery.ModuleSpec | None: Always ``None`` for
            packages that are not blocked.

        Raises:
            ImportError: When ``fullname`` is under a blocked package.
        """
        if fullname.split(".", 1)[0] in BLOCKED:
            raise ImportError(f"blocked framework import: {fullname}")
        return None


def main() -> None:
    """Run every check and print the version.

    Raises:
        AssertionError: When a check fails.
    """
    assert all(importlib.util.find_spec(name) is None for name in BLOCKED), (
        "a framework is installed with the base wheel"
    )
    sys.meta_path.insert(0, Refuse())

    import tempest_workers

    loaded = [name for name in sys.modules if name.startswith("tempest_workers.")]
    assert loaded == [], f"the root import loaded {loaded}"

    modules = [
        info.name
        for info in pkgutil.walk_packages(
            tempest_workers.__path__, prefix="tempest_workers."
        )
    ]
    for name in sorted(set(modules) - NEEDS_TASKS_EXTRA):
        importlib.import_module(name)
    assert len(modules) >= MIN_MODULES, modules
    for sub in ("queue", "tasks", "alerts"):
        module = importlib.import_module(f"tempest_workers.{sub}")
        missing = [name for name in module.__all__ if not hasattr(module, name)]
        assert missing == [], missing

    from tempest_workers.tasks import daily, validate_cron

    assert validate_cron(daily(3)) == "0 3 * * *"
    leaked = sorted(BLOCKED & {name.split(".", 1)[0] for name in sys.modules})
    assert leaked == [], f"framework imported: {leaked}"
    print("Smoke OK (base) · version =", tempest_workers.__version__)


if __name__ == "__main__":
    main()
