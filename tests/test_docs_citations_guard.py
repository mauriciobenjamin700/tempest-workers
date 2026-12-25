"""Guard: every test the pages cite exists.

The pages say which test measures a behaviour, so a reader can check it. A
test that is renamed or removed would leave the page pointing at nothing, and
nobody would notice.

Blind spot: whether the test measures what the sentence says. That is read in
the review.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT: Path = Path(__file__).resolve().parent.parent

_FILE_RE: re.Pattern[str] = re.compile(r"`((?:tests/[\w/]*)?test_\w+\.py)(?:::\w+)?`")
_NAME_RE: re.Pattern[str] = re.compile(r"[`:](test_\w+|Test[A-Z]\w+(?<!Broker))`")
_DEFINED_RE: re.Pattern[str] = re.compile(
    r"^\s*(?:async def|def|class) (test_\w+|Test\w+)", re.M
)


def citations(text: str) -> set[str]:
    """Return the test files and the tests a page cites.

    ``TestRabbitBroker`` and its siblings are FastStream's, not citations.

    Args:
        text (str): The text of the page.

    Returns:
        set[str]: File names, with their folder when the page gives it, and
        the names of functions and classes.
    """
    return {*_FILE_RE.findall(text), *_NAME_RE.findall(text)}


def known(root: Path) -> set[str]:
    """Return everything a page may cite.

    Args:
        root (Path): The folder that holds ``tests/``.

    Returns:
        set[str]: Each test file by name and by path, and each test in it.
    """
    names: set[str] = set()
    for path in (root / "tests").rglob("test_*.py"):
        names |= {path.name, path.relative_to(root).as_posix()}
        names |= set(_DEFINED_RE.findall(path.read_text("utf-8")))
    return names


def test_every_cited_test_exists() -> None:
    pages = [*(ROOT / "docs").rglob("*.md"), ROOT / "CHANGELOG.md"]
    cited = citations("\n".join(page.read_text("utf-8") for page in pages))

    assert len(cited) > 20
    assert cited - known(ROOT) == set()


def test_the_guard_sees_a_test_that_is_gone(tmp_path: Path) -> None:
    """A wrong folder is a wrong citation too, and a test double is none."""
    (tmp_path / "tests" / "a").mkdir(parents=True)
    source = "class TestHere:\n    def test_it(self): ...\n"
    (tmp_path / "tests" / "a" / "test_here.py").write_text(source)
    here = (
        "`tests/a/test_here.py::TestHere` `test_here.py` `test_it` `TestRabbitBroker`"
    )
    gone = "`tests/b/test_here.py` `test_old` `test_here.py::TestOld`"

    assert citations(here) <= known(tmp_path)
    assert citations(gone) - known(tmp_path) == {
        "tests/b/test_here.py",
        "test_old",
        "TestOld",
    }
