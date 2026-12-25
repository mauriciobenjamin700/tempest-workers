"""The container harness keeps its two promises: no collision, no leftover.

Both broke the first ``make test-docker``. The interesting leftover is the one
of a process that never reached its ``finally``, so that case kills the owner
instead of raising inside the block.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time

import pytest

from tests import _containers

pytestmark = pytest.mark.docker

OWNER: str = """
import time

from tests import _containers

image, ready = _containers.REDIS_IMAGE, _containers.REDIS_READY
with _containers.running(image, 6379, ready=ready) as (name, _):
    print(name, flush=True)
    time.sleep(60)
"""
"""A process that starts a container and would hold it for a minute."""


def _exists(name: str) -> bool:
    """Say whether docker still knows the container.

    Args:
        name (str): The container.

    Returns:
        bool: ``True`` while it is listed, running or not.
    """
    listed = subprocess.run(
        ["docker", "ps", "-aq", "--filter", f"name=^{name}$"],
        capture_output=True,
        text=True,
        check=True,
    )
    return listed.stdout.strip() != ""


def test_two_at_once_share_neither_name_nor_port() -> None:
    """The second one neither fails to start nor removes the first."""
    image, ready = _containers.REDIS_IMAGE, _containers.REDIS_READY
    with (
        _containers.running(image, 6379, ready=ready) as (first, first_port),
        _containers.running(image, 6379, ready=ready) as (second, second_port),
    ):
        assert first != second
        assert first_port != second_port
        assert _exists(first)
        assert _exists(second)

    assert not _exists(first)
    assert not _exists(second)


def _descendants(pid: int) -> list[int]:
    """List every process ``pid`` started, directly or not.

    Args:
        pid (int): The process at the root.

    Returns:
        list[int]: Their ids, parents before children.
    """
    listed = subprocess.run(["pgrep", "-P", str(pid)], capture_output=True, text=True)
    children = [int(line) for line in listed.stdout.split()]
    return children + [found for child in children for found in _descendants(child)]


@pytest.mark.parametrize("whole_tree", [False, True], ids=["owner", "whole-tree"])
def test_a_killed_owner_leaves_no_container_behind(whole_tree: bool) -> None:
    """``SIGKILL`` runs no ``finally``; the watchdog removes the container.

    Whoever stops a run usually takes everything it started along, so the
    watchdog must not be found by walking down from the owner.
    """
    _containers.require_docker()
    owner = subprocess.Popen(
        [sys.executable, "-c", OWNER], stdout=subprocess.PIPE, text=True
    )
    assert owner.stdout is not None
    name = owner.stdout.readline().strip()
    assert _exists(name)

    for pid in _descendants(owner.pid) if whole_tree else []:
        os.kill(pid, signal.SIGKILL)
    owner.kill()
    owner.communicate()

    deadline = time.monotonic() + 15
    while _exists(name) and time.monotonic() < deadline:
        time.sleep(0.2)
    assert not _exists(name)
