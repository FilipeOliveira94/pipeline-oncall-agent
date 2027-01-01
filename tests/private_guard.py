"""Keeps every test out of the real private folder. `conftest.py` imports it, which turns it on.

Python calls the hook before it opens, lists or changes a path, so what is refused was not read.
Not seen: a question such as `exists()`, a link that was there before or a path from an open
folder (`dir_fd`), and what a child process does once it runs.
"""

import os
import pwd
import re
import sys
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

import pytest

NO_HOME = "/nonexistent"
HOMES = {pwd.getpwuid(os.getuid()).pw_dir, os.environ.get("HOME", NO_HOME)} - {NO_HOME}
protected = {f"{home}/.local/share/pipeline-oncall-agent/heldout" for home in HOMES}
refused: list[str] = []  # Read by a fixture: the code under test may catch the error.
_COMMANDS = re.compile(r"evals[./](split|produce|recorder)|from evals|/heldout")
_CHILD = {"subprocess.Popen", "os.posix_spawn", "os.exec", "os.system"}
_TAKES_THE_WHOLE_TREE = {"shutil.rmtree", "shutil.move", "os.rename"}
_real_home_allowed = False


def _texts(values: object) -> list[str]:
    values = values if isinstance(values, list | tuple) else [values]
    return [os.fsdecode(one) for one in values if isinstance(one, str | bytes | os.PathLike)]


def _inside(event: str, text: str) -> bool:
    path = os.path.abspath(text)
    around = event in _TAKES_THE_WHOLE_TREE and any(one.startswith(f"{path}/") for one in protected)
    return around or any(one in text or one in path for one in protected)


def _is_wrong_child(env: Mapping[str, str] | None, values: tuple[Any, ...]) -> bool:
    texts = [text for value in values for text in _texts(value)]
    home = (os.environ if env is None else env).get("HOME")
    made_up = home is not None and os.path.abspath(home) not in HOMES
    ours = any(_COMMANDS.search(text) for text in texts)
    if not made_up and (ours or not _real_home_allowed):
        return True
    return any(_inside("", text) for text in texts)


def _look(event: str, values: tuple[Any, ...]) -> None:
    if event in _CHILD:  # All but `os.system` give the environment last.
        wrong = _is_wrong_child(None if event == "os.system" else values[-1], values)
    elif event == "open" or event.startswith(("os.", "shutil.", "glob.")):
        wrong = any(_inside(event, text) for text in _texts(values))
    else:
        return
    if wrong:
        refused.append(event)
        pytest.fail(f"a test could have reached the private folder: {event}")


def fail_if_refused() -> None:
    """Only the test that did it, and not each one after it."""
    found, refused[:] = refused[:], []
    assert found == [], "a test could have reached the private folder"


@contextmanager
def home_for(real: bool) -> Iterator[None]:
    """One test, with its fixtures: the real home, or one that does not exist."""
    global _real_home_allowed
    with pytest.MonkeyPatch.context() as patch:
        if not real:
            patch.setenv("HOME", NO_HOME)
        # Until the next test: pytest removes a stack after this when a test is interrupted.
        _real_home_allowed = real
        yield


@contextmanager
def protecting(folder: str) -> Iterator[None]:
    """Also a made-up folder. What is refused meanwhile does not fail the test."""
    before = list(refused)
    protected.add(folder)
    try:
        yield
    finally:
        protected.remove(folder)
        refused[:] = before


sys.addaudithook(_look)
