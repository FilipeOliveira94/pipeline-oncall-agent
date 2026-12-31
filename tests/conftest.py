"""No test uses the real spending record, the real private folder or the network."""

from __future__ import annotations

import logging
import pathlib
import socket

import pytest

from pipeline_oncall_agent.model import credentials, spending
from tests import private_guard

REAL_RECORD = spending.record_path()


def _is_real(item: pytest.Item) -> bool:
    return any(map(item.get_closest_marker, ("integration", "paid")))


@pytest.hookimpl(wrapper=True)
def pytest_runtest_protocol(item):
    """Around the fixtures too. Docker and the platform's checkout need the real home."""
    with private_guard.home_for(real=_is_real(item)):
        return (yield)


@pytest.fixture(autouse=True)
def _the_private_folder_is_left_alone():
    yield
    private_guard.fail_if_refused()


def _state(path: pathlib.Path) -> tuple[int, int] | None:
    return (path.stat().st_mtime_ns, path.stat().st_size) if path.exists() else None


@pytest.fixture(scope="session", autouse=True)
def _the_real_record_stays_as_it_is():
    before = _state(REAL_RECORD)
    yield
    assert _state(REAL_RECORD) == before, "a test wrote to the real record, or a paid run is on"


@pytest.fixture(autouse=True)
def record(tmp_path, monkeypatch) -> pathlib.Path:
    """The path of this test's own spending record. The file does not exist yet."""
    path = tmp_path / "home" / "spending.jsonl"
    monkeypatch.setattr(spending, "record_path", lambda: path)
    return path


@pytest.fixture(autouse=True)
def _nothing_left_from_another_test(monkeypatch):
    monkeypatch.setattr(credentials, "_kept_out", set())
    loggers = [logging.getLogger(name) for name in credentials._SDK_LOGGERS]
    levels = [logger.level for logger in loggers]
    yield
    for logger, level in zip(loggers, levels, strict=True):
        logger.setLevel(level)


@pytest.fixture(autouse=True)
def _no_network(request, monkeypatch) -> None:
    if _is_real(request.node):
        return

    def refuse(*_: object, **__: object) -> None:
        pytest.fail("a test used the network")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket, "getaddrinfo", refuse)
