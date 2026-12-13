"""Owned temporary fixtures; controlled clocks are not live service evidence."""

import pytest

from fenceguard.authority import initialize
from fenceguard.client import new_attempt
from fenceguard.coordinator import Coordinator
from fenceguard.models import Grant
from fenceguard.resource import ProtectedCounter


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "workspace"
    initialize(path)
    return path


class Clock:
    value = 100_000_000_000

    def __call__(self):
        return self.value

    def advance(self, milliseconds):
        self.value += milliseconds * 1_000_000


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def coordinator(workspace, clock):
    value = Coordinator(workspace, clock_ns=clock)
    yield value
    value.close()


@pytest.fixture
def resource(workspace):
    value = ProtectedCounter(workspace)
    yield value
    value.close()


def acquire(coordinator):
    request = new_attempt(coordinator.boot_id)
    reply = coordinator.acquire(request)
    return request, Grant(**reply["grant"])
