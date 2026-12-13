"""CLI argument and inherited-pipe helpers; process demo is separate evidence."""

import os
import sys

import pytest

from fenceguard.__main__ import main, wait_gate
from fenceguard.models import FenceError


def test_init_cli_sanitized(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["fenceguard", "init", "--workspace", str(tmp_path / "fresh")])
    assert main() == 0
    text = capsys.readouterr().out
    assert '"initialized"' in text and '"key"' not in text
    assert main() == 1
    assert "workspace_exists" in capsys.readouterr().out


def test_cli_invalid_port_fails_before_service(workspace, monkeypatch, capsys):
    monkeypatch.setattr(
        sys, "argv", ["fenceguard", "coordinator", "--workspace", str(workspace), "--port", "0"]
    )
    assert main() == 1
    assert "invalid_port" in capsys.readouterr().out


@pytest.mark.parametrize("message", [b"G", b"X", b""])
def test_owned_gate_bounded_eof(message):
    reader, writer = os.pipe()
    if message:
        os.write(writer, message)
    os.close(writer)
    if message == b"G":
        wait_gate(reader)
    else:
        with pytest.raises(FenceError, match="gate_closed"):
            wait_gate(reader)
    with pytest.raises(OSError):
        os.fstat(reader)
