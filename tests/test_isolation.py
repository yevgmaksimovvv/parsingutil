import os
from pathlib import Path

import pytest

from parsingutil.isolation import IsolationError, configured_launcher, verify_process


def test_missing_launcher_fails_closed(monkeypatch):
    monkeypatch.delenv("PARSINGUTIL_CHROMIUM_LAUNCHER", raising=False)
    with pytest.raises(IsolationError):
        configured_launcher()


def test_relative_launcher_is_not_accepted(tmp_path, monkeypatch):
    launcher = tmp_path / "chromium-launcher"
    launcher.write_text("#!/bin/sh\nexit 1\n")
    launcher.chmod(0o700)
    monkeypatch.chdir(tmp_path)
    with pytest.raises(IsolationError):
        configured_launcher("chromium-launcher")


@pytest.mark.skipif(not Path("/proc/self/ns/net").exists(), reason="Linux procfs required")
def test_host_network_process_is_rejected():
    with pytest.raises(IsolationError, match="shares the broker network namespace"):
        verify_process(os.getpid(), "/proc/self/exe")
