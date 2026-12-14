"""Shared test fixtures: an in-process daemon on a throwaway runtime directory and helpers to run the CLI."""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from agent_bus import core  # noqa: E402
from agent_bus.daemon import BusServer  # noqa: E402
from agent_bus.delivery import AdapterBins  # noqa: E402
from agent_bus.store import BusStore  # noqa: E402

PROCESS_STOP_GRACE_S = 5.0
SUBPROCESS_TIMEOUT_S = 30


def make_script(directory: Path, name: str, body: str) -> Path:
    path = directory / name
    path.write_text("#!/bin/sh\n" + body, encoding="utf-8")
    path.chmod(0o755)
    return path


def stop_process(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=PROCESS_STOP_GRACE_S)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    for pipe in (proc.stdin, proc.stdout, proc.stderr):
        if pipe is not None:
            pipe.close()


class BusTestCase(unittest.TestCase):
    """Starts a daemon in this process (so the test process is the caller and the harness PID) per test."""

    bins = AdapterBins()

    def setUp(self) -> None:
        # Unix socket paths are limited to ~108 bytes, so keep the directory short.
        self.base = Path(tempfile.mkdtemp(prefix="ab-"))
        self.addCleanup(shutil.rmtree, self.base, ignore_errors=True)
        self.rdir = self.base / "rt"
        self.start_daemon(self.bins)
        self.env = {
            "PATH": os.environ.get("PATH", os.defpath),
            "HOME": str(self.base / "home"),
            "AGENT_BUS_RUNTIME_DIR": str(self.rdir),
            "PYTHONPATH": str(SRC),
        }

    def start_daemon(self, bins: AdapterBins) -> None:
        self.store = BusStore(self.rdir)
        self.server = BusServer(self.rdir, self.store, bins)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self.thread.start()
        self.addCleanup(self.stop_daemon)

    def stop_daemon(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=PROCESS_STOP_GRACE_S)
        self.store.close()

    # --- RPC helpers (the test process is the caller) ---

    def rpc(self, action: str, **params) -> dict:
        return core.send_rpc_raw(self.rdir, {"v": core.PROTOCOL_VERSION, "action": action, "params": params})

    def register(self, peer_id: str, *, harness: str = "cli", session_id: str | None = None, name: str | None = None, **extra) -> dict:
        params = {
            "peer_id": peer_id, "harness": harness, "session_id": session_id or peer_id.split(":")[-1],
            "pid": os.getpid(), "cwd": str(self.base), "name": name, **extra,
        }
        return self.rpc("register", **params)["peer"]

    def send(self, to: str, body: str, **extra) -> dict:
        return self.rpc("send", to=to, body=body, **extra)["receipt"]

    def run_cli(self, *args: str, env: dict[str, str] | None = None, stdin: str | None = None) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, "-m", "agent_bus.cli", *args],
            env={**self.env, **(env or {})}, input=stdin, capture_output=True, text=True, timeout=SUBPROCESS_TIMEOUT_S, check=False,
        )
