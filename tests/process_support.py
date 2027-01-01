"""Run ``app`` entry points as real operating-system processes in tests."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import signal
import socket
import subprocess
import sys
from pathlib import Path
from typing import Any

from tests.conftest import API_KEYS, FIXTURE_SUFFIX, ROOT


class Process:
    """One ``app`` entry point in its own operating-system process."""

    def __init__(self, name: str, args: list[str], env: dict[str, str], logs: Path):
        self.name = name
        self.log_path = logs / f"{name}.log"
        self._log = open(self.log_path, "wb")  # noqa: SIM115 - closed in stop()
        self.popen = subprocess.Popen([sys.executable, "-m", "app.cli", *args], cwd=ROOT, env=env,
                                      stdout=self._log, stderr=subprocess.STDOUT)

    def tail(self, lines: int = 40) -> str:
        return "\n".join(self.log_path.read_text(errors="replace").splitlines()[-lines:])

    def stop(self, timeout_s: float = 30) -> int:
        if self.popen.poll() is None:
            self.popen.send_signal(signal.SIGTERM)
            try:
                self.popen.wait(timeout=timeout_s)
            except subprocess.TimeoutExpired:
                self.popen.kill()
                self.popen.wait()
        self._log.close()
        return self.popen.returncode


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def environment(database_url: str, instance: str, **extra: str) -> dict[str, str]:
    keys = [{"key_sha256": hashlib.sha256(v.encode()).hexdigest(), "role": role, "name": f"proc-{role}"}
            for role, v in API_KEYS.items()]
    env = {k: v for k, v in os.environ.items() if not k.startswith("JM_")}
    env.update(JM_DATABASE_URL=database_url, JM_API_KEYS=json.dumps(keys), JM_CONFIG_DIR=str(ROOT / "configurations"),
               JM_FIXTURE_HOST_SUFFIXES=json.dumps([FIXTURE_SUFFIX]), JM_LIVE_ACCESS_ENABLED="false",
               JM_INSTANCE_ID=instance, JM_WORKER_MAX_LOCAL="1", JM_REPORT_INTERVAL_S="1", JM_LOG_LEVEL="INFO",
               PYTHONUNBUFFERED="1")
    env.update(extra)
    return env


async def until(check: Any, *, timeout_s: float, what: str, processes: list[Process]) -> Any:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while True:
        value = await check()
        if value:
            return value
        if loop.time() > deadline:
            logs = "\n\n".join(f"--- {p.name}\n{p.tail()}" for p in processes)
            raise AssertionError(f"timed out waiting for {what}\n{logs}")
        await asyncio.sleep(0.25)
