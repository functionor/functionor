"""Process settings read from the environment (prefix ``JM_``).

Secrets are only read from the environment and are kept as ``SecretStr`` so they never
appear in ``repr`` output or logs.
"""

from __future__ import annotations

import os
import socket
from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

Role = Literal["admin", "operator", "read_only"]


class ApiKey(BaseModel):
    """One administrative API key. Only the SHA-256 hash of the key is configured."""

    key_sha256: str
    role: Role
    name: str


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="JM_", env_file=".env", extra="ignore")

    database_url: SecretStr = SecretStr("postgresql+asyncpg://jm@localhost:5432/jm")
    db_pool_size: int = 10
    db_max_overflow: int = 5

    api_keys: list[ApiKey] = []

    config_dir: Path = Path("configurations")

    # Outbound access control. Live (non-fixture) hosts additionally need a per-Source
    # authorization record; see design.md, Risk 2.
    live_access_enabled: bool = False
    fixture_host_suffixes: list[str] = []
    fixture_ip: str = "127.0.0.1"
    allowed_ports: list[int] = [80, 443]
    user_agent: str = "JobMonitorBot/0.1 (+mailto:ops@example.invalid)"

    instance_id: str | None = None
    worker_processes: int = 1
    worker_max_local: int | None = None

    # Type 5 browser (design.md section 8). browser_slots: browser sessions this worker process may run; unset
    # means 2 when Playwright and a Chromium are available, otherwise 0 (the process claims no browser tasks).
    browser_slots: int | None = None
    browser_executable: str | None = None  # unset: Playwright's own Chromium, else a system Chromium
    browser_no_sandbox: bool = False  # only where the Chromium sandbox cannot run (some containers)

    openai_api_key: SecretStr | None = None

    log_level: str = "INFO"
    report_timezone: str = "UTC"
    report_interval_s: float = 300.0  # how often the reporting process stores a current-status report
    reporting_role: str = "jm_reporting"  # database role for report transactions; empty to disable SET ROLE

    def resolved_instance_id(self) -> str:
        return self.instance_id or f"{socket.gethostname()}/{os.getpid()}"

    def resolved_browser_slots(self) -> int:
        if self.browser_slots is not None:
            return max(0, self.browser_slots)
        from app.extraction.browser import browser_available

        return 2 if browser_available(self.browser_executable) else 0


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
