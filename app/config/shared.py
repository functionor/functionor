"""Loader for the two shared configuration files (Requirements 10.1 to 10.3).

An invalid new file is rejected and the last valid version stays in use.
"""

from __future__ import annotations

import hashlib
import json
import logging
import pathlib
from dataclasses import dataclass

from pydantic import ValidationError

from app.config.models import LlmOutputConfig, WebsiteExtractionConfig

log = logging.getLogger(__name__)

WEBSITE_FILE = "website_extraction_config.json"
LLM_FILE = "llm_output_config.json"


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class SharedConfig:
    website: WebsiteExtractionConfig
    llm_output: LlmOutputConfig
    website_hash: str
    llm_output_hash: str

    @property
    def versions(self) -> dict[str, str]:
        """Versions recorded on every run (Requirement 10.6)."""
        return {
            "website_extraction_config": f"{self.website.config_version}+{self.website_hash[:12]}",
            "llm_output_config": f"{self.llm_output.config_version}+{self.llm_output_hash[:12]}",
            "llm_output_schema": self.llm_output.schema_version,
        }


def _read(path: pathlib.Path) -> tuple[dict, str]:
    raw = path.read_bytes()
    try:
        return json.loads(raw), hashlib.sha256(raw).hexdigest()
    except json.JSONDecodeError as exc:
        raise ConfigError(f"{path.name} is not valid JSON: {exc}") from exc


def load_shared_config(directory: pathlib.Path) -> SharedConfig:
    website_data, website_hash = _read(directory / WEBSITE_FILE)
    llm_data, llm_hash = _read(directory / LLM_FILE)
    try:
        website = WebsiteExtractionConfig.model_validate(website_data)
        llm_output = LlmOutputConfig.model_validate(llm_data)
    except ValidationError as exc:
        raise ConfigError(str(exc)) from exc
    return SharedConfig(website, llm_output, website_hash, llm_hash)


class SharedConfigStore:
    """Holds the current shared configuration and reloads it when a file changes."""

    def __init__(self, directory: pathlib.Path):
        self.directory = directory
        self._current = load_shared_config(directory)
        self.last_error: str | None = None

    @property
    def current(self) -> SharedConfig:
        return self._current

    def _hashes(self) -> tuple[str, str]:
        return (hashlib.sha256((self.directory / WEBSITE_FILE).read_bytes()).hexdigest(),
                hashlib.sha256((self.directory / LLM_FILE).read_bytes()).hexdigest())

    def reload_if_changed(self) -> bool:
        """Return True when a new valid version was loaded."""
        try:
            if self._hashes() == (self._current.website_hash, self._current.llm_output_hash):
                return False
            candidate = load_shared_config(self.directory)
        except (ConfigError, OSError) as exc:
            self.last_error = str(exc)
            log.error("shared configuration rejected; keeping the last valid version",
                      extra={"error": self.last_error[:500]})
            return False
        self._current = candidate
        self.last_error = None
        log.info("shared configuration reloaded", extra={"versions": candidate.versions})
        return True
