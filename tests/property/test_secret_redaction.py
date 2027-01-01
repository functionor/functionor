"""Feature: job-monitoring-framework, Property 67: Secret redaction.

Validates: Requirements 41.1, 41.7
"""

from __future__ import annotations

import io
import json
import logging
import string

from hypothesis import given
from hypothesis import strategies as st

from app.core.logging import JsonFormatter, register_secret

_secret_chars = st.characters(min_codepoint=33, max_codepoint=126, exclude_characters="\\\"'")
_secrets = st.text(_secret_chars, min_size=12, max_size=40)
_context = st.text(st.characters(min_codepoint=32, max_codepoint=126), max_size=30)
_key_chars = string.ascii_letters + string.digits
_key_body = st.text(_key_chars + "_-", min_size=20, max_size=48)


def _emit(message: str, **extra: object) -> str:
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter())
    logger = logging.getLogger("jm.test.redaction")
    logger.handlers[:] = [handler]
    logger.propagate = False
    logger.warning(message, extra=extra)
    return stream.getvalue()


@given(secret=_secrets, before=_context, after=_context)
def test_registered_secrets_never_appear(secret: str, before: str, after: str) -> None:
    register_secret(secret)
    line = _emit(f"{before}{secret}{after}", detail={"token": secret})
    assert secret not in line
    assert json.dumps(secret)[1:-1] not in line
    json.loads(line)  # still valid JSON


@given(key=_key_body)
def test_openai_style_keys_are_redacted(key: str) -> None:
    secret = f"sk-{key}"
    assert secret not in _emit(f"calling provider with {secret}")


@given(password=st.text(_key_chars, min_size=6, max_size=30))
def test_database_passwords_are_redacted(password: str) -> None:
    line = _emit(f"connecting to postgresql+asyncpg://jm:{password}@db.internal:5432/jm")
    assert f":{password}@" not in line


@given(key=st.text(_key_chars, min_size=16, max_size=40))
def test_api_key_headers_are_redacted(key: str) -> None:
    assert key not in _emit(f"request headers X-API-Key: {key} Authorization: Bearer {key}")
