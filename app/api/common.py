"""Shared API pieces: context, envelope, errors, authentication and pagination (Requirement 40)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Generic, TypeVar

from fastapi import Depends, Header, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.config.shared import SharedConfigStore
from app.core.settings import ApiKey, Settings
from app.security.url_guard import UrlGuard
from app.services.sources import ServiceError

log = logging.getLogger(__name__)

T = TypeVar("T")

ADMIN = ("admin",)
OPERATORS = ("admin", "operator")
EVERYONE = ("admin", "operator", "read_only")


@dataclass
class AppContext:
    settings: Settings
    engine: AsyncEngine
    shared: SharedConfigStore
    guard: UrlGuard


class ErrorItem(BaseModel):
    code: str
    message: str
    details: dict[str, Any] = {}


class Envelope(BaseModel, Generic[T]):
    data: T | None = None
    meta: dict[str, Any] = {}
    errors: list[ErrorItem] = []


def envelope(data: Any, meta: dict[str, Any] | None = None, status: int = 200) -> JSONResponse:
    return JSONResponse({"data": jsonable_encoder(data), "meta": meta or {}, "errors": []}, status_code=status)


def error_response(status: int, code: str, message: str, details: dict[str, Any] | None = None) -> JSONResponse:
    return JSONResponse({"data": None, "meta": {},
                         "errors": [{"code": code, "message": message, "details": jsonable_encoder(details or {})}]},
                        status_code=status)


def install_error_handlers(app: Any) -> None:
    @app.exception_handler(ServiceError)
    async def _service(_: Request, exc: ServiceError) -> JSONResponse:
        return error_response(exc.status, exc.code, exc.message, exc.details)

    @app.exception_handler(RequestValidationError)
    async def _validation(_: Request, exc: RequestValidationError) -> JSONResponse:
        errors = [{"loc": list(e.get("loc", [])), "msg": e.get("msg"), "type": e.get("type")} for e in exc.errors()]
        return error_response(422, "validation_error", "request validation failed", {"errors": errors})

    @app.exception_handler(StarletteHTTPException)
    async def _http(_: Request, exc: StarletteHTTPException) -> JSONResponse:
        code = {401: "unauthorized", 403: "forbidden", 404: "not_found", 405: "method_not_allowed"}.get(
            exc.status_code, "http_error")
        return error_response(exc.status_code, code, str(exc.detail))

    @app.exception_handler(Exception)
    async def _unhandled(_: Request, exc: Exception) -> JSONResponse:
        log.exception("unhandled API error")
        return error_response(500, "internal_error", "internal server error")


def context(request: Request) -> AppContext:
    return request.app.state.context


@dataclass(frozen=True)
class Principal:
    name: str
    role: str


class Unauthorized(ServiceError):
    status, code = 401, "unauthorized"


class Forbidden(ServiceError):
    status, code = 403, "forbidden"


def authenticate(keys: list[ApiKey], presented: str | None) -> Principal:
    if not presented:
        raise Unauthorized("missing X-API-Key header")
    digest = hashlib.sha256(presented.encode()).hexdigest()
    match = None
    for key in keys:  # compare against every key so timing does not reveal which one matched
        if hmac.compare_digest(digest, key.key_sha256.lower()):
            match = key
    if match is None:
        raise Unauthorized("invalid API key")
    return Principal(match.name, match.role)


def require(*roles: str) -> Any:
    async def dependency(request: Request,
                         x_api_key: str | None = Header(default=None, alias="X-API-Key")) -> Principal:
        principal = authenticate(context(request).settings.api_keys, x_api_key)
        if principal.role not in roles:
            raise Forbidden(f"role {principal.role} may not call this endpoint")
        return principal

    return Depends(dependency)


def encode_cursor(created_at: datetime, row_id: Any) -> str:
    raw = json.dumps([created_at.isoformat(), str(row_id)]).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str | None) -> tuple[str, str] | None:
    if not cursor:
        return None
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        created_at, row_id = json.loads(base64.urlsafe_b64decode(padded))
        datetime.fromisoformat(created_at)
        return created_at, row_id
    except (ValueError, TypeError) as exc:
        raise ServiceError("invalid cursor") from exc
