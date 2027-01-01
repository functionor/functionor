"""Shared test harness.

* A real PostgreSQL server: ``JM_TEST_DATABASE_URL`` if set, otherwise a private, disposable
  cluster created with ``initdb`` under ``.pgtest/`` and reachable only through a Unix socket.
  Docker is not required (tasks.md, task 1.1).
* A network guard: any connection to a non-loopback address, or a DNS lookup of a non-local
  name, fails the test. Tests therefore never reach a live website.
"""

from __future__ import annotations

import ipaddress
import os
import pathlib
import shutil
import socket
import subprocess
import tempfile
import uuid
from collections.abc import AsyncIterator, Iterator

import pytest
from hypothesis import HealthCheck
from hypothesis import settings as hypothesis_settings

ROOT = pathlib.Path(__file__).resolve().parents[1]
FIXTURE_SUFFIX = ".synthetic.test"

# Tests never inherit the caller's application settings: a developer's JM_* variables (database URL, worker
# limits, report interval) must not change what a test sees. Only the test database override is kept.
for _name in [k for k in os.environ if k.startswith("JM_") and k != "JM_TEST_DATABASE_URL"]:
    os.environ.pop(_name)

hypothesis_settings.register_profile(
    "ci",
    max_examples=100,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture],
)
hypothesis_settings.register_profile(
    "dev",  # quick local iteration only; the specification requires the "ci" profile (100 examples)
    max_examples=10,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture],
)
hypothesis_settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "ci"))

# --------------------------------------------------------------------------- network guard

_real_connect = socket.socket.connect
_real_connect_ex = socket.socket.connect_ex
_real_getaddrinfo = socket.getaddrinfo


class OutboundNetworkBlocked(RuntimeError):
    pass


def _allowed(family: int, address: object) -> bool:
    if family == getattr(socket, "AF_UNIX", -1):
        return True
    try:
        host = address[0]  # type: ignore[index]
        return ipaddress.ip_address(host).is_loopback
    except (TypeError, ValueError, IndexError):
        return False


def _guarded_connect(self: socket.socket, address: object) -> None:
    if not _allowed(self.family, address):
        raise OutboundNetworkBlocked(f"outbound connection blocked in tests: {address!r}")
    return _real_connect(self, address)


def _guarded_connect_ex(self: socket.socket, address: object) -> int:
    if not _allowed(self.family, address):
        raise OutboundNetworkBlocked(f"outbound connection blocked in tests: {address!r}")
    return _real_connect_ex(self, address)


def _guarded_getaddrinfo(host, *args, **kwargs):  # type: ignore[no-untyped-def]
    name = host.decode() if isinstance(host, bytes) else host
    if name is None or name in ("localhost", "") or name.endswith(FIXTURE_SUFFIX):
        return _real_getaddrinfo("127.0.0.1" if name and name.endswith(FIXTURE_SUFFIX) else host, *args, **kwargs)
    try:
        ipaddress.ip_address(name)
    except ValueError as exc:
        raise OutboundNetworkBlocked(f"DNS lookup blocked in tests: {name!r}") from exc
    return _real_getaddrinfo(host, *args, **kwargs)


socket.socket.connect = _guarded_connect  # type: ignore[method-assign]
socket.socket.connect_ex = _guarded_connect_ex  # type: ignore[method-assign]
socket.getaddrinfo = _guarded_getaddrinfo  # type: ignore[assignment]


# --------------------------------------------------------------------------- PostgreSQL


def _pg_bindir() -> pathlib.Path | None:
    for version in ("18", "17", "16"):
        candidate = pathlib.Path(f"/usr/lib/postgresql/{version}/bin")
        if (candidate / "initdb").exists():
            return candidate
    found = shutil.which("initdb")
    return pathlib.Path(found).parent if found else None


class PgServer:
    """Connection details of the test PostgreSQL server."""

    def __init__(self, host: str, user: str, port: int = 5432, password: str | None = None):
        self.host, self.user, self.port, self.password = host, user, port, password

    def url(self, database: str) -> str:
        auth = self.user if not self.password else f"{self.user}:{self.password}"
        if self.host.startswith("/"):
            return f"postgresql+asyncpg://{auth}@/{database}?host={self.host}&port={self.port}"
        return f"postgresql+asyncpg://{auth}@{self.host}:{self.port}/{database}"

    def psql(self, sql: str, database: str = "postgres") -> str:
        env = dict(os.environ, PGPASSWORD=self.password or "")
        out = subprocess.run(
            ["psql", "-h", self.host, "-p", str(self.port), "-U", self.user, "-d", database,
             "-v", "ON_ERROR_STOP=1", "-Atc", sql],
            check=True, capture_output=True, text=True, env=env,
        )
        return out.stdout.strip()


@pytest.fixture(scope="session")
def pg_server() -> Iterator[PgServer]:
    external = os.environ.get("JM_TEST_DATABASE_URL")
    if external:
        from sqlalchemy.engine import make_url

        url = make_url(external)
        yield PgServer(url.query.get("host") or url.host or "localhost", url.username or "postgres",
                       url.port or 5432, url.password)
        return
    bindir = _pg_bindir()
    if bindir is None:
        pytest.exit("No PostgreSQL server binaries found and JM_TEST_DATABASE_URL is not set", 2)
    base = ROOT / ".pgtest"
    base.mkdir(exist_ok=True)
    run_dir = pathlib.Path(tempfile.mkdtemp(prefix="run-", dir=base))
    data, sock = run_dir / "data", run_dir / "sock"
    sock.mkdir()
    subprocess.run([bindir / "initdb", "-D", data, "-U", "postgres", "-A", "trust", "--no-sync", "-E", "UTF8"],
                   check=True, capture_output=True)
    options = (f"-k {sock} -c listen_addresses='' -c fsync=off -c synchronous_commit=off "
               "-c full_page_writes=off -c max_connections=300 -c shared_buffers=128MB")
    subprocess.run([bindir / "pg_ctl", "-D", data, "-o", options, "-l", run_dir / "server.log", "-w", "start"],
                   check=True, capture_output=True)
    try:
        yield PgServer(str(sock), "postgres")
    finally:
        subprocess.run([bindir / "pg_ctl", "-D", data, "-m", "immediate", "-w", "stop"], capture_output=True)
        shutil.rmtree(run_dir, ignore_errors=True)


@pytest.fixture(scope="session")
def database_url(pg_server: PgServer) -> str:
    """URL of a database created for this test session."""
    name = f"jm_test_{uuid.uuid4().hex[:8]}"
    pg_server.psql(f"CREATE DATABASE {name}")
    return pg_server.url(name)


@pytest.fixture(scope="session")
async def raw_engine(database_url: str) -> AsyncIterator[object]:
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(database_url, pool_size=10, max_overflow=20)
    yield engine
    await engine.dispose()


def run_migrations(url: str, revision: str = "head", *, downgrade: bool = False) -> None:
    from alembic import command
    from alembic.config import Config

    cfg = Config(str(ROOT / "alembic.ini"))
    cfg.attributes["url"] = url
    cfg.attributes["skip_logging"] = True
    (command.downgrade if downgrade else command.upgrade)(cfg, revision)


@pytest.fixture(scope="session")
def migrated_url(database_url: str) -> str:
    run_migrations(database_url)
    return database_url


_SYSTEM_CONFIG_SNAPSHOT: dict[int, str] = {}


@pytest.fixture(scope="session")
async def engine(migrated_url: str) -> AsyncIterator[object]:
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    eng = create_async_engine(migrated_url, pool_size=20, max_overflow=40)
    async with eng.connect() as conn:
        snapshot = (await conn.execute(text("SELECT row_to_json(s)::text FROM system_config s"))).scalar_one()
    _SYSTEM_CONFIG_SNAPSHOT[id(eng)] = snapshot
    yield eng
    await eng.dispose()


async def reset_database(eng) -> None:  # type: ignore[no-untyped-def]
    """Remove all business data and restore the seeded system_config row."""
    from sqlalchemy import text

    from app.database.models import TABLE_NAMES

    tables = ", ".join(t for t in TABLE_NAMES if t != "system_config")
    async with eng.begin() as conn:
        await conn.execute(text(f"TRUNCATE {tables} RESTART IDENTITY CASCADE"))
        await conn.execute(text("DELETE FROM system_config"))
        await conn.execute(
            text("INSERT INTO system_config SELECT * FROM json_populate_record(NULL::system_config, CAST(:s AS json))"),
            {"s": _SYSTEM_CONFIG_SNAPSHOT[id(eng)]},
        )


@pytest.fixture
async def db(engine):  # type: ignore[no-untyped-def]
    """A clean, migrated database for one test."""
    await reset_database(engine)
    yield engine


# --------------------------------------------------------------------------- application fixtures

API_KEYS = {"admin": "admin-key-0123456789", "operator": "operator-key-0123456789",
            "read_only": "reader-key-0123456789"}


def make_settings(database_url: str, **overrides):  # type: ignore[no-untyped-def]
    import hashlib

    from pydantic import SecretStr

    from app.core.settings import ApiKey, Settings

    keys = [ApiKey(key_sha256=hashlib.sha256(v.encode()).hexdigest(), role=role, name=f"test-{role}")  # type: ignore[arg-type]
            for role, v in API_KEYS.items()]
    values = dict(database_url=SecretStr(database_url), api_keys=keys, config_dir=ROOT / "configurations",
                  fixture_host_suffixes=[FIXTURE_SUFFIX], live_access_enabled=False, instance_id="test-host/1")
    values.update(overrides)
    return Settings(**values)


@pytest.fixture(scope="session")
def settings(migrated_url: str):  # type: ignore[no-untyped-def]
    return make_settings(migrated_url)


@pytest.fixture(scope="session")
def app_context(settings, engine):  # type: ignore[no-untyped-def]
    from app.api.common import AppContext
    from app.config.shared import SharedConfigStore
    from app.security.url_guard import UrlGuard

    return AppContext(settings=settings, engine=engine, shared=SharedConfigStore(settings.config_dir),
                      guard=UrlGuard(settings))


@pytest.fixture(scope="session")
async def api_client(app_context):  # type: ignore[no-untyped-def]
    import httpx

    from app.api.app import create_app

    app = create_app(app_context)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://api.test") as client:
        yield client


def auth(role: str = "admin") -> dict[str, str]:
    return {"X-API-Key": API_KEYS[role]}


@pytest.fixture
async def scan_services(engine, settings):  # type: ignore[no-untyped-def]
    """The worker services of this build (fetcher, Host_Limiter, shared configuration) for one test."""
    from app.agents.handlers import build_services

    services = build_services(engine, settings)
    yield services
    await services["scan"].fetcher.aclose()


@pytest.fixture(scope="session")
def synthetic_web():  # type: ignore[no-untyped-def]
    from tests.fixtures.synthetic_site import SyntheticServer, SyntheticWeb

    web = SyntheticWeb()
    server = SyntheticServer(web)
    server.start()
    yield web
    server.stop()


# --------------------------------------------------------------------------- multi-process fixtures


@pytest.fixture(scope="module")
def claim_processes(migrated_url: str):  # type: ignore[no-untyped-def]
    """Three long-lived claimer processes (tests/concurrency/harness.py)."""
    from tests.concurrency.harness import ClaimProcesses

    processes = ClaimProcesses(migrated_url, count=3)
    yield processes
    processes.close()


@pytest.fixture
async def running_log(engine):  # type: ignore[no-untyped-def]
    """Records the exact running-task count after every update of agent_tasks, for one test."""
    from sqlalchemy import text

    from tests.concurrency.harness import DROP_DDL, HIGH_WATER_DDL

    async with engine.begin() as conn:
        for statement in HIGH_WATER_DDL:
            await conn.execute(text(statement))
    yield engine
    async with engine.begin() as conn:
        for statement in DROP_DDL:
            await conn.execute(text(statement))
