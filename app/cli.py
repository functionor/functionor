"""Entry points: ``app api``, ``app manager``, ``app worker`` and ``app reporting`` (Requirement 42.1).

All four can run on one server, as separate processes or Compose services.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys

from app.core.logging import configure_logging
from app.core.settings import get_settings

log = logging.getLogger("app")


def _stop_event() -> asyncio.Event:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    return stop


async def _manager() -> None:
    from app.database.engine import create_engine
    from app.manager.service import ManagerService

    engine = create_engine(get_settings(), pool_size=4, max_overflow=2)
    try:
        await ManagerService(engine).run(_stop_event())
    finally:
        await engine.dispose()


async def _worker(pools: list[str], exit_when_idle: bool) -> None:
    from app.agents.handlers import build_runtime, close_services
    from app.database.engine import create_engine

    settings = get_settings()
    engine = create_engine(settings)
    stop = _stop_event()
    runtime = None
    try:
        runtime = await build_runtime(engine, settings, pools)
        if exit_when_idle:
            asyncio.create_task(_stop_when_idle(runtime, stop))
        await runtime.run(stop)
    finally:
        if runtime is not None:
            await close_services(runtime.services)
        await engine.dispose()


async def _stop_when_idle(runtime, stop: asyncio.Event, idle_s: float = 60.0) -> None:  # type: ignore[no-untyped-def]
    from app.agents.worker import WorkerState

    quiet_since = None
    while not stop.is_set():
        await asyncio.sleep(2.0)
        busy = any(w.state in (WorkerState.BUSY, WorkerState.DRAINING) for w in runtime.workers.values())
        quiet_since = None if busy else (quiet_since or asyncio.get_running_loop().time())
        if quiet_since is not None and asyncio.get_running_loop().time() - quiet_since >= idle_s:
            log.info("no claimable work; exiting")
            stop.set()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="app", description="Job monitoring framework")
    sub = parser.add_subparsers(dest="command", required=True)
    api = sub.add_parser("api", help="run the REST API")
    api.add_argument("--host", default="127.0.0.1")
    api.add_argument("--port", type=int, default=8000)
    sub.add_parser("manager", help="run the manager (leader or standby)")
    worker = sub.add_parser("worker", help="run a worker runtime")
    worker.add_argument("--pools", default="monitoring,enrichment")
    worker.add_argument("--exit-when-idle", action="store_true")
    sub.add_parser("reporting", help="run the CEO reporting service")
    args = parser.parse_args(argv)
    settings = get_settings()
    configure_logging(settings.log_level)
    if args.command == "api":
        import uvicorn

        uvicorn.run("app.api.app:create_app", factory=True, host=args.host, port=args.port, log_config=None)
    elif args.command == "manager":
        asyncio.run(_manager())
    elif args.command == "worker":
        asyncio.run(_worker([p.strip() for p in args.pools.split(",") if p.strip()], args.exit_when_idle))
    elif args.command == "reporting":
        from app.ceo.service import run_reporting

        asyncio.run(run_reporting(settings, _stop_event))
    return 0


if __name__ == "__main__":
    sys.exit(main())
