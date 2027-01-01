"""Run a private PostgreSQL cluster for local development without Docker or root rights.

Usage:
    uv run python scripts/devdb.py start     # create (first time) and start; prints JM_DATABASE_URL
    uv run python scripts/devdb.py url       # print the URL
    uv run python scripts/devdb.py stop

The cluster lives in .pgdev/ and listens only on a Unix socket inside that directory.
Machines with Docker can use docker-compose.dev.yml instead.
"""

from __future__ import annotations

import pathlib
import shutil
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
BASE = ROOT / ".pgdev"
DATA, SOCK = BASE / "data", BASE / "sock"
DATABASE = "jm"


def _bindir() -> pathlib.Path:
    for version in ("18", "17", "16"):
        candidate = pathlib.Path(f"/usr/lib/postgresql/{version}/bin")
        if (candidate / "initdb").exists():
            return candidate
    found = shutil.which("initdb")
    if not found:
        sys.exit("PostgreSQL server binaries (initdb, pg_ctl) not found")
    return pathlib.Path(found).parent


def url() -> str:
    return f"postgresql+asyncpg://postgres@/{DATABASE}?host={SOCK}"


def start() -> None:
    bindir = _bindir()
    if not DATA.exists():
        SOCK.mkdir(parents=True, exist_ok=True)
        subprocess.run([bindir / "initdb", "-D", DATA, "-U", "postgres", "-A", "trust", "-E", "UTF8"],
                       check=True, capture_output=True)
    status = subprocess.run([bindir / "pg_ctl", "-D", DATA, "status"], capture_output=True)
    if status.returncode != 0:
        subprocess.run([bindir / "pg_ctl", "-D", DATA, "-o", f"-k {SOCK} -c listen_addresses=''",
                        "-l", BASE / "server.log", "-w", "start"], check=True, capture_output=True)
    exists = subprocess.run(["psql", "-h", str(SOCK), "-U", "postgres", "-d", "postgres", "-Atc",
                             f"SELECT 1 FROM pg_database WHERE datname = '{DATABASE}'"],
                            check=True, capture_output=True, text=True).stdout.strip()
    if not exists:
        subprocess.run(["psql", "-h", str(SOCK), "-U", "postgres", "-d", "postgres", "-c",
                        f"CREATE DATABASE {DATABASE}"], check=True, capture_output=True)
    print(f"JM_DATABASE_URL={url()}")


def stop() -> None:
    subprocess.run([_bindir() / "pg_ctl", "-D", DATA, "-m", "fast", "-w", "stop"], capture_output=True)


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else "start"
    {"start": start, "stop": stop, "url": lambda: print(url())}[command]()
