"""Smoke tests for the test harness itself (tasks.md, task 1)."""

from __future__ import annotations

import socket

import pytest
from sqlalchemy import text

from tests.conftest import OutboundNetworkBlocked


async def test_database_is_reachable(raw_engine) -> None:
    async with raw_engine.connect() as conn:
        version = (await conn.execute(text("SHOW server_version_num"))).scalar_one()
    assert int(version) >= 160000, "PostgreSQL 16 or newer is required"


def test_outbound_connections_are_blocked() -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        with pytest.raises(OutboundNetworkBlocked):
            sock.connect(("203.0.113.10", 80))  # TEST-NET-3: never routed


def test_public_dns_lookups_are_blocked() -> None:
    with pytest.raises(OutboundNetworkBlocked):
        socket.getaddrinfo("example.com", 443)


def test_fixture_hosts_resolve_to_loopback() -> None:
    infos = socket.getaddrinfo("acme.synthetic.test", 80, type=socket.SOCK_STREAM)
    assert {info[4][0] for info in infos} == {"127.0.0.1"}
