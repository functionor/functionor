"""Outbound URL validation against server-side request forgery (Requirement 41.4).

* Only http and https on allowed ports; no credentials in URLs.
* Every resolved address must be globally routable: private, loopback, link-local (including
  cloud metadata at 169.254.169.254), CGNAT, multicast, reserved, IPv6 ULA and IPv4-mapped forms
  are refused. A hostname with any refused address is refused.
* The HTTP client connects to the validated address only (see ``app.extraction.http``), so a DNS
  answer cannot change between validation and connection.
* Hosts under configured fixture suffixes map to the fixture address. They exist only in tests
  and local development.
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from urllib.parse import urlsplit

from app.core.settings import Settings

Resolver = Callable[[str, int], Awaitable[list[str]]]


class UrlBlocked(ValueError):
    """The URL or one of its resolved addresses is not allowed."""


def ip_blocked(address: str) -> bool:
    ip = ipaddress.ip_address(address)
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            return ip_blocked(str(ip.ipv4_mapped))
        if ip.sixtofour is not None or ip.teredo is not None:
            return True
    return (not ip.is_global) or ip.is_multicast or ip.is_reserved or ip.is_unspecified


@dataclass(frozen=True)
class Target:
    scheme: str
    host: str
    port: int
    addresses: tuple[str, ...]
    fixture: bool


async def system_resolver(host: str, port: int) -> list[str]:
    infos = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return sorted({info[4][0] for info in infos})


class UrlGuard:
    def __init__(self, settings: Settings, resolver: Resolver | None = None):
        self.fixture_suffixes = tuple(s.lower() for s in settings.fixture_host_suffixes)
        self.fixture_ip = settings.fixture_ip
        self.allowed_ports = set(settings.allowed_ports)
        self.resolver = resolver or system_resolver

    def is_fixture_host(self, host: str) -> bool:
        host = host.lower()
        return any(host == s.lstrip(".") or host.endswith(s if s.startswith(".") else "." + s)
                   for s in self.fixture_suffixes)

    def check_syntax(self, url: str) -> tuple[str, str, int]:
        """Validate scheme, credentials, host and port without DNS. Returns (scheme, host, port)."""
        try:
            parts = urlsplit(url)
            port = parts.port
        except ValueError as exc:
            raise UrlBlocked(f"invalid URL: {exc}") from exc
        scheme = parts.scheme.lower()
        if scheme not in ("http", "https"):
            raise UrlBlocked("only http and https URLs are allowed")
        if parts.username or parts.password:
            raise UrlBlocked("URLs with credentials are not allowed")
        host = (parts.hostname or "").lower().rstrip(".")
        if not host:
            raise UrlBlocked("URL has no host")
        port = port or (443 if scheme == "https" else 80)
        fixture = self.is_fixture_host(host)
        if not fixture and port not in self.allowed_ports:
            raise UrlBlocked(f"port {port} is not allowed")
        try:
            ipaddress.ip_address(host)
            literal = True
        except ValueError:
            literal = False
        if literal and ip_blocked(host):
            raise UrlBlocked(f"address {host} is not allowed")
        if not fixture and (host == "localhost" or host.endswith((".localhost", ".local", ".internal",
                                                                   ".localdomain", ".home.arpa"))):
            raise UrlBlocked(f"host {host} is not allowed")
        return scheme, host, port

    async def resolve(self, url: str) -> Target:
        scheme, host, port = self.check_syntax(url)
        if self.is_fixture_host(host):
            return Target(scheme, host, port, (self.fixture_ip,), True)
        try:
            ipaddress.ip_address(host)
            addresses = [host]
        except ValueError:
            try:
                addresses = await self.resolver(host, port)
            except OSError as exc:
                raise UrlBlocked(f"cannot resolve {host}: {exc}") from exc
        if not addresses:
            raise UrlBlocked(f"{host} has no addresses")
        blocked = [a for a in addresses if ip_blocked(a)]
        if blocked:
            raise UrlBlocked(f"{host} resolves to a non-public address")
        return Target(scheme, host, port, tuple(addresses), False)
