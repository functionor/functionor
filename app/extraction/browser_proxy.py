"""Local validating proxy for browser traffic (design.md section 8, Browser fetcher; Requirements 41.4 and 19.6).

Chromium sends every request of a browser context to this proxy, which listens on 127.0.0.1 only. For each
request the proxy:

* validates the target with the URL_Guard (scheme, port, DNS pinning, no private or metadata addresses);
* applies the live-access gate of the assignment's Source;
* paces the domain through the Host_Limiter;
* connects to the validated address only, so a DNS answer cannot change between check and connect.

Plain HTTP requests (absolute-form request lines) are forwarded one per connection (``Connection: close``).
``CONNECT`` opens a validated TCP tunnel for HTTPS; the proxy never sees or alters the TLS content. A proxy
without an access context (``deny_all``) refuses everything; the browser is launched with it, so browser-level
background traffic cannot leave the machine.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections import Counter
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from app.extraction.http import AccessContext, FetchError, HttpFetcher
from app.security.url_guard import UrlBlocked, UrlGuard

log = logging.getLogger(__name__)

MAX_HEAD_BYTES = 64 * 1024
HOP_BY_HOP = {"connection", "keep-alive", "proxy-connection", "proxy-authorization", "proxy-authenticate", "te",
              "trailer", "transfer-encoding", "upgrade"}


@dataclass
class ProxyStats:
    forwarded: Counter[str] = field(default_factory=Counter)  # host -> requests
    refused: Counter[str] = field(default_factory=Counter)  # reason -> requests

    def as_dict(self) -> dict[str, Any]:
        return {"forwarded": sum(self.forwarded.values()), "refused": dict(self.refused),
                "hosts": dict(self.forwarded)}


class ValidatingProxy:
    def __init__(self, guard: UrlGuard, fetcher: HttpFetcher | None, access: AccessContext | None, *,
                 limiter: Any = None, connect_timeout_s: float = 10.0, idle_timeout_s: float = 60.0):
        self.guard, self.fetcher, self.access, self.limiter = guard, fetcher, access, limiter
        self.connect_timeout_s, self.idle_timeout_s = connect_timeout_s, idle_timeout_s
        self.stats = ProxyStats()
        self._server: asyncio.AbstractServer | None = None
        self._tasks: set[asyncio.Task[None]] = set()

    @classmethod
    def deny_all(cls, guard: UrlGuard) -> ValidatingProxy:
        return cls(guard, None, None)

    @property
    def url(self) -> str:
        assert self._server is not None
        host, port = self._server.sockets[0].getsockname()[:2]
        return f"http://{host}:{port}"

    async def start(self) -> ValidatingProxy:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        return self

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await self._server.wait_closed()
        for task in list(self._tasks):
            task.cancel()
        self._server = None

    # ------------------------------------------------------------------ connection handling

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)
        try:
            await asyncio.wait_for(self._handle(reader, writer), timeout=self.idle_timeout_s * 5)
        except (TimeoutError, ConnectionError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            pass
        except Exception:  # a proxy error must never reach the event loop
            log.exception("browser proxy connection failed")
        finally:
            if task is not None:
                self._tasks.discard(task)
            with contextlib.suppress(Exception):
                writer.close()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = await reader.readuntil(b"\r\n\r\n")
        if len(head) > MAX_HEAD_BYTES:
            await self._refuse(writer, 431, "request header too large")
            return
        lines = head.decode("latin-1").split("\r\n")
        try:
            method, target, version = lines[0].split(" ", 2)
        except ValueError:
            await self._refuse(writer, 400, "bad request line")
            return
        headers = [line.split(":", 1) for line in lines[1:] if ":" in line]
        if method.upper() == "CONNECT":
            await self._tunnel(target, reader, writer)
        else:
            await self._forward(method, target, version, headers, reader, writer)

    async def _validate(self, url: str) -> tuple[str, int]:
        """The address and port to connect to, or ``PermissionError`` with the reason."""
        if self.access is None or self.fetcher is None:
            raise PermissionError("no_assignment")
        try:
            _, host, _ = self.guard.check_syntax(url)
            if not self.guard.is_fixture_host(host) and not self.fetcher.live_access_enabled:
                raise PermissionError("live_access_disabled")  # refused before any DNS lookup
            target = await self.guard.resolve(url)
            self.fetcher.check_access(target, self.access)
        except PermissionError:
            raise
        except UrlBlocked as exc:
            raise PermissionError("url_blocked") from exc
        except FetchError as exc:
            raise PermissionError(exc.kind) from exc
        except Exception as exc:  # resolver failures and anything unexpected: refuse, never forward
            raise PermissionError("validation_failed") from exc
        return target.addresses[0], target.port

    async def _open(self, url: str) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, str]:
        address, port = await self._validate(url)
        host = (urlsplit(url).hostname or "").lower()
        if self.limiter is not None:
            async with self.limiter(host):
                pass  # pacing only: the slot is taken, the request follows at once
        upstream = await asyncio.wait_for(asyncio.open_connection(address, port), timeout=self.connect_timeout_s)
        self.stats.forwarded[host] += 1
        return upstream[0], upstream[1], host

    async def _refuse(self, writer: asyncio.StreamWriter, status: int, reason: str) -> None:
        self.stats.refused[reason] += 1
        body = reason.encode()
        writer.write(f"HTTP/1.1 {status} Refused\r\nContent-Type: text/plain\r\nContent-Length: {len(body)}\r\n"
                     f"Connection: close\r\n\r\n".encode() + body)
        with contextlib.suppress(ConnectionError):
            await writer.drain()

    async def _tunnel(self, authority: str, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        host, _, port = authority.rpartition(":")
        url = f"https://{host.strip('[]')}:{port or 443}/"
        try:
            up_reader, up_writer, _ = await self._open(url)
        except PermissionError as exc:
            await self._refuse(writer, 403, str(exc))
            return
        except (OSError, TimeoutError):
            await self._refuse(writer, 502, "connect_failed")
            return
        writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        await writer.drain()
        await self._relay(reader, writer, up_reader, up_writer)

    async def _forward(self, method: str, url: str, version: str, headers: list[list[str]],
                       reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        parts = urlsplit(url)
        if parts.scheme.lower() != "http":
            await self._refuse(writer, 400, "absolute_http_url_required")
            return
        try:
            up_reader, up_writer, _ = await self._open(url)
        except PermissionError as exc:
            await self._refuse(writer, 403, str(exc))
            return
        except (OSError, TimeoutError):
            await self._refuse(writer, 502, "connect_failed")
            return
        path = urlunsplit(("", "", parts.path or "/", parts.query, ""))
        kept = [(k.strip(), v.strip()) for k, v in headers if k.strip().lower() not in HOP_BY_HOP]
        length = next((int(v) for k, v in kept if k.lower() == "content-length" and v.isdigit()), 0)
        head = f"{method} {path} HTTP/1.1\r\n" + "".join(f"{k}: {v}\r\n" for k, v in kept) + "Connection: close\r\n\r\n"
        up_writer.write(head.encode("latin-1"))
        if length:
            up_writer.write(await reader.readexactly(length))
        await up_writer.drain()
        try:
            while chunk := await asyncio.wait_for(up_reader.read(65536), timeout=self.idle_timeout_s):
                writer.write(chunk)
                await writer.drain()
        finally:
            with contextlib.suppress(Exception):
                up_writer.close()

    async def _relay(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                     up_reader: asyncio.StreamReader, up_writer: asyncio.StreamWriter) -> None:
        async def pipe(source: asyncio.StreamReader, sink: asyncio.StreamWriter) -> None:
            try:
                while chunk := await asyncio.wait_for(source.read(65536), timeout=self.idle_timeout_s):
                    sink.write(chunk)
                    await sink.drain()
            except (ConnectionError, TimeoutError, asyncio.IncompleteReadError):
                pass
            finally:
                with contextlib.suppress(Exception):
                    sink.close()

        await asyncio.gather(pipe(reader, up_writer), pipe(up_reader, writer))
