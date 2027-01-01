"""URL normalization (Requirement 22.3, Property 36).

Normalization is idempotent: scheme and host are lowercased, default ports and fragments are
removed, percent-encoding is made canonical, tracking parameters are removed unless they are
allowlisted as job-identifying, and the remaining query parameters are sorted.
"""

from __future__ import annotations

import fnmatch
import re
from collections.abc import Iterable
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

DEFAULT_TRACKING_DENYLIST: tuple[str, ...] = (
    "utm_*", "gclid", "fbclid", "mc_*", "ref", "source", "_hsenc", "_hsmi", "trk", "trackingid",
)
_DEFAULT_PORTS = {"http": 80, "https": 443}
_PATH_SAFE = "/%:@!$&'()*+,;=-._~"
_PCT = re.compile(r"%[0-9a-fA-F]{2}")


class InvalidUrl(ValueError):
    pass


def _host(hostname: str) -> str:
    host = hostname.lower().rstrip(".")
    try:
        host.encode("ascii")
    except UnicodeEncodeError:
        host = host.encode("idna").decode("ascii")
    return f"[{host}]" if ":" in host else host


def is_tracking_param(name: str, denylist: Iterable[str]) -> bool:
    lowered = name.lower()
    return any(fnmatch.fnmatchcase(lowered, pattern.lower()) for pattern in denylist)


def normalize_url(url: str, keep_params: Iterable[str] = (),
                  denylist: Iterable[str] = DEFAULT_TRACKING_DENYLIST) -> str:
    try:
        parts = urlsplit(url.strip())
        port = parts.port
    except ValueError as exc:
        raise InvalidUrl(f"invalid URL: {exc}") from exc
    scheme = parts.scheme.lower()
    if scheme not in _DEFAULT_PORTS or not parts.hostname:
        raise InvalidUrl("URL must be absolute http or https")
    host = _host(parts.hostname)
    netloc = host if port in (None, _DEFAULT_PORTS[scheme]) else f"{host}:{port}"
    path = quote(parts.path or "/", safe=_PATH_SAFE)
    path = _PCT.sub(lambda m: m.group(0).upper(), path)
    keep = {k.lower() for k in keep_params}
    denylist = tuple(denylist)
    params = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True)
              if k.lower() in keep or not is_tracking_param(k, denylist)]
    query = urlencode(sorted(params), quote_via=quote, safe="-._~")
    return urlunsplit((scheme, netloc, path, query, ""))


def domain_of(url: str) -> str:
    """Lowercase host (IDNA) without port, used for host limits."""
    hostname = urlsplit(url).hostname
    if not hostname:
        raise InvalidUrl("URL has no host")
    return _host(hostname).strip("[]")


def resolve_relative(base: str, link: str) -> str:
    from urllib.parse import urljoin

    return urljoin(base, link)
