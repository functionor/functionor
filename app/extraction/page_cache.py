"""Page cache with HTTP validators (design.md section 8, Requirements 17.3, 17.8, Property 32).

Entries are keyed by Source, configuration version and request key, so entries written under an
earlier configuration are never read after a configuration change.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine


def request_key(url: str) -> str:
    return hashlib.sha256(f"GET {url}".encode()).hexdigest()


@dataclass
class CacheEntry:
    request_key: str
    page_identifier: str
    page_hash: str
    etag: str | None
    http_last_modified: str | None
    identifiers: list[str]
    listing: dict[str, Any]  # parsed listing: items, total, next_cursor, next_link


async def load_entries(engine: AsyncEngine, source_id: uuid.UUID, configuration_version: int) -> dict[str, CacheEntry]:
    async with engine.connect() as conn:
        rows = await conn.execute(text("""
            SELECT request_key, page_identifier, page_hash, etag, http_last_modified, cached_job_identifiers,
                   cached_listing_metadata, next_page_information
              FROM page_cache
             WHERE source_id = :s AND configuration_version = :v AND expires_at > clock_timestamp()"""),
            {"s": source_id, "v": configuration_version})
        return {r.request_key: CacheEntry(r.request_key, r.page_identifier, r.page_hash, r.etag, r.http_last_modified,
                                          list(r.cached_job_identifiers),
                                          {"items": r.cached_listing_metadata, **(r.next_page_information or {})})
                for r in rows}


async def store_entries(conn: AsyncConnection, source_id: uuid.UUID, configuration_version: int,
                        entries: list[CacheEntry], ttl_s: int) -> None:
    if not entries:
        return
    await conn.execute(text("""
        INSERT INTO page_cache (source_id, configuration_version, request_key, page_identifier, page_hash, etag,
                                http_last_modified, cached_job_identifiers, cached_listing_metadata,
                                next_page_information, last_checked_at, expires_at)
        SELECT :s, :v, e.request_key, e.page_identifier, e.page_hash, e.etag, e.http_last_modified,
               ARRAY(SELECT jsonb_array_elements_text(e.identifiers)), e.items, e.next_info, clock_timestamp(),
               clock_timestamp() + make_interval(secs => :ttl)
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS e(request_key text, page_identifier text, page_hash text,
               etag text, http_last_modified text, identifiers jsonb, items jsonb, next_info jsonb)
        ON CONFLICT (source_id, configuration_version, request_key) DO UPDATE
           SET page_hash = EXCLUDED.page_hash, etag = EXCLUDED.etag, http_last_modified = EXCLUDED.http_last_modified,
               cached_job_identifiers = EXCLUDED.cached_job_identifiers,
               cached_listing_metadata = EXCLUDED.cached_listing_metadata,
               next_page_information = EXCLUDED.next_page_information, last_checked_at = EXCLUDED.last_checked_at,
               expires_at = EXCLUDED.expires_at"""),
        {"s": source_id, "v": configuration_version, "ttl": ttl_s,
         "rows": json.dumps([{"request_key": e.request_key, "page_identifier": e.page_identifier,
                              "page_hash": e.page_hash, "etag": e.etag, "http_last_modified": e.http_last_modified,
                              "identifiers": e.identifiers, "items": e.listing.get("items", []),
                              "next_info": {k: v for k, v in e.listing.items() if k != "items"}} for e in entries])})
