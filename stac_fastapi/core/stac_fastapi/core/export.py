"""Delegated exports of search results via the sfeos-exporter sidecar.

A ``?f=parquet|fgb|ndjson`` query parameter on the ItemCollection endpoints
(``GET``/``POST /search``, ``GET /collections/{collection_id}/items``) asks for
a downloadable file instead of an inline JSON response. The STAC search is
compiled to a search-engine query exactly as for a normal search; the resolved
index names and query clause are handed to the sfeos-exporter sidecar, which
pages through the result set itself and materializes the file.

Exports ignore ``limit``/``token`` pagination and ``sortby`` — the whole
matching set is exported (capped by ``EXPORT_MAX_ITEMS``), paged by the
exporter in ``_shard_doc`` order. Set ``EXPORT_APPLY_LIMIT=true`` to cap
exports by the request's ``limit`` instead.

Any access-control filtering (``HIDE_ITEM_PATH``) is baked into the compiled
query before it is sent: the exporter is unauthenticated, so the query is the
security boundary.

The ``compute_query_hash`` helpers below are vendored verbatim from
``sfeos_exporter/hashing.py`` (github.com/StacLabs/sfeos-exporter); the two
implementations must produce byte-identical canonical payloads.
"""

from __future__ import annotations

import hashlib
import logging
import os
from copy import deepcopy
from typing import TYPE_CHECKING, Any

import orjson
from fastapi import HTTPException, Request
from starlette.responses import JSONResponse, RedirectResponse, Response

from stac_fastapi.core.utilities import get_bool_env, get_int_env

if TYPE_CHECKING:
    import httpx

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Vendored from sfeos_exporter/hashing.py @ v0.2.0 — keep in sync.
# ---------------------------------------------------------------------------

_SORTED_STRING_LIST_FIELDS = {
    ("indices",),
    ("fields", "include"),
    ("fields", "exclude"),
    ("normalization", "strip_root_fields"),
    ("normalization", "strip_link_rels"),
}


def _normalize_numbers(value: Any) -> Any:
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, list):
        return [_normalize_numbers(item) for item in value]
    if isinstance(value, dict):
        return {key: _normalize_numbers(val) for key, val in value.items()}
    return value


def _sort_unique_str_array(values: list[str]) -> list[str]:
    return sorted(set(values))


def canonical_hash_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Reduce an export request to the hashed canonical payload."""
    base = {
        "fields": payload.get("fields", {"include": [], "exclude": []}),
        "format": payload["format"],
        "indices": payload.get("indices", []),
        "max_items": payload.get("max_items", 500000),
        "normalization": payload.get(
            "normalization",
            {"strip_link_rels": [], "strip_root_fields": []},
        ),
        "query": payload["query"],
        "schema_version": payload.get("schema_version", 1),
        "sort": payload.get("sort", [{"_shard_doc": "asc"}]),
    }

    normalized = _normalize_numbers(deepcopy(base))
    for path in _SORTED_STRING_LIST_FIELDS:
        ref = normalized
        for key in path[:-1]:
            ref = ref.setdefault(key, {})
        ref[path[-1]] = _sort_unique_str_array(ref.get(path[-1], []))
    return normalized


def canonical_hash_string(payload: dict[str, Any]) -> str:
    """Serialize the canonical payload with sorted keys."""
    canonical = canonical_hash_payload(payload)
    return orjson.dumps(canonical, option=orjson.OPT_SORT_KEYS).decode("utf-8")


def compute_query_hash(payload: dict[str, Any]) -> str:
    """Return the SHA-256 hex of the canonical export payload."""
    canonical = canonical_hash_string(payload).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DEFAULT_EXPORT_MAX_ITEMS = 500_000
# Root fields SFEOS index mappings add that are not part of the STAC item, and
# self-referential link rels the serializer regenerates on read.
DEFAULT_STRIP_ROOT_FIELDS = ["bbox_shape", "collection_generation"]
DEFAULT_STRIP_LINK_RELS = ["self", "root", "parent", "collection"]
# Exports are paged by the exporter itself; _shard_doc is the stable, cheap
# order required for search_after. User sortby never applies.
EXPORT_SORT = [{"_shard_doc": "asc"}]
EXPORT_ENDPOINT = "/internal/v1/exports"


def exporter_url() -> str | None:
    """Return the internal base URL of the sfeos-exporter sidecar, or None if unset."""
    return (os.getenv("EXPORTER_URL", "").strip().rstrip("/")) or None


def export_public_base() -> str:
    """Origin clients use for ``/exports/*``; empty means the SFEOS origin."""
    return os.getenv("EXPORT_PUBLIC_BASE", "").strip().rstrip("/")


def export_formats() -> frozenset[str]:
    """Export formats enabled via ``EXPORT_FORMATS`` (comma-separated)."""
    raw = os.getenv("EXPORT_FORMATS", "parquet,fgb,ndjson")
    return frozenset(f.strip().lower() for f in raw.split(",") if f.strip())


def export_max_items(limit: int | None) -> int:
    """Cap for exported items.

    With ``EXPORT_APPLY_LIMIT=true`` the request's resolved ``limit`` crops the
    export as well; otherwise the full matching set is exported up to
    ``EXPORT_MAX_ITEMS`` (which must not exceed the exporter's own cap).
    """
    cap = get_int_env("EXPORT_MAX_ITEMS", default=DEFAULT_EXPORT_MAX_ITEMS)
    # The exporter validates 1 <= max_items <= 10M; an out-of-range env value
    # is a config error, so clamp it rather than failing every export with 422.
    if cap < 1 or cap > 10_000_000:
        logger.warning("EXPORT_MAX_ITEMS=%d out of range; clamping.", cap)
        cap = min(max(cap, 1), 10_000_000)
    if get_bool_env("EXPORT_APPLY_LIMIT", default=False) and limit:
        return min(limit, cap)
    return cap


def export_wait_secs() -> int:
    """Seconds the exporter waits before answering 202 (0–300, clamped)."""
    wait = get_int_env("EXPORT_WAIT_SECS", default=15)
    if wait < 0 or wait > 300:
        logger.warning("EXPORT_WAIT_SECS=%d out of range; clamping.", wait)
        wait = min(max(wait, 0), 300)
    return wait


def _csv_env(name: str, default: list[str]) -> list[str]:
    raw = os.getenv(name)
    if raw is None:
        return list(default)
    return [v.strip() for v in raw.split(",") if v.strip()]


def _excluded_source_fields() -> list[str]:
    """``EXCLUDED_FROM_ITEMS`` fields, dropped at the engine via ``_source``.

    Exclusion paths are item-root-relative (``properties.x``, ``assets.y``) —
    the same paths the stored ``_source`` uses — and the search engines'
    ``_source.excludes`` supports them verbatim (dotted paths, wildcards), so
    exclusions apply to exports exactly as they do to API responses. The
    exporter force-includes STAC-required root fields but still honors the
    excluded subtrees beneath them.
    """
    return _csv_env("EXCLUDED_FROM_ITEMS", [])


def parse_export_format(request: Request) -> str | None:
    """Return the export format requested via ``?f=``, or None for JSON.

    When no exporter is configured, unrecognized ``f`` values are ignored
    (as releases without export support did); recognized export formats
    still return the format so ``run_export`` can answer 501. With an
    exporter configured, unknown ``f`` values are a strict 400.

    Raises:
        HTTPException: 400 if ``f`` is neither a JSON alias nor an enabled
            export format (exporter configured); 501 when
            ``STAC_INDEX_ASSETS=true`` — exports need the stored ``assets``
            dict shape that mode replaces with an ``es_key`` array, which
            would also defeat ``assets.*`` exclusions.
    """
    f = request.query_params.get("f")
    if not f:
        return None
    f = f.strip().lower()
    if f in ("json", "geojson"):
        return None
    formats = export_formats()
    if f not in formats:
        if exporter_url() is None:
            return None
        supported = ", ".join(sorted({"json", *formats}))
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported format parameter f='{f}'. Supported values: {supported}",
        )
    if get_bool_env("STAC_INDEX_ASSETS", default=False):
        raise HTTPException(
            status_code=501,
            detail="Exports are not supported while STAC_INDEX_ASSETS=true.",
        )
    return f


# ---------------------------------------------------------------------------
# Exporter call and response translation
# ---------------------------------------------------------------------------


def export_request_payload(
    format: str,
    indices: list[str],
    query: dict[str, Any],
    limit: int | None,
) -> dict[str, Any]:
    """Build the ExportRequest body for ``POST /internal/v1/exports``."""
    payload = {
        "schema_version": 1,
        "format": format,
        "indices": indices,
        "query": query,
        "sort": EXPORT_SORT,
        "fields": {"include": [], "exclude": _excluded_source_fields()},
        "normalization": {
            "strip_root_fields": _csv_env(
                "EXPORT_STRIP_ROOT_FIELDS", DEFAULT_STRIP_ROOT_FIELDS
            ),
            "strip_link_rels": _csv_env(
                "EXPORT_STRIP_LINK_RELS", DEFAULT_STRIP_LINK_RELS
            ),
        },
        "max_items": export_max_items(limit),
        "wait_secs": export_wait_secs(),
    }
    payload["query_hash"] = compute_query_hash(payload)
    return payload


async def run_export(
    format: str,
    indices: list[str],
    query: dict[str, Any],
    limit: int | None,
    client: httpx.AsyncClient | None = None,
) -> Response:
    """Submit an export to the sidecar and translate its response.

    Args:
        format: The export format (``parquet``, ``fgb`` or ``ndjson``).
        indices: Index names/patterns the exporter should scan.
        query: The compiled ``query`` clause of the ``_search`` body.
        limit: The request's resolved result limit, applied only when
            ``EXPORT_APPLY_LIMIT=true``.
        client: Optional HTTP client (tests inject a MockTransport client).

    Returns:
        303 redirect to the finished file when the exporter already has it,
        or a 202 pointing at the job status URL while it is still running.

    Raises:
        HTTPException: 501 when no exporter is configured, 404 for an empty
            result set, 413 when the result exceeds the exporter's cap,
            503 when the export queue is full, 502 on any other failure.
    """
    base = exporter_url()
    if base is None:
        raise HTTPException(
            status_code=501,
            detail="Exports are not enabled on this server.",
        )

    try:
        import httpx
    except ImportError:
        raise HTTPException(
            status_code=501,
            detail="Exports require httpx; install stac-fastapi-core[exporter].",
        )

    try:
        payload = export_request_payload(format, indices, query, limit)
        body_bytes = orjson.dumps(payload)
    except TypeError as e:
        logger.error("Export payload for %s is not JSON-serializable: %s", base, e)
        raise HTTPException(
            status_code=502, detail="Export request could not be serialized."
        )
    wait_secs = payload["wait_secs"]

    owns_client = client is None
    if owns_client:
        client = httpx.AsyncClient(timeout=httpx.Timeout(wait_secs + 60.0))
    try:
        resp = await client.post(
            f"{base}{EXPORT_ENDPOINT}",
            content=body_bytes,
            headers={"content-type": "application/json"},
        )
    except httpx.InvalidURL:
        # Not an HTTPError subclass — a malformed EXPORTER_URL would 500.
        logger.error("EXPORTER_URL %r produced an invalid request URL", base)
        raise HTTPException(status_code=502, detail="Export service is misconfigured.")
    except httpx.HTTPError as e:
        logger.error("Export request to %s failed: %s", base, e)
        raise HTTPException(status_code=502, detail="Export service unavailable.")
    finally:
        if owns_client:
            await client.aclose()

    return translate_export_response(resp)


def translate_export_response(resp: httpx.Response) -> Response:
    """Map an exporter response onto the client-facing redirect/status.

    The exporter never redirects; SFEOS mints the ``Location`` headers from
    the host-relative paths in the job status, prefixed by
    ``EXPORT_PUBLIC_BASE``.

    Raises:
        HTTPException: translated per the exporter's error envelope.
    """
    try:
        body = resp.json()
    except ValueError:
        body = None

    public_base = export_public_base()

    if resp.status_code == 200 and isinstance(body, dict):
        if body.get("state") == "ready" and body.get("download_path"):
            return RedirectResponse(
                url=f"{public_base}{body['download_path']}", status_code=303
            )
        error = body.get("error")
        message = error.get("message") if isinstance(error, dict) else error
        raise HTTPException(
            status_code=502,
            detail=message or "Export service returned a failed job.",
        )

    if resp.status_code == 202 and isinstance(body, dict):
        if not body.get("status_path"):
            raise HTTPException(
                status_code=502, detail="Export service returned no status path."
            )
        retry_after = resp.headers.get("retry-after") or str(
            body.get("retry_after_secs") or 5
        )
        return JSONResponse(
            status_code=202,
            content=body,
            headers={
                "Location": f"{public_base}{body['status_path']}?redirect=true",
                "Retry-After": retry_after,
            },
        )

    _raise_export_error(resp, body)
    raise AssertionError("unreachable")


def _raise_export_error(resp: httpx.Response, body: Any) -> None:
    """Translate an exporter error envelope into the mapped HTTPException."""
    detail = body.get("detail") if isinstance(body, dict) else None
    code = detail.get("code") if isinstance(detail, dict) else None
    message = "Export failed."
    if isinstance(detail, dict):
        message = detail.get("message") or message

    if resp.status_code == 400 and code == "HashMismatch":
        # The vendored hash diverged from the exporter's — a bug, not user error.
        logger.error("Exporter rejected our query_hash: %s", message)
        raise HTTPException(status_code=500, detail="Export request failed.")

    if resp.status_code == 422 and code == "EmptyResultSet":
        raise HTTPException(
            status_code=404, detail="The search matched no items to export."
        )

    if resp.status_code == 422 and code == "ItemLimitExceeded":
        estimated = (
            (detail.get("details") or {}).get("estimated_items")
            if isinstance(detail, dict)
            else None
        )
        detail_msg = "The search matches too many items to export; narrow the query."
        if estimated is not None:
            detail_msg = (
                f"The search matches about {estimated} items, over the export "
                "limit; narrow the query."
            )
        raise HTTPException(status_code=413, detail=detail_msg)

    if resp.status_code == 503:
        headers = {}
        retry_after = resp.headers.get("retry-after")
        if retry_after:
            headers["Retry-After"] = retry_after
        raise HTTPException(
            status_code=503,
            detail="Export queue is full; retry later.",
            headers=headers,
        )

    logger.error(
        "Export failed: status=%s code=%s message=%s",
        resp.status_code,
        code,
        message,
    )
    raise HTTPException(status_code=502, detail=message)
