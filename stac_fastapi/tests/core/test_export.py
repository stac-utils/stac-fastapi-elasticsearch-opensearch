"""Unit tests for the sfeos-exporter export delegation."""

from types import SimpleNamespace

import httpx
import pytest
from fastapi import HTTPException

from stac_fastapi.core.export import (
    canonical_hash_string,
    compute_query_hash,
    export_max_items,
    export_request_payload,
    export_wait_secs,
    parse_export_format,
    run_export,
    translate_export_response,
)

GOLDEN_CANONICAL = (
    '{"fields":{"exclude":[],"include":[]},"format":"parquet",'
    '"indices":["items-a","items-b"],"max_items":1000,'
    '"normalization":{"strip_link_rels":["self"],"strip_root_fields":["bbox_shape"]},'
    '"query":{"range":{"properties.eo:cloud_cover":{"lte":10}}},'
    '"schema_version":1,"sort":[{"_shard_doc":"asc"}]}'
)


def _request(f: str | None) -> SimpleNamespace:
    return SimpleNamespace(query_params={} if f is None else {"f": f})


class TestCanonicalHash:
    """The vendored hashing must reproduce the exporter's canonical form exactly."""

    def test_golden_vector(self):
        payload = {
            "format": "parquet",
            "indices": ["items-b", "items-a", "items-a"],
            "max_items": 1000,
            "normalization": {
                "strip_link_rels": ["self", "self"],
                "strip_root_fields": ["bbox_shape"],
            },
            "query": {"range": {"properties.eo:cloud_cover": {"lte": 10.0}}},
        }
        assert canonical_hash_string(payload) == GOLDEN_CANONICAL

    def test_hash_is_sha256_hex(self):
        digest = compute_query_hash(
            {"format": "fgb", "query": {"match_all": {}}, "max_items": 1}
        )
        assert len(digest) == 64
        int(digest, 16)

    def test_unhashed_fields_do_not_change_canonical(self):
        payload = {
            "format": "parquet",
            "query": {"match_all": {}},
            "max_items": 10,
        }
        base = canonical_hash_string(payload)
        assert (
            canonical_hash_string({**payload, "wait_secs": 99, "query_hash": "x"})
            == base
        )

    def test_index_order_does_not_matter(self):
        a = compute_query_hash(
            {
                "format": "parquet",
                "indices": ["items-a", "items-b"],
                "query": {},
                "max_items": 1,
            }
        )
        b = compute_query_hash(
            {
                "format": "parquet",
                "indices": ["items-b", "items-a"],
                "query": {},
                "max_items": 1,
            }
        )
        assert a == b


class TestParseExportFormat:
    def test_absent_and_json_pass_through(self):
        assert parse_export_format(_request(None)) is None
        assert parse_export_format(_request("json")) is None
        assert parse_export_format(_request("geojson")) is None

    @pytest.mark.parametrize("f", ["parquet", "fgb", "ndjson", "PARQUET"])
    def test_enabled_formats(self, f):
        assert parse_export_format(_request(f)) == f.lower()

    def test_unknown_format_is_400(self, monkeypatch):
        monkeypatch.setenv("EXPORTER_URL", "http://exporter")
        with pytest.raises(HTTPException) as exc_info:
            parse_export_format(_request("csv"))
        assert exc_info.value.status_code == 400
        assert "parquet" in exc_info.value.detail

    def test_unknown_format_ignored_without_exporter(self, monkeypatch):
        """No EXPORTER_URL: unknown f is ignored for back-compat — releases
        without export support ignored f entirely (f=html etc.)."""
        monkeypatch.delenv("EXPORTER_URL", raising=False)
        assert parse_export_format(_request("csv")) is None
        assert parse_export_format(_request("html")) is None

    def test_export_format_still_surfaces_without_exporter(self, monkeypatch):
        """f=parquet with no EXPORTER_URL still returns the format so
        run_export can answer 501 rather than silently ignoring it."""
        monkeypatch.delenv("EXPORTER_URL", raising=False)
        assert parse_export_format(_request("parquet")) == "parquet"

    def test_disabled_format_is_400(self, monkeypatch):
        monkeypatch.setenv("EXPORTER_URL", "http://exporter")
        monkeypatch.setenv("EXPORT_FORMATS", "fgb")
        with pytest.raises(HTTPException) as exc_info:
            parse_export_format(_request("parquet"))
        assert exc_info.value.status_code == 400
        assert parse_export_format(_request("fgb")) == "fgb"

    def test_index_assets_mode_is_501(self, monkeypatch):
        """STAC_INDEX_ASSETS stores assets as an es_key array — the export
        path skips the serializer that restores the dict shape, so assets.*
        exclusions would silently not apply."""
        monkeypatch.setenv("STAC_INDEX_ASSETS", "true")
        with pytest.raises(HTTPException) as exc_info:
            parse_export_format(_request("parquet"))
        assert exc_info.value.status_code == 501


class TestExportMaxItems:
    def test_default_ignores_limit(self, monkeypatch):
        monkeypatch.delenv("EXPORT_APPLY_LIMIT", raising=False)
        assert export_max_items(limit=10) == 500_000

    def test_apply_limit_crops(self, monkeypatch):
        monkeypatch.setenv("EXPORT_APPLY_LIMIT", "true")
        assert export_max_items(limit=10) == 10

    def test_max_items_caps_limit(self, monkeypatch):
        monkeypatch.setenv("EXPORT_APPLY_LIMIT", "true")
        monkeypatch.setenv("EXPORT_MAX_ITEMS", "5")
        assert export_max_items(limit=10) == 5

    def test_max_items_out_of_range_clamps(self, monkeypatch):
        monkeypatch.setenv("EXPORT_MAX_ITEMS", "0")
        assert export_max_items(limit=None) == 1
        monkeypatch.setenv("EXPORT_MAX_ITEMS", "99999999")
        assert export_max_items(limit=None) == 10_000_000

    def test_wait_secs_clamped(self, monkeypatch):
        monkeypatch.setenv("EXPORT_WAIT_SECS", "999")
        assert export_wait_secs() == 300
        monkeypatch.setenv("EXPORT_WAIT_SECS", "-1")
        assert export_wait_secs() == 0


class TestExportRequestPayload:
    def test_shape_and_hash(self, monkeypatch):
        monkeypatch.setenv("EXPORT_MAX_ITEMS", "100")
        payload = export_request_payload(
            format="parquet",
            indices=["items-b", "items-a"],
            query={"match_all": {}},
            limit=10,
        )
        assert payload["format"] == "parquet"
        assert payload["indices"] == ["items-b", "items-a"]
        assert payload["sort"] == [{"_shard_doc": "asc"}]
        assert payload["max_items"] == 100
        assert payload["schema_version"] == 1
        assert len(payload["query_hash"]) == 64
        # query_hash must not be part of itself — recomputing over the same
        # hashed fields reproduces it.
        assert compute_query_hash(payload) == payload["query_hash"]
        # normalization strips index-internal fields
        assert "collection_generation" in payload["normalization"]["strip_root_fields"]

    def test_excluded_from_items_maps_to_source_excludes(self, monkeypatch):
        monkeypatch.setenv(
            "EXCLUDED_FROM_ITEMS", "properties.private, assets.internal, ,"
        )
        payload = export_request_payload(
            format="ndjson",
            indices=["items-a"],
            query={"match_all": {}},
            limit=None,
        )
        assert payload["fields"]["exclude"] == [
            "properties.private",
            "assets.internal",
        ]
        # the exclusion set is part of the hashed payload
        assert compute_query_hash(payload) == payload["query_hash"]


def _exporter_response(
    status_code: int, body: dict, headers: dict | None = None
) -> httpx.Response:
    return httpx.Response(status_code, json=body, headers=headers)


class TestTranslateExportResponse:
    def test_ready_redirects_303(self, monkeypatch):
        monkeypatch.setenv("EXPORT_PUBLIC_BASE", "http://exporter.example")
        resp = _exporter_response(
            200,
            {
                "state": "ready",
                "download_path": "/exports/abc.parquet",
                "status_path": "/exports/abc/status",
            },
        )
        out = translate_export_response(resp)
        assert out.status_code == 303
        assert out.headers["location"] == "http://exporter.example/exports/abc.parquet"

    def test_ready_relative_location(self, monkeypatch):
        monkeypatch.delenv("EXPORT_PUBLIC_BASE", raising=False)
        resp = _exporter_response(
            200,
            {"state": "ready", "download_path": "/exports/abc.parquet"},
        )
        out = translate_export_response(resp)
        assert out.status_code == 303
        assert out.headers["location"] == "/exports/abc.parquet"

    def test_queued_202_has_status_location(self, monkeypatch):
        monkeypatch.delenv("EXPORT_PUBLIC_BASE", raising=False)
        resp = _exporter_response(
            202,
            {"state": "queued", "status_path": "/exports/abc/status"},
            headers={"Retry-After": "5"},
        )
        out = translate_export_response(resp)
        assert out.status_code == 202
        assert out.headers["location"] == "/exports/abc/status?redirect=true"
        assert out.headers["retry-after"] == "5"

    def test_non_ready_200_surfaces_error(self):
        resp = _exporter_response(
            200,
            {
                "state": "failed",
                "error": {"code": "ExportFailed", "message": "disk blew up"},
            },
        )
        with pytest.raises(HTTPException) as exc_info:
            translate_export_response(resp)
        assert exc_info.value.status_code == 502
        assert exc_info.value.detail == "disk blew up"

    def test_non_ready_200_without_error_is_502(self):
        resp = _exporter_response(200, {"state": "running"})
        with pytest.raises(HTTPException) as exc_info:
            translate_export_response(resp)
        assert exc_info.value.status_code == 502

    def test_hash_mismatch_is_500(self):
        resp = _exporter_response(
            400, {"detail": {"code": "HashMismatch", "message": "bad"}}
        )
        with pytest.raises(HTTPException) as exc_info:
            translate_export_response(resp)
        assert exc_info.value.status_code == 500

    def test_empty_result_set_is_404(self):
        resp = _exporter_response(
            422, {"detail": {"code": "EmptyResultSet", "message": "none"}}
        )
        with pytest.raises(HTTPException) as exc_info:
            translate_export_response(resp)
        assert exc_info.value.status_code == 404

    def test_item_limit_exceeded_is_413(self):
        resp = _exporter_response(
            422,
            {
                "detail": {
                    "code": "ItemLimitExceeded",
                    "message": "too many",
                    "details": {"estimated_items": 42_000_000},
                }
            },
        )
        with pytest.raises(HTTPException) as exc_info:
            translate_export_response(resp)
        assert exc_info.value.status_code == 413
        assert "42000000" in exc_info.value.detail

    def test_queue_full_passthrough_retry_after(self):
        resp = _exporter_response(
            503,
            {"detail": {"code": "QueueFull", "message": "busy"}},
            headers={"Retry-After": "15"},
        )
        with pytest.raises(HTTPException) as exc_info:
            translate_export_response(resp)
        assert exc_info.value.status_code == 503
        assert exc_info.value.headers["Retry-After"] == "15"

    def test_pydantic_422_list_detail_is_502(self):
        # FastAPI validation errors shape detail as a list, not an envelope.
        resp = _exporter_response(422, {"detail": [{"msg": "bad field"}]})
        with pytest.raises(HTTPException) as exc_info:
            translate_export_response(resp)
        assert exc_info.value.status_code == 502

    def test_export_failed_is_502(self):
        resp = _exporter_response(
            502, {"detail": {"code": "ExportFailed", "message": "boom"}}
        )
        with pytest.raises(HTTPException) as exc_info:
            translate_export_response(resp)
        assert exc_info.value.status_code == 502
        assert exc_info.value.detail == "boom"

    def test_disk_full_is_502(self):
        resp = _exporter_response(
            507, {"detail": {"code": "DiskFull", "message": "no space"}}
        )
        with pytest.raises(HTTPException) as exc_info:
            translate_export_response(resp)
        assert exc_info.value.status_code == 502


@pytest.mark.asyncio
async def test_run_export_posts_to_sidecar(monkeypatch):
    monkeypatch.setenv("EXPORTER_URL", "http://exporter")
    monkeypatch.delenv("EXPORT_PUBLIC_BASE", raising=False)
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        seen["body"] = request.read()
        return _exporter_response(
            200, {"state": "ready", "download_path": "/exports/h.parquet"}
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        out = await run_export(
            format="parquet",
            indices=["items-a"],
            query={"match_all": {}},
            limit=10,
            client=client,
        )

    assert seen["url"] == "http://exporter/internal/v1/exports"
    assert out.status_code == 303
    assert out.headers["location"] == "/exports/h.parquet"


@pytest.mark.asyncio
async def test_run_export_unconfigured_is_501(monkeypatch):
    monkeypatch.delenv("EXPORTER_URL", raising=False)
    with pytest.raises(HTTPException) as exc_info:
        await run_export("parquet", ["items-a"], {"match_all": {}}, 10)
    assert exc_info.value.status_code == 501


@pytest.mark.asyncio
async def test_run_export_unreachable_is_502(monkeypatch):
    monkeypatch.setenv("EXPORTER_URL", "http://exporter")

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(HTTPException) as exc_info:
            await run_export(
                "parquet", ["items-a"], {"match_all": {}}, 10, client=client
            )
    assert exc_info.value.status_code == 502


@pytest.mark.asyncio
async def test_run_export_invalid_exporter_url_is_502(monkeypatch):
    """A malformed EXPORTER_URL raises httpx.InvalidURL — not an HTTPError —
    and must not surface as a 500."""
    monkeypatch.setenv("EXPORTER_URL", "http://x:badport")

    async with httpx.AsyncClient() as client:
        with pytest.raises(HTTPException) as exc_info:
            await run_export(
                "parquet", ["items-a"], {"match_all": {}}, 10, client=client
            )
    assert exc_info.value.status_code == 502


@pytest.mark.asyncio
async def test_run_export_unserializable_query_is_502(monkeypatch):
    """A non-serializable query value must not escape as a 500."""
    monkeypatch.setenv("EXPORTER_URL", "http://exporter")

    with pytest.raises(HTTPException) as exc_info:
        await run_export("parquet", ["items-a"], {"bad": object()}, 10)
    assert exc_info.value.status_code == 502
