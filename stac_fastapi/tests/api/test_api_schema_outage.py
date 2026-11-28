"""Writes during a STAC schema host outage return 503, not 400, and write nothing."""

import uuid
from copy import deepcopy

import pytest
import requests
from stac_validator import fast_validator

ITEM_SCHEMA = "https://schemas.stacspec.org/v1.0.0/item-spec/json-schema/item.json"
COLLECTION_SCHEMA = (
    "https://schemas.stacspec.org/v1.0.0/collection-spec/json-schema/collection.json"
)
MISSING_VERSION = "9.9.9"
UNREACHABLE_EXTENSION = "https://unreachable.example/v1.0.0/schema.json"


class SchemaHost:
    """Wraps the validator's HTTP session: real schemas, a simulated outage, or 404s."""

    def __init__(self, monkeypatch, cache_dir):
        self.monkeypatch = monkeypatch
        self.requested: list[str] = []
        self.is_down = False
        self.down_prefixes: list[str] = []
        real_get = fast_validator.SCHEMA_HTTP_SESSION.get

        def get(url, *args, **kwargs):
            self.requested.append(url)
            if f"/v{MISSING_VERSION}/" in url:
                response = requests.Response()
                response.status_code = 404
                response.url = url
                return response
            if self.is_down or any(url.startswith(p) for p in self.down_prefixes):
                raise requests.ConnectionError(f"schema host unreachable: {url}")
            return real_get(url, *args, **kwargs)

        monkeypatch.setattr(fast_validator.SCHEMA_HTTP_SESSION, "get", get)
        monkeypatch.setattr(fast_validator, "SCHEMA_CACHE", {})
        monkeypatch.setattr(fast_validator, "VALIDATOR_CACHE", {})
        monkeypatch.setattr(fast_validator, "VALIDATOR_BUILDS", {})
        monkeypatch.setattr(fast_validator, "LOCAL_SCHEMA_DIR", str(cache_dir))
        monkeypatch.setenv("ENABLE_REDIS_QUEUE", "false")

    def enable_validator(self):
        self.monkeypatch.setenv("ENABLE_STAC_VALIDATOR", "true")

    def go_down(self):
        self.enable_validator()
        self.is_down = True


@pytest.fixture
def schema_host(monkeypatch, tmp_path):
    return SchemaHost(monkeypatch, tmp_path / "schema-cache")


def _item(ctx, item_id, **properties):
    item = deepcopy(ctx.item)
    item["id"] = item_id
    item["properties"].update(properties)
    return item


def _requests(ctx, marker):
    """Route -> (method, path, body, content type, base schema, paths to read back).

    Every body carries `marker` as its title, so reading the targets back shows
    whether anything was written.
    """
    coll = ctx.collection["id"]
    items = f"/collections/{coll}/items"
    existing = f"{items}/{ctx.item['id']}"
    new_item = _item(ctx, f"new-{uuid.uuid4()}", title=marker)
    new_collection = {
        **deepcopy(ctx.collection),
        "id": f"new-{uuid.uuid4()}",
        "title": marker,
    }
    batch = [_item(ctx, f"fc-{uuid.uuid4()}", title=marker) for _ in range(2)]
    batch_paths = [f"{items}/{i['id']}" for i in batch]
    merge = "application/merge-patch+json"
    return {
        "post item": ("POST", items, new_item, None, ITEM_SCHEMA, [f"{items}/{new_item['id']}"]),
        "put item": ("PUT", existing, _item(ctx, ctx.item["id"], title=marker), None, ITEM_SCHEMA, [existing]),
        "patch item": ("PATCH", existing, {"properties": {"title": marker}}, merge, ITEM_SCHEMA, [existing]),
        "post collection": ("POST", "/collections", new_collection, None, COLLECTION_SCHEMA, [f"/collections/{new_collection['id']}"]),
        "put collection": ("PUT", f"/collections/{coll}", {**ctx.collection, "title": marker}, None, COLLECTION_SCHEMA, [f"/collections/{coll}"]),
        "patch collection": ("PATCH", f"/collections/{coll}", {"title": marker}, merge, COLLECTION_SCHEMA, [f"/collections/{coll}"]),
        "post feature collection": ("POST", items, {"type": "FeatureCollection", "features": batch}, None, ITEM_SCHEMA, batch_paths),
        "bulk items": ("POST", f"/collections/{coll}/bulk_items", {"items": {i["id"]: i for i in batch}}, None, ITEM_SCHEMA, batch_paths),
    }  # fmt: skip


async def _send(app_client, method, path, body, content_type=None):
    headers = {"content-type": content_type} if content_type else {}
    return await app_client.request(method, path, json=body, headers=headers)


async def _read(app_client, path):
    resp = await app_client.get(path)
    assert resp.status_code in (200, 404), resp.text
    return resp


async def _snapshot(app_client, path):
    resp = await _read(app_client, path)
    return resp.status_code, resp.json() if resp.status_code == 200 else None


async def _exists(app_client, ctx, item_id):
    path = f"/collections/{ctx.collection['id']}/items/{item_id}"
    return (await _read(app_client, path)).status_code == 200


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "route",
    [
        "post item",
        "put item",
        "patch item",
        "post collection",
        "put collection",
        "patch collection",
        "post feature collection",
        "bulk items",
    ],
)
async def test_write_returns_503_when_schema_host_is_down(
    app_client, ctx, schema_host, route
):
    marker = f"outage-{uuid.uuid4()}"
    method, path, body, content_type, base_schema, targets = _requests(ctx, marker)[
        route
    ]
    before = [await _snapshot(app_client, target) for target in targets]
    schema_host.go_down()

    resp = await _send(app_client, method, path, body, content_type)

    assert resp.status_code == 503, resp.text
    assert "STAC schema unavailable" in resp.json()["detail"]
    assert base_schema in schema_host.requested
    assert fast_validator.VALIDATOR_CACHE == {}
    assert [await _snapshot(app_client, target) for target in targets] == before


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["post feature collection", "bulk items"])
@pytest.mark.parametrize("strict", ["true", "false"])
async def test_outage_on_mixed_batch_writes_nothing(
    app_client, ctx, schema_host, monkeypatch, route, strict
):
    monkeypatch.setenv("RAISE_ON_BULK_ERROR", strict)
    monkeypatch.setenv("MAX_BATCH_SIZE", "0")
    schema_host.enable_validator()
    valid = _item(ctx, f"valid-{uuid.uuid4()}")
    invalid = _item(ctx, f"invalid-{uuid.uuid4()}", **{"eo:cloud_cover": 150})
    # Only the last item needs the unreachable host, so the others validate first
    unavailable = _item(ctx, f"unavailable-{uuid.uuid4()}")
    unavailable["stac_extensions"] = [
        *ctx.item["stac_extensions"],
        UNREACHABLE_EXTENSION,
    ]
    batch = [valid, invalid, unavailable]
    coll = ctx.collection["id"]
    if route == "bulk items":
        path, body = f"/collections/{coll}/bulk_items", {
            "items": {i["id"]: i for i in batch}
        }
    else:
        path, body = f"/collections/{coll}/items", {
            "type": "FeatureCollection",
            "features": batch,
        }
    schema_host.down_prefixes.append(UNREACHABLE_EXTENSION)

    resp = await _send(app_client, "POST", path, body)

    assert resp.status_code == 503, resp.text
    assert ITEM_SCHEMA in schema_host.requested
    assert UNREACHABLE_EXTENSION in schema_host.requested
    for item in batch:
        assert not await _exists(app_client, ctx, item["id"])


@pytest.mark.asyncio
async def test_missing_base_schema_still_returns_400(app_client, ctx, schema_host):
    item = _item(ctx, f"missing-schema-{uuid.uuid4()}")
    item["stac_version"] = MISSING_VERSION
    schema_host.enable_validator()

    resp = await _send(
        app_client, "POST", f"/collections/{ctx.collection['id']}/items", item
    )

    assert resp.status_code == 400, resp.text
    assert "Could not resolve schema" in resp.json()["detail"]


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["post feature collection", "bulk items"])
@pytest.mark.parametrize("strict", ["true", "false"])
async def test_missing_base_schema_in_mixed_batch_keeps_bulk_error_modes(
    app_client, ctx, schema_host, monkeypatch, route, strict
):
    monkeypatch.setenv("RAISE_ON_BULK_ERROR", strict)
    monkeypatch.setenv("MAX_BATCH_SIZE", "0")
    valid = _item(ctx, f"valid-{uuid.uuid4()}")
    unknown = _item(ctx, f"unknown-version-{uuid.uuid4()}")
    unknown["stac_version"] = MISSING_VERSION
    coll = ctx.collection["id"]
    if route == "bulk items":
        path, body = f"/collections/{coll}/bulk_items", {
            "items": {valid["id"]: valid, unknown["id"]: unknown}
        }
    else:
        path, body = f"/collections/{coll}/items", {
            "type": "FeatureCollection",
            "features": [valid, unknown],
        }
    schema_host.enable_validator()

    resp = await _send(app_client, "POST", path, body)

    if strict == "true":
        assert resp.status_code == 400, resp.text
        assert not await _exists(app_client, ctx, valid["id"])
    else:
        assert resp.status_code in (200, 201), resp.text
        assert "Could not resolve schema" in resp.text
        assert await _exists(app_client, ctx, valid["id"])
    assert not await _exists(app_client, ctx, unknown["id"])
