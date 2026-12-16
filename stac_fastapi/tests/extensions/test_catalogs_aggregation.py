"""Tests for catalog-scoped aggregations."""

import uuid
from urllib.parse import urlparse

import pytest
from stac_fastapi_catalogs_extension import CATALOGS_AGGREGATION_CONFORMANCE

from ..conftest import refresh_indices


async def _create_catalog(client, load_test_data) -> str:
    """Create a top-level catalog and return its ID."""
    catalog = load_test_data("test_catalog.json")
    catalog["id"] = f"agg-catalog-{uuid.uuid4()}"
    resp = await client.post("/catalogs", json=catalog)
    assert resp.status_code == 201
    return catalog["id"]


async def _link_sub_catalog(client, parent_id: str, load_test_data) -> str:
    """Create a catalog and link it under `parent_id`, returning its ID."""
    child_id = await _create_catalog(client, load_test_data)
    resp = await client.post(f"/catalogs/{parent_id}/catalogs", json={"id": child_id})
    assert resp.status_code == 200
    return child_id


async def _create_collection_with_items(
    client, load_test_data, parent_id: str, item_count: int
) -> str:
    """Create a collection under `parent_id` with `item_count` items."""
    collection = load_test_data("test_collection.json")
    collection_id = f"agg-collection-{uuid.uuid4()}"
    collection["id"] = collection_id
    resp = await client.post(f"/catalogs/{parent_id}/collections", json=collection)
    assert resp.status_code == 201

    for _ in range(item_count):
        item = load_test_data("test_item.json")
        item["id"] = f"agg-item-{uuid.uuid4()}"
        item["collection"] = collection_id
        resp = await client.post(f"/collections/{collection_id}/items", json=item)
        assert resp.status_code == 201
    return collection_id


def _self_path(resp) -> str:
    """Return the path of the `self` link of an aggregation response."""
    links = {link["rel"]: urlparse(link["href"]).path for link in resp.json()["links"]}
    return links["self"]


@pytest.mark.asyncio
async def test_catalog_aggregations_schema_has_scoped_links(
    catalogs_app_client, load_test_data
):
    """GET /catalogs/{id}/aggregations returns the schema with scoped links."""
    catalog_id = await _create_catalog(catalogs_app_client, load_test_data)

    resp = await catalogs_app_client.get(f"/catalogs/{catalog_id}/aggregations")
    assert resp.status_code == 200

    names = [agg["name"] for agg in resp.json()["aggregations"]]
    assert "total_count" in names
    assert _self_path(resp) == f"/catalogs/{catalog_id}/aggregations"

    rels = {link["rel"] for link in resp.json()["links"]}
    assert "root" in rels


@pytest.mark.asyncio
async def test_catalog_aggregations_unknown_catalog_returns_404(catalogs_app_client):
    """GET /catalogs/{id}/aggregations returns 404 for an unknown catalog."""
    resp = await catalogs_app_client.get(
        f"/catalogs/unknown-catalog-{uuid.uuid4()}/aggregations"
    )
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_catalog_aggregate_counts_descendant_collections(
    catalogs_app_client, txn_client, load_test_data
):
    """Catalog aggregate counts items in the catalog and its sub-catalogs only."""
    parent_id = await _create_catalog(catalogs_app_client, load_test_data)
    child_id = await _link_sub_catalog(catalogs_app_client, parent_id, load_test_data)

    await _create_collection_with_items(
        catalogs_app_client, load_test_data, parent_id, 2
    )
    await _create_collection_with_items(
        catalogs_app_client, load_test_data, child_id, 1
    )
    # Outside the parent catalog: must not be counted.
    other_id = await _create_catalog(catalogs_app_client, load_test_data)
    await _create_collection_with_items(
        catalogs_app_client, load_test_data, other_id, 1
    )
    await refresh_indices(txn_client)

    get_resp = await catalogs_app_client.get(
        f"/catalogs/{parent_id}/aggregate", params={"aggregations": "total_count"}
    )
    assert get_resp.status_code == 200
    assert get_resp.json()["aggregations"][0]["value"] == 3
    assert _self_path(get_resp) == f"/catalogs/{parent_id}/aggregate"

    post_resp = await catalogs_app_client.post(
        f"/catalogs/{parent_id}/aggregate", json={"aggregations": ["total_count"]}
    )
    assert post_resp.status_code == 200
    assert post_resp.json()["aggregations"][0]["value"] == 3
    assert _self_path(post_resp) == f"/catalogs/{parent_id}/aggregate"


@pytest.mark.asyncio
async def test_catalog_aggregate_ignores_out_of_scope_collections(
    catalogs_app_client, txn_client, load_test_data
):
    """Out-of-scope collections are dropped when some requested collections match."""
    catalog_id = await _create_catalog(catalogs_app_client, load_test_data)
    in_scope = await _create_collection_with_items(
        catalogs_app_client, load_test_data, catalog_id, 2
    )
    other_id = await _create_catalog(catalogs_app_client, load_test_data)
    out_of_scope = await _create_collection_with_items(
        catalogs_app_client, load_test_data, other_id, 1
    )
    await refresh_indices(txn_client)

    get_resp = await catalogs_app_client.get(
        f"/catalogs/{catalog_id}/aggregate",
        params={
            "collections": f"{in_scope},{out_of_scope}",
            "aggregations": "total_count",
        },
    )
    assert get_resp.status_code == 200
    assert get_resp.json()["aggregations"][0]["value"] == 2

    post_resp = await catalogs_app_client.post(
        f"/catalogs/{catalog_id}/aggregate",
        json={
            "collections": [in_scope, out_of_scope],
            "aggregations": ["total_count"],
        },
    )
    assert post_resp.status_code == 200
    assert post_resp.json()["aggregations"][0]["value"] == 2


@pytest.mark.asyncio
async def test_catalog_aggregate_rejects_fully_out_of_scope_collections(
    catalogs_app_client, load_test_data
):
    """Requesting only out-of-scope collections returns 403."""
    catalog_id = await _create_catalog(catalogs_app_client, load_test_data)
    other_id = await _create_catalog(catalogs_app_client, load_test_data)
    out_of_scope = await _create_collection_with_items(
        catalogs_app_client, load_test_data, other_id, 1
    )

    get_resp = await catalogs_app_client.get(
        f"/catalogs/{catalog_id}/aggregate",
        params={"collections": out_of_scope, "aggregations": "total_count"},
    )
    assert get_resp.status_code == 403
    assert "outside the scope" in get_resp.json().get("detail", "")

    post_resp = await catalogs_app_client.post(
        f"/catalogs/{catalog_id}/aggregate",
        json={"collections": [out_of_scope], "aggregations": ["total_count"]},
    )
    assert post_resp.status_code == 403
    assert "outside the scope" in post_resp.json().get("detail", "")


@pytest.mark.asyncio
async def test_catalog_aggregate_empty_catalog_returns_no_aggregations(
    catalogs_app_client, load_test_data
):
    """A catalog without collections returns an empty aggregation list."""
    catalog_id = await _create_catalog(catalogs_app_client, load_test_data)

    get_resp = await catalogs_app_client.get(
        f"/catalogs/{catalog_id}/aggregate", params={"aggregations": "total_count"}
    )
    assert get_resp.status_code == 200
    assert get_resp.json()["aggregations"] == [
        {"name": "total_count", "data_type": "integer", "value": None}
    ]
    assert _self_path(get_resp) == f"/catalogs/{catalog_id}/aggregate"

    post_resp = await catalogs_app_client.post(
        f"/catalogs/{catalog_id}/aggregate", json={"aggregations": ["total_count"]}
    )
    assert post_resp.status_code == 200
    assert post_resp.json()["aggregations"] == [
        {"name": "total_count", "data_type": "integer", "value": None}
    ]


@pytest.mark.asyncio
async def test_catalog_aggregate_unknown_catalog_returns_404(catalogs_app_client):
    """Catalog aggregate routes return 404 for an unknown catalog."""
    catalog_id = f"unknown-catalog-{uuid.uuid4()}"

    get_resp = await catalogs_app_client.get(
        f"/catalogs/{catalog_id}/aggregate", params={"aggregations": "total_count"}
    )
    assert get_resp.status_code == 404

    post_resp = await catalogs_app_client.post(
        f"/catalogs/{catalog_id}/aggregate", json={"aggregations": ["total_count"]}
    )
    assert post_resp.status_code == 404


@pytest.mark.asyncio
async def test_catalog_aggregate_counts_shared_collection_once(
    catalogs_app_client, txn_client, load_test_data
):
    """A collection linked under two sub-catalogs is counted once in the parent."""
    parent_id = await _create_catalog(catalogs_app_client, load_test_data)
    left_id = await _link_sub_catalog(catalogs_app_client, parent_id, load_test_data)
    right_id = await _link_sub_catalog(catalogs_app_client, parent_id, load_test_data)

    shared_id = await _create_collection_with_items(
        catalogs_app_client, load_test_data, left_id, 2
    )
    link_resp = await catalogs_app_client.post(
        f"/catalogs/{right_id}/collections", json={"id": shared_id}
    )
    assert link_resp.status_code == 200
    await refresh_indices(txn_client)

    for catalog_id in (parent_id, right_id):
        resp = await catalogs_app_client.get(
            f"/catalogs/{catalog_id}/aggregate", params={"aggregations": "total_count"}
        )
        assert resp.status_code == 200
        assert resp.json()["aggregations"][0]["value"] == 2


@pytest.mark.asyncio
async def test_conformance_declares_catalog_aggregation(catalogs_app_client):
    """The root /conformance endpoint declares the catalog aggregation classes."""
    resp = await catalogs_app_client.get("/conformance")
    assert resp.status_code == 200

    conforms_to = set(resp.json()["conformsTo"])
    assert set(CATALOGS_AGGREGATION_CONFORMANCE) <= conforms_to
