import json

import pytest

# Geometries expected to be far from the test item. This is an assumption:
# the negative case below fails if the item is located there.
FAR_POINT = {"type": "Point", "coordinates": [80.0, 0.0]}
FAR_POLYGON = {
    "type": "Polygon",
    "coordinates": [
        [[100.0, -10.0], [101.0, -10.0], [101.0, -9.0], [100.0, -9.0], [100.0, -10.0]]
    ],
}

CASES = [
    # members of the GeometryCollection, expected number of matching items
    pytest.param(("far_point", "item"), 1, id="item-geometry-last"),
    pytest.param(("item", "far_point"), 1, id="item-geometry-first"),
    pytest.param(("far_point", "item", "far_polygon"), 1, id="item-geometry-middle"),
    pytest.param(("far_point", "far_polygon"), 0, id="no-member-intersects"),
]


def _geometry_collection(ctx, members):
    available = {
        "item": ctx.item["geometry"],
        "far_point": FAR_POINT,
        "far_polygon": FAR_POLYGON,
    }
    return {
        "type": "GeometryCollection",
        "geometries": [available[name] for name in members],
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("members, expected_count", CASES)
async def test_aggregate_intersects_geometry_collection(
    app_client, ctx, method, members, expected_count
):
    intersects = _geometry_collection(ctx, members)
    params = {"collections": [ctx.item["collection"]], "aggregations": ["total_count"]}

    if method == "GET":
        response = await app_client.get(
            "/aggregate",
            params={
                **params,
                "collections": ",".join(params["collections"]),
                "intersects": json.dumps(intersects),
            },
        )
    else:
        response = await app_client.post(
            "/aggregate", json={**params, "intersects": intersects}
        )

    assert response.status_code == 200
    assert response.json()["aggregations"][0]["value"] == expected_count


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("members, expected_count", CASES)
async def test_search_intersects_geometry_collection(
    app_client, ctx, method, members, expected_count
):
    intersects = _geometry_collection(ctx, members)
    collections = [ctx.item["collection"]]

    if method == "GET":
        response = await app_client.get(
            "/search",
            params={
                "collections": ",".join(collections),
                "intersects": json.dumps(intersects),
            },
        )
    else:
        response = await app_client.post(
            "/search", json={"collections": collections, "intersects": intersects}
        )

    assert response.status_code == 200
    assert len(response.json()["features"]) == expected_count


SIMPLE_CASES = [
    pytest.param("item_geometry", 1, id="polygon-intersecting"),
    pytest.param("far_polygon", 0, id="polygon-disjoint"),
    pytest.param("far_point", 0, id="point-disjoint"),
]


def _simple_geometry(ctx, name):
    return {
        "item_geometry": ctx.item["geometry"],
        "far_polygon": FAR_POLYGON,
        "far_point": FAR_POINT,
    }[name]


@pytest.mark.asyncio
@pytest.mark.parametrize("name, expected_count", SIMPLE_CASES)
async def test_aggregate_intersects_simple_geometry(
    app_client, ctx, name, expected_count
):
    response = await app_client.post(
        "/aggregate",
        json={
            "collections": [ctx.item["collection"]],
            "aggregations": ["total_count"],
            "intersects": _simple_geometry(ctx, name),
        },
    )

    assert response.status_code == 200
    assert response.json()["aggregations"][0]["value"] == expected_count


@pytest.mark.asyncio
@pytest.mark.parametrize("name, expected_count", SIMPLE_CASES)
async def test_search_intersects_simple_geometry(app_client, ctx, name, expected_count):
    response = await app_client.post(
        "/search",
        json={
            "collections": [ctx.item["collection"]],
            "intersects": _simple_geometry(ctx, name),
        },
    )

    assert response.status_code == 200
    assert len(response.json()["features"]) == expected_count


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["item_geometry", "far_polygon", "far_point"])
async def test_aggregate_single_member_collection_equals_member(app_client, ctx, name):
    member = _simple_geometry(ctx, name)
    base = {"collections": [ctx.item["collection"]], "aggregations": ["total_count"]}

    simple = await app_client.post("/aggregate", json={**base, "intersects": member})
    collection = await app_client.post(
        "/aggregate",
        json={
            **base,
            "intersects": {"type": "GeometryCollection", "geometries": [member]},
        },
    )

    assert simple.status_code == collection.status_code == 200
    assert (
        collection.json()["aggregations"][0]["value"]
        == simple.json()["aggregations"][0]["value"]
    )


@pytest.mark.asyncio
async def test_tmp_empty_geometry_collection(app_client, ctx):
    body = {
        "collections": [ctx.item["collection"]],
        "aggregations": ["total_count"],
        "intersects": {"type": "GeometryCollection", "geometries": []},
    }
    try:
        response = await app_client.post("/aggregate", json=body)
        print("STATUS", response.status_code, response.text)
    except Exception as exc:  # the test client may re-raise server errors
        print("EXCEPTION", type(exc).__name__, exc)
