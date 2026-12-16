import json
import os
from datetime import datetime
from urllib.parse import urlparse

import pytest

from stac_fastapi.sfeos_helpers.aggregation.format import metric_agg
from stac_fastapi.sfeos_helpers.mappings import (
    AGGREGATION_MAPPING,
    apply_custom_aggregations,
)

from ..conftest import create_item

THIS_DIR = os.path.dirname(os.path.abspath(__file__))


@pytest.mark.asyncio
async def test_aggregation_extension_landing_page_link(app_client, ctx):
    """Test if the `aggregations` and `aggregate` links are included in the landing page"""
    resp = await app_client.get("/")
    assert resp.status_code == 200

    resp_json = resp.json()
    keys = [link["rel"] for link in resp_json["links"]]

    assert "aggregations" in keys
    assert "aggregate" in keys


@pytest.mark.asyncio
async def test_aggregation_extension_collection_link(app_client, ctx, load_test_data):
    """Test if the `aggregations` and `aggregate` links are included in the collection links"""
    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = "test"

    resp = await app_client.post("/collections", json=test_collection)
    assert resp.status_code == 201

    resp = await app_client.get(f"/collections/{test_collection['id']}")
    resp_json = resp.json()
    keys = [link["rel"] for link in resp_json["links"]]
    assert "aggregations" in keys
    assert "aggregate" in keys

    resp = await app_client.delete(f"/collections/{test_collection['id']}")
    assert resp.status_code == 204


@pytest.mark.asyncio
async def test_get_catalog_aggregations(app_client):
    # there's one item that can match, so one of these queries should match it and the other shouldn't
    resp = await app_client.get("/aggregations")

    assert resp.status_code == 200
    # every aggregation the server can run, not only the defaults
    names = {agg["name"] for agg in resp.json()["aggregations"]}
    assert len(names) == 16
    assert {
        "total_count",
        "platform_frequency",
        "centroid_geohex_grid_frequency",
    } <= names


@pytest.mark.asyncio
async def test_post_catalog_aggregations(app_client):
    # there's one item that can match, so one of these queries should match it and the other shouldn't
    resp = await app_client.post("/aggregations")

    assert resp.status_code == 200
    # every aggregation the server can run, not only the defaults
    assert len(resp.json()["aggregations"]) == 16


@pytest.mark.asyncio
async def test_get_collection_aggregations(app_client, ctx, load_test_data):
    # there's one item that can match, so one of these queries should match it and the other shouldn't

    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = "test"

    resp = await app_client.post("/collections", json=test_collection)
    assert resp.status_code == 201

    resp = await app_client.get(f"/collections/{test_collection['id']}/aggregations")
    assert resp.status_code == 200
    assert len(resp.json()["aggregations"]) == 15
    rj = resp.json()
    href_self = urlparse(
        next(link["href"] for link in rj["links"] if link["rel"] == "self")
    )
    assert href_self.path == f"/collections/{test_collection['id']}/aggregations"

    resp = await app_client.delete(f"/collections/{test_collection['id']}")
    assert resp.status_code == 204


@pytest.mark.asyncio
async def test_post_collection_aggregations(app_client, ctx, load_test_data):
    # there's one item that can match, so one of these queries should match it and the other shouldn't

    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = "test"

    resp = await app_client.post("/collections", json=test_collection)
    assert resp.status_code == 201

    resp = await app_client.post(f"/collections/{test_collection['id']}/aggregations")
    assert resp.status_code == 200
    assert len(resp.json()["aggregations"]) == 15
    rj = resp.json()
    href_self = urlparse(
        next(link["href"] for link in rj["links"] if link["rel"] == "self")
    )
    assert href_self.path == f"/collections/{test_collection['id']}/aggregations"

    resp = await app_client.delete(f"/collections/{test_collection['id']}")
    assert resp.status_code == 204


@pytest.mark.asyncio
async def test_aggregate_search_point_does_not_intersect(app_client, ctx):
    point = [15.04, -3.14]
    intersects = {"type": "Point", "coordinates": point}

    params = {
        "intersects": intersects,
        "collections": [ctx.item["collection"]],
        "aggregations": ["total_count"],
    }
    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "collections,aggregation,status,value",
    [
        (["test-collection", "not-a-collection"], "total_count", 200, 1),
        (["test-collection", "not-a-collection"], "platform_frequency", 200, None),
        (["not-a-collection"], "total_count", 200, 0),
        (["not-a-collection"], "this_is_not_an_aggregation", 400, None),
    ],
)
async def test_aggregate_with_non_existent_collections(
    app_client, ctx, collections, aggregation, status, value
):
    """Like /search, /aggregate ignores collections that do not exist."""
    get = await app_client.get(
        "/aggregate",
        params={"collections": ",".join(collections), "aggregations": aggregation},
    )
    post = await app_client.post(
        "/aggregate", json={"collections": collections, "aggregations": [aggregation]}
    )
    for resp in (get, post):
        assert resp.status_code == status
        if value is not None:
            assert resp.json()["aggregations"][0]["value"] == value
        if status == 200:
            links = {
                link["rel"]: urlparse(link["href"]).path
                for link in resp.json()["links"]
            }
            assert links["self"] == "/aggregate"
            assert "collection" not in links


@pytest.mark.asyncio
async def test_get_collection_aggregate_no_collection(app_client, ctx, load_test_data):

    resp = await app_client.get(
        "/collections/not-a-collection/aggregate?aggregations=total_count"
    )
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_get_collection_aggregate(app_client, ctx, load_test_data):
    test_collection = load_test_data("test_collection.json")

    resp = await app_client.get(
        f"/collections/{test_collection['id']}/aggregate?aggregations=total_count"
    )
    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 1
    href_self = urlparse(
        next(link["href"] for link in resp.json()["links"] if link["rel"] == "self")
    )
    assert href_self.path == f"/collections/{test_collection['id']}/aggregate"


@pytest.mark.asyncio
async def test_post_collection_aggregate(app_client, ctx, load_test_data):
    test_collection = load_test_data("test_collection.json")

    params = {
        "aggregations": ["total_count"],
    }

    resp = await app_client.post(
        f"/collections/{test_collection['id']}/aggregate", json=params
    )
    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 1


@pytest.mark.asyncio
async def test_aggregate_datetime_out_of_range(app_client, ctx):
    params = {
        "datetime": "2023-07-14T02:05:01.324Z/2024-02-28T23:13:08.000Z",
        "aggregations": ["total_count"],
    }
    resp = await app_client.post("/aggregate", json=params)
    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 0


@pytest.mark.asyncio
async def test_aggregate_datetime_in_range(app_client, ctx):
    params = {
        "datetime": "2020-02-11T12:30:22Z/2020-02-13T12:30:22Z",
        "aggregations": ["total_count"],
    }
    resp = await app_client.post("/aggregate", json=params)
    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 1


@pytest.mark.asyncio
async def test_aggregate_filter_extension_eq_post(app_client, ctx):
    params = {
        "filter": {"op": "=", "args": [{"property": "id"}, ctx.item["id"]]},
        "filter-lang": "cql2-json",
        "aggregations": ["total_count"],
    }
    resp = await app_client.post("/aggregate", json=params)
    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 1


@pytest.mark.asyncio
async def test_aggregate_filter_extension_neq_post(app_client, ctx):
    params = {
        "filter": {"op": "<>", "args": [{"property": "id"}, ctx.item["id"]]},
        "filter-lang": "cql2-json",
        "aggregations": ["total_count"],
        "collections": [ctx.item["collection"]],
    }
    resp = await app_client.post("/aggregate", json=params)
    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 0


@pytest.mark.asyncio
async def test_aggregate_extension_gte_get(app_client, ctx):
    # there's one item that can match, so one of these queries should match it and the other shouldn't
    resp = await app_client.get(
        '/aggregate?aggregations=total_count&filter-lang=cql2-json&filter={"op":"<=","args":[{"property": "properties.proj:epsg"},32756]}'
    )

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 1

    resp = await app_client.get(
        '/aggregate?aggregations=total_count&filter-lang=cql2-json&filter={"op":">","args":[{"property": "properties.proj:epsg"},32756]}'
    )

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 0


@pytest.mark.asyncio
async def test_aggregate_filter_extension_gte_post(app_client, ctx):
    # there's one item that can match, so one of these queries should match it and the other shouldn't
    params = {
        "filter": {
            "op": "<=",
            "args": [
                {"property": "properties.proj:epsg"},
                ctx.item["properties"]["proj:epsg"],
            ],
        },
        "filter-lang": "cql2-json",
        "aggregations": ["total_count"],
    }
    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 1

    params = {
        "filter": {
            "op": ">",
            "args": [
                {"property": "properties.proj:epsg"},
                ctx.item["properties"]["proj:epsg"],
            ],
        },
        "filter-lang": "cql2-json",
        "aggregations": ["total_count"],
    }
    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 0


@pytest.mark.asyncio
async def test_aggregate_filter_ext_and_get_id(app_client, ctx):
    collection = ctx.item["collection"]
    id = ctx.item["id"]
    filter = f"id='{id}' AND collection='{collection}'"
    resp = await app_client.get(f"/aggregate?aggregations=total_count&filter={filter}")

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 1


@pytest.mark.asyncio
async def test_search_aggregate_extension_wildcard_cql2(app_client, ctx):
    single_char = ctx.item["id"][:-1] + "_"
    multi_char = ctx.item["id"][:-3] + "%"

    params = {
        "filter": {
            "op": "and",
            "args": [
                {"op": "=", "args": [{"property": "id"}, ctx.item["id"]]},
                {
                    "op": "like",
                    "args": [
                        {"property": "id"},
                        single_char,
                    ],
                },
                {
                    "op": "like",
                    "args": [
                        {"property": "id"},
                        multi_char,
                    ],
                },
            ],
        },
        "filter-lang": "cql2-json",
        "aggregations": ["total_count"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 1


@pytest.mark.asyncio
async def test_aggregate_filter_extension_wildcard_es(app_client, ctx):
    single_char = ctx.item["id"][:-1] + "?"
    multi_char = ctx.item["id"][:-3] + "*"

    params = {
        "filter": {
            "op": "and",
            "args": [
                {"op": "=", "args": [{"property": "id"}, ctx.item["id"]]},
                {
                    "op": "like",
                    "args": [
                        {"property": "id"},
                        single_char,
                    ],
                },
                {
                    "op": "like",
                    "args": [
                        {"property": "id"},
                        multi_char,
                    ],
                },
            ],
        },
        "filter-lang": "cql2-json",
        "aggregations": ["total_count"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 1


@pytest.mark.asyncio
async def test_aggregate_filter_extension_in(app_client, ctx):
    product_id = ctx.item["properties"]["landsat:product_id"]

    params = {
        "filter": {
            "op": "and",
            "args": [
                {"op": "=", "args": [{"property": "id"}, ctx.item["id"]]},
                {
                    "op": "in",
                    "args": [
                        {"property": "properties.landsat:product_id"},
                        [product_id],
                    ],
                },
            ],
        },
        "filter-lang": "cql2-json",
        "aggregations": ["total_count"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 1


@pytest.mark.asyncio
async def test_aggregate_filter_extension_in_no_list(app_client, ctx):
    product_id = ctx.item["properties"]["landsat:product_id"]

    params = {
        "filter": {
            "op": "and",
            "args": [
                {"op": "=", "args": [{"property": "id"}, ctx.item["id"]]},
                {
                    "op": "in",
                    "args": [
                        {"property": "properties.landsat:product_id"},
                        product_id,
                    ],
                },
            ],
        },
        "filter-lang": "cql2-json",
        "aggregations": ["total_count"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 400
    assert resp.json() == {
        "detail": f"Error with cql2 filter: Arg {product_id} is not a list"
    }


@pytest.mark.asyncio
async def test_aggregate_datetime_non_interval(app_client, ctx):
    dt_formats = [
        "2020-02-12T12:30:22+00:00",
        "2020-02-12T12:30:22.00Z",
        "2020-02-12T12:30:22Z",
        "2020-02-12T12:30:22.00+00:00",
    ]

    for dt in dt_formats:
        params = {"datetime": dt, "aggregations": ["total_count"]}

        resp = await app_client.post("/aggregate", json=params)
        assert resp.status_code == 200
        assert resp.json()["aggregations"][0]["value"] == 1


@pytest.mark.asyncio
async def test_post_aggregate_total_count(app_client, ctx):

    params = {
        "aggregations": ["total_count"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 1


@pytest.mark.asyncio
async def test_get_aggregate_total_count(app_client, ctx):

    resp = await app_client.get("/aggregate?aggregations=total_count")

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["value"] == 1


@pytest.mark.asyncio
async def test_get_aggregate_datetime_max(app_client, ctx):

    resp = await app_client.get("/aggregate?aggregations=datetime_max")

    assert resp.status_code == 200
    assert (
        resp.json()["aggregations"][0]["value"] == "2020-02-12T12:30:22.000Z"
        or resp.json()["aggregations"][0]["value"] == "2020-02-12T12:30:22Z"
    )


@pytest.mark.asyncio
async def test_post_aggregate_datetime_max(app_client, ctx):

    params = {
        "aggregations": ["datetime_max"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert (
        resp.json()["aggregations"][0]["value"] == "2020-02-12T12:30:22.000Z"
        or resp.json()["aggregations"][0]["value"] == "2020-02-12T12:30:22Z"
    )


@pytest.mark.asyncio
async def test_get_aggregate_datetime_min(app_client, ctx):

    resp = await app_client.get("/aggregate?aggregations=datetime_min")

    assert resp.status_code == 200
    assert (
        resp.json()["aggregations"][0]["value"] == "2020-02-12T12:30:22.000Z"
        or resp.json()["aggregations"][0]["value"] == "2020-02-12T12:30:22Z"
    )


@pytest.mark.asyncio
async def test_post_aggregate_datetime_min(app_client, ctx):

    params = {
        "aggregations": ["datetime_min"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert (
        resp.json()["aggregations"][0]["value"] == "2020-02-12T12:30:22.000Z"
        or resp.json()["aggregations"][0]["value"] == "2020-02-12T12:30:22Z"
    )


@pytest.mark.asyncio
async def test_get_aggregate_datetime_frequency(app_client, ctx):

    resp = await app_client.get("/aggregate?aggregations=datetime_frequency")

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert (
        resp.json()["aggregations"][0]["buckets"][0]["key"]
        == "2020-02-01T00:00:00.000Z"
    )


@pytest.mark.asyncio
async def test_post_aggregate_datetime_frequency(app_client, ctx):

    params = {
        "aggregations": ["datetime_frequency"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert (
        resp.json()["aggregations"][0]["buckets"][0]["key"]
        == "2020-02-01T00:00:00.000Z"
    )


@pytest.mark.asyncio
async def test_get_aggregate_collection_frequency(app_client, ctx):

    resp = await app_client.get("/aggregate?aggregations=collection_frequency")

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "test-collection"


@pytest.mark.asyncio
async def test_post_aggregate_collection_frequency(app_client, ctx):

    params = {
        "aggregations": ["collection_frequency"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "test-collection"


@pytest.mark.asyncio
async def test_get_aggregate_attribute_frequency(app_client, ctx):

    resp = await app_client.get(
        "/aggregate?aggregations=platform_frequency&collections=test-collection"
    )

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "landsat-8"


@pytest.mark.asyncio
async def test_post_aggregate_attribute_frequency(app_client, ctx):

    params = {
        "aggregations": ["platform_frequency"],
        "collections": ["test-collection"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "landsat-8"


@pytest.mark.asyncio
async def test_post_aggregate_unsupported_aggregation(app_client, ctx):

    params = {
        "aggregations": ["this_is_not_an_aggregation"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 400


@pytest.mark.asyncio
async def test_post_aggregate_unsupported_collection_aggregation(app_client, ctx):

    params = {
        "aggregations": ["this_is_not_an_aggregation"],
        "collections": ["test-collection"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 400


@pytest.mark.asyncio
async def test_get_aggregate_precision_outside_range(app_client, ctx):

    resp = await app_client.get(
        "/aggregate?aggregations=centroid_geohash_grid_frequency&centroid_geohash_grid_frequency_precision=55"
    )

    assert resp.status_code == 400


@pytest.mark.asyncio
async def test_post_aggregate_precision_outside_range(app_client, ctx):

    params = {
        "aggregations": ["centroid_geohash_grid_frequency"],
        "centroid_geohash_grid_frequency_precision": 55,
        "collections": ["test-collection"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 400


@pytest.mark.asyncio
async def test_get_aggregate_centroid_geohash_frequency(app_client, ctx):

    resp = await app_client.get(
        "/aggregate?aggregations=centroid_geohash_grid_frequency&centroid_geohash_grid_frequency_precision=5&collections=test-collection"
    )

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "r6572"


@pytest.mark.asyncio
async def test_post_aggregate_centroid_geohash_frequency(app_client, ctx):

    params = {
        "aggregations": ["centroid_geohash_grid_frequency"],
        "centroid_geohash_grid_frequency_precision": 5,
        "collections": ["test-collection"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "r6572"


@pytest.mark.asyncio
async def test_get_aggregate_centroid_geohex_frequency(app_client, ctx):

    # geohex is only available on a commercial license of ES
    if os.getenv("BACKEND", "elasticsearch").lower() == "elasticsearch":
        pytest.skip()

    resp = await app_client.get(
        "/aggregate?aggregations=centroid_geohex_grid_frequency&centroid_geohex_grid_frequency_precision=5&collections=test-collection"
    )

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "85be0a8ffffffff"


@pytest.mark.asyncio
async def test_post_aggregate_centroid_geohex_frequency(app_client, ctx):

    # geohex is only available on a commercial license of ES
    if os.getenv("BACKEND", "elasticsearch").lower() == "elasticsearch":
        pytest.skip()

    params = {
        "aggregations": ["centroid_geohex_grid_frequency"],
        "centroid_geohex_grid_frequency_precision": 5,
        "collections": ["test-collection"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "85be0a8ffffffff"


@pytest.mark.asyncio
async def test_get_aggregate_centroid_geotile_frequency(app_client, ctx):

    resp = await app_client.get(
        "/aggregate?aggregations=centroid_geotile_grid_frequency&centroid_geotile_grid_frequency_precision=5&collections=test-collection"
    )

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "5/29/19"


@pytest.mark.asyncio
async def test_post_aggregate_centroid_geotile_frequency(app_client, ctx):

    params = {
        "aggregations": ["centroid_geotile_grid_frequency"],
        "centroid_geotile_grid_frequency_precision": 5,
        "collections": ["test-collection"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "5/29/19"


@pytest.mark.asyncio
async def test_get_aggregate_geometry_geotile_frequency(app_client, ctx):

    # geometry geo-aggregation is only available on a commercial license of ES
    if os.getenv("BACKEND", "elasticsearch").lower() == "elasticsearch":
        pytest.skip()

    resp = await app_client.get(
        "/aggregate?aggregations=geometry_geotile_grid_frequency&geometry_geotile_grid_frequency_precision=5&collections=test-collection"
    )

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "5/29/19"


@pytest.mark.asyncio
async def test_post_aggregate_geometry_geotile_frequency(app_client, ctx):

    # geometry geo-aggregation is only available on a commercial license of ES
    if os.getenv("BACKEND", "elasticsearch").lower() == "elasticsearch":
        pytest.skip()

    params = {
        "aggregations": ["geometry_geotile_grid_frequency"],
        "geometry_geotile_grid_frequency_precision": 5,
        "collections": ["test-collection"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "5/29/19"


@pytest.mark.asyncio
async def test_get_aggregate_geometry_geohash_frequency(app_client, ctx):

    # geo-aggregation is only available on a commercial license of ES
    if os.getenv("BACKEND", "elasticsearch").lower() == "elasticsearch":
        pytest.skip()

    resp = await app_client.get(
        "/aggregate?aggregations=geometry_geohash_grid_frequency&geometry_geohash_grid_frequency_precision=5&collections=test-collection"
    )

    assert resp.status_code == 200
    assert len(resp.json()["aggregations"][0]["buckets"]) > 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "r6hhb"


@pytest.mark.asyncio
async def test_post_aggregate_geometry_geohash_frequency(app_client, ctx):

    # geo-aggregation is only available on a commercial license of ES
    if os.getenv("BACKEND", "elasticsearch").lower() == "elasticsearch":
        pytest.skip()

    params = {
        "aggregations": ["geometry_geohash_grid_frequency"],
        "geometry_geohash_grid_frequency_precision": 5,
        "collections": ["test-collection"],
    }

    resp = await app_client.post("/aggregate", json=params)

    assert resp.status_code == 200
    assert len(resp.json()["aggregations"][0]["buckets"]) > 1
    assert resp.json()["aggregations"][0]["buckets"][0]["key"] == "r6hhb"


def test_root_advertises_every_mapped_aggregation():
    """ALL_AGGREGATIONS mirrors AGGREGATION_MAPPING by hand; a mapping added
    without a list entry would be refused at the root with no test failing."""
    from stac_fastapi.sfeos_helpers.aggregation.client import (
        EsAsyncBaseAggregationClient,
    )
    from stac_fastapi.sfeos_helpers.mappings import AGGREGATION_MAPPING

    names = {agg["name"] for agg in EsAsyncBaseAggregationClient.ALL_AGGREGATIONS}
    assert names == set(AGGREGATION_MAPPING)


def test_custom_descriptors_populate_all_aggregations(monkeypatch):
    """Test that custom descriptors are merged into the root registry."""
    from stac_fastapi.sfeos_helpers.aggregation.client import (
        merge_aggregation_descriptors,
    )
    from stac_fastapi.sfeos_helpers.mappings import get_custom_aggregation_descriptors

    config = {
        "custom_collection_frequency": {
            "aggregation": {"terms": {"field": "collection", "size": 100}},
            "data_type": "frequency_distribution",
            "frequency_distribution_data_type": "string",
        }
    }

    monkeypatch.setenv(
        "STAC_FASTAPI_ES_CUSTOM_AGGREGATIONS",
        json.dumps(config),
    )

    base = [
        {"name": "total_count", "data_type": "integer"},
        {"name": "datetime_max", "data_type": "datetime"},
    ]

    custom = get_custom_aggregation_descriptors()
    result = merge_aggregation_descriptors(base, custom)

    names = [agg["name"] for agg in result]

    assert names == [
        "total_count",
        "datetime_max",
        "custom_collection_frequency",
    ]

    assert result[-1] == {
        "name": "custom_collection_frequency",
        "data_type": "frequency_distribution",
        "frequency_distribution_data_type": "string",
    }

    # Existing descriptors can be overridden without duplication.
    override = [{"name": "total_count", "data_type": "numeric"}]

    merged = merge_aggregation_descriptors(result, override)

    assert len(merged) == len(result)
    assert (
        next(agg for agg in merged if agg["name"] == "total_count")["data_type"]
        == "numeric"
    )

    # The original registry remains unchanged.
    assert base[0]["data_type"] == "integer"


@pytest.mark.asyncio
async def test_enriched_custom_aggregation_available_at_root(
    app, app_client, ctx, monkeypatch
):
    """An enriched custom aggregation is advertised and executable at root."""
    name = "custom_collection_frequency"

    descriptor = {
        "name": name,
        "data_type": "frequency_distribution",
        "frequency_distribution_data_type": "string",
    }

    definition = {
        name: {
            "aggregation": {
                "terms": {
                    "field": "collection",
                    "size": 100,
                }
            },
            "data_type": "frequency_distribution",
            "frequency_distribution_data_type": "string",
        }
    }

    # Configure the OpenSearch aggregation.
    _configured(
        app,
        monkeypatch,
        {name: definition[name]["aggregation"]},
    )

    # Simulate the descriptor loaded into the catalog registry.
    from stac_fastapi.sfeos_helpers.aggregation.client import (
        EsAsyncBaseAggregationClient,
    )

    monkeypatch.setattr(
        EsAsyncBaseAggregationClient,
        "ALL_AGGREGATIONS",
        EsAsyncBaseAggregationClient.ALL_AGGREGATIONS + [descriptor],
    )

    # The aggregation must be advertised at root.
    resp = await app_client.get("/aggregations")

    assert resp.status_code == 200
    assert descriptor in resp.json()["aggregations"]

    # The aggregation must be executable without a collection declaration.
    resp = await app_client.post(
        "/aggregate",
        json={"aggregations": [name]},
    )

    assert resp.status_code == 200
    assert resp.json()["aggregations"][0]["name"] == name
    assert resp.json()["aggregations"][0]["buckets"][0]["frequency"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "aggregation,status",
    [
        ("platform_frequency", 200),
        ("cloud_cover_frequency", 200),
        ("this_is_not_an_aggregation", 400),
    ],
)
async def test_root_aggregate_accepts_any_available_aggregation(
    app_client, ctx, aggregation, status
):
    """The root ``/aggregate`` with no ``collections`` accepts any aggregation the
    server can run, default or not, and still rejects an unknown name."""
    get = await app_client.get("/aggregate", params={"aggregations": aggregation})
    post = await app_client.post("/aggregate", json={"aggregations": [aggregation]})

    for resp in (get, post):
        assert resp.status_code == status
        if status == 200:
            (agg,) = resp.json()["aggregations"]
            assert agg["name"] == aggregation
            assert agg["data_type"] == "frequency_distribution"
        else:
            assert "not supported at catalog level" in resp.json()["detail"]


@pytest.mark.asyncio
async def test_root_aggregate_is_not_limited_by_the_named_collections(
    app_client, ctx, load_test_data
):
    """At the root, naming collections filters the items but does not restrict the
    aggregations to what those collections advertise. The sub-resource route does."""
    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = "counts-only"
    test_collection["aggregations"] = [{"name": "total_count", "data_type": "integer"}]
    resp = await app_client.post("/collections", json=test_collection)
    assert resp.status_code == 201

    try:
        root = await app_client.post(
            "/aggregate",
            json={
                "collections": ["counts-only"],
                "aggregations": ["platform_frequency"],
            },
        )
        assert root.status_code == 200
        assert root.json()["aggregations"][0]["name"] == "platform_frequency"

        scoped = await app_client.post(
            "/collections/counts-only/aggregate",
            json={"aggregations": ["platform_frequency"]},
        )
        assert scoped.status_code == 400
        assert "not supported by collection counts-only" in scoped.json()["detail"]
    finally:
        await app_client.delete("/collections/counts-only")


@pytest.mark.asyncio
async def test_root_aggregate_accepts_a_collection_s_own_aggregation(
    app, app_client, ctx, load_test_data, monkeypatch
):
    """A deployment can add an aggregation to ``database.aggregation_mapping`` and
    advertise it on a collection. The root ``/aggregate`` with that collection
    named accepts it, although the shared list does not know the name."""
    from stac_fastapi.sfeos_helpers.mappings import AGGREGATION_MAPPING

    monkeypatch.setattr(
        app.state.database_logic,
        "aggregation_mapping",
        {
            **AGGREGATION_MAPPING,
            "instrument_frequency": {
                "terms": {"field": "properties.instruments", "size": 100}
            },
        },
    )
    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = "with-instruments"
    test_collection["aggregations"] = [
        {
            "name": "instrument_frequency",
            "data_type": "frequency_distribution",
            "frequency_distribution_data_type": "string",
        }
    ]
    resp = await app_client.post("/collections", json=test_collection)
    assert resp.status_code == 201

    try:
        resp = await app_client.post(
            "/aggregate",
            json={
                "collections": ["with-instruments"],
                "aggregations": ["instrument_frequency"],
            },
        )
        assert resp.status_code == 200
        assert resp.json()["aggregations"][0]["name"] == "instrument_frequency"
    finally:
        await app_client.delete("/collections/with-instruments")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "aggregation",
    ["centroid_geohex_grid_frequency", "geometry_geohash_grid_frequency"],
)
async def test_root_aggregate_answers_400_when_the_licence_refuses(
    app, app_client, ctx, aggregation
):
    """On a basic Elasticsearch licence, geohex_grid and grid aggregations on
    geo_shape are refused by the engine. The root answers 400 with the engine's
    reason, not 500. On a higher licence, and on OpenSearch, they run."""
    if os.getenv("BACKEND", "elasticsearch").lower() != "elasticsearch":
        pytest.skip("OpenSearch has no licence tiers")
    licence = await app.state.database_logic.client.license.get()
    basic = licence["license"]["type"] == "basic"

    resp = await app_client.post("/aggregate", json={"aggregations": [aggregation]})

    if basic:
        assert resp.status_code == 400
        assert "licence" in resp.json()["detail"]
        assert "license is non-compliant" in resp.json()["detail"]
    else:
        assert resp.status_code == 200
        assert resp.json()["aggregations"][0]["name"] == aggregation


async def _collection_with_item(
    app_client, txn_client, load_test_data, collection_id, aggregations
):
    """Create a collection advertising ``aggregations`` and one item in it."""
    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = collection_id
    test_collection["aggregations"] = aggregations
    resp = await app_client.post("/collections", json=test_collection)
    assert resp.status_code == 201
    test_item = load_test_data("test_item.json")
    test_item["id"] = f"{collection_id}-item"
    test_item["collection"] = collection_id
    await create_item(txn_client, test_item)
    return test_item


def _configured(app, monkeypatch, definitions):
    mapping = dict(AGGREGATION_MAPPING)
    apply_custom_aggregations(mapping, json.dumps(definitions))
    monkeypatch.setattr(app.state.database_logic, "aggregation_mapping", mapping)


@pytest.mark.asyncio
async def test_aggregation_added_by_configuration_runs_on_a_collection(
    app, app_client, txn_client, ctx, load_test_data, monkeypatch
):
    """A configured aggregation, advertised on a collection, runs on its route."""
    _configured(
        app,
        monkeypatch,
        {
            "custom_collection_frequency": {
                "terms": {"field": "collection", "size": 100}
            },
            "custom_item_count": {"value_count": {"field": "id"}},
        },
    )
    collection_id = "with-configured-aggregations"
    await _collection_with_item(
        app_client,
        txn_client,
        load_test_data,
        collection_id,
        [
            {
                "name": "custom_collection_frequency",
                "data_type": "frequency_distribution",
                "frequency_distribution_data_type": "string",
            },
            {"name": "custom_item_count", "data_type": "integer"},
        ],
    )
    try:
        resp = await app_client.post(
            f"/collections/{collection_id}/aggregate",
            json={"aggregations": ["custom_collection_frequency", "custom_item_count"]},
        )
        assert resp.status_code == 200
        aggs = {agg["name"]: agg for agg in resp.json()["aggregations"]}
        buckets = aggs["custom_collection_frequency"]["buckets"]
        assert [(b["key"], b["frequency"]) for b in buckets] == [(collection_id, 1)]
        assert aggs["custom_item_count"]["value"] == 1
    finally:
        await app_client.delete(f"/collections/{collection_id}")


@pytest.mark.asyncio
async def test_configured_date_histogram_interval_is_kept_unless_the_client_sends_one(
    app, app_client, txn_client, ctx, load_test_data, monkeypatch
):
    """The interval written in the configuration applies by default; the request
    parameter replaces it whether it is a calendar or a fixed interval."""

    _configured(
        app,
        monkeypatch,
        {
            "per_year_frequency": {
                "date_histogram": {
                    "field": "properties.datetime",
                    "calendar_interval": "year",
                }
            },
            "per_day_frequency": {
                "date_histogram": {
                    "field": "properties.datetime",
                    "fixed_interval": "1d",
                }
            },
        },
    )
    descriptor = {
        "data_type": "frequency_distribution",
        "frequency_distribution_data_type": "datetime",
    }
    collection_id = "with-configured-intervals"
    item = await _collection_with_item(
        app_client,
        txn_client,
        load_test_data,
        collection_id,
        [
            {"name": "per_year_frequency", **descriptor},
            {"name": "per_day_frequency", **descriptor},
        ],
    )

    # Two more items: another day of the same month, and another month of the same
    # year. The number of non-empty buckets then tells the intervals apart, whatever
    # the date of the test item: 1 per year, 2 per month, 3 per day.
    base = datetime.fromisoformat(item["properties"]["datetime"].replace("Z", "+00:00"))
    other_day = base.replace(day=1 if base.day != 1 else 2)
    other_month = base.replace(month=1 if base.month != 1 else 2, day=1)
    for n, when in enumerate((other_day, other_month)):
        extra = load_test_data("test_item.json")
        extra["id"] = f"{collection_id}-extra-{n}"
        extra["collection"] = collection_id
        extra["properties"]["datetime"] = when.isoformat().replace("+00:00", "Z")
        await create_item(txn_client, extra)

    try:

        async def non_empty_buckets(name, **params):
            resp = await app_client.post(
                f"/collections/{collection_id}/aggregate",
                json={"aggregations": [name], **params},
            )
            assert resp.status_code == 200
            buckets = resp.json()["aggregations"][0]["buckets"]
            return sum(1 for b in buckets if b["frequency"] > 0)

        assert await non_empty_buckets("per_year_frequency") == 1
        assert (
            await non_empty_buckets(
                "per_year_frequency", datetime_frequency_interval="month"
            )
            == 2
        )
        assert await non_empty_buckets("per_day_frequency") == 3
        assert (
            await non_empty_buckets(
                "per_day_frequency", datetime_frequency_interval="month"
            )
            == 2
        )
    finally:
        await app_client.delete(f"/collections/{collection_id}")


@pytest.mark.asyncio
async def test_configured_grid_precision_is_kept_unless_the_request_sends_a_compatible_one(
    app, app_client, txn_client, ctx, load_test_data, monkeypatch
):
    """The configured precision applies by default; a request precision replaces
    it only for the matching grid type."""

    _configured(
        app,
        monkeypatch,
        {
            "centroid_geohash_grid_frequency": {
                "geohash_grid": {
                    "field": "properties.proj:centroid",
                    "precision": 5,
                }
            },
            # Deliberately mismatched name/type
            "centroid_geotile_grid_frequency": {
                "geohash_grid": {
                    "field": "properties.proj:centroid",
                    "precision": 5,
                }
            },
        },
    )

    descriptor = {
        "data_type": "frequency_distribution",
        "frequency_distribution_data_type": "string",
    }

    collection_id = "with-configured-grid-precision"

    await _collection_with_item(
        app_client,
        txn_client,
        load_test_data,
        collection_id,
        [
            {"name": "centroid_geohash_grid_frequency", **descriptor},
            {"name": "centroid_geotile_grid_frequency", **descriptor},
        ],
    )

    try:

        async def key_lengths(name, **params):
            resp = await app_client.post(
                f"/collections/{collection_id}/aggregate",
                json={"aggregations": [name], **params},
            )

            assert resp.status_code == 200, resp.text

            buckets = resp.json()["aggregations"][0]["buckets"]
            assert buckets

            return {len(b["key"]) for b in buckets}

        # Fails if precision_if_sent is replaced by extract_precision:
        # geohash precision becomes 1 instead of configured 5
        assert await key_lengths("centroid_geohash_grid_frequency") == {5}

        # Compatible override
        assert await key_lengths(
            "centroid_geohash_grid_frequency",
            centroid_geohash_grid_frequency_precision=3,
        ) == {3}

        # Fails if GRID_AGGREGATION_TYPE_BY_NAME check is removed:
        # geotile parameter must not affect a geohash_grid
        assert await key_lengths(
            "centroid_geotile_grid_frequency",
            centroid_geotile_grid_frequency_precision=2,
        ) == {5}

    finally:
        await app_client.delete(f"/collections/{collection_id}")


@pytest.mark.asyncio
async def test_precision_is_only_added_to_grid_aggregations(
    app, app_client, txn_client, ctx, load_test_data, monkeypatch
):
    """A grid name replaced by a non-grid type does not receive ``precision``."""
    _configured(
        app,
        monkeypatch,
        {
            "centroid_geohash_grid_frequency": {
                "terms": {"field": "collection", "size": 100}
            }
        },
    )
    collection_id = "with-replaced-grid"
    await _collection_with_item(
        app_client,
        txn_client,
        load_test_data,
        collection_id,
        [
            {
                "name": "centroid_geohash_grid_frequency",
                "data_type": "frequency_distribution",
                "frequency_distribution_data_type": "string",
            }
        ],
    )
    try:
        resp = await app_client.post(
            f"/collections/{collection_id}/aggregate",
            json={"aggregations": ["centroid_geohash_grid_frequency"]},
        )
        assert resp.status_code == 200
        assert resp.json()["aggregations"][0]["buckets"][0]["key"] == collection_id
    finally:
        await app_client.delete(f"/collections/{collection_id}")


def test_metric_agg_converts_to_a_date_only_when_declared_datetime():
    """Test the conversion of the date when aggregation declare datetime"""
    # 15.0 is an average of a numeric field, not a number of milliseconds
    numeric = metric_agg(
        {"mean_datetime_quality": {"value": 15.0}}, "mean_datetime_quality", "number"
    )
    assert numeric["value"] == 15.0

    # milliseconds since the epoch, declared as a datetime, whatever the name
    for name in ("datetime_min", "first_seen"):
        date = metric_agg({name: {"value": 1.6e12}}, name, "datetime")
        assert str(date["value"]).startswith("2020-09-1")
