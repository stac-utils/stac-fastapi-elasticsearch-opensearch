"""Tests for geo_shape filter construction (intersects)."""
import json
from types import SimpleNamespace

import pytest
from geojson_pydantic import GeometryCollection, MultiPolygon, Point, Polygon

from stac_fastapi.sfeos_helpers.database.query import apply_intersects_filter_shared

PARIS = [2.3522, 48.8566]
RING = [[5.96, 45.82], [6.83, 45.98], [7.66, 46.50], [5.96, 45.82]]


def _shape(result: dict) -> dict:
    """Return the shape of the filter, normalised to plain JSON types."""
    shape = result["geo_shape"]["geometry"]["shape"]
    return json.loads(json.dumps(shape))


def test_geometry_collection_dict():
    intersects = {
        "type": "GeometryCollection",
        "geometries": [
            {"type": "Point", "coordinates": PARIS},
            {"type": "Polygon", "coordinates": [RING]},
        ],
    }
    result = apply_intersects_filter_shared(intersects)

    assert result["geo_shape"]["geometry"]["relation"] == "intersects"
    assert _shape(result) == {
        "type": "geometrycollection",
        "geometries": [
            {"type": "point", "coordinates": PARIS},
            {"type": "polygon", "coordinates": [RING]},
        ],
    }


def test_geometry_collection_pydantic():
    intersects = GeometryCollection(
        type="GeometryCollection",
        geometries=[
            Point(type="Point", coordinates=PARIS),
            Polygon(type="Polygon", coordinates=[RING]),
        ],
    )
    shape = _shape(apply_intersects_filter_shared(intersects))

    assert shape["type"] == "geometrycollection"
    assert "coordinates" not in shape
    assert shape["geometries"] == [
        {"type": "point", "coordinates": PARIS},
        {"type": "polygon", "coordinates": [RING]},
    ]


def test_geometry_collection_nested():
    intersects = {
        "type": "GeometryCollection",
        "geometries": [
            {"type": "Point", "coordinates": PARIS},
            {
                "type": "GeometryCollection",
                "geometries": [{"type": "Polygon", "coordinates": [RING]}],
            },
        ],
    }
    shape = _shape(apply_intersects_filter_shared(intersects))

    assert shape["geometries"][1] == {
        "type": "geometrycollection",
        "geometries": [{"type": "polygon", "coordinates": [RING]}],
    }


@pytest.mark.parametrize(
    "intersects, expected",
    [
        (
            {"type": "Point", "coordinates": PARIS},
            {"type": "point", "coordinates": PARIS},
        ),
        (
            {"type": "Polygon", "coordinates": [RING]},
            {"type": "polygon", "coordinates": [RING]},
        ),
        (
            {"type": "MultiPolygon", "coordinates": [[RING]]},
            {"type": "multipolygon", "coordinates": [[RING]]},
        ),
    ],
)
def test_other_geometry_types_unchanged_dict(intersects, expected):
    assert _shape(apply_intersects_filter_shared(intersects)) == expected


def test_other_geometry_types_unchanged_pydantic():
    shape = _shape(
        apply_intersects_filter_shared(Polygon(type="Polygon", coordinates=[RING]))
    )
    assert shape == {"type": "polygon", "coordinates": [RING]}


def test_other_geometry_types_unchanged_pydantic_point_and_multipolygon():
    point = Point(type="Point", coordinates=PARIS)
    multipolygon = MultiPolygon(type="MultiPolygon", coordinates=[[RING]])

    assert _shape(apply_intersects_filter_shared(point)) == {
        "type": "point",
        "coordinates": PARIS,
    }
    assert _shape(apply_intersects_filter_shared(multipolygon)) == {
        "type": "multipolygon",
        "coordinates": [[RING]],
    }


@pytest.mark.parametrize(
    "member",
    [
        {"type": "Point", "coordinates": PARIS},
        {"type": "Polygon", "coordinates": [RING]},
    ],
)
def test_single_member_collection_matches_member(member):
    """A collection with one member is built exactly like that member."""
    collection = {"type": "GeometryCollection", "geometries": [member]}

    simple_shape = _shape(apply_intersects_filter_shared(member))
    collection_shape = _shape(apply_intersects_filter_shared(collection))

    assert collection_shape == {
        "type": "geometrycollection",
        "geometries": [simple_shape],
    }


def test_duck_typed_geometry_collection():
    intersects = SimpleNamespace(
        type="GeometryCollection",
        geometries=[
            SimpleNamespace(type="Point", coordinates=PARIS),
            {"type": "Polygon", "coordinates": [RING]},
        ],
    )
    assert _shape(apply_intersects_filter_shared(intersects)) == {
        "type": "geometrycollection",
        "geometries": [
            {"type": "point", "coordinates": PARIS},
            {"type": "polygon", "coordinates": [RING]},
        ],
    }


def test_empty_geometry_collection_is_forwarded():
    shape = _shape(
        apply_intersects_filter_shared({"type": "GeometryCollection", "geometries": []})
    )
    assert shape == {"type": "geometrycollection", "geometries": []}
