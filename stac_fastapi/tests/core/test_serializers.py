"""Unit tests for ItemSerializer and CollectionSerializer (#425)."""

from types import SimpleNamespace

from stac_fastapi.core.serializers import CollectionSerializer, ItemSerializer

from ..conftest import MockRequest

BASE_URL = "http://test-server/"
COLLECTION_ID = "test-collection"
ITEM_ID = "test-item"


def _request(catalog_id=None, hide_alternate_parents=False):
    """A MockRequest with the attributes the serializers read."""
    request = MockRequest()
    request.base_url = BASE_URL
    request.path_params = {"catalog_id": catalog_id} if catalog_id else {}
    request.app = SimpleNamespace(
        state=SimpleNamespace(catalogs_hide_alternate_parents=hide_alternate_parents)
    )
    return request


def _db_item(**overrides):
    item = {
        "id": ITEM_ID,
        "collection": COLLECTION_ID,
        "type": "Feature",
        "stac_version": "1.0.0",
        "stac_extensions": [],
        "geometry": {"type": "Point", "coordinates": [1.0, 2.0]},
        "bbox": [1.0, 2.0, 1.0, 2.0],
        "properties": {"datetime": "2020-01-01T00:00:00Z"},
        "links": [],
        "assets": {},
    }
    item.update(overrides)
    return item


def _db_collection(**overrides):
    collection = {
        "id": COLLECTION_ID,
        "type": "Collection",
        "stac_version": "1.0.0",
        "stac_extensions": [],
        "title": "Test",
        "description": "test",
        "license": "MIT",
        "extent": {
            "spatial": {"bbox": [[-180.0, -90.0, 180.0, 90.0]]},
            "temporal": {"interval": [[None, None]]},
        },
        "links": [],
        "assets": {},
    }
    collection.update(overrides)
    return collection


def _links_by_rel(stac_object):
    links = stac_object["links"]
    rels = {}
    for link in links:
        rels.setdefault(link["rel"], []).append(link["href"])
    return rels


class TestItemSerializerStacToDb:
    def test_injects_collection_link(self):
        item = _db_item(links=[])
        result = ItemSerializer.stac_to_db(item, BASE_URL)
        collection_links = [
            link for link in result["links"] if link["rel"] == "collection"
        ]
        assert collection_links == [
            {
                "rel": "collection",
                "href": f"{BASE_URL}collections/{COLLECTION_ID}",
                "type": "application/json",
            }
        ]

    def test_does_not_duplicate_collection_link(self):
        item = _db_item(links=[])
        result = ItemSerializer.stac_to_db(item, BASE_URL)
        assert (
            len([link for link in result["links"] if link["rel"] == "collection"]) == 1
        )

    def test_resolves_relative_and_keeps_absolute_links(self):
        item = _db_item(
            links=[
                {"rel": "alternate", "href": "items/other"},
                {"rel": "license", "href": "https://example.com/license"},
            ]
        )
        result = ItemSerializer.stac_to_db(item, BASE_URL)
        hrefs = {link["href"] for link in result["links"]}
        assert f"{BASE_URL}items/other" in hrefs
        assert "https://example.com/license" in hrefs

    def test_inferred_rels_are_filtered_from_stored_links(self):
        item = _db_item(
            links=[
                {"rel": "self", "href": "http://elsewhere/self"},
                {"rel": "root", "href": "http://elsewhere/root"},
                {"rel": "alternate", "href": "http://elsewhere/alt"},
            ]
        )
        result = ItemSerializer.stac_to_db(item, BASE_URL)
        rels = {link["rel"] for link in result["links"]}
        assert "self" not in rels
        assert "root" not in rels
        assert "alternate" in rels

    def test_sets_created_and_updated(self):
        item = _db_item()
        result = ItemSerializer.stac_to_db(item, BASE_URL)
        assert result["properties"]["created"]
        assert result["properties"]["updated"]

    def test_preserves_existing_created(self):
        item = _db_item(properties={"created": "2000-01-01T00:00:00Z"})
        result = ItemSerializer.stac_to_db(item, BASE_URL)
        assert result["properties"]["created"] == "2000-01-01T00:00:00Z"
        assert result["properties"]["updated"] != "2000-01-01T00:00:00Z"

    def test_index_assets_converts_to_es_key_list(self, monkeypatch):
        monkeypatch.setenv("STAC_INDEX_ASSETS", "true")
        item = _db_item(assets={"thumbnail": {"href": "http://x/thumb.png"}})
        result = ItemSerializer.stac_to_db(item, BASE_URL)
        assert result["assets"] == [
            {"es_key": "thumbnail", "href": "http://x/thumb.png"}
        ]


class TestItemSerializerDbToStac:
    def test_generates_inferred_links(self):
        result = ItemSerializer.db_to_stac(_db_item(), BASE_URL)
        rels = _links_by_rel(result)
        assert rels["self"] == [
            f"{BASE_URL}collections/{COLLECTION_ID}/items/{ITEM_ID}"
        ]
        assert rels["parent"] == [f"{BASE_URL}collections/{COLLECTION_ID}"]
        assert rels["collection"] == [f"{BASE_URL}collections/{COLLECTION_ID}"]
        assert rels["root"] == [BASE_URL]

    def test_scopes_parent_and_collection_to_catalog(self):
        result = ItemSerializer.db_to_stac(
            _db_item(),
            BASE_URL,
            request=_request(catalog_id="my-catalog"),
            extensions=["CatalogsExtension"],
        )
        rels = _links_by_rel(result)
        scoped = f"{BASE_URL}catalogs/my-catalog/collections/{COLLECTION_ID}"
        assert rels["parent"] == [scoped]
        assert rels["collection"] == [scoped]

    def test_unscoped_without_catalog_param(self):
        result = ItemSerializer.db_to_stac(
            _db_item(),
            BASE_URL,
            request=_request(),
            extensions=["CatalogsExtension"],
        )
        rels = _links_by_rel(result)
        assert rels["parent"] == [f"{BASE_URL}collections/{COLLECTION_ID}"]

    def test_stored_links_appended(self):
        item = _db_item(links=[{"rel": "cite-as", "href": "https://doi.org/10.1/x"}])
        result = ItemSerializer.db_to_stac(item, BASE_URL)
        assert {
            "rel": "cite-as",
            "href": "https://doi.org/10.1/x",
        } in result["links"]

    def test_index_assets_restores_dict_keys(self, monkeypatch):
        monkeypatch.setenv("STAC_INDEX_ASSETS", "true")
        item = _db_item(
            assets=[
                {"es_key": "thumbnail", "href": "http://x/thumb.png"},
                {"href": "http://x/no-key.png"},
            ]
        )
        result = ItemSerializer.db_to_stac(item, BASE_URL)
        assert result["assets"]["thumbnail"] == {"href": "http://x/thumb.png"}
        assert result["assets"]["asset_1"] == {"href": "http://x/no-key.png"}

    def test_null_geometry_item_has_no_bbox(self):
        item = _db_item(geometry=None, bbox=None)
        result = ItemSerializer.db_to_stac(item, BASE_URL)
        assert "bbox" not in result

    def test_excluded_from_items_removed(self, monkeypatch):
        monkeypatch.setenv("EXCLUDED_FROM_ITEMS", "properties.secret")
        item = _db_item(properties={"datetime": "2020-01-01T00:00:00Z", "secret": "x"})
        result = ItemSerializer.db_to_stac(item, BASE_URL)
        assert "secret" not in result["properties"]
        assert result["properties"]["datetime"] == "2020-01-01T00:00:00Z"


class TestCollectionSerializerStacToDb:
    def test_pops_bbox_shape_and_resolves_links(self):
        collection = _db_collection(
            bbox_shape={"type": "envelope"},
            links=[{"rel": "license", "href": "license.txt"}],
        )
        result = CollectionSerializer.stac_to_db(collection, _request())
        assert "bbox_shape" not in result
        assert result["links"] == [{"rel": "license", "href": f"{BASE_URL}license.txt"}]

    def test_index_assets_converts_assets_and_item_assets(self, monkeypatch):
        monkeypatch.setenv("STAC_INDEX_ASSETS", "true")
        collection = _db_collection(
            assets={"thumbnail": {"href": "http://x/t.png"}},
            item_assets={"data": {"href": "http://x/d.tif"}},
        )
        result = CollectionSerializer.stac_to_db(collection, _request())
        assert result["assets"] == [{"es_key": "thumbnail", "href": "http://x/t.png"}]
        assert result["item_assets"] == [{"es_key": "data", "href": "http://x/d.tif"}]


class TestCollectionSerializerDefaults:
    def test_fills_missing_fields(self):
        collection = {"id": COLLECTION_ID}
        CollectionSerializer._set_collection_defaults(collection)
        assert collection["type"] == "Collection"
        assert collection["license"] == ""
        assert collection["stac_extensions"] == []
        assert collection["extent"] == {
            "spatial": {"bbox": []},
            "temporal": {"interval": []},
        }
        assert collection["assets"] == {}

    def test_does_not_clobber_present_fields(self):
        collection = _db_collection(title="Kept", keywords=["a"])
        CollectionSerializer._set_collection_defaults(collection)
        assert collection["title"] == "Kept"
        assert collection["keywords"] == ["a"]

    def test_none_fields_normalized(self):
        collection = _db_collection(keywords=None, providers=None, summaries=None)
        CollectionSerializer._set_collection_defaults(collection)
        assert collection["keywords"] == []
        assert collection["providers"] == []
        assert collection["summaries"] == {}


class TestCollectionSerializerDbToStac:
    def test_pops_backend_fields(self):
        collection = _db_collection(
            parent_ids=["cat-1"],
            bbox_shape={"type": "envelope"},
            collection_generation={"x": 1},
        )
        result = CollectionSerializer.db_to_stac(collection, _request())
        for field in ("parent_ids", "bbox_shape", "collection_generation"):
            assert field not in result

    def test_default_links(self):
        result = CollectionSerializer.db_to_stac(_db_collection(), _request())
        rels = _links_by_rel(result)
        assert rels["self"] == [f"{BASE_URL}collections/{COLLECTION_ID}"]
        assert rels["parent"] == [BASE_URL]
        assert rels["items"] == [f"{BASE_URL}collections/{COLLECTION_ID}/items"]
        assert rels["root"] == [BASE_URL]

    def test_extension_links(self):
        result = CollectionSerializer.db_to_stac(
            _db_collection(),
            _request(),
            extensions=[
                "FilterExtension",
                "AggregationExtension",
                "ItemCollectionSortExtension",
            ],
        )
        rels = _links_by_rel(result)
        assert rels["http://www.opengis.net/def/rel/ogc/1.0/queryables"] == [
            f"{BASE_URL}collections/{COLLECTION_ID}/queryables"
        ]
        assert rels["queryables"] == [
            f"{BASE_URL}collections/{COLLECTION_ID}/queryables"
        ]
        assert rels["aggregate"] == [f"{BASE_URL}collections/{COLLECTION_ID}/aggregate"]
        assert rels["aggregations"] == [
            f"{BASE_URL}collections/{COLLECTION_ID}/aggregations"
        ]
        assert rels["http://www.opengis.net/def/rel/ogc/1.0/sortables"] == [
            f"{BASE_URL}collections/{COLLECTION_ID}/sortables"
        ]

    def test_poly_hierarchy_links(self):
        collection = _db_collection(parent_ids=["cat-1", "cat-2"])
        result = CollectionSerializer.db_to_stac(
            collection, _request(), extensions=["CatalogsExtension"]
        )
        rels = _links_by_rel(result)
        assert rels["parent"] == [BASE_URL.rstrip("/")]
        assert sorted(rels["related"]) == [
            f"{BASE_URL}catalogs/cat-1",
            f"{BASE_URL}catalogs/cat-2",
        ]
        assert rels["canonical"] == [f"{BASE_URL}collections/{COLLECTION_ID}"]
        assert sorted(rels["duplicate"]) == [
            f"{BASE_URL}catalogs/cat-1/collections/{COLLECTION_ID}",
            f"{BASE_URL}catalogs/cat-2/collections/{COLLECTION_ID}",
        ]

    def test_hide_alternate_parents(self):
        collection = _db_collection(parent_ids=["cat-1", "cat-2"])
        result = CollectionSerializer.db_to_stac(
            collection,
            _request(hide_alternate_parents=True),
            extensions=["CatalogsExtension"],
        )
        rels = _links_by_rel(result)
        assert "related" not in rels
        assert "duplicate" not in rels
        assert rels["parent"] == [BASE_URL.rstrip("/")]

    def test_scoped_catalog_context(self):
        collection = _db_collection(parent_ids=["cat-1", "cat-2"])
        result = CollectionSerializer.db_to_stac_in_catalog(
            collection, _request(), "cat-1", extensions=["CatalogsExtension"]
        )
        rels = _links_by_rel(result)
        assert rels["self"] == [f"{BASE_URL}catalogs/cat-1/collections/{COLLECTION_ID}"]
        assert rels["parent"] == [f"{BASE_URL}catalogs/cat-1"]
        assert rels["related"] == [f"{BASE_URL}catalogs/cat-2"]
        assert rels["duplicate"] == [
            f"{BASE_URL}catalogs/cat-2/collections/{COLLECTION_ID}"
        ]

    def test_stored_generated_links_dropped_user_links_kept(self):
        doi = "https://doi.org/10.5067/user-related"
        collection = _db_collection(
            parent_ids=["cat-1"],
            links=[
                {"rel": "related", "href": doi},
                {
                    "rel": "canonical",
                    "href": "https://other.example.com/collections/x",
                },
                {
                    "rel": "aggregate",
                    "href": f"{BASE_URL}collections/{COLLECTION_ID}/aggregate",
                },
            ],
        )
        result = CollectionSerializer.db_to_stac(
            collection,
            _request(),
            extensions=["CatalogsExtension", "AggregationExtension"],
        )
        rels = _links_by_rel(result)
        assert doi in rels["related"]
        assert rels["canonical"] == [f"{BASE_URL}collections/{COLLECTION_ID}"]
        assert rels["aggregate"] == [f"{BASE_URL}collections/{COLLECTION_ID}/aggregate"]

    def test_stored_internal_related_link_dropped(self):
        # `related` is dual-use: a stored copy counts as generated only when
        # this read generated related links too (parent_ids non-empty).
        collection = _db_collection(
            parent_ids=["cat-1"],
            links=[
                {"rel": "related", "href": f"{BASE_URL}catalogs/cat-9"},
                {"rel": "related", "href": "https://doi.org/10.1/ext"},
            ],
        )
        result = CollectionSerializer.db_to_stac(
            collection, _request(), extensions=["CatalogsExtension"]
        )
        rels = _links_by_rel(result)
        assert sorted(rels["related"]) == [
            f"{BASE_URL}catalogs/cat-1",
            "https://doi.org/10.1/ext",
        ]

    def test_index_assets_deserializes(self, monkeypatch):
        monkeypatch.setenv("STAC_INDEX_ASSETS", "true")
        collection = _db_collection(
            assets=[{"es_key": "thumbnail", "href": "http://x/t.png"}],
            item_assets=[{"es_key": "data", "href": "http://x/d.tif"}],
        )
        result = CollectionSerializer.db_to_stac(collection, _request())
        assert result["assets"] == {"thumbnail": {"href": "http://x/t.png"}}
        assert result["item_assets"] == {"data": {"href": "http://x/d.tif"}}

    def test_index_assets_missing_key_gets_fallback_name(self, monkeypatch):
        monkeypatch.setenv("STAC_INDEX_ASSETS", "true")
        collection = _db_collection(assets=[{"href": "http://x/t.png"}])
        result = CollectionSerializer.db_to_stac(collection, _request())
        assert result["assets"] == {"asset_0": {"href": "http://x/t.png"}}


class TestGeneratePolyHierarchyLinks:
    def test_catalog_with_no_parents_gets_root_parent(self):
        links = CollectionSerializer.generate_poly_hierarchy_links(
            BASE_URL, "cat", "Catalog", []
        )
        assert links == [
            {
                "rel": "parent",
                "href": BASE_URL,
                "type": "application/json",
                "title": "Root Catalog",
            }
        ]

    def test_context_parent_moves_to_front(self):
        links = CollectionSerializer.generate_poly_hierarchy_links(
            BASE_URL, "cat", "Catalog", ["a", "b"], context_parent_id="b"
        )
        assert links[0]["rel"] == "parent"
        assert links[0]["href"] == f"{BASE_URL}catalogs/b"
        assert links[1]["rel"] == "related"

    def test_duplicate_parent_ids_deduped(self):
        links = CollectionSerializer.generate_poly_hierarchy_links(
            BASE_URL, "cat", "Catalog", ["a", "a", "b"]
        )
        hrefs = [link["href"] for link in links]
        assert hrefs == [f"{BASE_URL}catalogs/a", f"{BASE_URL}catalogs/b"]

    def test_root_sentinel_links_to_base_url(self):
        links = CollectionSerializer.generate_poly_hierarchy_links(
            BASE_URL, "col", "Collection", ["stac-fastapi", "cat-1"]
        )
        rels = {link["rel"]: link["href"] for link in links}
        assert rels["parent"] == BASE_URL.rstrip("/")
        assert "duplicate" in rels
        dup = [link for link in links if link["rel"] == "duplicate"]
        assert len(dup) == 1
        assert dup[0]["href"] == f"{BASE_URL}catalogs/cat-1/collections/col"
