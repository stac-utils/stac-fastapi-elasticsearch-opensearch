"""Stored-link merging for catalog-serialized documents.

Catalogs' structural links (self/root/parent/child/children and the
poly-hierarchy canonical/duplicate) are generated at read time from
``parent_ids`` — stored copies are API-owned and must not be re-emitted,
or a round-tripped response re-enters the store as a stale structural
claim and bypasses ``catalogs_hide_alternate_parents``.
"""

from types import SimpleNamespace

import pytest

from stac_fastapi.core.serializers import CatalogSerializer, kept_stored_catalog_link

BASE = "http://test-server/"


def _request(**kwargs):
    return SimpleNamespace(
        base_url=BASE,
        path_params={},
        app=SimpleNamespace(
            state=SimpleNamespace(catalogs_hide_alternate_parents=False)
        ),
        **kwargs,
    )


class TestKeptStoredCatalogLink:
    @pytest.mark.parametrize(
        "rel",
        ["self", "root", "parent", "child", "children", "canonical", "duplicate"],
    )
    def test_structural_rels_dropped(self, rel):
        assert not kept_stored_catalog_link({"rel": rel, "href": "http://x"}, BASE)

    def test_internal_related_dropped(self):
        """A stored `related` into this API is a harvested poly-hierarchy
        claim — it must not survive a round-trip."""
        assert not kept_stored_catalog_link(
            {"rel": "related", "href": f"{BASE}catalogs/other"}, BASE
        )

    def test_external_related_kept(self):
        assert kept_stored_catalog_link(
            {"rel": "related", "href": "https://doi.org/10.x/y"}, BASE
        )

    def test_relative_internal_related_dropped(self):
        """Stored hrefs may be relative — they must resolve before the
        internal check or `/catalogs/x` slips through as external."""
        assert not kept_stored_catalog_link(
            {"rel": "related", "href": "/catalogs/other"}, BASE
        )

    def test_user_rels_kept(self):
        for rel in ("license", "wms", "describedby", "cite-as", "service"):
            assert kept_stored_catalog_link({"rel": rel, "href": "http://x"}, BASE)


class TestCatalogSerializerLinks:
    def _catalog(self, links):
        return {
            "id": "cat-a",
            "type": "Catalog",
            "description": "d",
            "links": links,
            "parent_ids": [],
        }

    def test_stored_structural_links_dropped(self):
        catalog = self._catalog(
            [
                {"rel": "self", "href": f"{BASE}catalogs/cat-a"},
                {"rel": "canonical", "href": f"{BASE}catalogs/cat-a"},
                {"rel": "duplicate", "href": f"{BASE}catalogs/other"},
                {"rel": "license", "href": "https://spdx.org/licenses/MIT"},
            ]
        )
        out = CatalogSerializer.db_to_stac(catalog, _request())
        rels = [link["rel"] for link in out["links"]]
        hrefs = {link["rel"]: link["href"] for link in out["links"]}
        assert "canonical" not in rels
        assert "duplicate" not in rels
        assert hrefs["license"] == "https://spdx.org/licenses/MIT"

    def test_external_related_kept_internal_dropped(self):
        catalog = self._catalog(
            [
                {"rel": "related", "href": "https://example.org/site"},
                {"rel": "related", "href": f"{BASE}catalogs/other"},
            ]
        )
        out = CatalogSerializer.db_to_stac(catalog, _request())
        related_hrefs = [
            link["href"] for link in out["links"] if link["rel"] == "related"
        ]
        assert "https://example.org/site" in related_hrefs
        assert all("catalogs/other" not in h for h in related_hrefs)

    def test_parent_ids_not_in_response(self):
        out = CatalogSerializer.db_to_stac(self._catalog([]), _request())
        assert "parent_ids" not in dict(out)
