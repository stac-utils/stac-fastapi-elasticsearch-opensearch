"""Unit tests for export index/query resolution."""

import pytest

from stac_fastapi.sfeos_helpers.database.export import prepare_export_search_shared
from stac_fastapi.sfeos_helpers.mappings import ITEM_INDICES


class FakeQuery:
    def __init__(self, body: dict):
        self._body = body

    def to_dict(self) -> dict:
        return self._body


class FakeSearch:
    def __init__(self, query: dict | None):
        self.query = FakeQuery(query) if query else None


class FakeIndexSelector:
    def __init__(self, index_param: str):
        self.index_param = index_param

    async def select_indexes(self, collection_ids, datetime_search):
        return self.index_param


async def _apply_datetime_filter(search, datetime):
    return search, datetime


@pytest.mark.asyncio
async def test_empty_collection_scope_matches_nothing():
    indices, query = await prepare_export_search_shared(
        FakeIndexSelector("items-a"),
        _apply_datetime_filter,
        FakeSearch(None),
        collection_ids=[],
        datetime_search=None,
    )
    assert indices == []
    assert query is None


@pytest.mark.asyncio
async def test_empty_index_selection_matches_nothing():
    indices, query = await prepare_export_search_shared(
        FakeIndexSelector(""),
        _apply_datetime_filter,
        FakeSearch({"match_all": {}}),
        collection_ids=["a"],
        datetime_search=None,
    )
    assert indices == []
    assert query is None


@pytest.mark.asyncio
async def test_resolves_indices_and_query():
    indices, query = await prepare_export_search_shared(
        FakeIndexSelector("items-a,items-b"),
        _apply_datetime_filter,
        FakeSearch({"match_all": {}}),
        collection_ids=["a", "b"],
        datetime_search=None,
    )
    assert indices == ["items-a", "items-b"]
    assert query == {"match_all": {}}


@pytest.mark.asyncio
async def test_long_index_param_falls_back_and_filters_collections(
    monkeypatch,
):
    import stac_fastapi.sfeos_helpers.database.export as export_module

    monkeypatch.setattr(export_module, "ES_MAX_URL_LENGTH", 25)
    indices, query = await prepare_export_search_shared(
        FakeIndexSelector("items-a,items-b,items-c"),
        _apply_datetime_filter,
        FakeSearch(None),
        collection_ids=["a", "b", "c"],
        datetime_search=None,
    )
    assert indices == [ITEM_INDICES]
    assert query == {"bool": {"filter": [{"terms": {"collection": ["a", "b", "c"]}}]}}


@pytest.mark.asyncio
async def test_hidden_filter_is_baked_into_query(monkeypatch):
    monkeypatch.setenv("HIDE_ITEM_PATH", "properties._private.hidden")
    indices, query = await prepare_export_search_shared(
        FakeIndexSelector("items-a"),
        _apply_datetime_filter,
        FakeSearch({"match_all": {}}),
        collection_ids=["a"],
        datetime_search=None,
    )
    assert indices == ["items-a"]
    must = query["bool"]["must"]
    assert {"match_all": {}} in must
    assert any("properties._private.hidden" in str(clause) for clause in must)
