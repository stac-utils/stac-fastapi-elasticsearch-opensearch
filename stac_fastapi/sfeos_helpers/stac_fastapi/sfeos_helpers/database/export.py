"""Index and query resolution for delegated exports.

An export scans the same index set a ``_search`` would and sends the compiled
``query`` clause to the sfeos-exporter sidecar, which pages through the results
itself. Access-control filters (``HIDE_ITEM_PATH``) are baked into the query
here because the compiled query is the security boundary for the export.
"""

import logging
import os
from typing import Any, Callable

from stac_fastapi.sfeos_helpers.database.query import (
    ES_MAX_URL_LENGTH,
    add_collections_to_body,
)
from stac_fastapi.sfeos_helpers.database.utils import add_hidden_filter
from stac_fastapi.sfeos_helpers.mappings import ITEM_INDICES

logger = logging.getLogger(__name__)


async def prepare_export_search_shared(
    index_selector: Any,
    apply_datetime_filter: Callable[[Any, str], tuple[Any, dict[str, Any]]],
    search: Any,
    collection_ids: list[str] | None,
    datetime_search: Any,
    cql2_metadata: dict[str, Any] | None = None,
) -> tuple[list[str], dict[str, Any] | None]:
    """Resolve the index names and query clause an export of ``search`` scans.

    Mirrors the index-resolution half of ``execute_search`` — same aliases,
    same URL-length fallback onto ``ITEM_INDICES``, same hidden-item filter —
    but returns the pieces instead of running the search, so the caller can
    hand them to the export service.

    Args:
        index_selector: Selector that maps collections/datetime to indexes.
        apply_datetime_filter: Bound method applying a datetime filter, needed
            by CQL2 index resolution.
        search: The compiled search engine query object.
        collection_ids: Collections in scope, or None for all.
        datetime_search: Datetime used for index selection.
        cql2_metadata: Index-selection metadata from the CQL2 filter, if any.

    Returns:
        A tuple of ``(indices, query)`` where ``indices`` is the list of index
        names/patterns to search and ``query`` is the ``query`` clause of the
        ``_search`` body. ``indices`` is empty when the scope matches no item
        index; the export must then be treated as an empty result set.
    """
    if collection_ids == []:
        return [], None

    query = search.query.to_dict() if search.query else None

    # Lazy import: sfeos_helpers.filter pulls in stac_fastapi.core, which
    # imports this package — a top-level import would be circular.
    from stac_fastapi.sfeos_helpers.filter import resolve_cql2_indexes

    # Special case for cql2-json index selection
    if cql2_metadata:
        index_param, collection_ids = await resolve_cql2_indexes(
            cql2_metadata,
            index_selector,
            apply_datetime_filter,
            search,
        )
    else:
        index_param = await index_selector.select_indexes(
            collection_ids, datetime_search
        )

    # No matching item index; an empty index would search all indexes (#883, #990).
    if not index_param:
        return [], None

    if len(index_param) > ES_MAX_URL_LENGTH - 300:
        index_param = ITEM_INDICES
        query = add_collections_to_body(collection_ids, query)

    hide_item_path = os.getenv("HIDE_ITEM_PATH", None)
    if hide_item_path:
        query = add_hidden_filter(query, hide_item_path)

    indices = [idx.strip() for idx in index_param.split(",") if idx.strip()]
    return indices, (query or {"match_all": {}})
