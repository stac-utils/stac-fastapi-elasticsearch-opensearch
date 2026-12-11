"""Shared database operations for stac-fastapi elasticsearch and opensearch backends.

This module provides shared database functionality used by both the Elasticsearch and OpenSearch
implementations of STAC FastAPI. It includes:

1. Index management functions for creating and deleting indices
2. Query building functions for constructing search queries
3. Mapping functions for working with Elasticsearch/OpenSearch mappings
4. Document operations for working with documents
5. Utility functions for database operations
6. Datetime utilities for query formatting

The database package is organized as follows:
- index.py: Index management functions
- query.py: Query building functions
- mapping.py: Mapping functions
- document.py: Document operations
- utils.py: Utility functions
- datetime.py: Datetime utilities for query formatting

When adding new functionality to this package, consider:
1. Will this code be used by both Elasticsearch and OpenSearch implementations?
2. Is the functionality stable and unlikely to diverge between implementations?
3. Is the function well-documented with clear input/output contracts?

Function Naming Conventions:
- All shared functions should end with `_shared` to clearly indicate they're meant to be used by both implementations
- Function names should be descriptive and indicate their purpose
- Parameter names should be consistent across similar functions
"""

# Re-export all functions for backward compatibility
from .catalogs import (
    PARENT_ID_SCRIPT,
    search_children_with_pagination_shared,
    search_collections_by_parent_id_shared,
    search_collections_by_parent_id_with_pagination_shared,
    search_sub_catalogs_with_pagination_shared,
    unlink_catalog_children_shared,
)
from .datetime import (
    extract_date,
    extract_first_date_from_index,
    extract_last_date_from_index,
    is_index_closed,
    return_date,
)
from .document import bulk_item_id_map, mk_actions, mk_item_id
from .export import prepare_export_search_shared
from .index import (
    GENERATION_FIELD,
    create_index_templates_shared,
    delete_item_index_shared,
    ensure_generation_mappings,
    filter_indexes_by_datetime,
    filter_indexes_by_datetime_range,
    index_alias_by_collection_id,
    index_behind_alias,
    index_by_collection_id,
    indices,
    reconcile_shared_alias,
    resolve_aliases_shared,
    restore_shared_alias,
    shared_alias_filter,
    stamp_collection_generation,
)
from .mapping import get_queryables_mapping_shared
from .query import (
    apply_collections_bbox_filter_shared,
    apply_collections_datetime_filter_shared,
    apply_collections_free_text_filter_shared,
    apply_free_text_filter_shared,
    apply_intersects_filter_shared,
    decode_search_after_token_shared,
    populate_sort_shared,
    validate_sort_fields_shared,
)
from .utils import (
    BulkIndexError,
    ItemAlreadyExistsError,
    add_bbox_shape_to_collection,
    check_item_exists_in_alias,
    check_item_exists_in_alias_sync,
    find_existing_item_ids,
    find_item_in_alias,
    find_item_indexes_in_alias,
    get_bool_env,
    retry_on_connection_error,
    retry_on_datetime_not_found,
    separate_bulk_conflict_errors,
    validate_refresh,
)

__all__ = [
    # Catalog operations
    "PARENT_ID_SCRIPT",
    "unlink_catalog_children_shared",
    "search_collections_by_parent_id_shared",
    "search_collections_by_parent_id_with_pagination_shared",
    "search_sub_catalogs_with_pagination_shared",
    "search_children_with_pagination_shared",
    # Index operations
    "GENERATION_FIELD",
    "create_index_templates_shared",
    "delete_item_index_shared",
    "ensure_generation_mappings",
    "reconcile_shared_alias",
    "restore_shared_alias",
    "shared_alias_filter",
    "stamp_collection_generation",
    "index_behind_alias",
    "resolve_aliases_shared",
    "index_alias_by_collection_id",
    "index_by_collection_id",
    "filter_indexes_by_datetime",
    "filter_indexes_by_datetime_range",
    "indices",
    # Query operations
    "apply_free_text_filter_shared",
    "apply_intersects_filter_shared",
    "apply_collections_bbox_filter_shared",
    "apply_collections_datetime_filter_shared",
    "apply_collections_free_text_filter_shared",
    "decode_search_after_token_shared",
    "populate_sort_shared",
    "validate_sort_fields_shared",
    # Mapping operations
    "get_queryables_mapping_shared",
    # Document operations
    "mk_item_id",
    "bulk_item_id_map",
    "mk_actions",
    # Export operations
    "prepare_export_search_shared",
    # Utility functions
    "validate_refresh",
    "get_bool_env",
    "add_bbox_shape_to_collection",
    "retry_on_datetime_not_found",
    "retry_on_connection_error",
    "check_item_exists_in_alias",
    "check_item_exists_in_alias_sync",
    "find_existing_item_ids",
    "find_item_in_alias",
    "find_item_indexes_in_alias",
    # Errors
    "BulkIndexError",
    "ItemAlreadyExistsError",
    "separate_bulk_conflict_errors",
    # Datetime utilities
    "return_date",
    "extract_date",
    "extract_first_date_from_index",
    "extract_last_date_from_index",
    "is_index_closed",
]
