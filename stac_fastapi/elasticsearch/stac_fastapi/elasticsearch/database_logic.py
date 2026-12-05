"""Database logic."""

import asyncio
import logging
import os
from base64 import urlsafe_b64encode
from copy import deepcopy
from typing import Any, Iterable, Type
from uuid import uuid4

import attr
import elasticsearch.helpers as helpers
import orjson
from elasticsearch.dsl import Q, Search
from elasticsearch.exceptions import AuthorizationException, BadRequestError
from elasticsearch.exceptions import ConflictError as ESConflictError
from elasticsearch.exceptions import ConnectionError as ESConnectionError
from elasticsearch.exceptions import ConnectionTimeout as ESConnectionTimeout
from elasticsearch.exceptions import NotFoundError as ESNotFoundError
from fastapi import HTTPException
from starlette.requests import Request

import stac_fastapi.sfeos_helpers.filter as filter_module
from stac_fastapi.core.base_database_logic import BaseDatabaseLogic
from stac_fastapi.core.etag import DocumentVersion, precondition_failed
from stac_fastapi.core.serializers import (
    CatalogSerializer,
    CollectionSerializer,
    ItemSerializer,
)
from stac_fastapi.core.utilities import (
    MAX_LIMIT,
    bbox2polygon,
    get_bool_env,
    items_index_strategy,
)
from stac_fastapi.elasticsearch.config import AsyncElasticsearchSettings
from stac_fastapi.elasticsearch.config import (
    ElasticsearchSettings as SyncElasticsearchSettings,
)
from stac_fastapi.extensions.transaction.request import (
    PartialCollection,
    PartialItem,
    PatchOperation,
)
from stac_fastapi.sfeos_helpers.database import (
    GENERATION_FIELD,
    PARENT_ID_SCRIPT,
    ItemAlreadyExistsError,
    add_bbox_shape_to_collection,
    apply_collections_bbox_filter_shared,
    apply_collections_datetime_filter_shared,
    apply_collections_free_text_filter_shared,
    apply_free_text_filter_shared,
    apply_intersects_filter_shared,
    check_item_exists_in_alias,
    check_item_exists_in_alias_sync,
    create_index_templates_shared,
    decode_search_after_token_shared,
    delete_item_index_shared,
    ensure_generation_mappings,
    find_existing_item_ids,
    find_item_in_alias,
    find_item_indexes_in_alias,
    get_queryables_mapping_shared,
    index_alias_by_collection_id,
    index_behind_alias,
    mk_actions,
    mk_item_id,
    populate_sort_shared,
    resolve_aliases_shared,
    restore_shared_alias,
    retry_on_connection_error,
    retry_on_datetime_not_found,
    return_date,
    search_children_with_pagination_shared,
    search_collections_by_parent_id_with_pagination_shared,
    search_sub_catalogs_with_pagination_shared,
    stamp_collection_generation,
    unlink_catalog_children_shared,
    validate_refresh,
)
from stac_fastapi.sfeos_helpers.database.catalogs import (
    decode_token_to_search_after,
    encode_search_after_to_token,
)
from stac_fastapi.sfeos_helpers.database.index import check_legacy_collection_delete
from stac_fastapi.sfeos_helpers.database.query import (
    ES_MAX_URL_LENGTH,
    add_collections_to_body,
    format_collection_sort_shared,
)
from stac_fastapi.sfeos_helpers.database.utils import (
    BBOX_SHAPE_SCRIPT,
    add_hidden_filter,
    bbox_shape_enabled,
    is_hidden,
    merge_to_operations,
    operations_to_script,
    protect_datetime_script,
    validate_datetime_operations,
)
from stac_fastapi.sfeos_helpers.filter import build_cql2_filter, resolve_cql2_indexes
from stac_fastapi.sfeos_helpers.mappings import (
    AGGREGATION_MAPPING,
    COLLECTIONS_INDEX,
    DEFAULT_SORT,
    GRID_AGGREGATION_TYPE_BY_NAME,
    ITEM_INDICES,
    Geometry,
)
from stac_fastapi.sfeos_helpers.search_engine import (
    BaseIndexInserter,
    BaseIndexSelector,
    DatetimeIndexInserter,
    IndexInsertionFactory,
    IndexSelectorFactory,
    SharedIndexInserter,
)
from stac_fastapi.types.errors import ConflictError, NotFoundError
from stac_fastapi.types.stac import Collection, Item

logger = logging.getLogger(__name__)


def _is_licence_error(e: Exception) -> bool:
    """Tell whether an Elasticsearch 403 refused a licensed feature.

    A basic licence answers ``403 security_exception`` with a
    ``license.expired.feature`` key on the root cause (for example
    ``geo-hex-agg`` or ``geohash_grid aggregation on geo_shape fields``).
    Any other 403 is a server-side permission problem, not a licence error.
    """
    info = getattr(e, "info", None)
    error = info.get("error") if isinstance(info, dict) else None
    if not isinstance(error, dict):
        return False
    causes = error.get("root_cause")
    return any(
        isinstance(cause, dict) and cause.get("license.expired.feature")
        for cause in (causes if isinstance(causes, list) else [error])
    )


def _search_error_reason(e: Exception) -> str:
    """Extract the engine error reason from a BadRequestError body.

    The error body is not always a dict (it can be a string or None), so fall
    back to the stringified exception when no reason can be extracted.
    Multi-index failures report "all shards failed" as the top-level reason;
    the useful text (e.g. "No mapping found for [x] in order to sort on") is
    in root_cause, so prefer it when present.
    """
    info = getattr(e, "info", None)
    error = info.get("error") if isinstance(info, dict) else None
    if isinstance(error, dict):
        root_cause = error.get("root_cause")
        if (
            isinstance(root_cause, list)
            and root_cause
            and isinstance(root_cause[0], dict)
            and root_cause[0].get("reason")
        ):
            return root_cause[0]["reason"]
        return error.get("reason") or str(e)
    return error or str(e)


async def create_index_templates() -> None:
    """
    Create index templates for the Collection and Item indices.

    Returns:
        None

    """
    await create_index_templates_shared(settings=AsyncElasticsearchSettings())


async def create_collection_index() -> None:
    """
    Create the index for a Collection. The settings of the index template will be used implicitly.

    Returns:
        None

    """
    client = AsyncElasticsearchSettings().create_client

    await client.options(ignore_status=400).indices.create(
        index=f"{COLLECTIONS_INDEX}-000001",
        body={"aliases": {COLLECTIONS_INDEX: {}}},
    )
    if items_index_strategy() == "shared":
        await ensure_generation_mappings(client)
    await client.close()


@retry_on_connection_error
async def delete_item_index(
    collection_id: str,
    expected: DocumentVersion | None = None,
    generation: str | None = None,
) -> None:
    """Delete the index for items in a collection.

    Args:
        collection_id (str): The ID of the collection whose items index will be deleted.

    Notes:
        This function delegates to the shared implementation in delete_item_index_shared.
    """
    await delete_item_index_shared(
        settings=AsyncElasticsearchSettings(),
        collection_id=collection_id,
        expected=expected,
        generation=generation,
    )


@attr.s
class DatabaseLogic(BaseDatabaseLogic):
    """Database logic."""

    not_found_error_class = ESNotFoundError

    async_settings: AsyncElasticsearchSettings = attr.ib(
        factory=AsyncElasticsearchSettings
    )
    sync_settings: SyncElasticsearchSettings = attr.ib(
        factory=SyncElasticsearchSettings
    )
    async_index_selector: BaseIndexSelector = attr.ib(init=False)
    async_index_inserter: BaseIndexInserter = attr.ib(init=False)

    client = attr.ib(init=False)
    sync_client = attr.ib(init=False)

    def __attrs_post_init__(self):
        """Initialize clients after the class is instantiated."""
        self.client = self.async_settings.create_client
        self.sync_client = self.sync_settings.create_client
        self.async_index_inserter = IndexInsertionFactory.create_insertion_strategy(
            self.client
        )
        self.async_index_selector = IndexSelectorFactory.create_selector(self.client)

    item_serializer: Type[ItemSerializer] = attr.ib(default=ItemSerializer)
    collection_serializer: Type[CollectionSerializer] = attr.ib(
        default=CollectionSerializer
    )
    catalog_serializer: Type[CatalogSerializer] = attr.ib(default=CatalogSerializer)

    extensions: list[str] = attr.ib(default=attr.Factory(list))

    aggregation_mapping: dict[str, dict[str, Any]] = AGGREGATION_MAPPING

    # constants for field names
    # they are used in multiple methods
    # and could be overwritten in subclasses used with alternate opensearch mappings.
    PROPERTIES_DATETIME_FIELD = os.getenv(
        "STAC_FIELD_PROP_DATETIME", "properties.datetime"
    )
    PROPERTIES_START_DATETIME_FIELD = os.getenv(
        "STAC_FIELD_PROP_START_DATETIME", "properties.start_datetime"
    )
    PROPERTIES_END_DATETIME_FIELD = os.getenv(
        "STAC_FIELD_PROP_END_DATETIME", "properties.end_datetime"
    )
    COLLECTION_FIELD = os.getenv("STAC_FIELD_COLLECTION", "collection")
    GEOMETRY_FIELD = os.getenv("STAC_FIELD_GEOMETRY", "geometry")

    @staticmethod
    def __nested_field__(field: str):
        """Convert opensearch field to nested field format."""
        return field.replace(".", "__")

    """CORE LOGIC"""

    @retry_on_connection_error
    async def get_all_collections(
        self,
        token: str | None,
        limit: int,
        request: Request,
        sort: list[dict[str, Any]] | None = None,
        bbox: list[float] | None = None,
        q: list[str] | None = None,
        filter: dict[str, Any] | None = None,
        query: dict[str, dict[str, Any]] | None = None,
        datetime: str | None = None,
    ) -> tuple[list[dict[str, Any]], str | None, int | None]:
        """Retrieve a list of collections from Elasticsearch, supporting pagination.

        Args:
            token (str | None): The pagination token.
            limit (int): The number of results to return.
            request (Request): The FastAPI request object.
            sort (list[dict[str, Any]] | None): Optional sort parameter from the request.
            bbox (list[float] | None): Bounding box to filter collections by spatial extent.
            q (list[str] | None): Free text search terms.
            query (dict[str, dict[str, Any]] | None): Query extension parameters.
            filter (dict[str, Any] | None): Structured query in CQL2 format.
            datetime (str | None): Temporal filter.

        Returns:
            A tuple of (collections, next pagination token if any).
        """
        # Format the sort parameter
        formatted_sort = format_collection_sort_shared(sort)

        size = min(limit + 1, MAX_LIMIT)
        body = {
            "sort": formatted_sort,
            "size": size,
        }

        # Handle search_after token (opaque base64, like the catalog routes)
        search_after = decode_token_to_search_after(token)
        if search_after is not None and len(search_after) == len(formatted_sort):
            body["search_after"] = search_after

        # Build the query part of the body
        query_parts = []

        # Apply free text query if provided
        if q:
            free_text_query = apply_collections_free_text_filter_shared(q)
            if free_text_query:
                query_parts.append(free_text_query)

        # Apply structured filter if provided
        if filter:
            # Convert string filter to dict if needed
            if isinstance(filter, str):
                filter = orjson.loads(filter)
            # Convert the filter to an Elasticsearch query using the filter module.
            # The mapping fetch is outside the try so a connection error is
            # retried by @retry_on_connection_error, not reported as a 400.
            queryables_mapping = await self.get_collections_queryables_mapping()
            try:
                es_query = filter_module.to_es(queryables_mapping, filter)
            except Exception as e:
                raise HTTPException(
                    status_code=400, detail=f"Invalid filter parameter: {e}."
                )
            query_parts.append(es_query)

        # Apply query extension if provided
        if query:
            try:
                # First create a search object to apply filters
                search = Search(index=COLLECTIONS_INDEX)

                # Process each field and operator in the query
                for field_name, expr in query.items():
                    for op, value in expr.items():
                        # For collections, we don't need to prefix with 'properties__'
                        field = field_name
                        # Apply the filter using apply_stacql_filter
                        search = self.apply_stacql_filter(
                            search=search, op=op, field=field, value=value
                        )

                # Convert the search object to a query dict and add it to query_parts
                search_dict = search.to_dict()
                if "query" in search_dict:
                    query_parts.append(search_dict["query"])

            except Exception as e:
                logger.error(f"Error converting query to Elasticsearch: {e}")
                # If there's an error, add a query that matches nothing
                query_parts.append({"bool": {"must_not": {"match_all": {}}}})
                raise

        # Apply bbox filter if provided
        bbox_filter = apply_collections_bbox_filter_shared(bbox)
        if bbox_filter:
            query_parts.append(bbox_filter)

        # Apply datetime filter if provided
        datetime_filter = apply_collections_datetime_filter_shared(datetime)
        if datetime_filter:
            query_parts.append(datetime_filter)

        # Exclude Catalogs to prevent them from appearing in the collections endpoint,
        # without strictly requiring "type": "Collection" to support legacy data.
        query_parts.append({"bool": {"must_not": [{"term": {"type": "Catalog"}}]}})

        # Combine all query parts with AND logic
        if query_parts:
            body["query"] = (
                query_parts[0]
                if len(query_parts) == 1
                else {"bool": {"must": query_parts}}
            )

        # Create async tasks for count
        count_task = asyncio.create_task(
            self.client.count(
                index=COLLECTIONS_INDEX,
                body={"query": body.get("query", {"match_all": {}})},
            )
        )

        # Wait for search task to complete
        try:
            response = await self.client.search(index=COLLECTIONS_INDEX, body=body)
        except BadRequestError as e:
            # Catch ES 400 errors and return HTTP 400 with the actual DB reason
            # e.g., "Fielddata is disabled on text fields in [title]"
            raise HTTPException(
                status_code=400,
                detail=f"Search request error: {_search_error_reason(e)}",
            )

        hits = response["hits"]["hits"]
        page = hits[:limit]
        collections = [
            self.collection_serializer.db_to_stac(
                collection=hit["_source"], request=request, extensions=self.extensions
            )
            for hit in page
        ]

        next_token = None
        if len(hits) == size:
            next_token = encode_search_after_to_token(page[-1].get("sort"))

        # Get the total count of collections
        matched = (
            response["hits"]["total"]["value"]
            if response["hits"]["total"]["relation"] == "eq"
            else None
        )

        # If count task is done, use its result
        if count_task.done():
            try:
                matched = count_task.result().get("count")
            except Exception as e:
                logger.error(f"Count task failed: {e}")

        return collections, next_token, matched

    @retry_on_connection_error
    async def get_one_item(
        self, collection_id: str, item_id: str, *, include_hidden: bool = False
    ) -> dict:
        """Retrieve a single item from the database.

        Args:
            collection_id (str): The id of the Collection that the Item belongs to.
            item_id (str): The id of the Item.

        Returns:
            item (dict): A dictionary containing the source data for the Item.

        Raises:
            NotFoundError: If the specified Item does not exist in the Collection.

        Notes:
            The Item is retrieved from the Elasticsearch database using the `client.get` method,
            with the index for the Collection as the target index and the combined `mk_item_id` as the document id.
            Item is hidden if hide_item_path is configured via env var.
        """
        item, _ = await self.get_one_item_with_version(
            collection_id, item_id, include_hidden=include_hidden
        )
        return item

    @retry_on_connection_error
    async def get_one_item_with_version(
        self, collection_id: str, item_id: str, *, include_hidden: bool = False
    ) -> tuple[dict, DocumentVersion]:
        """Retrieve a single item and the version of its stored document.

        Args:
            collection_id (str): The id of the Collection that the Item belongs to.
            item_id (str): The id of the Item.
            include_hidden (bool): Return the item even if HIDE_ITEM_PATH hides it,
                as a write needs the stored document.

        Returns:
            The source data for the Item, and its stored version.

        Raises:
            NotFoundError: If the specified Item does not exist in the Collection.
        """
        if isinstance(self.async_index_inserter, DatetimeIndexInserter):
            # A real-time mget over the alias's concrete indexes, so a document
            # written a moment ago is found before the next refresh, and the
            # hit carries the current seq_no and primary_term already.
            HIDE_ITEM_PATH = os.getenv("HIDE_ITEM_PATH", None)
            try:
                hit = await find_item_in_alias(
                    self.client,
                    index_alias_by_collection_id(collection_id),
                    mk_item_id(item_id, collection_id),
                )
            except ESNotFoundError:
                hit = None
            if hit is None or (
                not include_hidden and is_hidden(hit["_source"], HIDE_ITEM_PATH)
            ):
                raise NotFoundError(
                    f"Item {item_id} does not exist inside Collection {collection_id}"
                )
            return hit["_source"], DocumentVersion.from_hit(hit)

        try:
            base_query = {"term": {"_id": mk_item_id(item_id, collection_id)}}

            HIDE_ITEM_PATH = os.getenv("HIDE_ITEM_PATH", None)

            if HIDE_ITEM_PATH and not include_hidden:
                query = add_hidden_filter(base_query, HIDE_ITEM_PATH)
            else:
                query = base_query

            response = await self.client.search(
                index=index_alias_by_collection_id(collection_id),
                body={
                    "query": query,
                    "size": 1,
                    "seq_no_primary_term": True,
                },
            )
            if response["hits"]["total"]["value"] == 0:
                raise NotFoundError(
                    f"Item {item_id} does not exist inside Collection {collection_id}"
                )

            hit = response["hits"]["hits"][0]
            # The search found the document and applied the hidden filter, but
            # its version is as of the last refresh. A get by id is real time,
            # so the tag names the current version even before a refresh.
            document = await self.client.get(index=hit["_index"], id=hit["_id"])
            # The search filtered as of the last refresh; the current document
            # may have become hidden since.
            if not include_hidden and is_hidden(document["_source"], HIDE_ITEM_PATH):
                raise NotFoundError(
                    f"Item {item_id} does not exist inside Collection {collection_id}"
                )
            return document["_source"], DocumentVersion.from_hit(document)
        except ESNotFoundError:
            raise NotFoundError(
                f"Item {item_id} does not exist inside Collection {collection_id}"
            )

    async def get_queryables_mapping(self, collection_id: str = "*") -> dict:
        """Retrieve mapping of Queryables for search.

        Args:
            collection_id (str, optional): The id of the Collection the Queryables
            belongs to. Defaults to "*".

        Returns:
            dict: A dictionary containing the Queryables mappings.
        """
        mappings = await self.client.indices.get_mapping(
            index=index_alias_by_collection_id(collection_id),
        )
        return await get_queryables_mapping_shared(
            collection_id=collection_id, mappings=mappings
        )

    async def get_collections_queryables_mapping(self) -> dict:
        """Retrieve mapping of Queryables for collection search.

        Used when translating CQL2 filters applied to collection search so that field
        paths are resolved against the collections index rather than the items index.

        Returns:
            dict: A dictionary containing the Collection Queryables mappings.
        """
        mappings = await self.client.indices.get_mapping(index=COLLECTIONS_INDEX)
        return await get_queryables_mapping_shared(
            collection_id=COLLECTIONS_INDEX, mappings=mappings
        )

    async def get_all_collection_queryables(self) -> list[dict]:
        """Retrieve all queryables from all collections safely.

        Generates queryables on-the-fly from each collection's item index mappings
        using a scroll to prevent memory spikes, and a semaphore to prevent
        connection pool exhaustion.

        Returns:
            A list of queryables dictionaries, one from each active collection.
        """
        collection_ids = []
        scroll_id = None

        try:
            # 1. Use the Scroll API to safely fetch all IDs
            response = await self.client.search(
                index=COLLECTIONS_INDEX,
                scroll="2m",  # Keep the search context alive for 2 minutes
                body={
                    "size": 1000,  # Fetch in memory-safe chunks of 1000
                    "_source": ["id"],
                    "query": {"term": {"type": "Collection"}},
                },
            )

            scroll_id = response.get("_scroll_id")
            hits = response.get("hits", {}).get("hits", [])

            while hits:
                for hit in hits:
                    if cid := hit.get("_source", {}).get("id"):
                        collection_ids.append(cid)

                # Fetch the next batch of 1000 IDs
                response = await self.client.scroll(scroll_id=scroll_id, scroll="2m")
                scroll_id = response.get("_scroll_id")
                hits = response.get("hits", {}).get("hits", [])

        finally:
            # Always clear the scroll context to free up database resources
            if scroll_id:
                try:
                    await self.client.clear_scroll(scroll_id=scroll_id)
                except Exception as e:
                    logger.debug(f"Failed to clear scroll context: {e}")

        filters_client = filter_module.EsAsyncBaseFiltersClient(
            database=self, settings=self.async_settings
        )
        sem = asyncio.Semaphore(50)  # Only allow 50 concurrent DB requests

        # 2. Group collections by backing indices, so collections sharing an
        # index have its mapping fetched and parsed once.
        aliases = {cid: index_alias_by_collection_id(cid) for cid in collection_ids}
        backing = await resolve_aliases_shared(self.client, list(aliases.values()))
        collections_by_indices: dict[tuple[str, ...], list[str]] = {}
        for cid, alias in aliases.items():
            if alias in backing:
                collections_by_indices.setdefault(backing[alias], []).append(cid)
            else:
                logger.warning(
                    f"Failed to retrieve queryables for collection {cid}: "
                    f"Mapping for index {alias} not found"
                )

        async def parse_mapping_safely(
            indices: tuple[str, ...], cids: list[str]
        ) -> tuple[list[str], tuple | None]:
            # Read through an alias: credentials may grant metadata access on
            # aliases only, and an alias is shorter than many partition names.
            # The group shares one mapping, so whichever read succeeds, only
            # collections whose alias returned 404 are left out.
            async with sem:
                denied = 0
                gone = set()
                for cid in cids:
                    index = aliases[cid]
                    try:
                        mapping = (
                            await self.client.indices.get_mapping(index=index)
                        ).body
                        parsed = filters_client.queryables_from_mapping(mapping)
                        return [c for c in cids if c not in gone], parsed
                    except ESNotFoundError:
                        # Its collection was deleted after the aliases resolved.
                        gone.add(cid)
                        continue
                    except AuthorizationException as e:
                        logger.warning(f"Failed to retrieve mapping for {index}: {e}")
                        denied += 1
                    except Exception as e:
                        logger.warning(f"Failed to retrieve mapping for {index}: {e}")
                        return [], None
                    # A key denied on every alias would cost one request per
                    # collection, so read a single backing index by name once.
                    # If that fails too, walk on: a later alias may be readable.
                    if denied == 2 and len(indices) == 1:
                        try:
                            mapping = (
                                await self.client.indices.get_mapping(index=indices[0])
                            ).body
                            parsed = filters_client.queryables_from_mapping(mapping)
                        except Exception as e:
                            logger.warning(
                                f"Failed to retrieve mapping for {indices[0]}: {e}"
                            )
                        else:
                            return [c for c in cids if c not in gone], parsed
            return [], None

        parsed_mappings = await asyncio.gather(
            *[
                parse_mapping_safely(indices, cids)
                for indices, cids in collections_by_indices.items()
            ]
        )
        parsed_by_collection = {
            cid: parsed for cids, parsed in parsed_mappings if parsed for cid in cids
        }

        async def fetch_queryables_safely(collection_id: str) -> dict | None:
            async with sem:
                try:
                    return await filters_client.collection_queryables(
                        collection_id, parsed_by_collection[collection_id]
                    )
                except Exception as e:
                    logger.warning(
                        f"Failed to retrieve queryables for collection {collection_id}: {e}"
                    )
                    return None

        # 3. Keep collection order: merge_queryables keeps the first definition.
        results = await asyncio.gather(
            *[
                fetch_queryables_safely(cid)
                for cid in collection_ids
                if cid in parsed_by_collection
            ]
        )

        return [q for q in results if q]

    @staticmethod
    def make_search():
        """Database logic to create a Search instance."""
        return Search().sort(*DEFAULT_SORT)

    @staticmethod
    def apply_ids_filter(search: Search, item_ids: list[str]):
        """Database logic to search a list of STAC item ids."""
        return search.filter("terms", id=item_ids)

    @staticmethod
    def apply_collections_filter(search: Search, collection_ids: list[str]):
        """Database logic to search a list of STAC collection ids."""
        collection_nested_field = DatabaseLogic.__nested_field__(
            DatabaseLogic.COLLECTION_FIELD
        )
        return search.filter("terms", **{collection_nested_field: collection_ids})

    @staticmethod
    def apply_datetime_filter(
        search: Search, datetime: str | None
    ) -> tuple[Search, dict[str, str | None]]:
        """Apply a filter to search on datetime, start_datetime, and end_datetime fields.

        Args:
            search: The search object to filter.
            datetime: str | None

        Returns:
            The filtered search object.
        """
        # USE_DATETIME env var
        # True: Search by datetime, if null search by start/end datetime
        # False: Always search only by start/end datetime
        USE_DATETIME = get_bool_env("USE_DATETIME", default=True)

        datetime_search = return_date(datetime)

        if datetime_search.get("empty"):
            return search.filter(Q("match_none")), datetime_search
        if datetime_search["gte"] is None and datetime_search["lte"] is None:
            return search, datetime_search

        nested_datetime_field = DatabaseLogic.__nested_field__(
            DatabaseLogic.PROPERTIES_DATETIME_FIELD
        )
        nested_start_datetime_field = DatabaseLogic.__nested_field__(
            DatabaseLogic.PROPERTIES_START_DATETIME_FIELD
        )
        nested_end_datetime_field = DatabaseLogic.__nested_field__(
            DatabaseLogic.PROPERTIES_END_DATETIME_FIELD
        )

        if USE_DATETIME:
            if "eq" in datetime_search:
                # For exact matches, include:
                # 1. Items with matching exact datetime
                # 2. Items with datetime:null where the time falls within their range
                should = [
                    Q(
                        "bool",
                        filter=[
                            Q("exists", field=DatabaseLogic.PROPERTIES_DATETIME_FIELD),
                            Q(
                                "term",
                                **{nested_datetime_field: datetime_search["eq"]},
                            ),
                        ],
                    ),
                    Q(
                        "bool",
                        must_not=[
                            Q("exists", field=DatabaseLogic.PROPERTIES_DATETIME_FIELD)
                        ],
                        filter=[
                            Q(
                                "exists",
                                field=DatabaseLogic.PROPERTIES_START_DATETIME_FIELD,
                            ),
                            Q(
                                "exists",
                                field=DatabaseLogic.PROPERTIES_END_DATETIME_FIELD,
                            ),
                            Q(
                                "range",
                                **{
                                    nested_start_datetime_field: {
                                        "lte": datetime_search["eq"]
                                    }
                                },
                            ),
                            Q(
                                "range",
                                **{
                                    nested_end_datetime_field: {
                                        "gte": datetime_search["eq"]
                                    }
                                },
                            ),
                        ],
                    ),
                ]
            else:
                # For date ranges, include:
                # 1. Items with datetime in the range
                # 2. Items with datetime:null that overlap the search range
                should = [
                    Q(
                        "bool",
                        filter=[
                            Q("exists", field=DatabaseLogic.PROPERTIES_DATETIME_FIELD),
                            Q(
                                "range",
                                **{
                                    nested_datetime_field: {
                                        "gte": datetime_search["gte"],
                                        "lte": datetime_search["lte"],
                                    }
                                },
                            ),
                        ],
                    ),
                    Q(
                        "bool",
                        must_not=[
                            Q("exists", field=DatabaseLogic.PROPERTIES_DATETIME_FIELD)
                        ],
                        filter=[
                            Q(
                                "exists",
                                field=DatabaseLogic.PROPERTIES_START_DATETIME_FIELD,
                            ),
                            Q(
                                "exists",
                                field=DatabaseLogic.PROPERTIES_END_DATETIME_FIELD,
                            ),
                            Q(
                                "range",
                                **{
                                    nested_start_datetime_field: {
                                        "lte": datetime_search["lte"]
                                    }
                                },
                            ),
                            Q(
                                "range",
                                **{
                                    nested_end_datetime_field: {
                                        "gte": datetime_search["gte"]
                                    }
                                },
                            ),
                        ],
                    ),
                ]

            return (
                search.query(Q("bool", should=should, minimum_should_match=1)),
                datetime_search,
            )
        else:
            if "eq" in datetime_search:
                filter_query = Q(
                    "bool",
                    filter=[
                        Q(
                            "exists",
                            field=DatabaseLogic.PROPERTIES_START_DATETIME_FIELD,
                        ),
                        Q("exists", field=DatabaseLogic.PROPERTIES_END_DATETIME_FIELD),
                        Q(
                            "range",
                            **{
                                nested_start_datetime_field: {
                                    "lte": datetime_search["eq"]
                                }
                            },
                        ),
                        Q(
                            "range",
                            **{
                                nested_end_datetime_field: {
                                    "gte": datetime_search["eq"]
                                }
                            },
                        ),
                    ],
                )
            else:
                filter_query = Q(
                    "bool",
                    filter=[
                        Q(
                            "exists",
                            field=DatabaseLogic.PROPERTIES_START_DATETIME_FIELD,
                        ),
                        Q("exists", field=DatabaseLogic.PROPERTIES_END_DATETIME_FIELD),
                        Q(
                            "range",
                            **{
                                nested_start_datetime_field: {
                                    "lte": datetime_search["lte"]
                                }
                            },
                        ),
                        Q(
                            "range",
                            **{
                                nested_end_datetime_field: {
                                    "gte": datetime_search["gte"]
                                }
                            },
                        ),
                    ],
                )
        return search.query(filter_query), datetime_search

    @staticmethod
    def apply_bbox_filter(search: Search, bbox: list):
        """Filter search results based on bounding box.

        Args:
            search (Search): The search object to apply the filter to.
            bbox (list): The bounding box coordinates, represented as a list of four values [minx, miny, maxx, maxy].

        Returns:
            search (Search): The search object with the bounding box filter applied.

        Notes:
            The bounding box is transformed into a polygon using the `bbox2polygon` function and
            a geo_shape filter is added to the search object, set to intersect with the specified polygon.
        """
        return search.filter(
            Q(
                {
                    "geo_shape": {
                        DatabaseLogic.GEOMETRY_FIELD: {
                            "shape": {
                                "type": "polygon",
                                "coordinates": bbox2polygon(*bbox),
                            },
                            "relation": "intersects",
                        }
                    }
                }
            )
        )

    @staticmethod
    def apply_intersects_filter(
        search: Search,
        intersects: Geometry,
    ):
        """Filter search results based on intersecting geometry.

        Args:
            search (Search): The search object to apply the filter to.
            intersects (Geometry): The intersecting geometry, represented as a GeoJSON-like object.

        Returns:
            search (Search): The search object with the intersecting geometry filter applied.

        Notes:
            A geo_shape filter is added to the search object, set to intersect with the specified geometry.
        """
        filter = apply_intersects_filter_shared(intersects=intersects)
        return search.filter(Q(filter))

    @staticmethod
    def apply_stacql_filter(search: Search, op: str, field: str, value: float):
        """Filter search results based on a comparison between a field and a value.

        Args:
            search (Search): The search object to apply the filter to.
            op (str): The comparison operator to use. Can be 'eq' (equal), 'ne'/'neq' (not equal), 'gt' (greater than),
                'gte' (greater than or equal), 'lt' (less than), or 'lte' (less than or equal).
            field (str): The field to perform the comparison on.
            value (float): The value to compare the field against.

        Returns:
            search (Search): The search object with the specified filter applied.
        """
        if op == "eq":
            search = search.filter("term", **{field: value})
        elif op == "ne" or op == "neq":
            # For not equal, use a bool query with must_not
            search = search.exclude("term", **{field: value})
        elif op in ["gt", "gte", "lt", "lte"]:
            # For range operators
            key_filter = {field: {op: value}}
            search = search.filter(Q("range", **key_filter))
        elif op == "in":
            # For in operator (value should be a list)
            if isinstance(value, list):
                search = search.filter("terms", **{field: value})
            else:
                search = search.filter("term", **{field: value})
        elif op == "contains":
            # For contains operator (for arrays)
            search = search.filter("term", **{field: value})

        return search

    @staticmethod
    def apply_free_text_filter(search: Search, free_text_queries: list[str] | None):
        """Create a free text query for Elasticsearch queries.

        This method delegates to the shared implementation in apply_free_text_filter_shared.

        Args:
            search (Search): The search object to apply the query to.
            free_text_queries (list[str] | None): A list of text strings to search for in the properties.

        Returns:
            Search: The search object with the free text query applied, or the original search
                object if no free_text_queries were provided.
        """
        return apply_free_text_filter_shared(
            search=search, free_text_queries=free_text_queries
        )

    async def apply_cql2_filter(self, search: Search, _filter: dict[str, Any] | None):
        """
        Apply a CQL2 filter to an Elasticsearch Search object.

        This method transforms a dictionary representing a CQL2 filter into an Elasticsearch query
        and applies it to the provided Search object. If the filter is None, the original Search
        object is returned unmodified.

        Args:
            search (Search): The Elasticsearch Search object to which the filter will be applied.
            _filter (dict[str, Any] | None): The filter in dictionary form that needs to be applied
                                                to the search. The dictionary should follow the structure
                                                required by the `to_es` function which converts it
                                                to an Elasticsearch query.

        Returns:
            Search: The modified Search object with the filter applied if a filter is provided,
                    otherwise the original Search object.
        """
        metadata = None

        if _filter is not None:
            try:
                all_collection_ids = (
                    await self.async_index_selector.get_all_collection_ids()
                )
                es_query, metadata = build_cql2_filter(
                    await self.get_queryables_mapping(), _filter, all_collection_ids
                )
                search = search.query(es_query)
            except (ValueError, KeyError, TypeError, AttributeError) as e:
                logger.warning(
                    "Failed to build CQL2 filter using AST tree approach, falling back to dictionary-based method."
                    f"Error: {str(e)}. Filter: {_filter}"
                )
                queryables_mapping = await self.get_queryables_mapping()
                es_query = filter_module.to_es(queryables_mapping, _filter)
                search = search.query(es_query)

        return search, metadata

    @staticmethod
    def populate_sort(
        sortby: list, field_types: dict[str, str] | None = None
    ) -> dict[str, dict[str, str]] | None:
        """Create a sort configuration for Elasticsearch queries.

        This method delegates to the shared implementation in populate_sort_shared.

        Args:
            sortby (list): A list of sort specifications, each containing a field and direction.
            field_types (dict[str, str] | None): Optional map of sortable field
                names to their engine field type, used for unmapped_type.

        Returns:
            dict[str, dict[str, str]] | None: A dictionary mapping field names to sort direction
                configurations, or None if no sort was specified.
        """
        return populate_sort_shared(sortby=sortby, field_types=field_types)

    @retry_on_datetime_not_found
    @retry_on_connection_error
    async def execute_search(
        self,
        search: Search,
        limit: int,
        token: str | None,
        sort: dict[str, dict[str, str]] | None,
        collection_ids: list[str] | None,
        datetime_search: str,
        cql2_metadata: dict[str, Any] | None = None,
        ignore_unavailable: bool = True,
    ) -> tuple[Iterable[dict[str, Any]], int | None, str | None]:
        """Execute a search query with limit and other optional parameters.

        Args:
            search (Search): The search query to be executed.
            limit (int): The maximum number of results to be returned.
            token (str | None): The token used to return the next set of results.
            sort (dict[str, dict[str, str]] | None): Specifies how the results should be sorted.
            collection_ids (list[str] | None): The collection ids to search.
            datetime_search (str): Datetime used for index selection.
            ignore_unavailable (bool, optional): Whether to ignore unavailable collections. Defaults to True.

        Returns:
            tuple[Iterable[dict[str, Any]], int | None, str | None]: A tuple containing:
                - An iterable of search results, where each result is a dictionary with keys and values representing the
                fields and values of each document.
                - The total number of results (if the count could be computed), or None if the count could not be
                computed.
                - The token to be used to retrieve the next set of results, or None if there are no more results.

        Raises:
            NotFoundError: If the collections specified in `collection_ids` do not exist.
        """
        search_after = decode_search_after_token_shared(token, sort)

        # An explicitly empty collection scope (e.g. catalog search on a catalog
        # with no collections) matches nothing. Return early, after the token
        # has been decoded so a bad token still fails validation (#935).
        if collection_ids == []:
            return [], 0, None

        query = search.query.to_dict() if search.query else None

        # Special case for cql2-json index selection
        if cql2_metadata:
            index_param, collection_ids = await resolve_cql2_indexes(
                cql2_metadata,
                self.async_index_selector,
                self.apply_datetime_filter,
                search,
            )
        else:
            index_param = await self.async_index_selector.select_indexes(
                collection_ids, datetime_search
            )
        # No matching item index; an empty index would search all indexes (#883, #990).
        if not index_param:
            return [], 0, None
        if len(index_param) > ES_MAX_URL_LENGTH - 300:
            index_param = ITEM_INDICES
            query = add_collections_to_body(collection_ids, query)

        max_result_window = MAX_LIMIT

        size_limit = min(limit + 1, max_result_window)

        HIDE_ITEM_PATH = os.getenv("HIDE_ITEM_PATH", None)
        if HIDE_ITEM_PATH:
            query = add_hidden_filter(query, HIDE_ITEM_PATH)

        search_task = asyncio.create_task(
            self.client.search(
                index=index_param,
                ignore_unavailable=ignore_unavailable,
                query=query,
                sort=sort or DEFAULT_SORT,
                **({"search_after": search_after} if search_after is not None else {}),
                size=size_limit,
            )
        )

        # Apply hidden filter to count query as well
        count_query = search.to_dict(count=True)
        if HIDE_ITEM_PATH:
            q = count_query.get("query")
            count_query["query"] = add_hidden_filter(q, HIDE_ITEM_PATH)

        count_task = asyncio.create_task(
            self.client.count(
                index=index_param,
                ignore_unavailable=ignore_unavailable,
                body=count_query,
            )
        )

        try:
            es_response = await search_task
        except ESNotFoundError:
            raise NotFoundError(f"Collections '{collection_ids}' do not exist")
        except BadRequestError as e:
            # Catch ES 400 errors and return HTTP 400 with the actual DB reason
            # e.g., "No mapping found for [field] in order to sort on"
            raise HTTPException(
                status_code=400,
                detail=f"Search request error: {_search_error_reason(e)}",
            )

        count_timeout = float(os.getenv("COUNT_TIMEOUT", 0.5))

        if count_timeout > 0 and not count_task.done():
            try:
                logger.debug("Waiting for count task to complete...")
                await asyncio.wait_for(count_task, timeout=count_timeout)
            except asyncio.TimeoutError:
                logger.warning("Count task timed out, returning results without count")

        hits = es_response["hits"]["hits"]
        items = (hit["_source"] for hit in hits[:limit])

        next_token = None
        if len(hits) > limit and limit < max_result_window:
            if hits and (sort_array := hits[limit - 1].get("sort")):
                next_token = urlsafe_b64encode(orjson.dumps(sort_array)).decode()

        matched = (
            es_response["hits"]["total"]["value"]
            if es_response["hits"]["total"]["relation"] == "eq"
            else None
        )
        if count_task.done() and not count_task.cancelled():
            try:
                matched = count_task.result().get("count")
            except Exception as e:
                logger.error(f"Count task failed: {e}")

        return items, matched, next_token

    """ AGGREGATE LOGIC """

    @retry_on_connection_error
    async def aggregate(
        self,
        collection_ids: list[str] | None,
        aggregations: list[str],
        search: Search,
        centroid_geohash_grid_precision: int | None,
        centroid_geohex_grid_precision: int | None,
        centroid_geotile_grid_precision: int | None,
        geometry_geohash_grid_precision: int | None,
        geometry_geotile_grid_precision: int | None,
        datetime_frequency_interval: str | None,
        datetime_search: str,
        ignore_unavailable: bool | None = True,
    ):
        """Return aggregations of STAC Items."""
        search_body: dict[str, Any] = {}
        query = search.query.to_dict() if search.query else None
        if query:
            search_body["query"] = query

        logger.debug("Aggregations: %s", aggregations)

        def _fill_aggregation_parameters(name: str, agg: dict) -> dict:
            [key] = agg.keys()
            agg_precision = {
                "centroid_geohash_grid_frequency": centroid_geohash_grid_precision,
                "centroid_geohex_grid_frequency": centroid_geohex_grid_precision,
                "centroid_geotile_grid_frequency": centroid_geotile_grid_precision,
                "geometry_geohash_grid_frequency": geometry_geohash_grid_precision,
                "geometry_geotile_grid_frequency": geometry_geotile_grid_precision,
            }

            precision = agg_precision.get(name)
            # a precision from the request replaces the configured one
            # only for the grid type its name stands for
            if precision is not None and GRID_AGGREGATION_TYPE_BY_NAME.get(name) == key:
                agg[key]["precision"] = precision

            if key == "date_histogram" and datetime_frequency_interval:
                agg[key].pop("fixed_interval", None)
                agg[key]["calendar_interval"] = datetime_frequency_interval

            return agg

        # include all aggregations specified
        # this will ignore aggregations with the wrong names
        search_body["aggregations"] = {
            k: _fill_aggregation_parameters(k, deepcopy(v))
            for k, v in self.aggregation_mapping.items()
            if k in aggregations
        }

        index_param = await self.async_index_selector.select_indexes(
            collection_ids, datetime_search
        )

        search_task = asyncio.create_task(
            self.client.search(
                index=index_param,
                ignore_unavailable=ignore_unavailable,
                body=search_body,
            )
        )

        try:
            db_response = await search_task
        except ESNotFoundError:
            raise NotFoundError(f"Collections '{collection_ids}' do not exist")
        except BadRequestError as e:
            # Catch ES 400 errors and return HTTP 400 with the actual DB reason
            # e.g., "No mapping found for [field] in order to sort on"
            raise HTTPException(
                status_code=400,
                detail=f"Search request error: {_search_error_reason(e)}",
            )
        except AuthorizationException as e:
            # geohex_grid, and grid aggregations on geo_shape, need a licence above
            # basic. Answer 400 with the engine's reason instead of 500; any other
            # 403 is a server-side permission problem and stays an error.
            if not _is_licence_error(e):
                raise
            raise HTTPException(
                status_code=400,
                detail=f"Aggregation not available on this Elasticsearch licence: "
                f"{_search_error_reason(e)}",
            )

        return db_response

    """ TRANSACTION LOGIC """

    async def check_collection_exists(self, collection_id: str):
        """Database logic to check if a collection exists."""
        if not await self.client.exists(index=COLLECTIONS_INDEX, id=collection_id):
            raise NotFoundError(f"Collection {collection_id} does not exist")

    def check_collection_exists_sync(self, collection_id: str):
        """Database logic to check if a collection exists, using the sync client."""
        if not self.sync_client.exists(index=COLLECTIONS_INDEX, id=collection_id):
            raise NotFoundError(f"Collection {collection_id} does not exist")

    def _shared_write_kwargs(self) -> dict[str, Any]:
        """Refuse a shared item write whose collection alias is missing.

        The engine would otherwise create an index named after the alias, which
        a late delete of the collection removes with whatever it holds.
        """
        if isinstance(self.async_index_inserter, SharedIndexInserter):
            return {"require_alias": True}
        return {}

    async def get_collection_generation(self, collection_id: str) -> str | None:
        """Return the collection's generation, None if it has none.

        Raises:
            NotFoundError: If the collection does not exist.
        """
        try:
            doc = await self.client.get(
                index=COLLECTIONS_INDEX,
                id=collection_id,
                _source_includes=[GENERATION_FIELD],
            )
        except ESNotFoundError:
            raise NotFoundError(f"Collection {collection_id} does not exist")
        return doc.get("_source", {}).get(GENERATION_FIELD)

    def get_collection_generation_sync(self, collection_id: str) -> str | None:
        """Return the collection's generation using the sync client."""
        try:
            doc = self.sync_client.get(
                index=COLLECTIONS_INDEX,
                id=collection_id,
                _source_includes=[GENERATION_FIELD],
            )
        except ESNotFoundError:
            raise NotFoundError(f"Collection {collection_id} does not exist")
        return doc.get("_source", {}).get(GENERATION_FIELD)

    async def _check_item_exists_in_collection(
        self, collection_id: str, item_id: str
    ) -> bool:
        """Check if an item exists across all indexes for a collection.

        Args:
            collection_id (str): The collection identifier.
            item_id (str): The item identifier.

        Returns:
            bool: True if the item exists in any index, False otherwise.
        """
        alias = index_alias_by_collection_id(collection_id)
        doc_id = mk_item_id(item_id, collection_id)
        try:
            return await check_item_exists_in_alias(self.client, alias, doc_id)
        except Exception:
            return False

    def _check_item_exists_in_collection_sync(
        self, collection_id: str, item_id: str
    ) -> bool:
        """Check if an item exists across all indexes for a collection (sync version).

        Args:
            collection_id (str): The collection identifier.
            item_id (str): The item identifier.

        Returns:
            bool: True if the item exists in any index, False otherwise.
        """
        alias = index_alias_by_collection_id(collection_id)
        doc_id = mk_item_id(item_id, collection_id)
        try:
            return check_item_exists_in_alias_sync(self.sync_client, alias, doc_id)
        except Exception:
            return False

    async def async_prep_create_item(self, item: Item, base_url: str) -> Item:
        """
        Preps an item for insertion into the database.

        Args:
            item (Item): The item to be prepped for insertion.
            base_url (str): The base URL used to create the item's self URL.

        Returns:
            Item: The prepped item.

        """
        generation = await self.get_collection_generation(item["collection"])

        return stamp_collection_generation(
            self.item_serializer.stac_to_db(item, base_url), generation
        )

    async def bulk_async_prep_create_item(self, item: Item, base_url: str) -> Item:
        """
        Validate and serialize an item for bulk indexing.

        This method performs pre-insertion validation and serialization:
        - Verifying that the collection the item belongs to exists.
        - Serializing the item into a database-compatible format.

        Note: Duplicate item detection is not performed here. It is handled
        atomically by the database engine via ``op_type="create"`` during
        the bulk indexing phase.

        Args:
            item (Item): The item to be prepared for insertion.
            base_url (str): The base URL used to construct the item's self URL.

        Returns:
            Item: The prepared item, serialized into a database-compatible format.

        Raises:
            NotFoundError: If the collection that the item belongs to does not exist in the database.
        """
        logger.debug(f"Preparing item {item['id']} in collection {item['collection']}.")

        # Check if the collection exists
        generation = await self.get_collection_generation(item["collection"])

        # Serialize the item into a database-compatible format
        prepped_item = stamp_collection_generation(
            self.item_serializer.stac_to_db(item, base_url), generation
        )
        logger.debug(f"Item {item['id']} prepared successfully.")
        return prepped_item

    def bulk_sync_prep_create_item(self, item: Item, base_url: str) -> Item:
        """
        Validate and serialize an item for bulk indexing.

        This method performs pre-insertion validation and serialization:
        - Verifying that the collection the item belongs to exists.
        - Serializing the item into a database-compatible format.

        Note: Duplicate item detection is not performed here. It is handled
        atomically by the database engine via ``op_type="create"`` during
        the bulk indexing phase.

        Args:
            item (Item): The item to be prepared for insertion.
            base_url (str): The base URL used to construct the item's self URL.

        Returns:
            Item: The prepared item, serialized into a database-compatible format.

        Raises:
            NotFoundError: If the collection that the item belongs to does not exist in the database.
        """
        logger.debug(f"Preparing item {item['id']} in collection {item['collection']}.")

        generation = self.get_collection_generation_sync(item["collection"])

        # Serialize the item into a database-compatible format
        prepped_item = stamp_collection_generation(
            self.item_serializer.stac_to_db(item, base_url), generation
        )
        logger.debug(f"Item {item['id']} prepared successfully.")
        return prepped_item

    @retry_on_connection_error
    async def create_item(
        self,
        item: Item,
        base_url: str = "",
        upsert: bool = False,
        existing_hit: dict | None = None,
        version: DocumentVersion | None = None,
        **kwargs: Any,
    ) -> DocumentVersion:
        """Database logic for creating one item.

        Args:
            item (Item): The item to be created.
            base_url (str, optional): The base URL for the item. Defaults to an empty string.
            upsert (bool, optional): If False (default), performs an insert-only operation
                that rejects duplicates (op_type="create"). If True, performs an upsert
                that overwrites existing items (op_type="index").
            existing_hit (dict, optional): A write-lookup hit already fetched via
                ``get_item_hit_for_write``. When given, the existing-document check
                reuses it instead of querying the alias again.
            version (DocumentVersion, optional): Only overwrite this stored version
                of the item (If-Match).
            **kwargs: Additional keyword arguments.
                - refresh (str): Whether to refresh the index after the operation. Can be "true", "false", or "wait_for".
                - refresh (bool): Whether to refresh the index after the operation. Defaults to the value in `self.async_settings.database_refresh`.

        Raises:
            ItemAlreadyExistsError: If the item already exists and upsert is False.
            HTTPException: 412 if `version` is no longer the stored version.

        Returns:
            DocumentVersion: The version this write stored.
        """
        # Extract item and collection IDs
        item_id = item["id"]
        collection_id = item["collection"]
        # Ensure kwargs is a dictionary
        kwargs = kwargs or {}

        # Resolve the `refresh` parameter
        refresh = kwargs.get("refresh", self.async_settings.database_refresh)
        refresh = validate_refresh(refresh)

        # Log the creation attempt
        logger.info(
            f"Creating item {item_id} in collection {collection_id} with refresh={refresh}"
        )

        existing_index = None
        if isinstance(self.async_index_inserter, DatetimeIndexInserter):
            # ``_id`` uniqueness is enforced per index only, so an item
            # re-ingested with a datetime that resolves to a different physical
            # index would otherwise be silently duplicated. Check the
            # collection alias, which spans all of its datetime-sharded indexes.
            # A missing alias means no index exists yet, so nothing can be a
            # duplicate.
            if existing_hit is not None:
                hit = existing_hit
            else:
                try:
                    hit = await find_item_in_alias(
                        self.client,
                        index_alias_by_collection_id(collection_id),
                        mk_item_id(item_id, collection_id),
                    )
                except ESNotFoundError:
                    hit = None
            existing_item = hit.get("_source") if hit else None
            existing_index = hit.get("_index") if hit else None
            if not upsert:
                if existing_item is not None:
                    raise ItemAlreadyExistsError(item_id, collection_id)
            elif existing_item is not None:
                primary_datetime_name = self.async_index_inserter.primary_datetime_name

                existing_primary_datetime = existing_item.get("properties", {}).get(
                    primary_datetime_name
                )
                new_primary_datetime = item.get("properties", {}).get(
                    primary_datetime_name
                )

                if existing_primary_datetime != new_primary_datetime:
                    self.async_index_inserter.validate_datetime_field_update(
                        f"properties/{primary_datetime_name}"
                    )

                if primary_datetime_name == "start_datetime":
                    existing_end_datetime = existing_item.get("properties", {}).get(
                        "end_datetime"
                    )
                    new_end_datetime = item.get("properties", {}).get("end_datetime")

                    if existing_end_datetime != new_end_datetime:
                        self.async_index_inserter.validate_datetime_field_update(
                            "properties/end_datetime"
                        )

        # Prepare the item for insertion
        item = await self.async_prep_create_item(item=item, base_url=base_url)

        # A conditional write replaces the stored document where it is; an
        # unconditional update must overwrite the document where it already
        # lives, since re-routing by datetime could send it to a newer physical
        # index after a rollover and leave the original copy behind (#571);
        # a new item goes to the index the inserter picks.
        alias_kwargs: dict[str, Any] = {}
        if version:
            target_index = version.index
        elif upsert and existing_index:
            target_index = existing_index
        else:
            target_index = await self.async_index_inserter.get_target_index(
                collection_id, item
            )
            alias_kwargs = self._shared_write_kwargs()
        if version and not await self.client.indices.exists(index=version.index):
            # The index is gone, so the version's document is too; writing would
            # create an empty index under the old name. A deletion in the moment
            # between this check and the write still can; the write then gets
            # 409 (no such document), which becomes 412.
            raise precondition_failed(f"Item {item_id}")
        # Index the item in the database
        try:
            response = await self.client.index(
                index=target_index,
                id=mk_item_id(item_id, collection_id),
                document=item,
                refresh=refresh,
                **({} if upsert else {"op_type": "create"}),
                **(version.write_kwargs() if version else {}),
                **alias_kwargs,
            )
        except ESConflictError:
            if version:
                raise precondition_failed(f"Item {item_id}")
            raise ItemAlreadyExistsError(item_id, collection_id)
        except ESNotFoundError:
            if not alias_kwargs:
                raise
            raise ConflictError(
                f"Collection {collection_id} has no items alias: it is being created "
                "or deleted, or its delete did not finish; retry"
            )
        except BadRequestError as e:
            # e.g. a date outside the date_nanos range; caused_by names the bound.
            reason = _search_error_reason(e)
            error = e.info.get("error") if isinstance(e.info, dict) else None
            caused_by = error.get("caused_by") if isinstance(error, dict) else None
            if isinstance(caused_by, dict) and caused_by.get("reason"):
                reason = f"{reason}: {caused_by['reason']}"
            raise HTTPException(status_code=400, detail=reason) from e
        return DocumentVersion.from_hit(response)

    @retry_on_connection_error
    async def merge_patch_item(
        self,
        collection_id: str,
        item_id: str,
        item: PartialItem,
        base_url: str,
        refresh: bool = True,
        version: DocumentVersion | None = None,
    ) -> Item:
        """Database logic for merge patching an item following RF7396.

        Args:
            collection_id(str): Collection that item belongs to.
            item_id(str): Id of item to be patched.
            item (PartialItem): The partial item to be updated.
            base_url: (str): The base URL used for constructing URLs for the item.
            refresh (bool, optional): Refresh the index after performing the operation. Defaults to True.

        Returns:
            patched item.
        """
        operations = merge_to_operations(item.model_dump())

        return await self.json_patch_item(
            collection_id=collection_id,
            item_id=item_id,
            operations=operations,
            base_url=base_url,
            create_nest=True,
            refresh=refresh,
            version=version,
        )

    @retry_on_connection_error
    async def json_patch_item(
        self,
        collection_id: str,
        item_id: str,
        operations: list[PatchOperation],
        base_url: str,
        create_nest: bool = False,
        refresh: bool = True,
        version: DocumentVersion | None = None,
    ) -> Item:
        """Database logic for json patching an item following RF6902.

        Args:
            collection_id(str): Collection that item belongs to.
            item_id(str): Id of item to be patched.
            operations (list): list of operations to run.
            base_url (str): The base URL used for constructing URLs for the item.
            refresh (bool, optional): Refresh the index after performing the operation. Defaults to True.

        Returns:
            patched item.
        """
        new_item_id = None
        new_collection_id = None
        script_operations = []

        for operation in operations:
            if operation.path in ["collection", "id"] and operation.op in [
                "add",
                "replace",
            ]:

                if operation.path == "collection" and collection_id != operation.value:
                    await self.check_collection_exists(collection_id=operation.value)
                    new_collection_id = operation.value

                if operation.path == "id" and item_id != operation.value:
                    new_item_id = operation.value

            else:
                script_operations.append(operation)

        try:
            if isinstance(self.async_index_inserter, DatetimeIndexInserter):
                # Real-time mget over the alias's concrete indexes so a patch
                # on a document that has not been refreshed yet still finds it.
                hit = await self.get_item_hit_for_write(collection_id, item_id)
                existing_source = hit["_source"]
                document_index = hit["_index"]
            else:
                search_response = await self.client.search(
                    index=index_alias_by_collection_id(collection_id),
                    body={
                        "query": {"term": {"_id": mk_item_id(item_id, collection_id)}},
                        "size": 1,
                    },
                )
                if search_response["hits"]["total"]["value"] == 0:
                    raise NotFoundError(
                        f"Item {item_id} does not exist inside Collection {collection_id}"
                    )
                existing_source = search_response["hits"]["hits"][0]["_source"]
                document_index = search_response["hits"]["hits"][0]["_index"]

            validate_datetime_operations(
                operations,
                existing_source,
                self.async_index_inserter.validate_datetime_field_update,
            )

            # Write to database using script operations
            if script_operations:
                script = operations_to_script(
                    script_operations, create_nest=create_nest
                )
                if isinstance(self.async_index_inserter, DatetimeIndexInserter):
                    protect_datetime_script(
                        script, self.async_index_inserter.use_datetime
                    )
                if version and document_index != version.index:
                    # The version's document is gone; a replacement lives in
                    # another index, so the tag no longer matches.
                    raise precondition_failed(f"Item {item_id}")
                try:
                    await self.client.update(
                        index=document_index,
                        id=mk_item_id(item_id, collection_id),
                        script=script,
                        refresh=True,
                        **(version.write_kwargs() if version else {}),
                    )
                except ESNotFoundError:
                    if version:
                        # The version's document is gone from its index, so
                        # the tag no longer matches.
                        raise precondition_failed(f"Item {item_id}")
                    raise
        except ESNotFoundError:
            raise NotFoundError(
                f"Item {item_id} does not exist inside Collection {collection_id}"
            )
        except ESConflictError:
            if version:
                raise precondition_failed(f"Item {item_id}")
            raise
        except BadRequestError as exc:
            raise HTTPException(
                status_code=400, detail=exc.info["error"]["caused_by"]
            ) from exc

        item = await self.get_item_for_write(collection_id, item_id)

        if new_collection_id:
            item["collection"] = new_collection_id
            item = await self.async_prep_create_item(item=item, base_url=base_url)
            await self.create_item(item=item, refresh=True)

            await self.delete_item(
                item_id=item_id,
                collection_id=collection_id,
                refresh=refresh,
            )

            collection_id = new_collection_id

        if new_item_id:
            item["id"] = new_item_id
            item = await self.async_prep_create_item(item=item, base_url=base_url)
            await self.create_item(item=item, refresh=True)

            await self.delete_item(
                item_id=item_id,
                collection_id=collection_id,
                refresh=refresh,
            )

        return item

    @retry_on_connection_error
    async def delete_item(
        self,
        item_id: str,
        collection_id: str,
        version: DocumentVersion | None = None,
        **kwargs: Any,
    ):
        """Delete a single item from the database.

        Args:
            item_id (str): The id of the Item to be deleted.
            collection_id (str): The id of the Collection that the Item belongs to.
            version (DocumentVersion, optional): Only delete this stored version
                of the item (If-Match); 412 otherwise.
            **kwargs: Additional keyword arguments.
                - refresh (str): Whether to refresh the index after the operation. Can be "true", "false", or "wait_for".
                - refresh (bool): Whether to refresh the index after the operation. Defaults to the value in `self.async_settings.database_refresh`.

        Raises:
            NotFoundError: If the Item does not exist in the database.

        Returns:
            None
        """
        # Ensure kwargs is a dictionary
        kwargs = kwargs or {}

        # Resolve the `refresh` parameter
        refresh = kwargs.get("refresh", self.async_settings.database_refresh)
        refresh = validate_refresh(refresh)

        # Log the deletion attempt
        logger.info(
            f"Deleting item {item_id} from collection {collection_id} with refresh={refresh}"
        )

        if version is not None:
            try:
                await self.client.delete(
                    index=version.index,
                    id=mk_item_id(item_id, collection_id),
                    refresh=refresh,
                    **version.write_kwargs(),
                )
            except (ESConflictError, ESNotFoundError):
                raise precondition_failed(f"Item {item_id}")
            return

        # Find the item in real time and delete it by ID. A delete_by_query only
        # sees refreshed documents, so it matched nothing for an item written
        # since the last refresh and still succeeded, and it rejects
        # refresh=wait_for.
        # @retry_on_connection_error reruns this whole method. If a delete
        # reached the cluster but its response timed out, the rerun finds
        # nothing and answers 404 for a delete that worked (the If-Match branch
        # above answers 412 in the same case).
        doc_id = mk_item_id(item_id, collection_id)
        try:
            indexes = await find_item_indexes_in_alias(
                self.client, index_alias_by_collection_id(collection_id), doc_id
            )
        except ESNotFoundError:
            indexes = []
        if not indexes:
            raise NotFoundError(
                f"Item {item_id} in collection {collection_id} not found"
            )
        for index in indexes:
            try:
                await self.client.delete(index=index, id=doc_id, refresh=refresh)
            except ESNotFoundError:
                pass  # deleted concurrently: the item is gone either way

    async def get_items_mapping(self, collection_id: str) -> dict[str, Any]:
        """Get the mapping for the specified collection's items index.

        Args:
            collection_id (str): The ID of the collection to get items mapping for.

        Returns:
            dict[str, Any]: The mapping information.
        """
        index_name = index_alias_by_collection_id(collection_id)
        try:
            mapping = await self.client.indices.get_mapping(
                index=index_name, allow_no_indices=False
            )
            return mapping.body
        except ESNotFoundError:
            raise NotFoundError(f"Mapping for index {index_name} not found")

    @retry_on_connection_error
    async def get_items_unique_values(
        self, collection_id: str, field_names: Iterable[str], *, limit: int = 100
    ) -> dict[str, list[str]]:
        """Get the unique values for the given fields in the collection."""
        limit_plus_one = limit + 1
        index_name = index_alias_by_collection_id(collection_id)

        query = await self.client.search(
            index=index_name,
            body={
                "size": 0,
                "aggs": {
                    field: {"terms": {"field": field, "size": limit_plus_one}}
                    for field in field_names
                },
            },
        )

        result: dict[str, list[str]] = {}
        for field, agg in query["aggregations"].items():
            if len(agg["buckets"]) > limit:
                logger.warning(
                    "Skipping enum field %s: exceeds limit of %d unique values. "
                    "Consider excluding this field from enumeration or increase the limit.",
                    field,
                    limit,
                )
                continue
            result[field] = [bucket["key"] for bucket in agg["buckets"]]
        return result

    @retry_on_connection_error
    async def create_collection(
        self, collection: Collection, **kwargs: Any
    ) -> DocumentVersion:
        """Create a single collection in the database.

        Args:
            collection (Collection): The Collection object to be created.
            **kwargs: Additional keyword arguments.
                - refresh (str): Whether to refresh the index after the operation. Can be "true", "false", or "wait_for".
                - refresh (bool): Whether to refresh the index after the operation. Defaults to the value in `self.async_settings.database_refresh`.

        Raises:
            ConflictError: If a Collection with the same id already exists in the database.

        Returns:
            None

        Notes:
            A new index is created for the items in the Collection if the index insertion strategy requires it.
        """
        collection_id = collection["id"]

        # Ensure kwargs is a dictionary
        kwargs = kwargs or {}

        # Resolve the `refresh` parameter
        refresh = kwargs.get("refresh", self.async_settings.database_refresh)
        refresh = validate_refresh(refresh)

        # Log the creation attempt
        logger.info(f"Creating collection {collection_id} with refresh={refresh}")

        self.async_index_inserter.validate_collection_id(collection_id)

        # Tells this creation's items apart from those of an earlier collection
        # with the same id in the shared items index.
        if isinstance(self.async_index_inserter, SharedIndexInserter):
            collection[GENERATION_FIELD] = uuid4().hex
        else:
            collection.pop(GENERATION_FIELD, None)

        if bbox_shape_enabled():
            # Convert bbox to bbox_shape for geospatial queries (ES/OS specific)
            add_bbox_shape_to_collection(collection)

        # Index the collection in the database
        try:
            response = await self.client.index(
                index=COLLECTIONS_INDEX,
                id=collection_id,
                document=collection,
                refresh=refresh,
                op_type="create",
            )
        except ESConflictError:
            raise ConflictError(f"Collection {collection_id} already exists")
        except Exception as e:
            logger.error(
                f"Error indexing collection {collection_id}: {e}", exc_info=True
            )
            raise

        version = DocumentVersion.from_hit(response)
        if self.async_index_inserter.should_create_collection_index():
            try:
                await self.async_index_inserter.create_simple_index(
                    self.client, collection_id
                )
            except Exception:
                # Without its index the collection is unusable, and a retried
                # create would get 409. Conditional, so a replacement survives.
                try:
                    await self.client.delete(
                        index=version.index,
                        id=collection_id,
                        refresh=refresh,
                        **version.write_kwargs(),
                    )
                except (ESNotFoundError, ESConflictError):
                    pass
                raise
        return version

    async def find_collection(self, collection_id: str) -> Collection:
        """Find and return a collection from the database.

        Args:
            self: The instance of the object calling this function.
            collection_id (str): The ID of the collection to be found.

        Returns:
            Collection: The found collection, represented as a `Collection` object.

        Raises:
            NotFoundError: If the collection with the given `collection_id` is not found in the database.

        Notes:
            This function searches for a collection in the database using the specified `collection_id` and returns the found
            collection as a `Collection` object. If the collection is not found, a `NotFoundError` is raised.
        """
        collection, _ = await self.find_collection_with_version(collection_id)
        return collection

    @retry_on_connection_error
    async def find_collection_with_version(
        self, collection_id: str
    ) -> tuple[Collection, DocumentVersion]:
        """Find a collection and the version of its stored document.

        Args:
            collection_id (str): The ID of the collection to be found.

        Returns:
            The collection, and its stored version.

        Raises:
            NotFoundError: If the collection with the given `collection_id` is not found in the database.
        """
        try:
            collection = await self.client.get(
                index=COLLECTIONS_INDEX, id=collection_id
            )
        except ESNotFoundError:
            raise NotFoundError(f"Collection {collection_id} not found")

        # The collections index is shared with Catalog documents; verify
        # the document is actually a Collection.
        if collection["_source"].get("type") != "Collection":
            raise NotFoundError(f"Collection {collection_id} not found")

        return collection["_source"], DocumentVersion.from_hit(collection)

    @retry_on_connection_error
    async def update_collection(
        self,
        collection_id: str,
        collection: Collection,
        preserve_parent_ids: bool = False,
        version: DocumentVersion | None = None,
        **kwargs: Any,
    ) -> DocumentVersion | None:
        """Update a collection in the database.

        Args:
            collection_id (str): The ID of the collection to be updated.
            collection (Collection): The Collection object to be used for the update.
            preserve_parent_ids (bool): Keep the stored catalog memberships
                (`parent_ids`) instead of taking them from `collection`. The
                write is conditional on the version read, retried on conflict.
            version (DocumentVersion, optional): Only replace this stored version
                of the collection (If-Match); 412 otherwise, without retrying.
            **kwargs: Additional keyword arguments.
                - refresh (str): Whether to refresh the index after the operation. Can be "true", "false", or "wait_for".
                - refresh (bool): Whether to refresh the index after the operation. Defaults to the value in `self.async_settings.database_refresh`.
        Returns:
            None

        Raises:
            NotFoundError: If the collection with the given `collection_id` is not found in the database.
            ConflictError: If a conflict occurs during the update.

        Notes:
            This function updates the collection in the database using the specified
            `collection_id` and the provided `Collection` object. If the collection ID
            changes, the function creates a new collection, reindexes the items, and deletes
            the old collection.
        """
        # Ensure kwargs is a dictionary
        kwargs = kwargs or {}

        # Resolve the `refresh` parameter
        refresh = kwargs.get("refresh", self.async_settings.database_refresh)
        refresh = validate_refresh(refresh)

        # Log the update attempt
        logger.info(f"Updating collection {collection_id} with refresh={refresh}")

        # Ensure the collection exists
        await self.find_collection(collection_id=collection_id)

        # Convert dict to proper format if needed
        collection_dict = (
            collection
            if isinstance(collection, dict)
            else (
                collection.model_dump()
                if hasattr(collection, "model_dump")
                else dict(collection)
            )
        )

        # Handle collection ID change
        if collection_id != collection_dict.get("id"):
            if version is not None:
                # A create, a reindex and a delete: no one conditional write covers
                # it. No route renames (PUT and PATCH refuse an id change).
                raise ValueError("A conditional update cannot change the collection id")
            if isinstance(
                self.async_index_inserter, (SharedIndexInserter, DatetimeIndexInserter)
            ):
                raise HTTPException(
                    status_code=400,
                    detail="Only ITEMS_INDEX_STRATEGY=simple can change a collection id",
                )
            logger.info(
                f"Collection ID change detected: {collection_id} -> {collection_dict.get('id')}"
            )

            # Create the new collection
            await self.create_collection(collection_dict, refresh=refresh)

            # Reindex reads a search snapshot, so unrefreshed items would be lost.
            await self.client.indices.refresh(
                index=index_alias_by_collection_id(collection_id)
            )
            # Reindex items from the old collection to the new collection
            await self.client.reindex(
                body={
                    "dest": {
                        "index": index_alias_by_collection_id(collection_dict.get("id"))
                    },
                    "source": {"index": index_alias_by_collection_id(collection_id)},
                    "script": {
                        "lang": "painless",
                        "source": "ctx._source.collection = params.collection; ctx._id = ctx._source.id + '|' + params.collection;",
                        "params": {"collection": collection_dict.get("id")},
                    },
                },
                wait_for_completion=True,
                refresh=refresh,
            )

            # Delete the old collection
            await self.delete_collection(collection_id)
            return None

        else:
            if bbox_shape_enabled():
                # Convert bbox to bbox_shape for geospatial queries (ES/OS specific)
                add_bbox_shape_to_collection(collection_dict)

            if not preserve_parent_ids:
                if version is not None and not await index_behind_alias(
                    self.client, COLLECTIONS_INDEX, version.index
                ):
                    raise precondition_failed(f"Collection {collection_id}")
                # The stored generation is backend-owned, so the write is
                # conditional on the read it comes from.
                try:
                    existing = await self.client.get(
                        index=version.index if version else COLLECTIONS_INDEX,
                        id=collection_id,
                    )
                except ESNotFoundError:
                    if version:
                        raise precondition_failed(f"Collection {collection_id}")
                    raise NotFoundError(f"Collection {collection_id} not found")
                if version and DocumentVersion.from_hit(existing).etag != version.etag:
                    raise precondition_failed(f"Collection {collection_id}")
                collection_dict.pop(GENERATION_FIELD, None)
                if GENERATION_FIELD in existing["_source"]:
                    collection_dict[GENERATION_FIELD] = existing["_source"][
                        GENERATION_FIELD
                    ]
                try:
                    response = await self.client.index(
                        index=existing["_index"],
                        id=collection_id,
                        document=collection_dict,
                        refresh=refresh,
                        if_seq_no=existing["_seq_no"],
                        if_primary_term=existing["_primary_term"],
                    )
                except ESConflictError:
                    if version:
                        raise precondition_failed(f"Collection {collection_id}")
                    raise ConflictError(
                        f"Collection {collection_id} was modified concurrently; retry the update"
                    )
                return DocumentVersion.from_hit(response)

            # parent_ids is backend-owned; a concurrent link/unlink must not be lost.
            # With If-Match, a concurrent write fails the request instead.
            for _ in range(1 if version else 3):
                try:
                    existing = await self.client.get(
                        index=COLLECTIONS_INDEX, id=collection_id
                    )
                except ESNotFoundError:
                    raise NotFoundError(f"Collection {collection_id} not found")
                if existing["_source"].get("type") != "Collection":
                    raise NotFoundError(f"Collection {collection_id} not found")
                if version and DocumentVersion.from_hit(existing).etag != version.etag:
                    raise precondition_failed(f"Collection {collection_id}")

                for field in ("parent_ids", GENERATION_FIELD):
                    collection_dict.pop(field, None)
                    if field in existing["_source"]:
                        collection_dict[field] = existing["_source"][field]
                try:
                    response = await self.client.index(
                        index=existing["_index"],
                        id=collection_id,
                        document=collection_dict,
                        refresh=refresh,
                        if_seq_no=existing["_seq_no"],
                        if_primary_term=existing["_primary_term"],
                    )
                    return DocumentVersion.from_hit(response)
                except ESConflictError:
                    if version:
                        raise precondition_failed(f"Collection {collection_id}")
                    continue

            raise ConflictError(
                f"Collection {collection_id} was modified concurrently; retry the update"
            )

    @retry_on_connection_error
    async def update_parent_ids(
        self,
        doc_id: str,
        doc_type: str,
        parent_id: str,
        add: bool,
        refresh: bool | str = False,
    ) -> dict:
        """Atomically add or remove one parent id in a document's parent_ids.

        Args:
            doc_id: The id of the Collection or Catalog to update.
            doc_type: "Collection" or "Catalog"; the stored type must match.
            parent_id: The parent catalog id to add or remove.
            add: Add `parent_id` if True, remove it if False.
            refresh: Whether to refresh the index after the update.

        Raises:
            NotFoundError: If no `doc_type` document with this id exists.
            ConflictError: If concurrent writes exhaust the update's retries.
        """
        try:
            resp = await self.client.update(
                index=COLLECTIONS_INDEX,
                id=doc_id,
                script={
                    "lang": "painless",
                    "source": PARENT_ID_SCRIPT,
                    "params": {
                        "parent_id": parent_id,
                        "add": add,
                        "type": doc_type,
                    },
                },
                source=True,
                retry_on_conflict=3,
                refresh=validate_refresh(refresh),
            )
        except ESNotFoundError:
            raise NotFoundError(f"{doc_type} {doc_id} not found")
        except ESConflictError:
            raise ConflictError(
                f"{doc_type} {doc_id} was modified concurrently; retry the request"
            )

        source = resp["get"].get("_source") if "get" in resp else None
        if source is None:
            find = self.find_catalog if doc_type == "Catalog" else self.find_collection
            return await find(doc_id)
        if source.get("type") != doc_type:
            raise NotFoundError(f"{doc_type} {doc_id} not found")
        return source

    @retry_on_connection_error
    async def merge_patch_collection(
        self,
        collection_id: str,
        collection: PartialCollection,
        base_url: str,
        refresh: bool = True,
        version: DocumentVersion | None = None,
    ) -> Collection:
        """Database logic for merge patching a collection following RF7396.

        Args:
            collection_id(str): Id of collection to be patched.
            collection (PartialCollection): The partial collection to be updated.
            base_url: (str): The base URL used for constructing links.
            refresh (bool, optional): Refresh the index after performing the operation. Defaults to True.


        Returns:
            patched collection.
        """
        operations = merge_to_operations(collection.model_dump())

        return await self.json_patch_collection(
            collection_id=collection_id,
            operations=operations,
            base_url=base_url,
            create_nest=True,
            refresh=refresh,
            version=version,
        )

    @retry_on_connection_error
    async def json_patch_collection(
        self,
        collection_id: str,
        operations: list[PatchOperation],
        base_url: str,
        create_nest: bool = False,
        refresh: bool = True,
        version: DocumentVersion | None = None,
    ) -> Collection:
        """Database logic for json patching a collection following RF6902.

        Args:
            collection_id(str): Id of collection to be patched.
            operations (list): list of operations to run.
            base_url (str): The base URL used for constructing links.
            refresh (bool, optional): Refresh the index after performing the operation. Defaults to True.

        Returns:
            patched collection.
        """
        script = operations_to_script(operations, create_nest=create_nest)
        if bbox_shape_enabled():
            script["source"] += BBOX_SHAPE_SCRIPT

        if version is not None and not await index_behind_alias(
            self.client, COLLECTIONS_INDEX, version.index
        ):
            raise precondition_failed(f"Collection {collection_id}")
        try:
            await self.client.update(
                index=version.index if version else COLLECTIONS_INDEX,
                id=collection_id,
                script=script,
                refresh=True,
                **(version.write_kwargs() if version else {}),
            )

        except ESConflictError:
            if version:
                raise precondition_failed(f"Collection {collection_id}")
            raise
        except BadRequestError as exc:
            raise HTTPException(
                status_code=400, detail=exc.info["error"]["caused_by"]
            ) from exc

        return await self.find_collection(collection_id)

    @retry_on_connection_error
    async def delete_collection(
        self,
        collection_id: str,
        version: DocumentVersion | None = None,
        pinned: DocumentVersion | None = None,
        **kwargs: Any,
    ):
        """Delete a collection from the database.

        Parameters:
            collection_id (str): The ID of the collection to be deleted.
            version (DocumentVersion, optional): Only delete this stored version
                of the collection (If-Match); 412 otherwise.
            pinned (DocumentVersion, optional): With the shared items index, the
                version core read when the request started (If-Match or not). A
                change at any later step answers 409, also on a retried replay.
            kwargs (Any, optional): Additional keyword arguments, including `refresh`.
                - refresh (str): Whether to refresh the index after the operation. Can be "true", "false", or "wait_for".
                - refresh (bool): Whether to refresh the index after the operation. Defaults to the value in `self.async_settings.database_refresh`.

        Raises:
            NotFoundError: If the collection with the given `collection_id` is not found in the database.

        Returns:
            None

        Notes:
            This function first verifies that the collection with the specified `collection_id` exists in the database, and then
            deletes the collection. If `refresh` is set to "true", "false", or "wait_for", the index is refreshed accordingly after
            the deletion. Additionally, this function also calls `delete_item_index` to delete the index for the items in the collection.
        """
        # Ensure kwargs is a dictionary
        kwargs = kwargs or {}

        refresh = kwargs.get("refresh", self.async_settings.database_refresh)
        refresh = validate_refresh(refresh)

        if isinstance(self.async_index_inserter, SharedIndexInserter):
            await self._delete_shared_index_collection(
                collection_id, version, pinned, refresh
            )
            return

        collection = await self.find_collection(collection_id=collection_id)
        if version is not None and not await index_behind_alias(
            self.client, COLLECTIONS_INDEX, version.index
        ):
            raise precondition_failed(f"Collection {collection_id}")
        await check_legacy_collection_delete(self.client, collection_id)
        try:
            await self.client.delete(
                index=version.index if version else COLLECTIONS_INDEX,
                id=collection_id,
                refresh=refresh,
                **(version.write_kwargs() if version else {}),
            )
        except ESConflictError:
            raise precondition_failed(f"Collection {collection_id}")
        await delete_item_index(
            collection_id, generation=collection.get(GENERATION_FIELD)
        )
        await self.async_index_inserter.refresh_cache()

    async def _delete_shared_index_collection(
        self,
        collection_id: str,
        version: DocumentVersion | None,
        pinned: DocumentVersion | None,
        refresh: Any,
    ) -> None:
        """Delete a collection's items from the shared index, then the collection.

        The collection document goes last, so a failed cleanup leaves it in place
        and DELETE can be retried. Every step is conditional on the version the
        request started from: `version` (If-Match) answers 412 when it is
        already stale, and any change from `pinned` answers 409. A 409 puts
        back the alias of a collection that is still there.
        """
        try:
            collection, current = await self.find_collection_with_version(collection_id)
            if version is not None and current != version:
                raise precondition_failed(f"Collection {collection_id}")
            if pinned is not None and current != pinned:
                raise ConflictError(
                    f"Collection {collection_id} changed during deletion; retry DELETE"
                )
            start = pinned or version or current

            await delete_item_index(
                collection_id,
                expected=start,
                generation=collection.get(GENERATION_FIELD),
            )
            try:
                await self.client.delete(
                    index=start.index,
                    id=collection_id,
                    refresh=refresh,
                    **start.write_kwargs(),
                )
            except (ESConflictError, ESNotFoundError):
                raise ConflictError(
                    f"Collection {collection_id} changed during deletion; retry DELETE"
                )
        except ConflictError:
            await restore_shared_alias(self.client, collection_id)
            raise
        await self.async_index_inserter.refresh_cache()

    @retry_on_connection_error
    async def bulk_async(
        self,
        collection_id: str,
        processed_items: list[Item],
        op_type: str = "create",
        **kwargs: Any,
    ) -> tuple[int, list[dict[str, Any]]]:
        """
        Perform a bulk insert of items into the database asynchronously.

        Args:
            collection_id (str): The ID of the collection to which the items belong.
            processed_items (list[Item]): A list of `Item` objects to be inserted into the database.
            op_type (str): The operation type for the bulk actions. "create" for insert-only
                (rejects duplicates at ES/OS level), "index" for upsert. Defaults to "create".
            **kwargs (Any): Additional keyword arguments, including:
                - refresh (str, optional): Whether to refresh the index after the bulk insert.
                Can be "true", "false", or "wait_for". Defaults to the value of `self.sync_settings.database_refresh`.
                - refresh (bool, optional): Whether to refresh the index after the bulk insert.
                - raise_on_error (bool, optional): Whether to raise an error if any of the bulk operations fail.
                Defaults to the value of `self.async_settings.raise_on_bulk_error`.

        Returns:
            tuple[int, list[dict[str, Any]]]: A tuple containing:
                - The number of successfully processed actions (`success`).
                - A list of errors encountered during the bulk operation (`errors`).

        Notes:
            This function performs a bulk insert of `processed_items` into the database using the specified `collection_id`.
            The insert is performed synchronously and blocking, meaning that the function does not return until the insert has
            completed. The `mk_actions` function is called to generate a list of actions for the bulk insert. The `refresh`
            parameter determines whether the index is refreshed after the bulk insert:
                - "true": Forces an immediate refresh of the index.
                - "false": Does not refresh the index immediately (default behavior).
                - "wait_for": Waits for the next refresh cycle to make the changes visible.
        """
        # Ensure kwargs is a dictionary
        kwargs = kwargs or {}

        # Resolve the `refresh` parameter
        refresh = kwargs.get("refresh", self.async_settings.database_refresh)
        refresh = validate_refresh(refresh)

        # Log the bulk insert attempt
        logger.info(
            f"Performing bulk insert for collection {collection_id} with refresh={refresh}, op_type={op_type}"
        )

        # Handle empty processed_items
        if not processed_items:
            logger.warning(f"No items to insert for collection {collection_id}")
            return 0, []

        # When op_type="create", force raise_on_error=False so that 409 conflicts
        # are returned in the errors list instead of raising BulkIndexError.
        # The caller is responsible for separating conflicts from other errors.
        if op_type == "create":
            raise_on_error = False
        else:
            raise_on_error = self.async_settings.raise_on_bulk_error

        # ``_id`` uniqueness is enforced per index only. Under datetime-sharded
        # indexing, an item re-ingested with a datetime resolving to a different
        # physical index would otherwise be silently duplicated, so check the
        # collection alias (which spans all of its indexes) and report existing
        # items as 409 conflicts in the shape callers expect from the bulk
        # helper.
        preexisting_conflicts: list[dict[str, Any]] = []
        if op_type == "create" and isinstance(
            self.async_index_inserter, DatetimeIndexInserter
        ):
            alias = index_alias_by_collection_id(collection_id)
            try:
                existing_ids = await find_existing_item_ids(
                    self.client,
                    alias,
                    [
                        mk_item_id(item["id"], item["collection"])
                        for item in processed_items
                    ],
                )
            except ESNotFoundError:
                # No index exists under the alias yet, so nothing can be a
                # duplicate.
                existing_ids = set()
            # Two items in this batch sharing an id but resolving to different
            # physical indexes would both pass the per-index op_type="create"
            # check, so dedupe within the batch as well; first occurrence wins.
            seen_in_batch: set[str] = set()
            new_items = []
            for item in processed_items:
                doc_id = mk_item_id(item["id"], item["collection"])
                if doc_id in existing_ids or doc_id in seen_in_batch:
                    preexisting_conflicts.append(
                        {
                            "create": {
                                "_index": alias,
                                "_id": doc_id,
                                "status": 409,
                                "error": {
                                    "type": "version_conflict_engine_exception",
                                    "reason": f"[{doc_id}]: version conflict, document already exists",
                                    "index": alias,
                                },
                            }
                        }
                    )
                else:
                    seen_in_batch.add(doc_id)
                    new_items.append(item)
            processed_items = new_items

        if processed_items:
            actions = await self.async_index_inserter.prepare_bulk_actions(
                collection_id, processed_items, op_type=op_type
            )
            success, errors = await helpers.async_bulk(
                self.client,
                actions,
                refresh=refresh,
                raise_on_error=raise_on_error,
                **self._shared_write_kwargs(),
            )
        else:
            success, errors = 0, []

        errors.extend(preexisting_conflicts)

        # Log the result
        logger.info(
            f"Bulk insert completed for collection {collection_id}: {success} successes, {len(errors)} errors"
        )

        return success, errors

    def bulk_sync(
        self,
        collection_id: str,
        processed_items: list[Item],
        op_type: str = "create",
        **kwargs: Any,
    ) -> tuple[int, list[dict[str, Any]]]:
        """
        Perform a bulk insert of items into the database synchronously.

        Args:
            collection_id (str): The ID of the collection to which the items belong.
            processed_items (list[Item]): A list of `Item` objects to be inserted into the database.
            op_type (str): The operation type for the bulk actions. "create" for insert-only
                (rejects duplicates at ES/OS level), "index" for upsert. Defaults to "create".
            **kwargs (Any): Additional keyword arguments, including:
                - refresh (str, optional): Whether to refresh the index after the bulk insert.
                Can be "true", "false", or "wait_for". Defaults to the value of `self.sync_settings.database_refresh`.
                - refresh (bool, optional): Whether to refresh the index after the bulk insert.
                - raise_on_error (bool, optional): Whether to raise an error if any of the bulk operations fail.
                Defaults to the value of `self.sync_settings.raise_on_bulk_error`.

        Returns:
            tuple[int, list[dict[str, Any]]]: A tuple containing:
                - The number of successfully processed actions (`success`).
                - A list of errors encountered during the bulk operation (`errors`).

        Notes:
            This function performs a bulk insert of `processed_items` into the database using the specified `collection_id`.
            The insert is performed synchronously and blocking, meaning that the function does not return until the insert has
            completed. The `mk_actions` function is called to generate a list of actions for the bulk insert. The `refresh`
            parameter determines whether the index is refreshed after the bulk insert:
                - "true": Forces an immediate refresh of the index.
                - "false": Does not refresh the index immediately (default behavior).
                - "wait_for": Waits for the next refresh cycle to make the changes visible.
        """
        # Ensure kwargs is a dictionary
        kwargs = kwargs or {}

        # Resolve the `refresh` parameter
        refresh = kwargs.get("refresh", self.sync_settings.database_refresh)
        refresh = validate_refresh(refresh)

        # Log the bulk insert attempt
        logger.info(
            f"Performing bulk insert for collection {collection_id} with refresh={refresh}, op_type={op_type}"
        )

        # Handle empty processed_items
        if not processed_items:
            logger.warning(f"No items to insert for collection {collection_id}")
            return 0, []

        # When op_type="create", force raise_on_error=False so that 409 conflicts
        # are returned in the errors list instead of raising BulkIndexError.
        if op_type == "create":
            raise_on_error = False
        else:
            raise_on_error = self.sync_settings.raise_on_bulk_error
        success, errors = helpers.bulk(
            self.sync_client,
            mk_actions(collection_id, processed_items, op_type=op_type),
            refresh=refresh,
            raise_on_error=raise_on_error,
            **self._shared_write_kwargs(),
        )

        # Log the result
        logger.info(
            f"Bulk insert completed for collection {collection_id}: {success} successes, {len(errors)} errors"
        )

        return success, errors

    # DANGER
    async def delete_items(self) -> None:
        """Danger. this is only for tests."""
        await self.client.delete_by_query(
            index=ITEM_INDICES,
            body={"query": {"match_all": {}}},
            wait_for_completion=True,
        )

    # DANGER
    async def delete_collections(self) -> None:
        """Danger. this is only for tests."""
        await self.client.delete_by_query(
            index=COLLECTIONS_INDEX,
            body={"query": {"match_all": {}}},
            wait_for_completion=True,
        )

    """CATALOGS LOGIC"""

    async def _collections_filter_query(
        self, filter: dict[str, Any] | None
    ) -> dict[str, Any] | None:
        """Translate a CQL2 JSON filter on catalog or collection documents to a query."""
        if not filter:
            return None
        queryables_mapping = await self.get_collections_queryables_mapping()
        try:
            return filter_module.to_es(queryables_mapping, filter)
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"Error with cql2 filter: {e}")

    @retry_on_connection_error
    async def get_all_catalogs(
        self,
        token: str | None,
        limit: int,
        request: Any = None,
        sort: list[dict[str, Any]] | None = None,
        filter: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], str | None, int | None]:
        """Retrieve a list of catalogs from Elasticsearch, supporting pagination.

        Args:
            token (str | None): The pagination token.
            limit (int): The number of results to return.
            request (Any, optional): The FastAPI request object. Defaults to None.
            sort (list[dict[str, Any]] | None, optional): Optional sort parameter. Defaults to None.
            filter (dict[str, Any] | None, optional): A CQL2 JSON filter the catalogs must match. Defaults to None.

        Returns:
            A tuple of (catalogs, next pagination token if any, optional count).
        """
        # Define sortable fields for catalogs
        sortable_fields = ["id"]

        # Format the sort parameter
        formatted_sort = []
        if sort:
            for item in sort:
                field = item.get("field")
                direction = item.get("direction", "asc")
                if field and field in sortable_fields:
                    formatted_sort.append({field: {"order": direction}})

        if not formatted_sort:
            formatted_sort = [{"id": {"order": "asc"}}]

        size = min(limit + 1, MAX_LIMIT)
        body = {
            "sort": formatted_sort,
            "size": size,
            "query": {"term": {"type": "Catalog"}},
            "_source": True,  # Ensure all fields including parent_ids are returned
        }
        filter_query = await self._collections_filter_query(filter)
        if filter_query:
            body["query"] = {"bool": {"must": [body["query"], filter_query]}}

        # Handle search_after token (opaque base64, like the other catalog routes)
        search_after = decode_token_to_search_after(token)
        if search_after is not None:
            if len(search_after) != len(formatted_sort):
                search_after = None  # a token from a different sort: start at page 1
            else:
                body["search_after"] = search_after

        # Search for catalogs in collections index
        response = await self.client.search(
            index=COLLECTIONS_INDEX,
            body=body,
        )

        hits = response["hits"]["hits"]
        page = hits[:limit]
        catalogs = [hit["_source"] for hit in page]

        next_token = None
        if len(hits) == size:
            next_token = encode_search_after_to_token(page[-1].get("sort"))

        # Get the total count
        matched = (
            response["hits"]["total"]["value"]
            if response["hits"]["total"]["relation"] == "eq"
            else None
        )

        return catalogs, next_token, matched

    @retry_on_connection_error
    async def create_catalog(
        self, catalog: dict, refresh: bool = False
    ) -> DocumentVersion:
        """Create a catalog in Elasticsearch.

        Args:
            catalog (dict): The catalog document to create.
            refresh (bool): Whether to refresh the index after creation.

        Returns:
            DocumentVersion: The version of the stored document.

        Raises:
            ConflictError: If any document (Catalog or Collection) already
                exists with the same id.
        """
        try:
            response = await self.client.index(
                index=COLLECTIONS_INDEX,
                id=catalog.get("id"),
                body=catalog,
                refresh=refresh,
                op_type="create",
            )
        except ESConflictError:
            raise ConflictError(
                f"A catalog or collection with id {catalog.get('id')} already exists"
            )
        except Exception as e:
            logger.error(
                f"Error creating catalog {catalog.get('id')}: {e}", exc_info=True
            )
            raise
        return DocumentVersion.from_hit(response)

    @retry_on_connection_error
    async def find_catalog(self, catalog_id: str) -> dict:
        """Find a catalog in Elasticsearch by ID.

        Args:
            catalog_id (str): The ID of the catalog to find.

        Returns:
            dict: The catalog document.

        Raises:
            NotFoundError: If the catalog is not found.
        """
        try:
            response = await self.client.get(
                index=COLLECTIONS_INDEX,
                id=catalog_id,
            )
            # Verify it's a catalog
            if response["_source"].get("type") != "Catalog":
                raise NotFoundError(f"Catalog {catalog_id} not found")
            return response["_source"]
        except ESNotFoundError:
            raise NotFoundError(f"Catalog {catalog_id} not found")

    @retry_on_connection_error
    async def find_catalog_with_version(
        self, catalog_id: str
    ) -> tuple[dict, DocumentVersion]:
        """Find a catalog and the version of its stored document.

        Args:
            catalog_id (str): The ID of the catalog to find.

        Returns:
            The catalog document, and its stored version.

        Raises:
            NotFoundError: If the catalog is not found.
        """
        try:
            response = await self.client.get(index=COLLECTIONS_INDEX, id=catalog_id)
        except ESNotFoundError:
            raise NotFoundError(f"Catalog {catalog_id} not found")
        # The collections index is shared with Collection documents.
        if response["_source"].get("type") != "Catalog":
            raise NotFoundError(f"Catalog {catalog_id} not found")
        return response["_source"], DocumentVersion.from_hit(response)

    @retry_on_connection_error
    async def unlink_catalog_orphans(self, catalog_id: str) -> None:
        """Unlink children that still reference a catalog that no longer exists.

        A delete that failed after it removed the catalog leaves them linked;
        a retry calls this. Nothing is deleted: the id must name no document
        at all, and a child must still reference it.
        """
        if await self.client.exists(index=COLLECTIONS_INDEX, id=catalog_id):
            return
        orphans = await self.client.count(
            index=COLLECTIONS_INDEX,
            body={"query": {"term": {"parent_ids": catalog_id}}},
        )
        if orphans["count"]:
            await unlink_catalog_children_shared(self.client, catalog_id)

    @retry_on_connection_error
    async def delete_catalog(
        self,
        catalog_id: str,
        refresh: bool = False,
        version: DocumentVersion | None = None,
    ) -> None:
        """Delete a catalog from Elasticsearch.

        With `version` (If-Match), the catalog is deleted only while that
        version is stored, and before its children are unlinked, so a refused
        delete (412) changes nothing.

        Args:
            catalog_id (str): The ID of the catalog to delete.
            refresh (bool): Whether to refresh the index after deletion.
            version (DocumentVersion, optional): Only delete this stored version
                of the catalog (If-Match); 412 otherwise.

        Raises:
            NotFoundError: If the document does not exist or is not a Catalog
                (e.g. a Collection sharing the same index). Deleting a catalog
                must never remove Collection or Item data.
        """
        # Verify the document exists and is a Catalog before deleting; the
        # collections index is shared with Collection documents.
        await self.find_catalog(catalog_id)
        if version is not None:
            if not await index_behind_alias(
                self.client, COLLECTIONS_INDEX, version.index
            ):
                raise precondition_failed(f"Catalog {catalog_id}")
            try:
                await self.client.delete(
                    index=version.index,
                    id=catalog_id,
                    refresh=refresh,
                    **version.write_kwargs(),
                )
            except ESNotFoundError:
                raise NotFoundError(f"Catalog {catalog_id} not found")
            except ESConflictError:
                raise precondition_failed(f"Catalog {catalog_id}")
            await unlink_catalog_children_shared(self.client, catalog_id)
            return

        try:
            await unlink_catalog_children_shared(self.client, catalog_id)
            await self.client.delete(
                index=COLLECTIONS_INDEX,
                id=catalog_id,
                refresh=refresh,
            )
        except ESNotFoundError:
            raise NotFoundError(f"Catalog {catalog_id} not found")
        except ConflictError:
            raise
        except Exception as e:
            logger.error(f"Error deleting catalog {catalog_id}: {e}", exc_info=True)
            raise

    @retry_on_connection_error
    async def get_catalog_children(
        self,
        catalog_id: str,
        limit: int,
        token: str | None,
        request: Any = None,
        resource_type: str | None = None,
        filter: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], int | None, str | None]:
        """Get children of a catalog (both sub-catalogs and collections).

        Args:
            catalog_id (str): The ID of the parent catalog.
            limit (int): Number of results to return.
            token (str | None): Pagination token.
            request (Any): The request object.
            resource_type (str | None): Type of resource to filter by (e.g. "Collection", "Catalog").
            filter (dict[str, Any] | None): A CQL2 JSON filter the results must match.

        Returns:
            Tuple containing list of children, next token, and total count.
        """
        # Decode token to search_after
        search_after = decode_token_to_search_after(token)

        (
            children,
            total_hits,
            next_search_after,
        ) = await search_children_with_pagination_shared(
            es_client=self.client,
            catalog_id=catalog_id,
            limit=limit,
            search_after=search_after,
            resource_type=resource_type,
            filter_query=await self._collections_filter_query(filter),
        )

        # Encode next_search_after to token
        next_token = encode_search_after_to_token(next_search_after)

        return children, total_hits if total_hits is not None else 0, next_token

    @retry_on_connection_error
    async def get_catalog_collections(
        self,
        catalog_id: str,
        limit: int,
        token: str | None,
        request: Any = None,
        filter: dict[str, Any] | None = None,
        sort: list[dict[str, Any]] | None = None,
        q: list[str] | None = None,
        bbox: list[float] | None = None,
        datetime: str | None = None,
    ) -> tuple[list[dict[str, Any]], int | None, str | None]:
        """Get collections within a catalog.

        Args:
            catalog_id (str): The ID of the parent catalog.
            limit (int): Number of results to return.
            token (str | None): Pagination token.
            request (Any): The request object.
            filter (dict[str, Any] | None): A CQL2 JSON filter the results must match.
            sort (list[dict[str, Any]] | None): Field/direction pairs from `sortby`.
            q (list[str] | None): Free text search terms.
            bbox (list[float] | None): Bounding box the collection extent must intersect.
            datetime (str | None): Datetime or interval the collection extent must intersect.

        Returns:
            Tuple containing list of collections, next token, and total count.
        """
        # Decode token to search_after
        search_after = decode_token_to_search_after(token)

        formatted_sort = format_collection_sort_shared(sort)

        try:
            (
                collections,
                total_hits,
                next_search_after,
            ) = await search_collections_by_parent_id_with_pagination_shared(
                es_client=self.client,
                catalog_id=catalog_id,
                limit=limit,
                search_after=search_after,
                filter_query=await self._collections_filter_query(filter),
                free_text_query=apply_collections_free_text_filter_shared(q),
                sort=formatted_sort,
                extent_queries=[
                    query
                    for query in (
                        apply_collections_bbox_filter_shared(bbox),
                        apply_collections_datetime_filter_shared(datetime),
                    )
                    if query
                ],
            )
        except BadRequestError as e:
            raise HTTPException(
                status_code=400,
                detail=f"Search request error: {e.info.get('error', {}).get('reason', str(e))}",
            )

        # Encode next_search_after to token
        next_token = encode_search_after_to_token(next_search_after)

        return collections, total_hits if total_hits is not None else 0, next_token

    @retry_on_connection_error
    async def get_catalog_catalogs(
        self,
        catalog_id: str,
        limit: int,
        token: str | None,
        request: Any = None,
        filter: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], int | None, str | None]:
        """Get sub-catalogs within a catalog.

        Args:
            catalog_id (str): The ID of the parent catalog.
            limit (int): Number of results to return.
            token (str | None): Pagination token.
            request (Any): The request object.
            filter (dict[str, Any] | None): A CQL2 JSON filter the results must match.

        Returns:
            Tuple containing list of sub-catalogs, next token, and total count.
        """
        # Decode token to search_after
        search_after = decode_token_to_search_after(token)

        (
            catalogs,
            total_hits,
            next_search_after,
        ) = await search_sub_catalogs_with_pagination_shared(
            es_client=self.client,
            catalog_id=catalog_id,
            limit=limit,
            search_after=search_after,
            filter_query=await self._collections_filter_query(filter),
        )

        # Encode next_search_after to token
        next_token = encode_search_after_to_token(next_search_after)

        return catalogs, total_hits if total_hits is not None else 0, next_token

    @retry_on_connection_error
    async def create_catalog_catalog(
        self,
        catalog_id: str,
        catalog: Any,
        request: Any,
    ) -> Any:
        """Create a sub-catalog within a catalog.

        Args:
            catalog_id (str): The ID of the parent catalog.
            catalog (Any): The catalog object to create.
            request (Any): The request object.

        Returns:
            The created catalog.

        Raises:
            NotFoundError: If the parent catalog does not exist.
        """
        # Ensure parent catalog exists
        await self.find_catalog(catalog_id)

        if "parent_ids" not in catalog:
            catalog["parent_ids"] = []

        if catalog_id not in catalog["parent_ids"]:
            catalog["parent_ids"].append(catalog_id)

        try:
            await self.create_catalog(
                catalog,
                refresh=self.async_settings.database_refresh,
            )
        except Exception as e:
            logger.error(
                f"Error creating sub-catalog {catalog.get('id')} under catalog {catalog_id}: {e}",
                exc_info=True,
            )
            raise
        return catalog

    @retry_on_connection_error
    async def create_catalog_collection(
        self,
        catalog_id: str,
        collection: Any,
        request: Any,
    ) -> Any:
        """Create a collection within a catalog.

        Args:
            catalog_id (str): The ID of the parent catalog.
            collection (Any): The collection object to create.
            request (Any): The request object.

        Returns:
            The created collection.

        Raises:
            NotFoundError: If the parent catalog does not exist.
        """
        # Ensure parent catalog exists
        await self.find_catalog(catalog_id)

        # Ensure parent_ids field
        if "parent_ids" not in collection:
            collection["parent_ids"] = []

        if catalog_id not in collection["parent_ids"]:
            collection["parent_ids"].append(catalog_id)

        try:
            await self.create_collection(
                collection, refresh=self.async_settings.database_refresh
            )
        except Exception as e:
            logger.error(
                f"Error creating collection {collection.get('id')} in catalog {catalog_id}: {e}",
                exc_info=True,
            )
            raise
        return collection

    @retry_on_connection_error
    async def get_catalog_collection(
        self,
        catalog_id: str,
        collection_id: str,
        request: Any,
    ) -> Any:
        """Get a specific collection within a catalog.

        Validation is now handled securely by CatalogsClient.
        Just return the collection.
        """
        return await self.find_collection(collection_id)

    @retry_on_connection_error
    async def get_catalog_collection_items(
        self,
        catalog_id: str,
        collection_id: str,
        request: Any,
        bbox: list[float] | None = None,
        datetime: str | None = None,
        limit: int = 10,
        sortby: str | None = None,
        filter: dict[str, Any] | None = None,
        token: str | None = None,
        query: str | None = None,
        fields: list[str] | None = None,
    ) -> Any:
        """Get items for a collection within a catalog.

        Hierarchy validation is already performed by CatalogsClient.
        Skip the redundant DB checks and go straight to the search.
        """
        # Build a Search object scoped to this collection
        search = self.make_search()
        search = self.apply_collections_filter(search, [collection_id])

        if bbox:
            search = self.apply_bbox_filter(search, bbox)

        datetime_search = None
        if datetime:
            search, datetime_search = self.apply_datetime_filter(search, datetime)

        if filter:
            try:
                search, _ = await self.apply_cql2_filter(search, filter)
            except (ESConnectionError, ESConnectionTimeout):
                raise
            except Exception as e:
                raise HTTPException(
                    status_code=400, detail=f"Error with cql2 filter: {e}"
                )

        sort_param = None

        return await self.execute_search(
            search=search,
            limit=limit or 10,
            token=token,
            sort=sort_param,
            collection_ids=[collection_id],
            datetime_search=datetime_search,
        )

    @retry_on_connection_error
    async def update_catalog(
        self,
        catalog_id: str,
        catalog: dict,
        refresh: bool | str = False,
        version: DocumentVersion | None = None,
    ) -> DocumentVersion:
        """Replace a catalog, keeping its stored parent_ids.

        parent_ids is backend-owned: the write is conditional on the version
        read and retried, so a concurrent link or unlink is not lost. With
        `version` (If-Match), only that stored version is replaced: the write
        is conditional on it and is not retried.

        Returns:
            DocumentVersion: The version of the stored document.

        Raises:
            NotFoundError: If the catalog does not exist.
            ConflictError: If concurrent writes exhaust the retries.
            HTTPException: 412 if `version` is no longer the stored version.
        """
        refresh = validate_refresh(refresh)
        for _ in range(3):
            try:
                existing = await self.client.get(index=COLLECTIONS_INDEX, id=catalog_id)
            except ESNotFoundError:
                raise NotFoundError(f"Catalog {catalog_id} not found")
            if existing["_source"].get("type") != "Catalog":
                raise NotFoundError(f"Catalog {catalog_id} not found")
            current = DocumentVersion.from_hit(existing)
            if version is not None and current.etag != version.etag:
                raise precondition_failed(f"Catalog {catalog_id}")

            catalog.pop("parent_ids", None)
            if "parent_ids" in existing["_source"]:
                catalog["parent_ids"] = existing["_source"]["parent_ids"]
            try:
                response = await self.client.index(
                    index=existing["_index"],
                    id=catalog_id,
                    document=catalog,
                    refresh=refresh,
                    **current.write_kwargs(),
                )
                return DocumentVersion.from_hit(response)
            except ESConflictError:
                if version is not None:
                    raise precondition_failed(f"Catalog {catalog_id}")
                continue

        raise ConflictError(
            f"Catalog {catalog_id} was modified concurrently; retry the update"
        )

    @retry_on_connection_error
    async def get_catalog(
        self,
        catalog_id: str,
        request: Any,
        settings: dict,
        limit: int = 100,
    ) -> Any:
        """Get a specific catalog."""
        # Typically just find_catalog, but might include extra logic
        return await self.find_catalog(catalog_id)
