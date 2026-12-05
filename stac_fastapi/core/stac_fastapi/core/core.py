"""Core client."""

import asyncio
import json
import logging
import os
import re
from datetime import datetime as datetime_type
from datetime import timezone
from enum import Enum
from typing import Any, Type, cast
from urllib.parse import unquote_plus, urljoin

import attr
import orjson
from fastapi import HTTPException, Request
from overrides import overrides
from pydantic import TypeAdapter, ValidationError
from stac_pydantic import Collection, Item, ItemCollection
from stac_pydantic.links import Relations
from stac_pydantic.shared import BBox, MimeTypes
from stac_pydantic.version import STAC_VERSION
from starlette.responses import Response

from stac_fastapi.api.models import GeoJSONResponse
from stac_fastapi.core.base_database_logic import BaseDatabaseLogic
from stac_fastapi.core.base_settings import ApiBaseSettings
from stac_fastapi.core.datetime_utils import format_datetime_range
from stac_fastapi.core.etag import (
    DocumentVersion,
    check_etag,
    check_if_match,
    if_match_header,
    record_etag,
)
from stac_fastapi.core.exceptions import QueuedSuccess
from stac_fastapi.core.export import parse_export_format, run_export
from stac_fastapi.core.extensions.filter import (
    CQL2FilterError,
    check_cql2_literals,
    cql2_text_to_json,
)
from stac_fastapi.core.models.links import SORTABLES_REL, PagingLinks
from stac_fastapi.core.queryables import (
    QueryablesCache,
    get_properties_from_cql2_filter,
)
from stac_fastapi.core.serializers import (
    CatalogSerializer,
    CollectionSerializer,
    ItemSerializer,
)
from stac_fastapi.core.session import Session
from stac_fastapi.core.utilities import (
    build_bulk_summary,
    count_validation_errors,
    filter_fields,
    format_bulk_errors,
    format_conflict_errors,
    get_bool_env,
    get_int_env,
    items_index_is_partitioned,
    items_index_strategy,
    json_merge_patch,
)
from stac_fastapi.core.validate import (
    SchemaFetchTransientError,
    async_validate_batch_with_stac_validator,
    async_validate_stac,
    batch_validate_topology,
    validate_datetime_range,
    validate_item_topology_lightweight,
)
from stac_fastapi.extensions.bulk_transactions import (
    BaseBulkTransactionsClient,
    BulkTransaction,
    BulkTransactionMethod,
    Items,
)
from stac_fastapi.extensions.transaction import AsyncBaseTransactionsClient
from stac_fastapi.extensions.transaction.request import (
    PartialCollection,
    PartialItem,
    PatchOperation,
)
from stac_fastapi.sfeos_helpers.database import (
    BulkIndexError,
    ItemAlreadyExistsError,
    bulk_item_id_map,
    separate_bulk_conflict_errors,
)
from stac_fastapi.sfeos_helpers.search_engine import DatetimeIndexInserter
from stac_fastapi.sfeos_helpers.sort.client import SortablesCache
from stac_fastapi.types import stac as stac_types
from stac_fastapi.types.conformance import BASE_CONFORMANCE_CLASSES
from stac_fastapi.types.core import AsyncBaseCoreClient
from stac_fastapi.types.extension import ApiExtension
from stac_fastapi.types.requests import get_base_url
from stac_fastapi.types.search import BaseSearchPostRequest, Limit

logger = logging.getLogger(__name__)

partialItemValidator = TypeAdapter(PartialItem)
partialCollectionValidator = TypeAdapter(PartialCollection)
limitValidator = TypeAdapter(Limit)
# Operators `apply_stacql_filter` implements.
COLLECTIONS_QUERY_OPERATORS = frozenset(
    {"eq", "ne", "neq", "gt", "gte", "lt", "lte", "in", "contains"}
)


def schema_unavailable(e: Exception) -> HTTPException:
    """503 for a write whose STAC schemas could not be downloaded; a retry may succeed."""
    return HTTPException(
        status_code=503, detail=f"STAC schema unavailable, retry later: {e}"
    )


def validate_limit(value: Any) -> int:
    """Validate a client limit as a positive integer cropped to 10000."""
    # OGC API - Features Req. 22 C: crop above the maximum, don't reject.
    try:
        return limitValidator.validate_python(value)
    except ValidationError:
        raise HTTPException(
            status_code=400,
            detail="Invalid limit parameter: must be a positive integer",
        )


FIELD_LABELS = {"id": "Item ID", "collection": "Collection ID"}


def populate_from_uri(obj: dict, field: str, value: str) -> None:
    """Set a body field from the request URI, rejecting conflicting values."""
    label = FIELD_LABELS.get(field, field)
    if obj.get(field) is not None and obj[field] != value:
        raise HTTPException(
            status_code=400,
            detail=f"{label} from path does not match {label} from request body.",
        )
    obj[field] = value


def bare_media_type(header: str | None) -> str:
    """Return a lower-case media type without parameters."""
    return (header or "").split(";", 1)[0].strip().lower()


def _op_member(op: Any, name: str) -> Any:
    """Read a patch operation member from a dict or patch operation model."""
    if isinstance(op, dict):
        return op.get(name)
    return getattr(op, name, None)


def _targets_field(path: str, field: str) -> bool:
    """Match a JSON Patch pointer that addresses a top-level field."""
    return path.strip("/") == field


def reject_invalid_pointer_escapes(patch: list) -> None:
    """Answer 400 for a JSON Pointer "~" not followed by "0" or "1" (RFC 6901)."""
    for op in patch:
        for pointer in (
            _op_member(op, "path"),
            _op_member(op, "from") or _op_member(op, "from_"),
        ):
            if pointer and re.search(r"~(?![01])", pointer):
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid JSON Patch: invalid escape in path '{pointer}'",
                )


def patch_changes_field(patch: Any, field: str, expected: str) -> bool:
    """Return whether a patch changes an identity or type field."""
    if not isinstance(patch, list):
        data = (
            patch.model_dump(exclude_unset=True)
            if hasattr(patch, "model_dump")
            else patch
        )
        return field in data and data[field] != expected

    for op in patch:
        path = _op_member(op, "path") or ""
        kind = _op_member(op, "op")
        value = _op_member(op, "value")
        if path == "":
            if not isinstance(value, dict) or value.get(field) != expected:
                return True
            continue

        source = _op_member(op, "from") or _op_member(op, "from_") or ""
        touches = _targets_field(path, field) or (
            kind == "move" and _targets_field(source, field)
        )
        if touches and not (kind in ("add", "replace", "test") and value == expected):
            return True
    return False


def patch_addresses_field(patch: list, field: str) -> bool:
    """Return whether any JSON Patch operation reads or writes a top-level field."""
    for op in patch:
        path = _op_member(op, "path") or ""
        if path == "":
            value = _op_member(op, "value")
            if isinstance(value, dict) and field in value:
                return True
            continue
        source = _op_member(op, "from") or _op_member(op, "from_") or ""
        if field in (path.strip("/").split("/")[0], source.strip("/").split("/")[0]):
            return True
    return False


def reject_generation_patch(patch: Any) -> None:
    """Refuse a patch that addresses the backend-owned `collection_generation`.

    A JSON Patch that reads or writes it answers 400; a merge patch drops it.
    """
    if isinstance(patch, list):
        if patch_addresses_field(patch, "collection_generation"):
            raise HTTPException(
                status_code=400,
                detail="A patch may not address collection_generation.",
            )
        return
    extra = patch if isinstance(patch, dict) else getattr(patch, "model_extra", None)
    if extra:
        extra.pop("collection_generation", None)


def parse_fields(fields: list[str]) -> tuple[set[str], set[str]]:
    """Split `fields` selectors into include and exclude sets, ignoring empty names."""
    includes: set[str] = set()
    excludes: set[str] = set()
    for field in fields:
        name = field[1:] if field[:1] in "+- " else field
        if name:
            (excludes if field[:1] == "-" else includes).add(name)
    return includes, excludes


def parse_sortby(sortby: list[str] | None) -> list[dict[str, str]] | None:
    """Parse `sortby` values like `+field`/`-field` into field/direction pairs."""
    parsed = []
    for raw in sortby or []:
        if not isinstance(raw, str):
            continue
        s = raw.strip()
        if not s:
            continue
        direction = "desc" if s[0] == "-" else "asc"
        field = s[1:] if s[0] in "+-" else s
        parsed.append({"field": field, "direction": direction})
    return parsed or None


def parse_search_filter(filter_expr: str, filter_lang: str | None) -> dict[str, Any]:
    """Parse a GET search `filter` into CQL2 JSON: JSON for cql2-json, otherwise CQL2 text.

    Raises:
        HTTPException: 400 if the filter does not parse, is not an expression,
            or holds an invalid date or timestamp.
    """
    # Already percent-decoded by Starlette; decoding again would corrupt
    # CQL2 LIKE patterns like "%banks%" ("%ba" is a valid escape).
    if filter_lang == "cql2-json":
        try:
            parsed = orjson.loads(filter_expr)
        except orjson.JSONDecodeError:
            raise HTTPException(
                status_code=400,
                detail="Invalid filter parameter: expected valid CQL2 JSON.",
            )
    else:
        try:
            parsed = cql2_text_to_json(filter_expr)
        except CQL2FilterError as e:
            raise HTTPException(
                status_code=400, detail=f"Invalid filter parameter: {e}."
            )
    if not isinstance(parsed, dict):
        raise HTTPException(
            status_code=400,
            detail="Invalid filter parameter: expected a CQL2 expression with an operator.",
        )
    try:
        check_cql2_literals(parsed)
    except CQL2FilterError as e:
        raise HTTPException(status_code=400, detail=f"Invalid filter parameter: {e}.")
    return parsed


@attr.s
class CoreClient(AsyncBaseCoreClient):
    """Client for core endpoints defined by the STAC specification.

    This class is a implementation of `AsyncBaseCoreClient` that implements the core endpoints
    defined by the STAC specification. It uses the `DatabaseLogic` class to interact with the
    database, and `ItemSerializer` and `CollectionSerializer` to convert between STAC objects and
    database records.

    Attributes:
        session (Session): A requests session instance to be used for all HTTP requests.
        item_serializer (Type[serializers.ItemSerializer]): A serializer class to be used to convert
            between STAC items and database records.
        collection_serializer (Type[serializers.CollectionSerializer]): A serializer class to be
            used to convert between STAC collections and database records.
        database (DatabaseLogic): An instance of the `DatabaseLogic` class that is used to interact
            with the database.
    """

    database: BaseDatabaseLogic = attr.ib()
    base_conformance_classes: list[str] = attr.ib(
        factory=lambda: BASE_CONFORMANCE_CLASSES
    )
    extensions: list[ApiExtension] = attr.ib(default=attr.Factory(list))

    session: Session = attr.ib(default=attr.Factory(Session.create_from_env))
    item_serializer: Type[ItemSerializer] = attr.ib(default=ItemSerializer)
    collection_serializer: Type[CollectionSerializer] = attr.ib(
        default=CollectionSerializer
    )
    catalog_serializer: Type[CatalogSerializer] = attr.ib(default=CatalogSerializer)
    post_request_model = attr.ib(default=BaseSearchPostRequest)
    stac_version: str = attr.ib(default=STAC_VERSION)
    landing_page_id: str = attr.ib(default="stac-fastapi")
    title: str = attr.ib(default="stac-fastapi")
    description: str = attr.ib(default="stac-fastapi")

    def __attrs_post_init__(self):
        """Initialize the queryables and sortables caches."""
        self.queryables_cache = QueryablesCache(self.database)
        self.sortables_cache = SortablesCache(self.database)

    def extension_is_enabled(self, extension_name: str) -> bool:
        """Check if an extension is enabled by checking self.extensions.

        Args:
            extension_name: Name of the extension class to check for.

        Returns:
            True if the extension is in self.extensions, False otherwise.
        """
        return any(ext.__class__.__name__ == extension_name for ext in self.extensions)

    def _landing_page(
        self,
        base_url: str,
        conformance_classes: list[str],
        extension_schemas: list[str],
    ) -> stac_types.LandingPage:
        landing_page = stac_types.LandingPage(
            type="Catalog",
            id=self.landing_page_id,
            title=self.title,
            description=self.description,
            stac_version=self.stac_version,
            conformsTo=conformance_classes,
            links=[
                {
                    "rel": Relations.self.value,
                    "type": MimeTypes.json,
                    "href": base_url,
                },
                {
                    "rel": Relations.root.value,
                    "type": MimeTypes.json,
                    "href": base_url,
                },
                {
                    "rel": "data",
                    "type": MimeTypes.json,
                    "href": urljoin(base_url, "collections"),
                },
                {
                    "rel": Relations.conformance.value,
                    "type": MimeTypes.json,
                    "title": "STAC/WFS3 conformance classes implemented by this server",
                    "href": urljoin(base_url, "conformance"),
                },
                {
                    "rel": Relations.search.value,
                    "type": MimeTypes.geojson,
                    "title": "STAC search",
                    "href": urljoin(base_url, "search"),
                    "method": "GET",
                },
                {
                    "rel": Relations.search.value,
                    "type": MimeTypes.geojson,
                    "title": "STAC search",
                    "href": urljoin(base_url, "search"),
                    "method": "POST",
                },
            ],
            stac_extensions=extension_schemas,
        )
        return landing_page

    async def landing_page(self, **kwargs) -> stac_types.LandingPage:
        """Landing page.

        Called with `GET /`.

        Returns:
            API landing page, serving as an entry point to the API.
        """
        request: Request = kwargs["request"]

        base_url = get_base_url(request)
        landing_page = self._landing_page(
            base_url=base_url,
            conformance_classes=self.conformance_classes(),
            extension_schemas=[],
        )

        if self.extension_is_enabled("FilterExtension"):
            landing_page["links"].extend(
                {
                    "rel": rel,
                    "type": MimeTypes.jsonschema.value,
                    "title": "Queryables",
                    "href": urljoin(base_url, "queryables"),
                }
                for rel in (Relations.queryables.value, "queryables")
            )

        if self.extension_is_enabled("SearchSortExtension"):
            landing_page["links"].append(
                {
                    "rel": SORTABLES_REL,
                    "type": MimeTypes.jsonschema,
                    "title": "Sortables",
                    "href": urljoin(base_url, "sortables"),
                }
            )

        if self.extension_is_enabled("AggregationExtension"):
            landing_page["links"].extend(
                [
                    {
                        "rel": "aggregate",
                        "type": "application/json",
                        "title": "Aggregate",
                        "href": urljoin(base_url, "aggregate"),
                    },
                    {
                        "rel": "aggregations",
                        "type": "application/json",
                        "title": "Aggregations",
                        "href": urljoin(base_url, "aggregations"),
                    },
                ]
            )

        if self.extension_is_enabled("CollectionsSearchEndpointExtension"):
            landing_page["links"].extend(
                [
                    {
                        "rel": "collections-search",
                        "type": "application/json",
                        "title": "Collections Search",
                        "href": urljoin(base_url, "collections-search"),
                        "method": "GET",
                    },
                    {
                        "rel": "collections-search",
                        "type": "application/json",
                        "title": "Collections Search",
                        "href": urljoin(base_url, "collections-search"),
                        "method": "POST",
                    },
                ]
            )

        if self.extension_is_enabled("CatalogsExtension"):
            landing_page["links"].append(
                {
                    "rel": "catalogs",
                    "type": "application/json",
                    "title": "Catalogs",
                    "href": urljoin(base_url, "catalogs"),
                }
            )

        # Add OpenAPI URL
        landing_page["links"].append(
            {
                "rel": "service-desc",
                "type": "application/vnd.oai.openapi+json;version=3.0",
                "title": "OpenAPI service description",
                "href": urljoin(
                    str(request.base_url), request.app.openapi_url.lstrip("/")
                ),
            }
        )

        # Add human readable service-doc
        landing_page["links"].append(
            {
                "rel": "service-doc",
                "type": "text/html",
                "title": "OpenAPI service documentation",
                "href": urljoin(
                    str(request.base_url), request.app.docs_url.lstrip("/")
                ),
            }
        )

        return landing_page

    async def all_collections(
        self,
        limit: int | None = None,
        bbox: BBox | None = None,
        datetime: str | None = None,
        fields: list[str] | None = None,
        sortby: str | list[str] | None = None,
        filter_expr: str | None = None,
        filter_lang: str | None = None,
        q: str | list[str] | None = None,
        query: str | None = None,
        request: Request = None,
        token: str | None = None,
        **kwargs,
    ) -> stac_types.Collections:
        """Read all collections from the database.

        Args:
            limit (int | None): Maximum number of collections to return.
            bbox (BBox | None): Bounding box to filter collections by spatial extent.
            datetime (str | None): Filter collections by datetime range.
            fields (list[str] | None): Fields to include or exclude from the results.
            sortby (str | list[str] | None): Sorting options for the results.
            filter_expr (str | None): Structured filter expression in CQL2 JSON or CQL2-text format.
            filter_lang (str | None): Must be 'cql2-json' or 'cql2-text' if specified, other values will result in an error.
            q (str | list[str] | None): Free text search terms.
            query (str | None): Legacy query parameter (deprecated).
            request (Request): FastAPI Request object.
            token (str | None): Pagination token for retrieving the next page of results.
            **kwargs: Keyword arguments from the request.

        Returns:
            A Collections object containing all the collections in the database and links to various resources.
        """
        base_url = str(request.base_url)
        redis_enable = get_bool_env("REDIS_ENABLE", default=False)

        global_max_limit = (
            get_int_env("STAC_GLOBAL_COLLECTION_MAX_LIMIT")
            if "STAC_GLOBAL_COLLECTION_MAX_LIMIT" in os.environ
            else None
        )
        query_limit = request.query_params.get("limit")
        default_limit = get_int_env("STAC_DEFAULT_COLLECTION_LIMIT", default=300)

        body_limit = None
        try:
            if request.method == "POST" and await request.body():
                body_data = await request.json()
                body_limit = body_data.get("limit")
        except Exception:
            pass

        if body_limit is not None:
            limit = validate_limit(body_limit)
        elif query_limit:
            limit = validate_limit(query_limit)
        else:
            limit = default_limit

        if global_max_limit is not None:
            limit = min(limit, global_max_limit)

        # Get token from query params only if not already provided (for GET requests)
        if token is None:
            token = request.query_params.get("token")

        # Process fields parameter for filtering collection properties
        includes, excludes = parse_fields(fields) if fields else (set(), set())

        sort = parse_sortby(sortby if isinstance(sortby, list) else [sortby])

        # Convert q to a list if it's a string
        q_list = None
        if q is not None:
            q_list = [q] if isinstance(q, str) else q

        # Parse the query parameter if provided
        parsed_query = None
        if query is not None:
            try:
                parsed_query = orjson.loads(query)
            except Exception as e:
                raise HTTPException(
                    status_code=400, detail=f"Invalid query parameter: {e}"
                )
            if parsed_query is not None and not (
                isinstance(parsed_query, dict)
                and all(
                    isinstance(expr, dict)
                    and expr.keys() <= COLLECTIONS_QUERY_OPERATORS
                    for expr in parsed_query.values()
                )
            ):
                raise HTTPException(
                    status_code=400,
                    detail="Invalid query parameter: expected a JSON object of operator objects.",
                )

        # Parse the filter parameter if provided
        parsed_filter = None
        if filter_expr is not None:
            try:
                # Only raise an error for explicitly unsupported filter languages
                if filter_lang is not None and filter_lang not in [
                    "cql2-json",
                    "cql2-text",
                ]:
                    # Raise an error for unsupported filter languages
                    raise HTTPException(
                        status_code=400,
                        detail=f"Only 'cql2-json' and 'cql2-text' filter languages are supported for collections. Got '{filter_lang}'.",
                    )

                # Handle different filter formats
                try:
                    # If filter_expr is already a dict (from POST request body), use it directly
                    if isinstance(filter_expr, dict):
                        parsed_filter = filter_expr
                    elif filter_lang == "cql2-text" or filter_lang is None:
                        # For cql2-text or when no filter_lang is specified, try both formats
                        # Query params are already percent-decoded by Starlette;
                        # decoding again corrupts CQL2 LIKE patterns like "%banks%"
                        # ("%ba" is a valid escape).
                        try:
                            # First try to parse as JSON
                            parsed_filter = orjson.loads(filter_expr)
                        except Exception:
                            # If that fails, convert CQL2-text to CQL2-JSON
                            try:
                                parsed_filter = cql2_text_to_json(filter_expr)
                            except Exception as e:
                                # If parsing fails, provide a helpful error message
                                raise HTTPException(
                                    status_code=400,
                                    detail=f"Invalid CQL2-text filter: {e}. Please check your syntax.",
                                )
                    else:
                        # Explicit cql2-json: already percent-decoded (see note above).
                        parsed_filter = orjson.loads(filter_expr)
                except Exception as e:
                    # Catch any other parsing errors
                    raise HTTPException(
                        status_code=400, detail=f"Error parsing filter: {e}"
                    )

            except Exception as e:
                raise HTTPException(
                    status_code=400, detail=f"Invalid filter parameter: {e}"
                )
            # The translator needs an operator: a bare TRUE or FALSE, or JSON that is
            # not an object, would be ignored or fail in the database layer.
            if not isinstance(parsed_filter, dict):
                raise HTTPException(
                    status_code=400,
                    detail="Invalid filter parameter: expected a CQL2 expression with an operator.",
                )
            try:
                check_cql2_literals(parsed_filter)
            except CQL2FilterError as e:
                raise HTTPException(
                    status_code=400, detail=f"Invalid filter parameter: {e}."
                )

        parsed_datetime = None
        if datetime:
            parsed_datetime = format_datetime_range(date_str=datetime)

        collections, next_token, maybe_count = await self.database.get_all_collections(
            token=token,
            limit=limit,
            request=request,
            sort=sort,
            bbox=bbox,
            q=q_list,
            filter=parsed_filter,
            query=parsed_query,
            datetime=parsed_datetime,
        )

        # Apply field filtering if fields parameter was provided
        if fields:
            filtered_collections = [
                filter_fields(collection, includes, excludes)
                for collection in collections
            ]
        else:
            filtered_collections = collections

        links = [
            {"rel": Relations.root.value, "type": MimeTypes.json, "href": base_url},
            {"rel": Relations.parent.value, "type": MimeTypes.json, "href": base_url},
            {
                "rel": Relations.self.value,
                "type": MimeTypes.json,
                "href": urljoin(base_url, "collections"),
            },
        ]

        if self.extension_is_enabled("CollectionSearchSortExtension"):
            links.append(
                {
                    "rel": SORTABLES_REL,
                    "type": MimeTypes.jsonschema,
                    "title": "Sortables",
                    "href": urljoin(base_url, "collections-sortables"),
                }
            )

        if redis_enable:
            from stac_fastapi.core.redis_utils import redis_pagination_links

            await redis_pagination_links(
                current_url=str(request.url),
                token=token,
                next_token=next_token,
                links=links,
            )

        if next_token:
            next_link = PagingLinks(next=next_token, request=request).link_next()
            links.append(next_link)

        return stac_types.Collections(
            collections=filtered_collections,
            links=links,
            numberMatched=maybe_count,
            numberReturned=len(filtered_collections),
        )

    async def post_all_collections(
        self, search_request: BaseSearchPostRequest, request: Request, **kwargs
    ) -> stac_types.Collections:
        """Search collections with POST request.

        Args:
            search_request (BaseSearchPostRequest): The search request.
            request (Request): The request.

        Returns:
            A Collections object containing all the collections in the database and links to various resources.
        """
        request.postbody = search_request.model_dump(exclude_unset=True)

        fields = None

        # Check for field attribute (ExtendedSearch format)
        if hasattr(search_request, "field") and search_request.field:
            fields = []

            # Handle include fields
            if (
                hasattr(search_request.field, "includes")
                and search_request.field.includes
            ):
                for field in search_request.field.includes:
                    fields.append(f"+{field}")

            # Handle exclude fields
            if (
                hasattr(search_request.field, "excludes")
                and search_request.field.excludes
            ):
                for field in search_request.field.excludes:
                    fields.append(f"-{field}")

        # Convert sortby parameter from POST format to all_collections format
        sortby = None
        # Check for sortby attribute
        if hasattr(search_request, "sortby") and search_request.sortby:
            # Create a list of sort strings in the format expected by all_collections
            sortby = []
            for sort_item in search_request.sortby:
                # Handle different types of sort items
                if hasattr(sort_item, "field") and hasattr(sort_item, "direction"):
                    # This is a Pydantic model with field and direction attributes
                    field = sort_item.field
                    direction = sort_item.direction
                elif isinstance(sort_item, dict):
                    # This is a dictionary with field and direction keys
                    field = sort_item.get("field")
                    direction = sort_item.get("direction", "asc")
                else:
                    # Skip this item if we can't extract field and direction
                    continue

                if field:
                    # Create a sort string in the format expected by all_collections
                    # e.g., "-id" for descending sort on id field
                    prefix = "-" if direction.lower() == "desc" else ""
                    sortby.append(f"{prefix}{field}")

        # Pass all parameters from search_request to all_collections
        return await self.all_collections(
            limit=search_request.limit if hasattr(search_request, "limit") else None,
            bbox=search_request.bbox if hasattr(search_request, "bbox") else None,
            datetime=(
                search_request.datetime if hasattr(search_request, "datetime") else None
            ),
            token=search_request.token if hasattr(search_request, "token") else None,
            fields=fields,
            sortby=sortby,
            filter_expr=(
                search_request.filter if hasattr(search_request, "filter") else None
            ),
            filter_lang=(
                search_request.filter_lang
                if hasattr(search_request, "filter_lang")
                else None
            ),
            query=search_request.query if hasattr(search_request, "query") else None,
            q=search_request.q if hasattr(search_request, "q") else None,
            request=request,
            **kwargs,
        )

    async def get_collection(
        self, collection_id: str, **kwargs
    ) -> stac_types.Collection:
        """Get a collection from the database by its id.

        Args:
            collection_id (str): The id of the collection to retrieve.
            kwargs: Additional keyword arguments passed to the API call.

        Returns:
            Collection: A `Collection` object representing the requested collection.

        Raises:
            NotFoundError: If the collection with the given id cannot be found in the database.
        """
        request = kwargs["request"]
        collection, version = await self.database.find_collection_with_version(
            collection_id=collection_id
        )
        record_etag(request, version)
        return self.collection_serializer.db_to_stac(
            collection=collection,
            request=request,
            extensions=[type(ext).__name__ for ext in self.extensions],
        )

    async def item_collection(
        self,
        collection_id: str,
        request: Request,
        bbox: BBox | None = None,
        datetime: str | None = None,
        limit: int | None = None,
        sortby: str | None = None,
        filter_expr: str | None = None,
        filter_lang: str | None = None,
        token: str | None = None,
        query: str | None = None,
        fields: list[str] | None = None,
        q: str | list[str] | None = None,
        **kwargs,
    ) -> stac_types.ItemCollection | Response:
        """List items within a specific collection.

        This endpoint delegates to ``get_search`` under the hood with
        ``collections=[collection_id]`` so that filtering, sorting and pagination
        behave identically to the Search endpoints.

        ``?f=parquet``, ``?f=fgb`` and ``?f=ndjson`` export the collection's
        items through the configured export sidecar; see ``post_search`` for
        the export contract (full result set, ``limit``/``token``/``sortby``
        ignored).

        Args:
            collection_id (str): ID of the collection to list items from.
            request (Request): FastAPI Request object.
            bbox (BBox | None): Optional bounding box filter.
            datetime (str | None): Optional datetime or interval filter.
            limit (int | None): Optional page size. Defaults to env `STAC_DEFAULT_ITEM_LIMIT` when unset.
            sortby (str | None): Optional sort specification. Accepts repeated values
                like ``sortby=-properties.datetime`` or ``sortby=+id``. Bare fields (e.g. ``sortby=id``)
                imply ascending order.
            token (str | None): Optional pagination token.
            query (str | None): Optional query string.
            filter_expr (str | None): Optional filter expression.
            filter_lang (str | None): Optional filter language.
            fields (list[str] | None): Fields to include or exclude from the results.
            q (str | list[str] | None): Optional free-text search term(s).

        Returns:
            ItemCollection: Feature collection with items, paging links, and counts.

        Raises:
            HTTPException: 404 if the collection does not exist.
        """
        await self.database.find_collection(collection_id=collection_id)

        # Delegate directly to GET search for consistency
        return await self.get_search(
            request=request,
            collections=[collection_id],
            bbox=bbox,
            datetime=datetime,
            limit=limit,
            token=token,
            sortby=sortby,
            query=query,
            filter_expr=filter_expr,
            filter_lang=filter_lang,
            fields=fields,
            q=q,
        )

    async def get_item(
        self, item_id: str, collection_id: str, **kwargs
    ) -> stac_types.Item:
        """Get an item from the database based on its id and collection id.

        Args:
            collection_id (str): The ID of the collection the item belongs to.
            item_id (str): The ID of the item to be retrieved.

        Returns:
            Item: An `Item` object representing the requested item.

        Raises:
            Exception: If any error occurs while getting the item from the database.
            NotFoundError: If the item does not exist in the specified collection.
        """
        request = kwargs["request"]
        if parse_export_format(request):
            raise HTTPException(
                status_code=400,
                detail="Export formats are not supported on this endpoint; "
                "use /search or the collection's /items endpoint.",
            )
        base_url = str(request.base_url)
        item, version = await self.database.get_one_item_with_version(
            item_id=item_id, collection_id=collection_id
        )
        record_etag(request, version)
        return self.item_serializer.db_to_stac(item, base_url)

    async def get_search(
        self,
        request: Request,
        collections: list[str] | None = None,
        ids: list[str] | None = None,
        bbox: BBox | None = None,
        datetime: str | None = None,
        limit: int | None = None,
        query: str | None = None,
        token: str | None = None,
        fields: list[str] | None = None,
        sortby: str | None = None,
        q: str | list[str] | None = None,
        intersects: str | None = None,
        filter_expr: str | None = None,
        filter_lang: str | None = None,
        **kwargs,
    ) -> stac_types.ItemCollection | Response:
        """Get search results from the database.

        Args:
            collections (list[str] | None): List of collection IDs to search in.
            ids (list[str] | None): List of item IDs to search for.
            bbox (BBox | None): Bounding box to search in.
            datetime (str | None): Filter items based on the datetime field.
            limit (int | None): Maximum number of results to return.
            query (str | None): Query string to filter the results.
            token (str | None): Access token to use when searching the catalog.
            fields (list[str] | None): Fields to include or exclude from the results.
            sortby (str | None): Sorting options for the results.
            q (list[str] | None): Free text query to filter the results.
            intersects (str | None): GeoJSON geometry to search in.
            kwargs: Additional parameters to be passed to the API.
        Returns:
            ItemCollection: Collection of `Item` objects representing the search results.

        Raises:
            HTTPException: If any error occurs while searching the catalog.
        """
        base_args = {
            "collections": collections,
            "ids": ids,
            "bbox": bbox,
            "limit": limit,
            "token": token,
            "query": query,
            "q": q,
        }

        if query:
            try:
                base_args["query"] = orjson.loads(query)
            except orjson.JSONDecodeError:
                raise HTTPException(
                    status_code=400,
                    detail="Invalid query parameter: expected valid JSON.",
                )

        if datetime:
            base_args["datetime"] = format_datetime_range(date_str=datetime)

        if intersects:
            try:
                base_args["intersects"] = orjson.loads(unquote_plus(intersects))
            except orjson.JSONDecodeError:
                raise HTTPException(
                    status_code=400,
                    detail="Invalid intersects parameter: expected valid JSON.",
                )

        if sortby:
            parsed_sort = []
            for raw in sortby:
                if not isinstance(raw, str):
                    continue
                s = raw.strip()
                if not s:
                    continue
                direction = "desc" if s[0] == "-" else "asc"
                field = s[1:] if s and s[0] in "+-" else s
                parsed_sort.append({"field": field, "direction": direction})
            if parsed_sort:
                base_args["sortby"] = parsed_sort

        if filter_expr:
            base_args["filter_lang"] = "cql2-json"
            base_args["filter"] = parse_search_filter(filter_expr, filter_lang)

        if fields:
            includes, excludes = parse_fields(fields)
            base_args["fields"] = {"include": includes, "exclude": excludes}

        # Do the request
        try:
            search_request = self.post_request_model(**base_args)
        except ValidationError as e:
            raise HTTPException(
                status_code=400, detail=f"Invalid parameters provided: {e}"
            )
        resp = await self.post_search(search_request=search_request, request=request)

        return resp

    async def post_search(
        self, search_request: BaseSearchPostRequest, request: Request
    ) -> stac_types.ItemCollection | Response:
        """
        Perform a POST search on the catalog.

        With ``?f=parquet``, ``?f=fgb`` or ``?f=ndjson`` in the request URL the
        compiled search is handed to the export sidecar and a redirect to the
        generated file (303) or a job status URL (202) is returned instead of
        an ItemCollection. Exports cover the full result set — ``limit``,
        ``token`` and ``sortby`` do not apply — capped by ``EXPORT_MAX_ITEMS``
        (or by the request ``limit`` when ``EXPORT_APPLY_LIMIT=true``).

        Args:
            search_request (BaseSearchPostRequest): Request object that includes the parameters for the search.
            kwargs: Keyword arguments passed to the function.

        Returns:
            ItemCollection: A collection of items matching the search criteria.

        Raises:
            HTTPException: If there is an error with the cql2_json filter.
        """
        global_max_limit = (
            get_int_env("STAC_GLOBAL_ITEM_MAX_LIMIT")
            if "STAC_GLOBAL_ITEM_MAX_LIMIT" in os.environ
            else None
        )
        query_limit = request.query_params.get("limit")
        default_limit = get_int_env("STAC_DEFAULT_ITEM_LIMIT", default=10)

        body_limit = None
        try:
            if request.method == "POST" and await request.body():
                body_data = await request.json()
                body_limit = body_data.get("limit")
        except Exception:
            pass

        if body_limit is not None:
            limit = validate_limit(body_limit)
        elif query_limit:
            limit = validate_limit(query_limit)
        else:
            limit = default_limit

        if global_max_limit:
            limit = min(limit, global_max_limit)

        search_request.limit = limit

        # ?f=parquet|fgb|ndjson delegates materialization to the exporter
        # sidecar once the search is compiled; f=json or absent is a normal
        # ItemCollection response.
        export_format = parse_export_format(request)

        base_url = str(request.base_url)
        search = self.database.make_search()
        redis_enable = get_bool_env("REDIS_ENABLE", default=False)

        if search_request.ids:
            search = self.database.apply_ids_filter(
                search=search, item_ids=search_request.ids
            )

        if search_request.collections:
            search = self.database.apply_collections_filter(
                search=search, collection_ids=search_request.collections
            )

        datetime_parsed = (
            format_datetime_range(date_str=search_request.datetime)
            if search_request.datetime
            else None
        )
        try:
            search, datetime_search = self.database.apply_datetime_filter(
                search=search, datetime=datetime_parsed
            )
        except (ValueError, TypeError) as e:
            # Handle invalid interval formats if return_date fails
            msg = f"Invalid interval format: {search_request.datetime}, error: {e}"
            logger.error(msg)
            raise HTTPException(status_code=400, detail=msg)

        if search_request.bbox:
            bbox = search_request.bbox
            if len(bbox) == 6:
                bbox = [bbox[0], bbox[1], bbox[3], bbox[4]]

            search = self.database.apply_bbox_filter(search=search, bbox=bbox)

        if hasattr(search_request, "intersects") and getattr(
            search_request, "intersects"
        ):
            search = self.database.apply_intersects_filter(
                search=search, intersects=getattr(search_request, "intersects")
            )

        collection_ids = getattr(search_request, "collections", None)

        if hasattr(search_request, "query") and getattr(search_request, "query"):
            query_fields = set(getattr(search_request, "query").keys())
            await self.queryables_cache.validate(query_fields)
            for field_name, expr in getattr(search_request, "query").items():
                field = "properties__" + field_name
                for op, value in expr.items():
                    # Convert enum to string
                    operator = op.value if isinstance(op, Enum) else op
                    search = self.database.apply_stacql_filter(
                        search=search, op=operator, field=field, value=value
                    )

        # Apply CQL2 filter (support both 'filter_expr' and canonical 'filter')
        cql2_filter = None
        cql2_metadata = None
        if hasattr(search_request, "filter_expr"):
            cql2_filter = getattr(search_request, "filter_expr", None)
        if cql2_filter is None and hasattr(search_request, "filter"):
            cql2_filter = getattr(search_request, "filter", None)

        if cql2_filter is not None:
            try:
                check_cql2_literals(cql2_filter)
            except CQL2FilterError as e:
                raise HTTPException(
                    status_code=400, detail=f"Invalid filter parameter: {e}."
                )
            try:
                query_fields = get_properties_from_cql2_filter(cql2_filter)
                await self.queryables_cache.validate(query_fields)
                search, cql2_metadata = await self.database.apply_cql2_filter(
                    search, cql2_filter
                )
            except HTTPException:
                raise
            except Exception as e:
                raise HTTPException(
                    status_code=400, detail=f"Error with cql2 filter: {e}"
                )

        if hasattr(search_request, "q"):
            free_text_queries = getattr(search_request, "q", None)
            # Convert single string to list for consistent handling
            if isinstance(free_text_queries, str):
                # Split comma-separated values
                free_text_queries = [q.strip() for q in free_text_queries.split(",")]
            try:
                search = self.database.apply_free_text_filter(search, free_text_queries)
            except Exception as e:
                raise HTTPException(
                    status_code=400, detail=f"Error with free text query: {e}"
                )

        if export_format:
            # The exporter pages the whole result set itself; limit/token and
            # sortby do not apply to exports.
            indices, query = await self.database.prepare_export(
                search=search,
                collection_ids=collection_ids,
                datetime_search=datetime_search,
                cql2_metadata=cql2_metadata,
            )
            if not indices:
                raise HTTPException(
                    status_code=404,
                    detail="The search matched no items to export.",
                )
            return await run_export(
                format=export_format,
                indices=indices,
                query=query,
                limit=limit,
            )

        sort = None
        if hasattr(search_request, "sortby") and getattr(search_request, "sortby"):
            sortby = getattr(search_request, "sortby")
            # Enforce additionalProperties: false sortables schemas; the union
            # /sortables schema applies to item search, a collection's schema to
            # its /items listing. The default (non-union) /sortables advertises
            # additionalProperties: true, so any field name is valid there.
            if request.url.path.endswith("/items") and len(collection_ids or []) == 1:
                await self.sortables_cache.validate(
                    (s.field for s in sortby), collection_id=collection_ids[0]
                )
                field_types = await self.sortables_cache.get_collection_field_types(
                    collection_ids[0]
                )
            else:
                if get_bool_env("ROOT_QUERYABLES_UNION", default=False):
                    await self.sortables_cache.validate(s.field for s in sortby)
                # Even where any field name is valid, the field's mapped type
                # is needed for unmapped_type or partially-mapped fields fail
                # with incompatible sort types across shards.
                field_types = await self.sortables_cache.get_union_field_types()
            sort = self.database.populate_sort(sortby, field_types=field_types)

        if search_request.limit:
            limit = search_request.limit

        # Use the query-string token only if the model doesn't define one
        token_param = getattr(search_request, "token", None)
        if token_param is None:
            token_param = request.query_params.get("token")
        items, maybe_count, next_token = await self.database.execute_search(
            search=search,
            limit=limit,
            token=token_param,
            sort=sort,
            collection_ids=collection_ids,
            datetime_search=datetime_search,
            cql2_metadata=cql2_metadata,
        )

        fields = getattr(search_request, "fields", None)
        include: set[str] = fields.include if fields and fields.include else set()
        exclude: set[str] = fields.exclude if fields and fields.exclude else set()

        items = [
            filter_fields(
                self.item_serializer.db_to_stac(item, base_url=base_url),
                include,
                exclude,
            )
            for item in items
        ]
        links = await PagingLinks(request=request, next=next_token).get_links()

        collection_links = []
        # Add "collection" and "parent" rels only for /collections/{collection_id}/items
        if search_request.collections and "/items" in str(request.url):
            for collection_id in search_request.collections:
                collection_links.extend(
                    [
                        {
                            "rel": "collection",
                            "type": "application/json",
                            "href": urljoin(base_url, f"collections/{collection_id}"),
                        },
                        {
                            "rel": "parent",
                            "type": "application/json",
                            "href": urljoin(base_url, f"collections/{collection_id}"),
                        },
                    ]
                )
        links.extend(collection_links)

        if redis_enable:
            from stac_fastapi.core.redis_utils import redis_pagination_links

            await redis_pagination_links(
                current_url=str(request.url),
                token=token_param,
                next_token=next_token,
                links=links,
                method=request.method,
                body=getattr(request, "postbody", None),
            )

        item_collection = stac_types.ItemCollection(
            type="FeatureCollection",
            features=items,
            links=links,
            numberReturned=len(items),
            numberMatched=maybe_count,
        )
        # Projected features need not be valid STAC Items, so skip response-model validation.
        if include or exclude:
            return GeoJSONResponse(item_collection)
        return item_collection


@attr.s
class TransactionsClient(AsyncBaseTransactionsClient):
    """Transactions extension specific CRUD operations."""

    database: BaseDatabaseLogic = attr.ib()
    settings: ApiBaseSettings = attr.ib()
    session: Session = attr.ib(default=attr.Factory(Session.create_from_env))

    async def _validate_single_item(self, item_dict: dict) -> None:
        """Validate a single STAC item.

        Independently gates STAC schema validation, datetime range validation,
        and topology validation so that each can be enabled/disabled without
        affecting the others.

        Args:
            item_dict: The item dictionary to validate.

        Raises:
            HTTPException: If validation fails.
        """
        # 1. Core STAC Schema Validation (Gated)
        if get_bool_env("ENABLE_STAC_VALIDATOR"):
            try:
                await async_validate_stac(item_dict)
            except (ValidationError, ValueError) as e:
                raise HTTPException(status_code=400, detail=f"Invalid item: {e}")
            except SchemaFetchTransientError as e:
                raise schema_unavailable(e) from e

        # 2. Datetime Range Validation (Gated by ENABLE_STAC_VALIDATOR - part of STAC spec)
        if get_bool_env("ENABLE_STAC_VALIDATOR"):
            try:
                validate_datetime_range(item_dict)
            except ValueError as e:
                raise HTTPException(
                    status_code=400, detail=f"Invalid item datetime: {e}"
                )

        # 3. Opt-in Pure-Python Topology Protection Gateway (Gated)
        if get_bool_env("ENABLE_TOPOLOGY_VALIDATION", default=False):
            try:
                validate_item_topology_lightweight(item_dict)
            except ValueError as e:
                raise HTTPException(
                    status_code=400, detail=f"Invalid item geometry: {e}"
                )

    async def _apply_and_validate_patch(
        self,
        existing_dict: dict,
        patch: PartialItem | PartialCollection | list[PatchOperation],
        content_type: str,
        item_type: str = "item",
    ) -> dict:
        """Apply and validate a patch in-memory.

        Generic helper for both items and collections. Applies patch in-memory,
        validates the result, and returns the patched dictionary.

        Args:
            existing_dict: The existing STAC item or collection as a dictionary.
            patch: The patch to apply (PartialItem, PartialCollection, or list of operations).
            content_type: The content type of the patch request.
            item_type: Either "item" or "collection" for error messages.

        Returns:
            The patched dictionary.

        Raises:
            HTTPException: If patch format is invalid or validation fails.
        """
        from copy import deepcopy

        import jsonpatch

        patched_dict = None

        # Handle JSON Patch (RFC 6902)
        if isinstance(patch, list) and content_type == "application/json-patch+json":
            ops_dicts = []
            for op in patch:
                if isinstance(op, dict):
                    ops_dicts.append(op)
                elif hasattr(op, "model_dump"):
                    ops_dicts.append(op.model_dump(exclude_unset=True))
                elif hasattr(op, "dict"):
                    ops_dicts.append(op.dict(exclude_unset=True))
                else:
                    ops_dicts.append(vars(op))

            patched_dict = deepcopy(existing_dict)
            if ops_dicts:
                try:
                    patched_dict = jsonpatch.apply_patch(patched_dict, ops_dicts)
                except (
                    TypeError,
                    jsonpatch.JsonPatchException,
                    jsonpatch.JsonPointerException,
                ) as e:
                    raise HTTPException(
                        status_code=400, detail=f"Invalid JSON Patch: {e}"
                    )

        # Handle Merge Patch or JSON
        elif isinstance(
            patch, (dict, PartialItem, PartialCollection)
        ) and content_type in [
            "application/merge-patch+json",
            "application/json",
        ]:
            patch_dict = (
                patch.model_dump(mode="json", exclude_unset=True)
                if hasattr(patch, "model_dump")
                else patch
            )
            patched_dict = json_merge_patch(deepcopy(existing_dict), patch_dict)

        else:
            raise HTTPException(
                status_code=400,
                detail=f"Content-Type: {content_type} and body: {patch} combination not implemented",
            )

        # Validate the patched result based on type
        if item_type == "collection":
            # For collections, validate using async_validate_stac with Collection model
            if get_bool_env("ENABLE_STAC_VALIDATOR"):
                try:
                    await async_validate_stac(patched_dict, pydantic_model=Collection)
                except (ValidationError, ValueError) as e:
                    raise HTTPException(
                        status_code=400, detail=f"Invalid collection: {e}"
                    )
                except SchemaFetchTransientError as e:
                    raise schema_unavailable(e) from e
        else:
            # For items, use the standard item validation
            await self._validate_single_item(patched_dict)

        return patched_dict

    async def _validate_feature_collection(
        self, features: list[dict], skip_validation: bool
    ) -> tuple[list[dict], dict[str, list[str]]]:
        """Validate a collection of STAC features.

        Validation order:
        1. STAC Schema Validation (if enabled)
        2. Datetime Range Validation (only on items that pass schema validation)
        3. Topology Validation (if enabled)

        Args:
            features: List of feature dictionaries to validate.
            skip_validation: Whether to skip validation (e.g., when using queue).

        Returns:
            Tuple of (valid_features, validation_errors) where validation_errors
            maps error messages to lists of affected item IDs.
        """
        valid_features, validation_errors = features, {}

        # 1. Run standard STAC Schema Validator if enabled
        if get_bool_env("ENABLE_STAC_VALIDATOR") and not skip_validation:
            try:
                (
                    valid_features,
                    validation_errors,
                ) = await async_validate_batch_with_stac_validator(features)
            except SchemaFetchTransientError as e:
                raise schema_unavailable(e) from e

        # 2. Run datetime range validation (only on items that passed schema validation)
        # This avoids wasting CPU on items that will be rejected anyway
        if get_bool_env("ENABLE_STAC_VALIDATOR") and not skip_validation:
            datetime_errors: dict[str, list[str]] = {}
            filtered_features = []

            for item in valid_features:
                try:
                    validate_datetime_range(item)
                    filtered_features.append(item)
                except ValueError as e:
                    err_msg = f"Datetime Range Error: {str(e)}"
                    if err_msg not in datetime_errors:
                        datetime_errors[err_msg] = []
                    datetime_errors[err_msg].append(item.get("id", "unknown"))

            valid_features = filtered_features

            # Merge datetime errors into validation_errors
            for msg, ids in datetime_errors.items():
                if msg not in validation_errors:
                    validation_errors[msg] = []
                validation_errors[msg].extend(ids)

        # 3. Run lightweight topology validation pass independently
        if (
            get_bool_env("ENABLE_TOPOLOGY_VALIDATION", default=False)
            and not skip_validation
        ):
            # OFFLOAD CPU-BOUND LOOP: Send the math to a worker thread so we don't stall FastAPI
            valid_features, topology_errors = await asyncio.to_thread(
                batch_validate_topology, valid_features
            )

            # Safely merge the newly caught topology errors into the main tracking dictionary
            for msg, ids in topology_errors.items():
                if msg not in validation_errors:
                    validation_errors[msg] = []
                validation_errors[msg].extend(ids)

        return valid_features, validation_errors

    @overrides
    async def create_item(
        self, collection_id: str, item: Item | ItemCollection, **kwargs
    ) -> stac_types.Item | Response | None:
        """Create an item or a feature collection of items in the specified collection.

        Acts as a traffic router, inspecting the payload type and delegating to the
        appropriate single-item or bulk-item processing pipeline.

        Args:
            collection_id (str): The ID of the collection to add the item(s) to.
            item (Item | ItemCollection): A single item or a collection of items.
            **kwargs: Additional keyword arguments, such as `request`.

        Returns:
            stac_types.Item | Response | None:
                - Single item (DB): The created `Item` object.
                - Single item (Queue): A Response object.
                - FeatureCollection: A Response object summarizing successes, failures, and duplicates.

        Raises:
            HTTPException: If payload validation or bulk database insertion fails.
        """
        request = kwargs.get("request")
        base_url = str(request.base_url)
        item_dict = item.model_dump(mode="json")
        # The queue writes with upsert semantics, so with REQUIRE_IF_MATCH a create
        # is written directly, where an existing id gets 409.
        use_queue = get_bool_env(
            "ENABLE_REDIS_QUEUE", default=False
        ) and not get_bool_env("REQUIRE_IF_MATCH", default=False)

        # 1. FAIL-FAST: Verify collection exists before doing any processing
        await self.database.find_collection(collection_id=collection_id)

        # Route the request to the dedicated handler
        item_type = item_dict.get("type")
        if item_type == "FeatureCollection":
            for feature in item_dict.get("features", []):
                populate_from_uri(feature, "collection", collection_id)
            return await self._create_feature_collection(
                collection_id, item_dict, base_url, use_queue, **kwargs
            )
        elif item_type == "Feature":
            # 2. SAFETY CHECK: Ensure item collection matches URL path
            populate_from_uri(item_dict, "collection", collection_id)

            return await self._create_single_item(
                collection_id, item_dict, base_url, use_queue, **kwargs
            )
        else:
            raise HTTPException(
                status_code=400,
                detail=f"Unsupported item type: '{item_type}'. Expected 'Feature' or 'FeatureCollection'.",
            )

    async def _create_single_item(
        self,
        collection_id: str,
        item_dict: dict,
        base_url: str,
        use_queue: bool,
        **kwargs,
    ) -> stac_types.Item | str:
        """Handle the ingestion pipeline for a single STAC Item.

        Executes preprocessing, optional STAC schema validation, and routes the
        item to either the Redis queue or the database.

        Args:
            collection_id (str): The ID of the destination collection.
            item_dict (dict): The raw dictionary representation of the item.
            base_url (str): The base URL of the incoming request.
            use_queue (bool): Whether to push to Redis instead of the database.
            **kwargs: Additional arguments passed through the API.

        Returns:
            stac_types.Item | str: The created STAC item (if DB insert) or a success string (if Queued).

        Raises:
            HTTPException: If preprocessing fails or the item is a duplicate.
            ValueError: If strict STAC validation fails.
        """
        # 1. PREPROCESSING LAYER
        bulk_client = BulkTransactionsClient(
            database=self.database, settings=self.settings
        )
        preprocessed_item = bulk_client.preprocess_item(item_dict, base_url)

        if preprocessed_item is None:
            raise HTTPException(
                status_code=400, detail="Item preprocessing failed or duplicate."
            )

        # 2. VALIDATION LAYER
        validate_before_queue = get_bool_env("VALIDATE_BEFORE_QUEUE", default=True)
        if (
            get_bool_env("ENABLE_STAC_VALIDATOR")
            or get_bool_env("ENABLE_TOPOLOGY_VALIDATION", default=False)
        ) and (validate_before_queue or not use_queue):
            await self._validate_single_item(preprocessed_item)

        # 3. ROUTING LAYER (Queue vs Database)
        if use_queue:
            from stac_fastapi.core.utilities import queue_items_if_enabled

            result = await queue_items_if_enabled(collection_id, preprocessed_item)
            if result:
                raise QueuedSuccess(
                    payload=ItemSerializer.db_to_stac(preprocessed_item, base_url)
                )

        # 4. DATABASE INSERTION LAYER
        version = await self.database.create_item(
            preprocessed_item, base_url=base_url, upsert=False, **kwargs
        )
        record_etag(kwargs.get("request"), version)
        return ItemSerializer.db_to_stac(preprocessed_item, base_url)

    async def _create_feature_collection(
        self,
        collection_id: str,
        item_dict: dict,
        base_url: str,
        use_queue: bool,
        **kwargs,
    ) -> dict:
        """Handle high-throughput ingestion pipeline for a bulk FeatureCollection.

        Executes payload deduplication, preprocessing, concurrent STAC schema validation,
        and safely routes the batch to either the Redis queue or the database while
        grouping and formatting any errors encountered.

        Args:
            collection_id (str): The ID of the destination collection.
            item_dict (dict): The FeatureCollection payload.
            base_url (str): The base URL of the incoming request.
            use_queue (bool): Whether to push to Redis instead of the database.
            **kwargs: Additional arguments passed through the API.

        Returns:
            dict: A detailed response payload containing overall messages, successfully
            added item IDs, validation errors, database errors, and conflict errors.

        Raises:
            HTTPException: If no valid items remain to be inserted, or if the batch is
            rejected under strict mode (RAISE_ON_BULK_ERROR=True).
        """
        raw_features = item_dict.get("features", [])
        logger.info(
            f"Processing FeatureCollection with {len(raw_features)} features for collection {collection_id}"
        )

        # 1. DEDUPLICATION LAYER
        seen_ids: dict = {}
        for feature in raw_features:
            feature_id = feature.get("id")
            if feature_id is not None:
                seen_ids[feature_id] = feature
        unique_features = list(seen_ids.values())
        skipped_batch_duplicates = len(raw_features) - len(unique_features)

        raise_on_error = get_bool_env("RAISE_ON_BULK_ERROR", default=False)

        # 2. PREPROCESSING LAYER
        bulk_client = BulkTransactionsClient(
            database=self.database, settings=self.settings
        )
        processed_items = []
        skipped_db_duplicates = 0

        for feature in unique_features:
            try:
                # Guarantee the collection field is set correctly (same as single-item path)
                feature["collection"] = collection_id
                prepped = bulk_client.preprocess_item(feature, base_url)
                if prepped is not None:
                    processed_items.append(prepped)
                else:
                    skipped_db_duplicates += 1
            except Exception as e:
                logger.warning(
                    f"Failed to preprocess item {feature.get('id', 'unknown')}: {e}"
                )
                skipped_db_duplicates += 1

        # 3. VALIDATION LAYER
        validate_before_queue = get_bool_env("VALIDATE_BEFORE_QUEUE", default=True)
        max_batch_size = get_int_env("MAX_BATCH_SIZE", default=0)
        max_batch_error_size = get_int_env("MAX_BATCH_ERROR_SIZE", default=0)

        # Trigger validation if requested up front OR if the queue is disabled completely
        if validate_before_queue or not use_queue:

            if max_batch_size > 0:
                # --- PATH A: CHUNKED FAIL-FAST THRESHOLD VALIDATION ---
                valid_items: list[dict] = []
                validation_errors: dict[str, list[str]] = {}
                validation_error_count = 0

                for i in range(0, len(processed_items), max_batch_size):
                    chunk = processed_items[i : i + max_batch_size]

                    chunk_valid, chunk_errors = await self._validate_feature_collection(
                        chunk, skip_validation=False
                    )

                    if chunk_errors:
                        # Merge chunk errors into the master validation_errors tracking dictionary
                        for msg, ids in chunk_errors.items():
                            if msg not in validation_errors:
                                validation_errors[msg] = []
                            validation_errors[msg].extend(ids)

                        # Calculate errors found in this specific chunk using DRY helper
                        chunk_error_count = count_validation_errors(chunk_errors)
                        validation_error_count += chunk_error_count

                        # CRITICAL FAIL-FAST: Breach of max_batch_error_size is an absolute cutoff
                        # This is unconditional - regardless of RAISE_ON_BULK_ERROR setting,
                        # a payload that exceeds the error threshold is too toxic to continue validating
                        if validation_error_count > max_batch_error_size:
                            raise HTTPException(
                                status_code=400,
                                detail={
                                    "message": f"Batch rejected. Validation error threshold exceeded ({validation_error_count} errors found). Halting validation loop.",
                                    "summary": build_bulk_summary(
                                        raw_features=raw_features,
                                        processed_items=processed_items[
                                            : i + len(chunk)
                                        ],
                                        valid_items=valid_items,
                                        validation_error_count=validation_error_count,
                                    ),
                                    "errors": validation_errors,
                                },
                            )

                    valid_items.extend(chunk_valid)

                # Post-Loop Check: If ANY errors accumulated (but didn't breach the fail-fast threshold),
                # we still reject the transaction because the payload contains invalid STAC data.
                if validation_errors and raise_on_error:
                    raise HTTPException(
                        status_code=400,
                        detail={
                            "message": f"Batch rejected. {validation_error_count} items failed validation.",
                            "summary": build_bulk_summary(
                                raw_features,
                                processed_items,
                                valid_items,
                                validation_error_count,
                            ),
                            "errors": validation_errors,
                        },
                    )

            else:
                # --- PATH B: STANDARD ATOMIC SINGLE-PASS VALIDATION ---
                (
                    valid_items,
                    validation_errors,
                ) = await self._validate_feature_collection(
                    processed_items, skip_validation=False
                )
                validation_error_count = count_validation_errors(validation_errors)

                if validation_errors and raise_on_error:
                    raise HTTPException(
                        status_code=400,
                        detail={
                            "message": f"Batch rejected. {validation_error_count} items failed validation.",
                            "summary": build_bulk_summary(
                                raw_features,
                                processed_items,
                                valid_items,
                                validation_error_count,
                            ),
                            "errors": validation_errors,
                        },
                    )

            # Safety check: Zero valid items remain to process
            if not valid_items and raise_on_error:
                raise HTTPException(
                    status_code=400,
                    detail={
                        "message": "No valid items to insert.",
                        "summary": build_bulk_summary(
                            raw_features,
                            processed_items,
                            valid_items,
                            validation_error_count,
                        ),
                        "validation_errors": validation_errors,
                    },
                )
        else:
            # Performance Mode: Skip validation on the web thread; worker handles it later
            valid_items = processed_items
            validation_errors = {}
            validation_error_count = 0

        # 4. ROUTING LAYER (Queue vs Database)
        if use_queue:
            from stac_fastapi.core.utilities import queue_items_if_enabled

            result = await queue_items_if_enabled(collection_id, valid_items)
            if result:
                if validation_error_count > 0 or skipped_batch_duplicates > 0:
                    result += f" (Skipped {validation_error_count} invalid, {skipped_batch_duplicates} duplicates)"
                raise QueuedSuccess(payload={"message": result, "status": "queued"})

        # 5. DATABASE INSERTION LAYER
        item_ids = bulk_item_id_map(valid_items)
        success, errors = await self.database.bulk_async(
            collection_id=collection_id,
            processed_items=valid_items,
            op_type="create",
            **kwargs,
        )

        # 6. RESPONSE FORMATTING
        conflict_errors, other_errors = separate_bulk_conflict_errors(errors)
        failed_item_ids = set()

        for error in errors:
            doc_id = next(iter(error.values())).get("_id", "")
            failed_item_ids.add(item_ids.get(doc_id, (doc_id, collection_id))[0])

        successfully_added_ids = [
            item.get("id")
            for item in valid_items
            if item.get("id") not in failed_item_ids
        ]

        if conflict_errors and raise_on_error:
            doc_id = next(iter(conflict_errors[0].values())).get("_id", "")
            item_id = item_ids.get(doc_id, (doc_id, collection_id))[0]
            raise ItemAlreadyExistsError(item_id=item_id, collection_id=collection_id)

        for error in other_errors:
            detail = next(iter(error.values()))
            doc_id = detail.get("_id", "")
            detail["item_id"], detail["collection_id"] = item_ids.get(
                doc_id, (doc_id, collection_id)
            )
        if other_errors and raise_on_error:
            raise BulkIndexError(errors=other_errors, collection_id=collection_id)

        # Parse conflicts exactly ONCE and cache the result to avoid redundant generation
        formatted_conflicts = (
            format_conflict_errors(conflict_errors, item_ids, collection_id)
            if conflict_errors
            else {}
        )

        # Fix Spot 3: Database writes failed completely
        if success == 0:
            all_conflicts = (
                bool(conflict_errors)
                and len(conflict_errors) == len(valid_items)
                and not other_errors
                and not validation_errors
                and not skipped_db_duplicates
                and not skipped_batch_duplicates
            )
            raise HTTPException(
                status_code=409 if all_conflicts else 400,
                detail={
                    "message": "No items were added to the database.",
                    "summary": build_bulk_summary(
                        raw_features,
                        processed_items,
                        valid_items,
                        validation_error_count,
                        conflict_errors,
                        other_errors,
                    ),
                    "validation_errors": validation_errors,
                    "conflict_errors": formatted_conflicts,
                    **({"database_errors": other_errors} if other_errors else {}),
                },
            )

        message_parts = [f"Processed {len(raw_features)} items: {success} added"]
        if skipped_batch_duplicates > 0:
            message_parts.append(f"{skipped_batch_duplicates} input duplicates")
        if validation_error_count > 0:
            message_parts.append(f"{validation_error_count} validation errors")
        if skipped_db_duplicates > 0:
            message_parts.append(f"{skipped_db_duplicates} preprocessing skipped")
        if len(conflict_errors) > 0:
            message_parts.append(f"{len(conflict_errors)} conflicts")
        if len(other_errors) > 0:
            message_parts.append(f"{len(other_errors)} database errors")

        response: dict = {"message": " | ".join(message_parts)}
        if successfully_added_ids:
            response["successfully_added"] = successfully_added_ids
        if validation_errors:
            response["validation_errors"] = validation_errors
        if conflict_errors:
            response["conflict_errors"] = formatted_conflicts
        if other_errors:
            response["database_errors"] = other_errors

        return response

    @overrides
    async def update_item(
        self, collection_id: str, item_id: str, item: Item, **kwargs
    ) -> stac_types.Item:
        """Update an item in the collection.

        Args:
            collection_id (str): The ID of the collection the item belongs to.
            item_id (str): The ID of the item to be updated.
            item (stac_types.Item): The new item data.
            kwargs: Other optional arguments, including the request object.

        Returns:
            stac_types.Item: The updated item object.

        Raises:
            NotFound: If the specified collection or item is not found in the database.

        """
        item_dict = item.model_dump(mode="json")
        populate_from_uri(item_dict, "id", item_id)
        populate_from_uri(item_dict, "collection", collection_id)
        request = kwargs["request"]
        base_url = str(request.base_url)

        # One read gives the stored item, its index and the version to check.
        existing_hit = await self.database.get_item_hit_for_write(
            collection_id, item_id
        )
        existing_item = existing_hit["_source"]
        current = (
            DocumentVersion.from_hit(existing_hit)
            if request.headers.get("if-match") is not None
            else None
        )

        now = datetime_type.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        item_dict["properties"]["updated"] = now

        # A queued write cannot be checked against If-Match atomically, so a
        # conditional PUT is validated and written directly.
        use_queue = get_bool_env("ENABLE_REDIS_QUEUE", default=False) and (
            request.headers.get("if-match") is None
        )
        validate_before_queue = get_bool_env("VALIDATE_BEFORE_QUEUE", default=True)

        # Queued writes bypass the datetime-index validation in create_item and
        # could create cross-index duplicates, so updates go straight to the
        # database when datetime index filtering is enabled.
        if use_queue and items_index_is_partitioned():
            use_queue = False

        # 1. UNIFIED PREPROCESSING LAYER
        # Runs unconditionally so DB and Queue both get the exact same standardized payload
        bulk_client = BulkTransactionsClient(
            database=self.database, settings=self.settings
        )
        processed_item = bulk_client.preprocess_item(item_dict, base_url)

        if processed_item is None:
            raise HTTPException(status_code=400, detail="Item preprocessing failed.")

        # 2. UNIFIED VALIDATION LAYER
        # Validates if STAC/Topology checks are on AND (we are bypassing the queue OR strict mode is on)
        if (
            get_bool_env("ENABLE_STAC_VALIDATOR")
            or get_bool_env("ENABLE_TOPOLOGY_VALIDATION", default=False)
        ) and (validate_before_queue or not use_queue):
            await self._validate_single_item(processed_item)

        # 3. PRECONDITION LAYER (If-Match), checked again atomically by the write
        resource = f"Item {item_id}"
        version = check_etag(if_match_header(request, resource), current, resource)

        # 4. ROUTING LAYER (Queue)
        if use_queue:
            from stac_fastapi.core.utilities import queue_items_if_enabled

            # Queued PUT must enforce the same index immutability as direct writes.
            inserter = self.database.async_index_inserter
            if isinstance(inserter, DatetimeIndexInserter):
                fields = [inserter.primary_datetime_name]
                if inserter.primary_datetime_name == "start_datetime":
                    fields.append("end_datetime")
                for field in fields:
                    if existing_item.get("properties", {}).get(field) != processed_item[
                        "properties"
                    ].get(field):
                        inserter.validate_datetime_field_update(f"properties/{field}")

            result = await queue_items_if_enabled(collection_id, processed_item)
            if result:
                raise QueuedSuccess(
                    payload=ItemSerializer.db_to_stac(processed_item, base_url)
                )

        # 5. DATABASE INSERTION LAYER (No Queue)
        new_version = await self.database.create_item(
            processed_item,
            base_url=base_url,
            upsert=True,
            existing_hit=existing_hit,
            version=version,
            **kwargs,
        )
        record_etag(request, new_version)
        return ItemSerializer.db_to_stac(processed_item, base_url)

    @overrides
    async def patch_item(
        self,
        collection_id: str,
        item_id: str,
        patch: PartialItem | list[PatchOperation],
        **kwargs,
    ):
        """Patch an item in the collection.

        When ENABLE_STAC_VALIDATOR=true:
        - All patch logic (fetch, apply, validate, save) happens in core.py
        - Ensures shared validation logic across all backends
        - Zero database mutations for invalid patches (validation before DB write)
        - No rollbacks needed (validation happens in-memory)

        When ENABLE_STAC_VALIDATOR=false:
        - Delegates to database layer for direct patch execution
        - Zero overhead (skips in-memory patch calculation and validation)

        Args:
            collection_id (str): The ID of the collection the item belongs to.
            item_id (str): The ID of the item to be updated.
            patch (PartialItem | list[PatchOperation]): The item data or operations.
            kwargs: Other optional arguments, including the request object.

        Returns:
            stac_types.Item: The updated item object.

        Raises:
            NotFound: If the specified collection is not found in the database.
            HTTPException: If the patched item fails validation (when enabled).

        """
        request = kwargs["request"]
        base_url = str(request.base_url)
        content_type = bare_media_type(request.headers.get("content-type"))
        resource = f"Item {item_id}"

        for field, expected in (("id", item_id), ("collection", collection_id)):
            if patch_changes_field(patch, field, expected):
                raise HTTPException(
                    status_code=400,
                    detail=f"A patch may not change the item {field}.",
                )

        reject_generation_patch(patch)

        # When validation is DISABLED, delegate to database layer for direct execution
        if not get_bool_env("ENABLE_STAC_VALIDATOR"):
            # Request checks come before the precondition (RFC 9110, section 13.2.1).
            if isinstance(patch, dict):
                patch = partialItemValidator.validate_python(patch)
            json_patch = (
                isinstance(patch, list)
                and content_type == "application/json-patch+json"
            )
            merge_patch = isinstance(patch, PartialItem) and content_type in [
                "application/merge-patch+json",
                "application/json",
            ]
            if not (json_patch or merge_patch):
                raise HTTPException(
                    status_code=400,
                    detail=f"Content-Type: {content_type} and body: {patch} combination not implemented",
                )
            if json_patch:
                reject_invalid_pointer_escapes(patch)
            version = await check_if_match(
                request,
                resource,
                lambda: self.database.get_one_item_with_version(
                    collection_id, item_id, include_hidden=True
                ),
            )
            if json_patch:
                await self.database.json_patch_item(
                    collection_id=collection_id,
                    item_id=item_id,
                    operations=patch,
                    base_url=base_url,
                    version=version,
                )
            else:
                await self.database.merge_patch_item(
                    collection_id=collection_id,
                    item_id=item_id,
                    item=patch,
                    base_url=base_url,
                    version=version,
                )
            # Read back with the version, so the body and ETag agree; the
            # patch may have hidden the item, and a write returns it anyway.
            item, new_version = await self.database.get_one_item_with_version(
                collection_id, item_id, include_hidden=True
            )
            record_etag(request, new_version)
            return ItemSerializer.db_to_stac(item, base_url=base_url)

        # When validation is ENABLED, do all logic in core.py
        # 1. FETCH current item state from DB
        existing_hit = await self.database.get_item_hit_for_write(
            item_id=item_id, collection_id=collection_id
        )
        existing_item = existing_hit["_source"] if existing_hit else None
        current = DocumentVersion.from_hit(existing_hit) if existing_hit else None
        if not existing_item:
            raise HTTPException(
                status_code=404,
                detail=f"Item {item_id} in collection {collection_id} not found",
            )

        # Convert DB item to STAC dictionary for patching
        stac_item = ItemSerializer.db_to_stac(existing_item, base_url=base_url)
        item_dict = (
            stac_item.model_dump(mode="json")
            if hasattr(stac_item, "model_dump")
            else stac_item
        )

        # 2. APPLY PATCH IN-MEMORY and VALIDATE
        if isinstance(patch, dict):
            patch = partialItemValidator.validate_python(patch)

        patched_dict = await self._apply_and_validate_patch(
            item_dict, patch, content_type, item_type="item"
        )

        if (
            patched_dict.get("id") != item_id
            or patched_dict.get("collection") != collection_id
        ):
            raise HTTPException(
                status_code=400,
                detail="A patch may not change the item id or collection.",
            )

        # 3. SAVE TO DB (Full replacement update)
        # Convert validated patched dict back to DB format and save
        # Request checks came first (RFC 9110, section 13.2.1); now the precondition.
        version = check_etag(if_match_header(request, resource), current, resource)
        db_item = ItemSerializer.stac_to_db(patched_dict, base_url=base_url)
        new_version = await self.database.create_item(
            db_item,
            base_url=base_url,
            upsert=True,
            existing_hit=existing_hit,
            version=version,
            **kwargs,
        )
        record_etag(request, new_version)

        return ItemSerializer.db_to_stac(db_item, base_url=base_url)

    @overrides
    async def delete_item(self, item_id: str, collection_id: str, **kwargs) -> None:
        """Delete an item from a collection.

        Args:
            item_id (str): The identifier of the item to delete.
            collection_id (str): The identifier of the collection that contains the item.

        Returns:
            None: Returns 204 No Content on successful deletion
        """
        version = await check_if_match(
            kwargs.get("request"),
            f"Item {item_id}",
            lambda: self.database.get_one_item_with_version(
                collection_id, item_id, include_hidden=True
            ),
        )
        await self.database.delete_item(
            item_id=item_id, collection_id=collection_id, version=version, **kwargs
        )
        return None

    @overrides
    async def create_collection(
        self, collection: Collection, **kwargs
    ) -> stac_types.Collection:
        """Create a new collection in the database.

        Args:
            collection (stac_types.Collection): The collection to be created.
            kwargs: Additional keyword arguments.

        Returns:
            stac_types.Collection: The created collection object.

        Raises:
            ConflictError: If the collection already exists.
        """
        # Validate collection
        if get_bool_env("ENABLE_STAC_VALIDATOR"):
            try:
                await async_validate_stac(collection, pydantic_model=Collection)
            except (ValidationError, ValueError) as e:
                raise HTTPException(status_code=400, detail=f"Invalid collection: {e}")
            except SchemaFetchTransientError as e:
                raise schema_unavailable(e) from e

        collection = collection.model_dump(mode="json")
        # Catalog membership is set by the catalog routes, and update keeps
        # stored parent_ids.
        collection.pop("parent_ids", None)
        request = kwargs["request"]

        collection = self.database.collection_serializer.stac_to_db(collection, request)
        version = await self.database.create_collection(collection=collection, **kwargs)
        record_etag(request, version)
        return CollectionSerializer.db_to_stac(
            collection,
            request,
            extensions=self.database.extensions,
        )

    @overrides
    async def update_collection(
        self, collection_id: str, collection: Collection, **kwargs
    ) -> stac_types.Collection:
        """
        Update a collection.

        The body id must match the collection_id from the request URI. A mismatch
        is rejected before validation, serialization, or database access, including
        when the URI collection does not exist. Matching ids update the existing
        collection without changing item memberships.

        Args:
            collection_id: id of the existing collection to be updated
            collection: A STAC collection that needs to be updated.
            kwargs: Additional keyword arguments.

        Returns:
            A STAC collection that has been updated in the database.

        Raises:
            HTTPException: If the body id differs from the request URI id.

        """
        if collection.id != collection_id:
            raise HTTPException(
                status_code=400,
                detail="Collection id in the body must match the request URI.",
            )

        # Validate collection
        if get_bool_env("ENABLE_STAC_VALIDATOR"):
            try:
                await async_validate_stac(collection, pydantic_model=Collection)
            except (ValidationError, ValueError) as e:
                raise HTTPException(status_code=400, detail=f"Invalid collection: {e}")
            except SchemaFetchTransientError as e:
                raise schema_unavailable(e) from e

        collection = collection.model_dump(mode="json")

        request = kwargs["request"]

        collection = self.database.collection_serializer.stac_to_db(collection, request)
        version = await check_if_match(
            request,
            f"Collection {collection_id}",
            lambda: self.database.find_collection_with_version(collection_id),
        )
        new_version = await self.database.update_collection(
            collection_id=collection_id,
            collection=collection,
            preserve_parent_ids=True,
            version=version,
            **kwargs,
        )
        record_etag(request, new_version)

        return CollectionSerializer.db_to_stac(
            collection,
            request,
            extensions=self.database.extensions,
        )

    @overrides
    async def patch_collection(
        self,
        collection_id: str,
        patch: PartialCollection | list[PatchOperation],
        **kwargs,
    ):
        """Patch a collection.

        When ENABLE_STAC_VALIDATOR=true:
        - All patch logic (fetch, apply, validate, save) happens in core.py
        - Ensures shared validation logic across all backends
        - Zero database mutations for invalid patches (validation before DB write)
        - No rollbacks needed (validation happens in-memory)

        When ENABLE_STAC_VALIDATOR=false:
        - Delegates to database layer for direct patch execution
        - Zero overhead (skips in-memory patch calculation and validation)

        Args:
            collection_id: id of the collection.
            patch: either the partial collection or list of patch operations.
            kwargs: Other optional arguments, including the request object.

        Returns:
            The patched collection.
        """
        base_url = str(kwargs["request"].base_url)
        content_type = bare_media_type(kwargs["request"].headers.get("content-type"))
        request = kwargs["request"]
        resource = f"Collection {collection_id}"

        changes_collection_alias = isinstance(patch, list) and any(
            _op_member(op, "path") == "collection"
            and _op_member(op, "op") in ("add", "replace")
            and _op_member(op, "value") != collection_id
            for op in patch
        )
        if patch_changes_field(patch, "id", collection_id) or changes_collection_alias:
            raise HTTPException(
                status_code=400,
                detail="A patch may not change the collection id.",
            )

        if patch_changes_field(patch, "type", "Collection"):
            raise HTTPException(
                status_code=400,
                detail="A patch may not change the collection type.",
            )

        if isinstance(patch, list):
            for field, reason in (
                ("parent_ids", "use /catalogs/{catalog_id}/collections"),
                ("bbox_shape", "it is derived from the collection extent"),
            ):
                if patch_addresses_field(patch, field):
                    raise HTTPException(
                        status_code=400,
                        detail=f"A patch may not address {field}; {reason}.",
                    )
        reject_generation_patch(patch)

        # A merge patch ignores fields the backend owns. The partial request
        # models allow extra fields, so drop them before they become an
        # operation: parent_ids is catalog membership (it changes through
        # /catalogs/{catalog_id}/collections) and bbox_shape is derived from
        # the extent for geospatial queries.
        extra = (
            patch if isinstance(patch, dict) else getattr(patch, "model_extra", None)
        )
        if extra:
            for field in ("parent_ids", "bbox_shape"):
                extra.pop(field, None)

        # When validation is DISABLED, delegate to database layer for direct execution
        if not get_bool_env("ENABLE_STAC_VALIDATOR"):
            # Request checks come before the precondition (RFC 9110, section 13.2.1).
            if isinstance(patch, dict):
                patch = partialCollectionValidator.validate_python(patch)
            json_patch = (
                isinstance(patch, list)
                and content_type == "application/json-patch+json"
            )
            merge_patch = isinstance(patch, PartialCollection) and content_type in [
                "application/merge-patch+json",
                "application/json",
            ]
            if not (json_patch or merge_patch):
                raise HTTPException(
                    status_code=400,
                    detail=f"Content-Type: {content_type} and body: {patch} combination not implemented",
                )
            if json_patch:
                reject_invalid_pointer_escapes(patch)
            _, current = await self.database.find_collection_with_version(collection_id)
            version = check_etag(if_match_header(request, resource), current, resource)
            if json_patch:
                await self.database.json_patch_collection(
                    collection_id=collection_id,
                    operations=patch,
                    base_url=base_url,
                    version=version,
                )
            else:
                await self.database.merge_patch_collection(
                    collection_id=collection_id,
                    collection=patch,
                    base_url=base_url,
                    version=version,
                )
            # Read back with the version, so the body and ETag agree.
            collection, new_version = await self.database.find_collection_with_version(
                collection_id
            )
            record_etag(request, new_version)
            return CollectionSerializer.db_to_stac(
                collection,
                request,
                extensions=self.database.extensions,
            )

        # When validation is ENABLED, do all logic in core.py
        # 1. FETCH current collection state from DB
        (
            existing_collection,
            current,
        ) = await self.database.find_collection_with_version(collection_id)
        if not existing_collection:
            raise HTTPException(
                status_code=404,
                detail=f"Collection {collection_id} not found",
            )

        # Convert DB collection to STAC dictionary for patching
        # No extension names: this output is written back, so derived links must not be generated.
        stac_collection = CollectionSerializer.db_to_stac(existing_collection, request)
        collection_dict = (
            stac_collection.model_dump(mode="json")
            if hasattr(stac_collection, "model_dump")
            else stac_collection
        )

        # 2. APPLY PATCH IN-MEMORY and VALIDATE
        if isinstance(patch, dict):
            patch = partialCollectionValidator.validate_python(patch)

        patched_dict = await self._apply_and_validate_patch(
            collection_dict, patch, content_type, item_type="collection"
        )

        if patched_dict.get("id") != collection_id:
            raise HTTPException(
                status_code=400,
                detail="A patch may not change the collection id.",
            )

        if patched_dict.get("type") != "Collection":
            raise HTTPException(
                status_code=400,
                detail="A patch may not change the collection type.",
            )
        # 3. SAVE TO DB (Full replacement update)
        # Convert validated patched dict back to DB format and save
        # Request checks came first (RFC 9110, section 13.2.1); now the precondition.
        version = check_etag(if_match_header(request, resource), current, resource)
        db_collection = self.database.collection_serializer.stac_to_db(
            patched_dict, request
        )
        new_version = await self.database.update_collection(
            collection_id=collection_id,
            collection=db_collection,
            preserve_parent_ids=True,
            version=version,
            refresh=True,
        )
        record_etag(request, new_version)

        return CollectionSerializer.db_to_stac(
            db_collection,
            request,
            extensions=self.database.extensions,
        )

    @overrides
    async def delete_collection(self, collection_id: str, **kwargs) -> None:
        """
        Delete a collection.

        This method deletes an existing collection in the database.

        Args:
            collection_id (str): The identifier of the collection to delete

        Returns:
            None: Returns 204 No Content on successful deletion

        Raises:
            NotFoundError: If the collection doesn't exist
        """
        version = await check_if_match(
            kwargs.get("request"),
            f"Collection {collection_id}",
            lambda: self.database.find_collection_with_version(collection_id),
        )
        if items_index_strategy() == "shared":
            # The database retries the whole delete on connection errors; a pinned
            # version keeps a replay from adopting a collection created meanwhile.
            if version is None:
                _, version = await self.database.find_collection_with_version(
                    collection_id
                )
            await self.database.delete_collection(
                collection_id=collection_id, pinned=version, **kwargs
            )
            return None
        await self.database.delete_collection(
            collection_id=collection_id, version=version, **kwargs
        )
        return None


@attr.s
class BulkTransactionsClient(BaseBulkTransactionsClient):
    """A client for posting bulk transactions.

    Attributes:
        session: An instance of `Session` to use for database connection.
        database: An instance of `DatabaseLogic` to perform database operations.
    """

    database: BaseDatabaseLogic = attr.ib()
    settings: ApiBaseSettings = attr.ib()
    session: Session = attr.ib(default=attr.Factory(Session.create_from_env))

    def __attrs_post_init__(self):
        """Create es engine."""
        self.client = self.settings.create_client

    def preprocess_item(self, item: stac_types.Item, base_url: str) -> stac_types.Item:
        """Preprocess an item to match the data model.

        Args:
            item: The item to preprocess.
            base_url: The base URL of the request.

        Returns:
            The preprocessed item.
        """
        return self.database.bulk_sync_prep_create_item(item=item, base_url=base_url)

    @overrides
    def bulk_item_insert(
        self, items: Items, chunk_size: int | None = None, **kwargs
    ) -> BulkTransaction | Response:
        """Perform a bulk insertion of items into the database using Elasticsearch.

        The path collection is authoritative: every item is written to its index.
        An item whose `collection` is absent, `null` or `""` is written with the path
        collection; any other value that differs is reported per item in `errors`, or
        rejects the batch with `400` under `RAISE_ON_BULK_ERROR`. Without a path
        collection (direct calls), the first entry with a non-empty string `id` and
        `collection` sets the batch collection. Items that fail STAC validation
        (`ENABLE_STAC_VALIDATOR`) follow `RAISE_ON_BULK_ERROR` in the same way as
        admission errors: reported per item in `errors`, or a whole-batch `400`.

        Args:
            items: The items to insert.
            chunk_size: The size of each chunk for bulk processing.
            **kwargs: Additional keyword arguments, such as `request` and `refresh`.

        Returns:
            A string indicating the number of items successfully added.

        Raises:
            NotFoundError: If the batch collection does not exist.
        """
        request = kwargs.get("request")

        if items_index_is_partitioned():
            raise HTTPException(
                status_code=400,
                detail="The /collections/{collection_id}/bulk_items endpoint is invalid with the datetime items index strategy. Try using the /collections/{collection_id}/items endpoint.",
            )
        if items.method == BulkTransactionMethod.UPSERT and get_bool_env(
            "REQUIRE_IF_MATCH", default=False
        ):
            raise HTTPException(
                status_code=428,
                detail="A bulk upsert cannot carry If-Match, which REQUIRE_IF_MATCH "
                "requires for updates; use method 'insert', or PUT each item "
                "with If-Match.",
            )

        if request:
            base_url = str(request.base_url)
        else:
            base_url = ""

        # Determine op_type from bulk transaction method
        op_type = "index" if items.method == BulkTransactionMethod.UPSERT else "create"

        # Convert Pydantic models to raw dictionaries for uniform processing
        raw_items = [
            item.model_dump(mode="json") if hasattr(item, "model_dump") else item
            for item in items.items.values()
        ]

        collection_id = getattr(request, "path_params", {}).get("collection_id")
        if collection_id is None:
            # Direct call without a path: the first admissible entry naming a collection sets it.
            collection_id = next(
                (
                    item["collection"]
                    for item in raw_items
                    if isinstance(item, dict)
                    and isinstance(item.get("id"), str)
                    and item["id"]
                    and isinstance(item.get("collection"), str)
                    and item["collection"]
                ),
                None,
            )
        if collection_id is not None:
            self.database.check_collection_exists_sync(collection_id)

        admitted_items = []
        admission_errors = []
        for key, item in zip(items.items, raw_items):
            if not isinstance(item, dict):
                admission_errors.append(
                    {"id": key, "msg": "Item must be a JSON object."}
                )
            elif not isinstance(item.get("id"), str) or not item["id"]:
                admission_errors.append(
                    {"id": key, "msg": "Item must have a non-empty string id."}
                )
            elif collection_id is not None and item.get("collection") not in (
                None,
                "",
                collection_id,
            ):
                value = item["collection"]
                shown = f"'{value}'" if isinstance(value, str) else json.dumps(value)
                admission_errors.append(
                    {
                        "id": key,
                        "msg": f"Item collection {shown} does not match path collection '{collection_id}'",
                    }
                )
            elif collection_id is not None:
                admitted_items.append({**item, "collection": collection_id})
            else:
                admitted_items.append(item)

        if admission_errors and get_bool_env("RAISE_ON_BULK_ERROR"):
            raise HTTPException(
                status_code=400,
                detail={
                    "message": f"Bulk insertion rejected. {len(admission_errors)} items are malformed.",
                    "errors": admission_errors,
                },
            )

        # 1. DEDUPLICATE FIRST
        # Doing this before validation saves us from validating the exact same STAC item twice
        seen_ids: dict = {item["id"]: item for item in admitted_items}
        unique_items = list(seen_ids.values())
        skipped_batch_duplicates = len(admitted_items) - len(unique_items)

        if not unique_items:
            return cast(
                BulkTransaction,
                {
                    "received": len(raw_items),
                    "success": 0,
                    "skipped": skipped_batch_duplicates,
                    "errors": admission_errors,
                },
            )

        # 2. VALIDATION LAYER (Use batch validator for efficiency)
        validation_error_entries: list[dict] = []
        if get_bool_env("ENABLE_STAC_VALIDATOR"):
            from stac_fastapi.core.validate import validate_batch_with_stac_validator

            try:
                valid_items, validation_errors = validate_batch_with_stac_validator(
                    unique_items
                )
            except SchemaFetchTransientError as e:
                raise schema_unavailable(e) from e

            if validation_errors and get_bool_env("RAISE_ON_BULK_ERROR"):
                # Count total validation errors (validation_errors maps error_msg -> [item_ids])
                validation_error_count = count_validation_errors(validation_errors)
                raise HTTPException(
                    status_code=400,
                    detail={
                        "message": f"Bulk insertion rejected. {validation_error_count} items failed validation.",
                        "summary": build_bulk_summary(
                            raw_features=admitted_items,
                            processed_items=unique_items,
                            valid_items=valid_items,
                            validation_error_count=validation_error_count,
                        ),
                        "errors": validation_errors,
                    },
                )

            messages_by_id: dict[str, list[str]] = {}
            for msg, item_ids in validation_errors.items():
                for item_id in item_ids:
                    messages_by_id.setdefault(item_id, []).append(msg)
            validation_error_entries = [
                {"id": item["id"], "msg": "; ".join(messages_by_id[item["id"]])}
                for item in unique_items
                if item["id"] in messages_by_id
            ]
        else:
            valid_items = unique_items

        reported_errors = admission_errors + validation_error_entries

        # 3. PREPROCESSING LAYER
        processed_items = []
        for item in valid_items:
            prepped = self.preprocess_item(item, base_url)
            if prepped is not None:
                processed_items.append(prepped)

        if not processed_items:
            return cast(
                BulkTransaction,
                {
                    "received": len(raw_items),
                    "success": 0,
                    "skipped": skipped_batch_duplicates + len(valid_items),
                    "errors": reported_errors,
                },
            )

        # 4. DATABASE INSERTION LAYER
        collection_id = collection_id or processed_items[0]["collection"]
        item_ids = bulk_item_id_map(processed_items)
        success, errors = self.database.bulk_sync(
            collection_id,
            processed_items,
            op_type=op_type,
            **kwargs,
        )

        conflict_errors, other_errors = separate_bulk_conflict_errors(errors)

        if conflict_errors and get_bool_env("RAISE_ON_BULK_ERROR"):
            doc_id = next(iter(conflict_errors[0].values())).get("_id", "")
            item_id = item_ids.get(doc_id, (doc_id, collection_id))[0]
            raise ItemAlreadyExistsError(item_id=item_id, collection_id=collection_id)

        for error in other_errors:
            detail = next(iter(error.values()))
            doc_id = detail.get("_id", "")
            detail["item_id"], detail["collection_id"] = item_ids.get(
                doc_id, (doc_id, collection_id)
            )
        if other_errors:
            logger.error(f"Bulk sync operation encountered errors: {other_errors}")
            if get_bool_env("RAISE_ON_BULK_ERROR"):
                raise BulkIndexError(errors=other_errors, collection_id=collection_id)
        else:
            logger.info(f"Bulk sync operation succeeded with {success} actions.")

        total_skipped = skipped_batch_duplicates + len(conflict_errors)

        # Combine all errors (conflicts + other errors)
        all_errors = conflict_errors + other_errors if other_errors else conflict_errors

        return cast(
            BulkTransaction,
            {
                "received": len(raw_items),
                "success": success,
                "skipped": total_skipped,
                "errors": reported_errors + format_bulk_errors(all_errors, item_ids),
            },
        )
