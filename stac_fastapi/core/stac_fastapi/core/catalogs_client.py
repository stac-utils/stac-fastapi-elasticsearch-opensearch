"""Catalogs client implementation for multi-tenant catalogs extension."""

import logging
from datetime import datetime
from typing import Any, List, Literal, Set
from urllib.parse import urlencode

import attr
import orjson
from fastapi import HTTPException, Request
from stac_fastapi_catalogs_extension.client import (
    AsyncBaseCatalogsClient,
    AsyncCatalogsAggregationClient,
    AsyncCatalogsSearchClient,
)
from stac_fastapi_catalogs_extension.types import Catalogs, Children, ObjectUri
from stac_pydantic.api.collections import Collections
from stac_pydantic.catalog import Catalog
from stac_pydantic.collection import Collection
from stac_pydantic.item import Item
from stac_pydantic.item_collection import ItemCollection
from starlette.responses import JSONResponse, Response

from stac_fastapi.core.base_database_logic import BaseDatabaseLogic
from stac_fastapi.core.core import parse_fields, parse_sortby
from stac_fastapi.core.datetime_utils import format_datetime_range
from stac_fastapi.core.etag import check_if_match, record_etag
from stac_fastapi.core.extensions.filter import (
    CQL2FilterError,
    check_cql2_literals,
    cql2_text_to_json,
)
from stac_fastapi.core.models.links import SORTABLES_REL
from stac_fastapi.core.queryables import get_properties_from_cql2_filter
from stac_fastapi.core.serializers import (
    CatalogSerializer,
    CollectionSerializer,
    ItemSerializer,
)
from stac_fastapi.core.utilities import filter_fields
from stac_fastapi.extensions.aggregation.types import Aggregation, AggregationCollection
from stac_fastapi.sfeos_helpers.aggregation.client import EsAsyncBaseAggregationClient
from stac_fastapi.sfeos_helpers.mappings import COLLECTIONS_INDEX
from stac_fastapi.types.errors import ConflictError, NotFoundError
from stac_fastapi.types.search import BaseSearchPostRequest

logger = logging.getLogger(__name__)


def _parse_cql2_filter(
    filter_expr: str | None, filter_lang: str | None
) -> dict[str, Any] | None:
    """Parse a `filter` parameter into CQL2 JSON, as the collections route does.

    Raises:
        HTTPException: 400 if the language is not supported or the filter does not parse.
    """
    if not filter_expr:
        return None
    if filter_lang not in (None, "cql2-text", "cql2-json"):
        raise HTTPException(
            status_code=400,
            detail=f"Only 'cql2-json' and 'cql2-text' filter languages are supported. Got '{filter_lang}'.",
        )
    try:
        if filter_lang == "cql2-json":
            parsed = orjson.loads(filter_expr)
        else:
            # Like the collections route, cql2-text also accepts a JSON filter.
            try:
                parsed = orjson.loads(filter_expr)
            except orjson.JSONDecodeError:
                parsed = cql2_text_to_json(filter_expr)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid filter parameter: {e}")
    try:
        check_cql2_literals(parsed)
    except CQL2FilterError as e:
        raise HTTPException(status_code=400, detail=f"Invalid filter parameter: {e}.")
    if not isinstance(parsed, dict):
        raise HTTPException(
            status_code=400, detail="Invalid filter parameter: not a CQL2 expression"
        )
    return parsed


@attr.s
class CatalogsClient(
    AsyncBaseCatalogsClient, AsyncCatalogsSearchClient, AsyncCatalogsAggregationClient
):
    """Catalogs client implementation for the multi-tenant catalogs extension.

    This client implements the AsyncBaseCatalogsClient and AsyncCatalogsSearchClient
    interfaces and delegates to the database layer for all catalog operations.
    """

    database: BaseDatabaseLogic = attr.ib()
    catalog_serializer: CatalogSerializer = attr.ib(default=CatalogSerializer)
    collection_serializer: CollectionSerializer = attr.ib(default=CollectionSerializer)
    item_serializer: ItemSerializer = attr.ib(default=ItemSerializer)
    core_client: Any = attr.ib(default=None)
    transactions_client: Any = attr.ib(default=None)
    aggregation_client: EsAsyncBaseAggregationClient = attr.ib(default=None)
    extension_conformance_classes: list[str] = attr.ib(factory=list)

    @property
    def _extension_names(self) -> list[str]:
        """Application extensions plus CatalogsExtension, for serializer link gating."""
        return [*self.database.extensions, "CatalogsExtension"]

    def _get_base_url(self, request: Request | None) -> str:
        """Extract base URL from request with sensible default.

        Args:
            request: FastAPI request object or None.

        Returns:
            Base URL without trailing slash, or empty string if request is None.
        """
        if request is None:
            return ""
        return str(request.base_url).rstrip("/")

    @staticmethod
    def _to_dict(obj: Any) -> dict:
        """Convert Catalog/Collection/Item objects to dict.

        Args:
            obj: Object to convert (dict, Pydantic model, or other).

        Returns:
            Dictionary representation of the object.
        """
        if isinstance(obj, dict):
            return obj
        if hasattr(obj, "model_dump"):
            return obj.model_dump(mode="json")
        return dict(obj)

    @staticmethod
    def _link_to_dict(link: Any) -> dict:
        """Convert Link objects to dict, filtering None values and unwanted fields.

        Args:
            link: Link object to convert.

        Returns:
            Dictionary representation of the link with only relevant fields.
        """
        # Standard link fields to keep
        allowed_fields = {"href", "rel", "type", "title", "hreflang", "length"}

        if hasattr(link, "model_dump"):
            data = link.model_dump(exclude_none=True)
        elif isinstance(link, dict):
            data = {k: v for k, v in link.items() if v is not None}
        else:
            data = {k: v for k, v in dict(link).items() if v is not None}

        # Filter to only allowed fields
        return {k: v for k, v in data.items() if k in allowed_fields}

    @staticmethod
    def _next_query(request: Request | None, limit: int, token: str) -> str:
        """Build the query string of a next link: the request's parameters, new token."""
        params = [
            (key, value)
            for key, value in (request.query_params.multi_items() if request else [])
            if key not in ("limit", "token")
        ]
        params += [("limit", str(limit)), ("token", token)]
        return urlencode(params)

    async def get_catalogs(
        self,
        limit: int | None = None,
        token: str | None = None,
        request: Request | None = None,
        filter_expr: str | None = None,
        filter_lang: str | None = None,
        **kwargs,
    ) -> Catalogs | Response:
        """Get all catalogs with pagination support."""
        limit = limit or 10
        catalogs_list, next_token, total_hits = await self.database.get_all_catalogs(
            token=token,
            limit=limit,
            request=request,
            sort=[{"field": "id", "direction": "asc"}],
            filter=_parse_cql2_filter(filter_expr, filter_lang),
        )

        base_url = self._get_base_url(request)
        catalogs = [
            self.catalog_serializer.db_to_stac(
                cat, request, extensions=self._extension_names
            )
            for cat in catalogs_list
        ]

        links = [
            {
                "rel": "root",
                "type": "application/json",
                "href": base_url,
                "title": "Root Catalog",
            },
            {
                "rel": "parent",
                "type": "application/json",
                "href": base_url,
                "title": "Root Catalog",
            },
        ]
        if request:
            links.append(
                {
                    "rel": "self",
                    "type": "application/json",
                    "href": str(request.url),
                    "title": "Catalogs",
                }
            )
            if next_token:
                links.append(
                    {
                        "rel": "next",
                        "type": "application/json",
                        "href": str(
                            request.url.include_query_params(
                                limit=limit, token=next_token
                            )
                        ),
                    }
                )

        # Filter links to remove unwanted fields
        filtered_links = [self._link_to_dict(link) for link in links]

        # Convert catalogs to dicts
        catalogs_dicts = []
        for i, catalog in enumerate(catalogs):
            # Get parent_ids from the original database catalog before serialization
            original_catalog = catalogs_list[i]
            parent_ids = original_catalog.get("parent_ids", [])

            catalog_dict = self._to_dict(catalog)
            catalog_links = list(catalog_dict.get("links", []))

            # Remove existing parent links, we'll add the correct one
            catalog_links = [
                link for link in catalog_links if link.get("rel") != "parent"
            ]

            # Add parent link - to root for top-level, to first parent for nested
            if parent_ids:
                # Nested catalog: parent link to first parent
                catalog_links.insert(
                    0,
                    {
                        "rel": "parent",
                        "type": "application/json",
                        "href": f"{base_url}/catalogs/{parent_ids[0]}",
                        "title": parent_ids[0],
                    },
                )
            else:
                # Top-level catalog: parent link to root
                catalog_links.insert(
                    0,
                    {
                        "rel": "parent",
                        "type": "application/json",
                        "href": base_url,
                        "title": "Root Catalog",
                    },
                )

            # Add root link if not already present
            has_root = any(link.get("rel") == "root" for link in catalog_links)
            if not has_root:
                catalog_links.insert(
                    0,
                    {
                        "rel": "root",
                        "type": "application/json",
                        "href": base_url,
                        "title": "Root Catalog",
                    },
                )

            # Add children endpoint link
            catalog_links.append(
                {
                    "rel": "children",
                    "type": "application/json",
                    "href": f"{base_url}/catalogs/{original_catalog.get('id')}/children",
                    "title": "Children",
                }
            )

            # Get children (catalogs and collections) for child links
            try:
                children_list, _, _ = await self.database.get_catalog_children(
                    catalog_id=original_catalog.get("id"),
                    limit=100,
                    token=None,
                    request=request,
                )

                # Add child links for each child (up to 100)
                for child in children_list[:100]:
                    child_id = child.get("id")
                    if not child_id:
                        continue

                    child_type = child.get("type", "Catalog")
                    child_type_lower = child_type.lower()
                    href = f"{base_url}/catalogs/{original_catalog.get('id')}/{child_type_lower}s/{child_id}"

                    catalog_links.append(
                        {
                            "rel": "child",
                            "type": "application/json",
                            "href": href,
                            "title": child.get("title", child_id),
                        }
                    )
            except Exception as e:
                logger.warning(
                    f"Failed to fetch children for catalog {original_catalog.get('id')}: {e}"
                )

            # Filter all links in the catalog
            catalog_dict["links"] = [self._link_to_dict(link) for link in catalog_links]
            catalogs_dicts.append(catalog_dict)

        # Return as JSONResponse to avoid Pydantic re-serialization
        return JSONResponse(
            content={
                "catalogs": catalogs_dicts,
                "links": filtered_links,
                "numberMatched": total_hits,
                "numberReturned": len(catalogs_dicts),
            }
        )

    async def create_catalog(
        self, catalog: Catalog, request: Request | None = None, **kwargs
    ) -> Catalog | Response:
        """Create a new catalog."""
        db_catalog_dict = self._to_dict(catalog)
        db_catalog_dict["type"] = "Catalog"
        # A catalog created here is top level. Nesting goes through
        # POST /catalogs/{catalog_id}/catalogs, and update keeps stored parent_ids.
        db_catalog_dict["parent_ids"] = []

        # Filter out dynamic links
        if "links" in db_catalog_dict:
            db_catalog_dict["links"] = [
                link
                for link in db_catalog_dict["links"]
                if isinstance(link, dict)
                and link.get("rel") not in ("parent", "child", "children")
            ]

        try:
            version = await self.database.create_catalog(db_catalog_dict, refresh=True)
        except Exception as e:
            logger.error(
                f"Error creating catalog {db_catalog_dict.get('id')}: {e}",
                exc_info=True,
            )
            raise
        record_etag(request, version)
        created_obj = self.catalog_serializer.db_to_stac(
            db_catalog_dict, request, extensions=self._extension_names
        )
        created_dict = self._to_dict(created_obj)
        created_dict["links"] = [
            self._link_to_dict(link) for link in created_dict.get("links", [])
        ]
        return JSONResponse(content=created_dict, status_code=201)

    async def get_catalog(
        self, catalog_id: str, request: Request | None = None, **kwargs
    ) -> Catalog:
        """Get a specific catalog by ID according to the Multi-Tenant specification."""
        # 1. Fetch data from index
        catalog_dict, version = await self.database.find_catalog_with_version(
            catalog_id
        )
        record_etag(request, version)

        # 2. Serialize database record to STAC object
        catalog_obj = self.catalog_serializer.db_to_stac(
            catalog_dict, request, extensions=self._extension_names
        )

        # Ensure we have a clean working dictionary for dynamic link building
        catalog_data = (
            catalog_obj.model_dump(mode="json")
            if hasattr(catalog_obj, "model_dump")
            else dict(catalog_obj)
        )

        # Get base_url (ensure no trailing slash)
        base_url = self._get_base_url(request).rstrip("/")

        # 3. CRITICAL FIX: Clear all dynamic structural links to avoid duplication
        catalog_data["links"] = [
            link
            for link in catalog_data.get("links", [])
            if link.get("rel")
            not in ["self", "parent", "root", "child", "related", "children"]
        ]
        catalog_links = catalog_data["links"]

        # 4. Mandatory structural links (Self & Root)
        # Note: base_url has no trailing slash, so add / before path
        catalog_links.extend(
            [
                {
                    "rel": "self",
                    "type": "application/json",
                    "href": f"{base_url}/catalogs/{catalog_id}",
                },
                {
                    "rel": "root",
                    "type": "application/json",
                    "href": f"{base_url}/",
                },
            ]
        )

        # 5. Poly-hierarchy parent & related logic
        parent_ids = catalog_dict.get("parent_ids", [])

        if not parent_ids:
            # Top-level catalog links parent to global landing page
            catalog_links.append(
                {
                    "rel": "parent",
                    "type": "application/json",
                    "href": f"{base_url}/",
                    "title": "Root Catalog",
                }
            )
        else:
            # First item is the contextual primary parent
            catalog_links.append(
                {
                    "rel": "parent",
                    "type": "application/json",
                    "href": f"{base_url}/catalogs/{parent_ids[0]}",
                    "title": parent_ids[0],
                }
            )

            # Get multi-tenant privacy toggle from app state
            hide_alternate_parents = False
            if request and hasattr(request.app, "state"):
                hide_alternate_parents = getattr(
                    request.app.state, "catalogs_hide_alternate_parents", False
                )

            # Only advertise alternate parents if explicitly permitted
            if not hide_alternate_parents:
                for pid in parent_ids[1:]:
                    catalog_links.append(
                        {
                            "rel": "related",
                            "type": "application/json",
                            "href": f"{base_url}/catalogs/{pid}",
                            "title": f"Parent context: {pid}",
                        }
                    )

        # 6. Add convenience children index endpoint link
        catalog_links.append(
            {
                "rel": "children",
                "type": "application/json",
                "href": f"{base_url}/catalogs/{catalog_id}/children",
                "title": "Children catalogs and collections",
            }
        )

        # 7. Dynamically inject child links (one level deep lookup)
        try:
            children_list, _, _ = await self.database.get_catalog_children(
                catalog_id=catalog_id,
                limit=100,
                token=None,
                request=request,
            )

            for child in children_list[:100]:
                child_id = child.get("id")
                if not child_id:
                    continue
                child_title = child.get("title", child_id)
                child_type = child.get("type", "Catalog")

                if child_type == "Catalog":
                    href = f"{base_url}/catalogs/{child_id}"
                else:
                    href = f"{base_url}/catalogs/{catalog_id}/collections/{child_id}"

                catalog_links.append(
                    {
                        "rel": "child",
                        "type": "application/json",
                        "href": href,
                        "title": child_title,
                    }
                )
        except NotFoundError:
            pass
        except Exception as e:
            logger.warning(f"Failed to fetch children for catalog {catalog_id}: {e}")

        # Clean links list using internal normalizer
        catalog_data["links"] = [self._link_to_dict(link) for link in catalog_links]

        # 8. CRITICAL FIX: Return standard object type matching annotation
        return Catalog(**catalog_data)

    async def update_catalog(
        self,
        catalog_id: str,
        catalog: Catalog,
        request: Request | None = None,
        **kwargs,
    ) -> Catalog | Response:
        """Update an existing catalog."""
        db_catalog_dict = self._to_dict(catalog)
        db_catalog_dict["type"] = "Catalog"
        db_catalog_dict["id"] = catalog_id

        # Filter out dynamic links
        if "links" in db_catalog_dict:
            db_catalog_dict["links"] = [
                link
                for link in db_catalog_dict["links"]
                if isinstance(link, dict)
                and link.get("rel") not in ("parent", "child", "children")
            ]

        version = await check_if_match(
            request,
            f"Catalog {catalog_id}",
            lambda: self.database.find_catalog_with_version(catalog_id),
        )
        try:
            await self.database.update_catalog(
                catalog_id, db_catalog_dict, refresh=True, version=version
            )
        except HTTPException:
            raise
        except Exception as e:
            logger.error(f"Error updating catalog {catalog_id}: {e}", exc_info=True)
            raise
        # Read back with the version, so the body and ETag agree.
        updated, new_version = await self.database.find_catalog_with_version(catalog_id)
        record_etag(request, new_version)
        updated_obj = self.catalog_serializer.db_to_stac(
            updated, request, extensions=self._extension_names
        )

        updated_dict = self._to_dict(updated_obj)
        updated_dict["links"] = [
            self._link_to_dict(link) for link in updated_dict.get("links", [])
        ]
        return JSONResponse(content=updated_dict)

    async def delete_catalog(
        self,
        catalog_id: str,
        request: Request | None = None,
        **kwargs,
    ) -> None:
        """Delete a catalog."""
        try:
            version = await check_if_match(
                request,
                f"Catalog {catalog_id}",
                lambda: self.database.find_catalog_with_version(catalog_id),
            )
            await self.database.delete_catalog(
                catalog_id, refresh=True, version=version
            )
        except NotFoundError:
            # The catalog is gone, maybe from a delete whose cleanup failed. Unlink
            # the children that still reference it, then 404; nothing is deleted.
            # A catalog created again under the id between the existence check and
            # the unlink can lose children linked to it in that moment.
            await self.database.unlink_catalog_orphans(catalog_id)
            raise
        except HTTPException:
            raise
        except Exception as e:
            logger.error(f"Error deleting catalog {catalog_id}: {e}", exc_info=True)
            raise

    async def get_catalog_collections(
        self,
        catalog_id: str,
        limit: int | None = None,
        token: str | None = None,
        request: Request | None = None,
        filter_expr: str | None = None,
        filter_lang: str | None = None,
        fields: list[str] | None = None,
        sortby: list[str] | None = None,
        q: str | list[str] | None = None,
        bbox: list[float] | None = None,
        datetime: str | None = None,
        **kwargs,
    ) -> Collections | Response:
        """Get collections linked from a specific catalog.

        `fields`, `sortby`, `q`, `bbox`, and `datetime` are bound only when the
        extension is given a `catalog_collections_get_request_model` that
        includes them (the Fields, Sort, and FreeText collection-search
        extensions, and the base Collection Search parameters).
        """
        # Validate catalog exists
        catalog = await self.database.find_catalog(catalog_id)
        if not catalog:
            raise NotFoundError(f"Catalog {catalog_id} not found")

        if limit is None:
            # 1. Try to get from kwargs
            limit = kwargs.get("limit")
            # 2. Try to get from request query params
            if limit is None and request:
                query_limit = request.query_params.get("limit")
                if query_limit is not None:
                    limit = int(query_limit)

        if token is None:
            token = kwargs.get("token") or (
                request.query_params.get("token") if request else None
            )

        limit = limit or 10

        sort = parse_sortby(sortby)

        # Passed only when set, so out-of-tree backends without these
        # parameters keep serving requests that don't use them.
        extent_kwargs: dict[str, Any] = {}
        if bbox:
            extent_kwargs["bbox"] = bbox
        if datetime:
            extent_kwargs["datetime"] = format_datetime_range(date_str=datetime)

        (
            collections_list,
            total_hits,
            next_token,
        ) = await self.database.get_catalog_collections(
            catalog_id=catalog_id,
            limit=limit,
            token=token,
            request=request,
            filter=_parse_cql2_filter(filter_expr, filter_lang),
            sort=sort,
            q=[q] if isinstance(q, str) else q,
            **extent_kwargs,
        )

        collections = [
            self.collection_serializer.db_to_stac_in_catalog(
                col, request, catalog_id=catalog_id, extensions=self._extension_names
            )
            for col in collections_list
        ]

        base_url = self._get_base_url(request)
        links = [
            {
                "rel": "root",
                "type": "application/json",
                "href": base_url,
                "title": "Root Catalog",
            },
            {
                "rel": "parent",
                "type": "application/json",
                "href": f"{base_url}/catalogs/{catalog_id}",
                "title": "Parent Catalog",
            },
            {
                "rel": "self",
                "type": "application/json",
                "href": f"{base_url}/catalogs/{catalog_id}/collections",
                "title": "Collections",
            },
        ]

        # No scoped sortables route exists; the global one lists the same fields.
        if "CollectionSearchSortExtension" in self.database.extensions:
            links.append(
                {
                    "rel": SORTABLES_REL,
                    "type": "application/schema+json",
                    "href": f"{base_url}/collections-sortables",
                    "title": "Sortables",
                }
            )

        if next_token:
            links.append(
                {
                    "rel": "next",
                    "type": "application/json",
                    "href": f"{base_url}/catalogs/{catalog_id}/collections?{self._next_query(request, limit, next_token)}",
                }
            )

        # Filter links and convert collections to dicts
        filtered_links = [self._link_to_dict(link) for link in links]
        collections_dicts = [self._to_dict(col) for col in collections]
        if fields:
            includes, excludes = parse_fields(fields)
            collections_dicts = [
                dict(filter_fields(collection, includes, excludes))
                for collection in collections_dicts
            ]

        return JSONResponse(
            content={
                "collections": collections_dicts,
                "links": filtered_links,
                "numberMatched": total_hits,
                "numberReturned": len(collections_dicts),
            }
        )

    async def get_sub_catalogs(
        self,
        catalog_id: str,
        limit: int | None = None,
        token: str | None = None,
        request: Request | None = None,
        filter_expr: str | None = None,
        filter_lang: str | None = None,
        **kwargs,
    ) -> Catalogs | Response:
        """Get all sub-catalogs of a specific catalog with pagination."""
        # Validate catalog exists
        catalog = await self.database.find_catalog(catalog_id)
        if not catalog:
            raise NotFoundError(f"Catalog {catalog_id} not found")

        limit = limit or 10
        (
            catalogs_list,
            total_hits,
            next_token,
        ) = await self.database.get_catalog_catalogs(
            catalog_id=catalog_id,
            limit=limit,
            token=token,
            request=request,
            filter=_parse_cql2_filter(filter_expr, filter_lang),
        )

        base_url = self._get_base_url(request)
        catalogs = []

        for cat in catalogs_list:
            catalog_obj = self.catalog_serializer.db_to_stac(
                cat, request, extensions=self._extension_names
            )
            catalog_dict = self._to_dict(catalog_obj)
            catalog_links = list(catalog_dict.get("links", []))

            # Add children endpoint link
            catalog_links.append(
                {
                    "rel": "children",
                    "type": "application/json",
                    "href": f"{base_url}/catalogs/{cat.get('id')}/children",
                    "title": "Children",
                }
            )

            # Get children (catalogs and collections) for child links
            try:
                children_list, _, _ = await self.database.get_catalog_children(
                    catalog_id=cat.get("id"),
                    limit=100,
                    token=None,
                    request=request,
                )

                # Add child links for each child (up to 100)
                for child in children_list[:100]:
                    child_id = child.get("id")
                    if not child_id:
                        continue

                    child_type = child.get("type", "Catalog")
                    child_type_lower = child_type.lower()
                    href = f"{base_url}/catalogs/{cat.get('id')}/{child_type_lower}s/{child_id}"

                    catalog_links.append(
                        {
                            "rel": "child",
                            "type": "application/json",
                            "href": href,
                            "title": child.get("title", child_id),
                        }
                    )
            except Exception as e:
                logger.warning(
                    f"Failed to fetch children for catalog {cat.get('id')}: {e}"
                )

            catalog_dict["links"] = [self._link_to_dict(link) for link in catalog_links]
            catalogs.append(catalog_dict)

        links = [
            {
                "rel": "root",
                "type": "application/json",
                "href": base_url,
                "title": "Root Catalog",
            },
            {
                "rel": "parent",
                "type": "application/json",
                "href": f"{base_url}/catalogs/{catalog_id}",
                "title": "Parent Catalog",
            },
            {
                "rel": "self",
                "type": "application/json",
                "href": f"{base_url}/catalogs/{catalog_id}/catalogs",
                "title": "Sub-catalogs",
            },
        ]

        if next_token:
            links.append(
                {
                    "rel": "next",
                    "type": "application/json",
                    "href": f"{base_url}/catalogs/{catalog_id}/catalogs?{self._next_query(request, limit, next_token)}",
                }
            )

        # Filter links and convert to dicts
        filtered_links = [self._link_to_dict(link) for link in links]

        return JSONResponse(
            content={
                "catalogs": catalogs,
                "links": filtered_links,
                "numberMatched": total_hits,
                "numberReturned": len(catalogs),
            }
        )

    async def create_sub_catalog(
        self,
        catalog_id: str,
        catalog: Catalog | ObjectUri,
        request: Request | None = None,
        **kwargs,
    ) -> Catalog | Response:
        """Create a new catalog or link an existing catalog as a sub-catalog."""
        # Verify the parent catalog exists
        await self.database.find_catalog(catalog_id)

        # Check if it's an existing catalog or a new one
        cat_id = catalog.id if hasattr(catalog, "id") else catalog.get("id")

        # Detect an ObjectUri payload ({"id": ...} only) vs a full Catalog body
        if isinstance(catalog, dict):
            is_object_uri = len(catalog) == 1 and "id" in catalog
        else:
            is_object_uri = isinstance(catalog, ObjectUri)

        try:
            existing = await self.database.find_catalog(cat_id)
        except NotFoundError:
            # An ObjectUri payload must reference an existing catalog
            if is_object_uri:
                raise NotFoundError(f"Catalog {cat_id} not found")

            # Create new catalog
            db_catalog_dict = self._to_dict(catalog)
            db_catalog_dict["type"] = "Catalog"
            db_catalog_dict["parent_ids"] = [catalog_id]

            # Filter out dynamic links
            if "links" in db_catalog_dict:
                db_catalog_dict["links"] = [
                    link
                    for link in db_catalog_dict["links"]
                    if isinstance(link, dict)
                    and link.get("rel") not in ("parent", "child", "children")
                ]

            try:
                version = await self.database.create_catalog(
                    db_catalog_dict, refresh=True
                )
            except Exception as e:
                logger.error(
                    f"Error creating sub-catalog {db_catalog_dict.get('id')} under catalog {catalog_id}: {e}",
                    exc_info=True,
                )
                raise
            record_etag(request, version)
            new_obj = self.catalog_serializer.db_to_stac(
                db_catalog_dict, request, extensions=self._extension_names
            )
            new_dict = self._to_dict(new_obj)
            new_dict["links"] = [
                self._link_to_dict(link) for link in new_dict.get("links", [])
            ]
            return JSONResponse(content=new_dict, status_code=201)

        # The spec defines linking only via a minimal {"id"} payload; a full
        # Catalog body for an existing id is a conflict.
        if not is_object_uri:
            raise ConflictError(
                f"Catalog {cat_id} already exists. To link it to catalog "
                f'{catalog_id}, POST {{"id": "{cat_id}"}}; to update it, use '
                f"PUT /catalogs/{cat_id}."
            )

        # Link existing catalog
        try:
            existing = await self.database.update_parent_ids(
                cat_id, "Catalog", catalog_id, add=True, refresh=True
            )
        except Exception as e:
            logger.error(
                f"Error linking existing catalog {cat_id} to catalog {catalog_id}: {e}",
                exc_info=True,
            )
            raise
        existing_obj = self.catalog_serializer.db_to_stac(
            existing, request, extensions=self._extension_names
        )
        existing_dict = self._to_dict(existing_obj)
        existing_dict["links"] = [
            self._link_to_dict(link) for link in existing_dict.get("links", [])
        ]
        # Linking an existing catalog returns 200 OK (Mode B);
        # 201 Created is reserved for newly created catalogs
        return JSONResponse(content=existing_dict, status_code=200)

    async def create_catalog_collection(
        self,
        catalog_id: str,
        collection: Collection | ObjectUri,
        request: Request | None = None,
        **kwargs,
    ) -> Collection | Response:
        """Create a new collection or link an existing collection to catalog."""
        # Validate catalog exists
        catalog = await self.database.find_catalog(catalog_id)
        if not catalog:
            raise NotFoundError(f"Catalog {catalog_id} not found")

        # Get collection ID safely
        if isinstance(collection, dict):
            col_id = collection.get("id")
            is_object_uri = len(collection) == 1 and "id" in collection
        else:
            col_id = collection.id
            # Check if this is an ObjectUri (only has id field)
            is_object_uri = isinstance(collection, ObjectUri)

        # If only an ID was provided (ObjectUri), the collection must already exist
        if is_object_uri:
            try:
                existing = await self.database.update_parent_ids(
                    col_id, "Collection", catalog_id, add=True, refresh=True
                )
            except NotFoundError:
                raise
            except Exception as e:
                logger.error(
                    f"Error linking existing collection {col_id} to catalog {catalog_id} (ObjectUri): {e}",
                    exc_info=True,
                )
                raise

            collection_obj = self.collection_serializer.db_to_stac_in_catalog(
                existing,
                request,
                catalog_id=catalog_id,
                extensions=self._extension_names,
            )
            # Linking an existing collection returns 200 OK (Mode B);
            # 201 Created is reserved for newly created collections
            content = self._to_dict(collection_obj)
            return JSONResponse(content=content, status_code=200)

        # The spec defines linking only via a minimal {"id"} payload; a full
        # Collection body for an existing id is a conflict.
        try:
            await self.database.find_collection(col_id)
        except NotFoundError:
            # Collection doesn't exist, will create new one below
            pass
        else:
            raise ConflictError(
                f"Collection {col_id} already exists. To link it to catalog "
                f'{catalog_id}, POST {{"id": "{col_id}"}}; to update it, use '
                f"PUT /collections/{col_id}."
            )

        # Create new collection
        col_dict = self._to_dict(collection)
        col_dict["parent_ids"] = [catalog_id]

        # Filter out dynamic links
        if "links" in col_dict:
            col_dict["links"] = [
                link
                for link in col_dict["links"]
                if isinstance(link, dict)
                and link.get("rel") not in ("parent", "child", "children")
            ]
        col_dict = self.collection_serializer.stac_to_db(col_dict, request)

        try:
            version = await self.database.create_collection(col_dict, refresh=True)
        except Exception as e:
            logger.error(
                f"Error creating collection {col_dict.get('id')} in catalog {catalog_id}: {e}",
                exc_info=True,
            )
            raise
        record_etag(request, version)
        collection_obj = self.collection_serializer.db_to_stac_in_catalog(
            col_dict,
            request,
            catalog_id=catalog_id,
            extensions=self._extension_names,
        )
        # Return 201 Created for new collection
        content = self._to_dict(collection_obj)
        return JSONResponse(content=content, status_code=201)

    async def get_catalog_collection(
        self,
        catalog_id: str,
        collection_id: str,
        request: Request | None = None,
        **kwargs,
    ) -> Collection | Response:
        """Get a specific collection from a catalog (Scoped Route)."""
        # Validate catalog exists
        catalog = await self.database.find_catalog(catalog_id)
        if not catalog:
            raise NotFoundError(f"Catalog {catalog_id} not found")

        # Get collection and validate it belongs to this catalog
        collection_dict, version = await self.database.find_collection_with_version(
            collection_id
        )

        # Verify collection is in this catalog's parent_ids
        parent_ids = collection_dict.get("parent_ids", [])
        if catalog_id not in parent_ids:
            raise NotFoundError(
                f"Collection {collection_id} not linked to catalog {catalog_id}"
            )

        # The same collection and version as GET /collections/{collection_id}.
        record_etag(request, version)
        collection_obj = self.collection_serializer.db_to_stac_in_catalog(
            collection_dict,
            request,
            catalog_id=catalog_id,
            extensions=self._extension_names,
        )
        collection_dict_out = self._to_dict(collection_obj)
        collection_dict_out["links"] = [
            self._link_to_dict(link) for link in collection_dict_out.get("links", [])
        ]
        return JSONResponse(content=collection_dict_out)

    async def update_catalog_collection(
        self,
        catalog_id: str,
        collection_id: str,
        collection: Collection,
        request: Request | None = None,
        **kwargs,
    ) -> Collection | Response:
        """Update a collection's metadata within a catalog context (Scoped Route).

        After checking that the collection is linked to the catalog, this
        delegates to the core collection update, which keeps every catalog
        membership and applies the core id check and validation.

        Args:
            catalog_id: The ID of the catalog.
            collection_id: The ID of the collection to update.
            collection: The updated collection data.
            request: FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            The updated collection.

        Raises:
            NotFoundError: If the catalog or collection is not found, or if the
                collection is not linked to the catalog.
            HTTPException: If the body id differs from the URI id or the
                collection fails validation.
        """
        # Validate catalog exists
        catalog = await self.database.find_catalog(catalog_id)
        if not catalog:
            raise NotFoundError(f"Catalog {catalog_id} not found")

        # Get collection and validate it belongs to this catalog
        collection_dict = await self.database.get_catalog_collection(
            catalog_id=catalog_id,
            collection_id=collection_id,
            request=request,
        )

        # Verify collection is in this catalog's parent_ids
        parent_ids = collection_dict.get("parent_ids", [])
        if catalog_id not in parent_ids:
            raise NotFoundError(
                f"Collection {collection_id} not linked to catalog {catalog_id}"
            )

        # Dynamic child links are rendered per request, never stored.
        links = [
            link
            for link in collection.links.root
            if link.rel not in ("parent", "child", "children")
        ]
        collection = collection.model_copy(
            update={"links": type(collection.links)(links)}
        )

        # Core update keeps parent_ids and applies validation and id checks.
        await self.transactions_client.update_collection(
            collection_id, collection, request=request, refresh=True
        )

        # Read back with the version, so the body and ETag agree.
        (
            updated_collection,
            new_version,
        ) = await self.database.find_collection_with_version(collection_id)
        record_etag(request, new_version)

        collection_obj = self.collection_serializer.db_to_stac_in_catalog(
            updated_collection,
            request,
            catalog_id=catalog_id,
            extensions=self._extension_names,
        )
        collection_dict_out = self._to_dict(collection_obj)
        collection_dict_out["links"] = [
            self._link_to_dict(link) for link in collection_dict_out.get("links", [])
        ]
        return JSONResponse(content=collection_dict_out)

    async def unlink_catalog_collection(
        self,
        catalog_id: str,
        collection_id: str,
        request: Request | None = None,
        **kwargs,
    ) -> None:
        """Unlink a collection from a catalog."""
        # Validate catalog exists
        catalog = await self.database.find_catalog(catalog_id)
        if not catalog:
            raise NotFoundError(f"Catalog {catalog_id} not found")

        # Get collection and validate it belongs to this catalog
        collection_dict = await self.database.get_catalog_collection(
            catalog_id=catalog_id,
            collection_id=collection_id,
            request=request,
        )

        # Verify collection is in this catalog's parent_ids
        parent_ids = collection_dict.get("parent_ids", [])
        if catalog_id not in parent_ids:
            raise NotFoundError(
                f"Collection {collection_id} not linked to catalog {catalog_id}"
            )

        try:
            await self.database.update_parent_ids(
                collection_id, "Collection", catalog_id, add=False, refresh=True
            )
        except Exception as e:
            logger.error(
                f"Error unlinking collection {collection_id} from catalog {catalog_id}: {e}",
                exc_info=True,
            )
            raise

    async def get_catalog_collection_items(
        self,
        catalog_id: str,
        collection_id: str,
        bbox: list[float] | None = None,
        datetime: str | datetime | None = None,
        limit: int | None = 10,
        token: str | None = None,
        request: Request | None = None,
        filter_expr: str | None = None,
        filter_lang: str | None = None,
        **kwargs,
    ) -> ItemCollection | Response:
        """Get items from a collection in a catalog with search support."""
        # Validate and default limit
        limit = limit or 10
        if limit <= 0:
            limit = 10
        # Validate catalog exists
        catalog = await self.database.find_catalog(catalog_id)
        if not catalog:
            raise NotFoundError(f"Catalog {catalog_id} not found")

        # Validate collection exists and belongs to this catalog
        collection_dict = await self.database.get_catalog_collection(
            catalog_id=catalog_id,
            collection_id=collection_id,
            request=request,
        )

        # Verify collection is in this catalog's parent_ids
        parent_ids = collection_dict.get("parent_ids", [])
        if catalog_id not in parent_ids:
            raise NotFoundError(
                f"Collection {collection_id} not linked to catalog {catalog_id}"
            )

        # Convert datetime to string if needed
        datetime_str = None
        if datetime:
            if isinstance(datetime, str):
                datetime_str = datetime
            else:
                datetime_str = datetime.isoformat()

        parsed_filter = _parse_cql2_filter(filter_expr, filter_lang)
        if parsed_filter and self.core_client:
            # Same check as /search when VALIDATE_QUERYABLES is on.
            await self.core_client.queryables_cache.validate(
                get_properties_from_cql2_filter(parsed_filter)
            )

        items, total, next_token = await self.database.get_catalog_collection_items(
            catalog_id=catalog_id,
            collection_id=collection_id,
            bbox=bbox,
            datetime=datetime_str,
            limit=limit or 10,
            filter=parsed_filter,
            token=token,
            request=request,
        )

        base_url = self._get_base_url(request)

        serialized_items = []
        for item in items:
            item_id = item.get("id")
            if not item_id:
                continue

            # Create item with base_url for proper link generation
            serialized_item = self.item_serializer.db_to_stac(item, base_url)

            # Create proper links for the item
            item_links = [
                {
                    "rel": "self",
                    "type": "application/geo+json",
                    "href": f"{base_url}/catalogs/{catalog_id}/collections/{collection_id}/items/{item_id}",
                    "title": "Item",
                },
                {
                    "rel": "parent",
                    "type": "application/json",
                    "href": f"{base_url}/catalogs/{catalog_id}/collections/{collection_id}",
                    "title": "Collection",
                },
                {
                    "rel": "collection",
                    "type": "application/json",
                    "href": f"{base_url}/collections/{collection_id}",
                    "title": "Collection",
                },
                {
                    "rel": "root",
                    "type": "application/json",
                    "href": base_url,
                    "title": "Root Catalog",
                },
            ]

            # Add any existing links that aren't self/parent/collection/root
            existing_links = None
            if isinstance(serialized_item, dict):
                existing_links = serialized_item.get("links", [])
            elif hasattr(serialized_item, "links"):
                existing_links = serialized_item.links

            if existing_links:
                for link in existing_links:
                    link_dict = self._link_to_dict(link)
                    # Skip standard links and links without href
                    if link_dict.get("rel") not in (
                        "self",
                        "parent",
                        "collection",
                        "root",
                    ) and link_dict.get("href"):
                        item_links.append(link_dict)

            # Update links in the item (handle both dict and object)
            if isinstance(serialized_item, dict):
                serialized_item["links"] = item_links
            else:
                serialized_item.links = item_links

            serialized_items.append(serialized_item)

        links = [
            {
                "rel": "root",
                "type": "application/json",
                "href": base_url,
                "title": "Root Catalog",
            },
            {
                "rel": "parent",
                "type": "application/json",
                "href": f"{base_url}/catalogs/{catalog_id}/collections/{collection_id}",
                "title": "Collection",
            },
            {
                "rel": "self",
                "type": "application/json",
                "href": f"{base_url}/catalogs/{catalog_id}/collections/{collection_id}/items",
                "title": "Items",
            },
        ]

        if next_token:
            links.append(
                {
                    "rel": "next",
                    "type": "application/json",
                    "href": f"{base_url}/catalogs/{catalog_id}/collections/{collection_id}/items?{self._next_query(request, limit, next_token)}",
                }
            )

        # Filter links and convert items to dicts
        filtered_links = [self._link_to_dict(link) for link in links]
        items_dicts = [self._to_dict(item) for item in serialized_items]

        return JSONResponse(
            content={
                "type": "FeatureCollection",
                "features": items_dicts,
                "links": filtered_links,
                "numberMatched": total,
                "numberReturned": len(items_dicts),
            }
        )

    async def get_catalog_collection_item(
        self,
        catalog_id: str,
        collection_id: str,
        item_id: str,
        request: Request | None = None,
        **kwargs,
    ) -> Item | Response:
        """Get a specific item from a collection in a catalog."""
        # Validate catalog exists
        catalog = await self.database.find_catalog(catalog_id)
        if not catalog:
            raise NotFoundError(f"Catalog {catalog_id} not found")

        # Validate collection exists and belongs to this catalog
        collection_dict = await self.database.get_catalog_collection(
            catalog_id=catalog_id,
            collection_id=collection_id,
            request=request,
        )

        # Verify collection is in this catalog's parent_ids
        parent_ids = collection_dict.get("parent_ids", [])
        if catalog_id not in parent_ids:
            raise NotFoundError(
                f"Collection {collection_id} not linked to catalog {catalog_id}"
            )

        item_dict, version = await self.database.get_one_item_with_version(
            collection_id, item_id
        )
        # The same item and version as GET /collections/{collection_id}/items/{item_id}.
        record_etag(request, version)

        # Extract base URL as string for serializer
        base_url = self._get_base_url(request)

        # Create item with base_url for proper link generation
        item = self.item_serializer.db_to_stac(item_dict, base_url)

        # Create proper links for the item
        item_links = [
            {
                "rel": "self",
                "type": "application/geo+json",
                "href": f"{base_url}/catalogs/{catalog_id}/collections/{collection_id}/items/{item_id}",
                "title": "Item",
            },
            {
                "rel": "parent",
                "type": "application/json",
                "href": f"{base_url}/catalogs/{catalog_id}/collections/{collection_id}",
                "title": "Collection",
            },
            {
                "rel": "collection",
                "type": "application/json",
                "href": f"{base_url}/collections/{collection_id}",
                "title": "Collection",
            },
            {
                "rel": "root",
                "type": "application/json",
                "href": base_url,
                "title": "Root Catalog",
            },
        ]

        # Add any existing links that aren't self/parent/collection/root
        existing_links = None
        if isinstance(item, dict):
            existing_links = item.get("links", [])
        elif hasattr(item, "links"):
            existing_links = item.links

        if existing_links:
            for link in existing_links:
                link_dict = self._link_to_dict(link)
                # Skip standard links and links without href
                if link_dict.get("rel") not in (
                    "self",
                    "parent",
                    "collection",
                    "root",
                ) and link_dict.get("href"):
                    item_links.append(link_dict)

        # Update links in the item (handle both dict and object)
        if isinstance(item, dict):
            item["links"] = item_links
        else:
            item.links = item_links

        item_dict_out = self._to_dict(item)
        item_dict_out["links"] = [
            self._link_to_dict(link) for link in item_dict_out.get("links", [])
        ]
        return JSONResponse(content=item_dict_out)

    async def get_catalog_children(
        self,
        catalog_id: str,
        limit: int | None = None,
        token: str | None = None,
        type: Literal["Catalog", "Collection"] | None = None,
        request: Request | None = None,
        filter_expr: str | None = None,
        filter_lang: str | None = None,
        **kwargs,
    ) -> Children | Response:
        """Get all children (Catalogs and Collections) of a specific catalog."""
        # Validate catalog exists
        catalog = await self.database.find_catalog(catalog_id)
        if not catalog:
            raise NotFoundError(f"Catalog {catalog_id} not found")

        limit = limit or 10
        (
            children_list,
            total_hits,
            next_token,
        ) = await self.database.get_catalog_children(
            catalog_id=catalog_id,
            limit=limit,
            token=token,
            request=request,
            resource_type=type,
            filter=_parse_cql2_filter(filter_expr, filter_lang),
        )

        children = []
        for child in children_list:
            if child.get("type") == "Catalog":
                children.append(
                    self.catalog_serializer.db_to_stac(
                        child, request, extensions=self._extension_names
                    )
                )
            else:
                children.append(
                    self.collection_serializer.db_to_stac_in_catalog(
                        child,
                        request,
                        catalog_id=catalog_id,
                        extensions=self._extension_names,
                    )
                )

        base_url = self._get_base_url(request)
        links = [
            {
                "rel": "root",
                "type": "application/json",
                "href": base_url,
                "title": "Root Catalog",
            },
            {
                "rel": "parent",
                "type": "application/json",
                "href": f"{base_url}/catalogs/{catalog_id}",
                "title": "Parent Catalog",
            },
            {
                "rel": "self",
                "type": "application/json",
                "href": f"{base_url}/catalogs/{catalog_id}/children",
                "title": "Children",
            },
        ]

        if next_token:
            links.append(
                {
                    "rel": "next",
                    "type": "application/json",
                    "href": f"{base_url}/catalogs/{catalog_id}/children?{self._next_query(request, limit, next_token)}",
                }
            )

        # Filter links and convert children to dicts
        filtered_links = [self._link_to_dict(link) for link in links]
        children_dicts = [self._to_dict(child) for child in children]

        # Per STAC API - Children v1.0.0, every child entity MUST include
        # self, root, and parent link relations
        for child_dict, raw_child in zip(children_dicts, children_list):
            child_id = raw_child.get("id")
            if raw_child.get("type") == "Catalog":
                self_href = f"{base_url}/catalogs/{child_id}"
            else:
                self_href = f"{base_url}/catalogs/{catalog_id}/collections/{child_id}"

            child_links = [
                link
                for link in child_dict.get("links", [])
                if link.get("rel") not in ("self", "root", "parent")
            ]
            child_dict["links"] = [
                self._link_to_dict(link)
                for link in [
                    {
                        "rel": "self",
                        "type": "application/json",
                        "href": self_href,
                    },
                    {
                        "rel": "parent",
                        "type": "application/json",
                        "href": f"{base_url}/catalogs/{catalog_id}",
                        "title": "Parent Catalog",
                    },
                    {
                        "rel": "root",
                        "type": "application/json",
                        "href": base_url,
                        "title": "Root Catalog",
                    },
                    *child_links,
                ]
            ]

        return JSONResponse(
            content={
                "children": children_dicts,
                "links": filtered_links,
                "numberMatched": total_hits,
                "numberReturned": len(children_dicts),
            }
        )

    async def get_catalog_conformance(
        self, catalog_id: str, request: Request | None = None, **kwargs
    ) -> dict | Response:
        """Get conformance classes specific to this sub-catalog.

        SFEOS always enables the scoped search extension alongside the
        catalogs extension, so its conformance classes are advertised here.
        The transaction class is not: the catalogs extension merges in the
        conformance classes of registered catalog extensions via
        ``app.state.catalogs_conformance_classes``, and the transaction
        extension is only registered when transactions are enabled.

        Filter and sort classes come from the extensions the scoped routes
        use.
        """
        await self.database.find_catalog(catalog_id)
        return {
            "conformsTo": [
                "https://api.stacspec.org/v1.0.0/core",
                "https://api.stacspec.org/v1.0.0/multi-tenant-catalogs",
                "https://api.stacspec.org/v1.0.0/multi-tenant-catalogs/search",
                "https://api.stacspec.org/v1.0.0/children",
                "https://api.stacspec.org/v1.0.0/children#type-filter",
                "https://api.stacspec.org/v1.0.0/item-search",
                *self.extension_conformance_classes,
            ]
        }

    async def get_catalog_queryables(
        self, catalog_id: str, request: Request | None = None, **kwargs
    ) -> dict | Response:
        """Get queryable fields available for filtering in this sub-catalog."""
        await self.database.find_catalog(catalog_id)
        # Delegate to database for queryables
        return await self.database.get_queryables_mapping(collection_id="*")

    async def unlink_sub_catalog(
        self,
        catalog_id: str,
        sub_catalog_id: str,
        request: Request | None = None,
        **kwargs,
    ) -> None:
        """Unlink a sub-catalog from its parent."""
        await self.database.find_catalog(catalog_id)

        try:
            await self.database.update_parent_ids(
                sub_catalog_id, "Catalog", catalog_id, add=False, refresh=True
            )
        except NotFoundError:
            raise
        except Exception as e:
            logger.error(
                f"Error unlinking sub-catalog {sub_catalog_id} from catalog {catalog_id}: {e}",
                exc_info=True,
            )
            raise

    async def get_all_descendant_collections(
        self, catalog_id: str, request: Request | None = None, **kwargs
    ) -> List[str]:
        """BFS DAG crawl to find all descendant collections using parent_ids field.

        Args:
            catalog_id: The root catalog ID to start traversal from.
            request: FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            List of all descendant collection IDs.

        Raises:
            NotFoundError: If the catalog does not exist.
        """
        # Validate that the catalog exists
        try:
            await self.database.find_catalog(catalog_id)
        except NotFoundError:
            raise

        visited_catalogs: Set[str] = {catalog_id}
        queue: List[str] = [catalog_id]
        descendant_collections: Set[str] = set()

        # SFEOS uses the collections index for both catalogs and collections (configurable via STAC_COLLECTIONS_INDEX)
        index_name = COLLECTIONS_INDEX

        while queue:
            # We can fetch both Sub-Catalogs AND Collections in a single query!
            query = {
                "query": {"terms": {"parent_ids": queue}},
                "_source": ["id", "type"],
                "size": 10000,
            }
            try:
                resp = await self.database.client.search(index=index_name, body=query)
                hits = resp.get("hits", {}).get("hits", [])

                if len(hits) == 10000:
                    logger.warning(
                        "DAG traversal hit 10k result limit. Some descendants may be truncated."
                    )

                next_queue = []
                for hit in hits:
                    source = hit.get("_source", {})
                    doc_id = source.get("id")
                    # Differentiate between Catalog and Collection
                    doc_type = source.get("type", "Collection")

                    if doc_type == "Catalog":
                        if doc_id not in visited_catalogs:
                            visited_catalogs.add(doc_id)
                            next_queue.append(doc_id)
                    else:
                        descendant_collections.add(doc_id)

                queue = next_queue

            except Exception as e:
                logger.error(
                    f"Error fetching descendants for queue {queue}: {e}", exc_info=True
                )
                raise HTTPException(
                    status_code=500,
                    detail="Failed to resolve descendant collections for catalog search.",
                ) from e

        return list(descendant_collections)

    def _scoped_aggregation_links(
        self, catalog_id: str, request: Request | None, endpoint: str
    ) -> list[dict[str, Any]]:
        """Build the root and self links of a catalog-scoped aggregation response."""
        base_url = self._get_base_url(request)
        return [
            {"rel": "root", "type": "application/json", "href": f"{base_url}/"},
            {
                "rel": "self",
                "type": "application/json",
                "href": f"{base_url}/catalogs/{catalog_id}/{endpoint}",
            },
        ]

    def _empty_scoped_aggregation(
        self,
        requested_aggregations: list[str],
        catalog_id: str,
        request: Request | None,
        endpoint: str,
    ) -> AggregationCollection:
        """Return an empty aggregation collection without querying the index after ensuring requested aggregations are valid."""
        self.aggregation_client.ensure_aggregations_requested(requested_aggregations)
        self.aggregation_client.ensure_aggregations_supported(
            requested=requested_aggregations,
            supported_aggregations=self.aggregation_client.ALL_AGGREGATIONS,
        )
        aggregations: list[Aggregation] = self.aggregation_client.format_aggregations(
            result_aggs={},
            requested=requested_aggregations,
            aggregations=self.aggregation_client.ALL_AGGREGATIONS,
        )

        return AggregationCollection(
            type="AggregationCollection",
            aggregations=aggregations,
            links=self._scoped_aggregation_links(catalog_id, request, endpoint),
        )

    async def _resolve_aggregation_scope(
        self,
        catalog_id: str,
        collections: list[str] | None,
        request: Request | None,
    ) -> list[str]:
        """Intersect requested collections with the catalog scope.

        Args:
            catalog_id: The catalog ID defining the scope.
            collections: Requested collection IDs, or None for the full scope.
            request: FastAPI request object.

        Returns:
            List of collection IDs within the catalog scope.

        Raises:
            HTTPException: If requested collections are outside catalog scope.
        """
        allowed_collections = await self.get_all_descendant_collections(
            catalog_id, request
        )
        if not collections:
            return allowed_collections
        allowed = set(allowed_collections)
        intersected = list(dict.fromkeys(c for c in collections if c in allowed))
        if not intersected:
            raise HTTPException(
                status_code=403,
                detail="Requested collections are outside the scope of this catalog.",
            )
        return intersected

    async def catalog_aggregations_get(
        self,
        catalog_id: str,
        request: Request | None = None,
        **kwargs,
    ) -> dict[str, Any]:
        """Get the aggregation schema for a catalog.

        Args:
            catalog_id: The catalog ID to get the aggregation schema for.
            request: FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            Aggregation schema with catalog-scoped links.
        """
        await self.database.find_catalog(catalog_id)
        result = await self.aggregation_client.get_aggregations(request=request)
        result["links"] = self._scoped_aggregation_links(
            catalog_id, request, "aggregations"
        )
        return result

    async def catalog_aggregate_get(
        self,
        catalog_id: str,
        collections: list[str] | None = None,
        request: Request | None = None,
        **kwargs,
    ) -> AggregationCollection:
        """Aggregate items across a catalog scope using GET parameters.

        Args:
            catalog_id: The catalog ID to aggregate within.
            collections: List of collection IDs to aggregate within.
            request: FastAPI request object.
            **kwargs: Aggregation parameters from GET query string.

        Returns:
            AggregationCollection with catalog-scoped links.

        Raises:
            HTTPException: If requested collections are outside catalog scope.
        """
        collections_scope = await self._resolve_aggregation_scope(
            catalog_id, collections, request
        )
        if not collections_scope:
            requested_aggregations = kwargs.get("aggregations")
            return self._empty_scoped_aggregation(
                requested_aggregations, catalog_id, request, "aggregate"
            )

        result = await self.aggregation_client.aggregate(
            collections=collections_scope, request=request, **kwargs
        )
        result["links"] = self._scoped_aggregation_links(
            catalog_id, request, "aggregate"
        )
        return result

    async def catalog_aggregate_post(
        self,
        catalog_id: str,
        aggregate_request: Any,
        request: Request | None = None,
        **kwargs,
    ) -> AggregationCollection:
        """Aggregate items across a catalog scope using a POST body.

        Args:
            catalog_id: The catalog ID to aggregate within.
            aggregate_request: The aggregation request parameters.
            request: FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            AggregationCollection with catalog-scoped links.

        Raises:
            HTTPException: If requested collections are outside catalog scope.
        """
        collections_scope = await self._resolve_aggregation_scope(
            catalog_id, aggregate_request.collections, request
        )
        if not collections_scope:
            return self._empty_scoped_aggregation(
                aggregate_request.aggregations, catalog_id, request, "aggregate"
            )

        aggregate_request.collections = collections_scope
        result = await self.aggregation_client.aggregate(
            aggregate_request=aggregate_request, request=request, **kwargs
        )
        result["links"] = self._scoped_aggregation_links(
            catalog_id, request, "aggregate"
        )
        return result

    async def catalog_search_post(
        self,
        catalog_id: str,
        search_request: BaseSearchPostRequest,
        request: Request | None = None,
        **kwargs,
    ) -> ItemCollection | Response:
        """Search items within a catalog and its descendants.

        Args:
            catalog_id: The catalog ID to search within.
            search_request: The search request parameters.
            request: FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            ItemCollection with matching items.

        Raises:
            HTTPException: If requested collections are outside catalog scope.
        """
        # Get all descendant collections for this catalog
        allowed_collections = await self.get_all_descendant_collections(
            catalog_id, request
        )

        # Intersect requested collections with allowed collections
        if search_request.collections:
            intersected = list(
                set(search_request.collections) & set(allowed_collections)
            )
            # If the user asked for specific collections but NONE of them are in this catalog's scope
            if not intersected:
                raise HTTPException(
                    status_code=403,
                    detail="Requested collections are outside the scope of this catalog.",
                )
            search_request.collections = intersected
        else:
            # No specific collections requested, bound it to all descendant
            # collections; an empty list still returns empty results while
            # running the core search's validation (#935)
            search_request.collections = allowed_collections

        # Hand off to core search logic
        if self.core_client:
            return await self.core_client.post_search(
                search_request=search_request, request=request, **kwargs
            )
        else:
            raise HTTPException(
                status_code=500,
                detail="Catalog search is not configured (missing core_client).",
            )

    async def catalog_search_get(
        self,
        catalog_id: str,
        collections: List[str] | None = None,
        ids: List[str] | None = None,
        bbox: List[float] | None = None,
        intersects: str | None = None,
        datetime: str | None = None,
        limit: int | None = None,
        token: str | None = None,
        request: Request | None = None,
        **kwargs,
    ) -> ItemCollection | Response:
        """Search items within a catalog using GET parameters.

        Args:
            catalog_id: The catalog ID to search within.
            collections: List of collection IDs to search within.
            ids: List of item IDs to search for.
            bbox: Bounding box to search within.
            intersects: GeoJSON geometry to search within.
            datetime: Datetime range to search within.
            limit: Maximum number of results to return.
            token: Pagination token.
            request: FastAPI request object.
            **kwargs: Search parameters from GET query string (contains extensions like 'filter').

        Returns:
            ItemCollection with matching items.
        """
        # 1. Get all descendant collections for this catalog
        allowed_collections = await self.get_all_descendant_collections(
            catalog_id, request
        )

        # 2. Intersect requested collections with allowed collections
        if collections:
            intersected = list(set(collections) & set(allowed_collections))
            if not intersected:
                raise HTTPException(
                    status_code=403,
                    detail="Requested collections are outside the scope of this catalog.",
                )
            collections = intersected
        else:
            # No specific collections requested, bound it to the catalog's scope
            collections = allowed_collections

        # 3. Delegate to the core client's GET search logic natively!
        # Base arguments are passed explicitly.
        # Extensions (like 'filter', 'sortby', 'fields') live in **kwargs and are passed implicitly!
        if self.core_client:
            return await self.core_client.get_search(
                collections=collections,
                ids=ids,
                bbox=bbox,
                intersects=intersects,
                datetime=datetime,
                limit=limit,
                token=token,
                request=request,
                **kwargs,
            )
        else:
            raise HTTPException(
                status_code=500,
                detail="Catalog search is not configured (missing core_client).",
            )
