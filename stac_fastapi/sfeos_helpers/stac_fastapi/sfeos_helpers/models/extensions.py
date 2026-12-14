"""Extension assembly helpers for SFEOS backends."""

import logging
import os
from dataclasses import dataclass, field
from functools import cached_property
from typing import Any

from stac_fastapi.api.models import (
    GeoJSONResponse,
    create_get_request_model,
    create_post_request_model,
    create_request_model,
)
from stac_fastapi.core.core import (
    BulkTransactionsClient,
    CoreClient,
    TransactionsClient,
)
from stac_fastapi.core.extensions import QueryExtension
from stac_fastapi.core.extensions.aggregation import (
    EsAggregationExtensionGetRequest,
    EsAggregationExtensionGetRequestBase,
    EsAggregationExtensionPostRequest,
)
from stac_fastapi.core.extensions.collections_search import (
    CollectionsSearchEndpointExtension,
)
from stac_fastapi.core.extensions.fields import FieldsExtension
from stac_fastapi.core.utilities import get_bool_env
from stac_fastapi.extensions import (
    AggregationExtension,
    BulkTransactionExtension,
    CollectionSearchExtension,
    CollectionSearchFilterExtension,
    FilterExtension,
    FreeTextExtension,
    TokenPaginationExtension,
    TransactionExtension,
)
from stac_fastapi.extensions.collection_search import CollectionSearchConformanceClasses
from stac_fastapi.extensions.collection_search.request import (
    BaseCollectionSearchGetRequest,
)
from stac_fastapi.extensions.fields import FieldsConformanceClasses
from stac_fastapi.extensions.filter import FilterConformanceClasses
from stac_fastapi.extensions.free_text import FreeTextConformanceClasses
from stac_fastapi.extensions.query import QueryConformanceClasses
from stac_fastapi.extensions.sort import (
    CollectionSearchSortExtension,
    ItemCollectionSortExtension,
    SearchSortExtension,
    SortExtension,
)
from stac_fastapi.extensions.sort.sort import SORTABLES_CONFORMANCE_URIS
from stac_fastapi.sfeos_helpers.aggregation import EsAsyncBaseAggregationClient
from stac_fastapi.sfeos_helpers.filter import EsAsyncBaseFiltersClient
from stac_fastapi.sfeos_helpers.sort import EsAsyncBaseSortablesClient
from stac_fastapi.sfeos_helpers.sort.request import SortExtensionPostRequest
from stac_fastapi.types.extension import ApiExtension

logger = logging.getLogger(__name__)

CATALOGS_COLLECTION_SEARCH_MARKER = (
    "https://api.stacspec.org/v1.0.0/multi-tenant-catalogs#collection-search"
)


def get_default_extensions_map(
    key: str | None,
    database_logic: Any,
    session: Any,
    settings: Any,
) -> dict[str, dict[str, ApiExtension]] | dict[str, ApiExtension]:
    """Generate fresh default extensions per instance to avoid global mutations.

    Builds every map in a single call so extensions shared between maps (the
    filter and sortables clients/extensions) are the same instances. When
    `key` is given, returns just that endpoint's map, as before.
    """
    filter_extension = FilterExtension(
        client=EsAsyncBaseFiltersClient(database=database_logic, settings=settings)
    )
    filter_extension.conformance_classes.append(
        FilterConformanceClasses.ADVANCED_COMPARISON_OPERATORS
    )

    fields_extension = FieldsExtension()
    fields_extension.conformance_classes.append(FieldsConformanceClasses.ITEMS)

    sortables_client = EsAsyncBaseSortablesClient(
        database=database_logic, settings=settings
    )

    search_sort = SearchSortExtension(client=sortables_client)
    collection_search_sort = CollectionSearchSortExtension(client=sortables_client)
    item_collection_sort = ItemCollectionSortExtension(client=sortables_client)
    for sort_extension in (
        search_sort,
        collection_search_sort,
        item_collection_sort,
    ):
        sort_extension.POST = SortExtensionPostRequest

    DEFAULT_EXTENSIONS = {
        "search_map": {
            "fields": fields_extension,
            "query": QueryExtension(),
            "sort": search_sort,
            "pagination": TokenPaginationExtension(),
            "filter": filter_extension,
            "free_text": FreeTextExtension(
                conformance_classes=[FreeTextConformanceClasses.SEARCH],
            ),
        },
        "collection_search_map": {
            "query": QueryExtension(
                conformance_classes=[QueryConformanceClasses.COLLECTIONS]
            ),
            "sort": collection_search_sort,
            "fields": FieldsExtension(
                conformance_classes=[FieldsConformanceClasses.COLLECTIONS]
            ),
            "filter": CollectionSearchFilterExtension(
                conformance_classes=[FilterConformanceClasses.COLLECTIONS]
            ),
            "free_text": FreeTextExtension(
                conformance_classes=[FreeTextConformanceClasses.COLLECTIONS]
            ),
        },
        "item_collection_map": {
            "sort": item_collection_sort,
            "query": QueryExtension(
                conformance_classes=[QueryConformanceClasses.ITEMS]
            ),
            "filter": filter_extension,
            "fields": FieldsExtension(
                conformance_classes=[FieldsConformanceClasses.ITEMS]
            ),
            "free_text": FreeTextExtension(
                conformance_classes=[FreeTextConformanceClasses.ITEMS]
            ),
        },
    }
    if key is None:
        return DEFAULT_EXTENSIONS
    return DEFAULT_EXTENSIONS.get(key) or {}


@dataclass
class Extensions:
    """Build and expose API extensions based on runtime settings and flags."""

    settings: Any
    database_logic: Any
    session: Any

    search_map: dict[str, ApiExtension] = field(default_factory=dict)
    collection_search_map: dict[str, ApiExtension] = field(default_factory=dict)
    item_collection_map: dict[str, ApiExtension] = field(default_factory=dict)
    extra_map: dict[str, ApiExtension] = field(default_factory=dict)

    def __post_init__(self):
        """Merge fresh defaults with user-provided overrides exactly once."""
        defaults = get_default_extensions_map(
            None,
            database_logic=self.database_logic,
            session=self.session,
            settings=self.settings,
        )
        for key in [
            "search_map",
            "collection_search_map",
            "item_collection_map",
            "extra_map",
        ]:
            merged = {**defaults.get(key, {}), **getattr(self, key)}
            setattr(self, key, merged)

    def _flag(self, attr_name: str, env_name: str, default: bool) -> bool:
        """Read feature flags from settings first, then env vars for compatibility."""
        value = getattr(self.settings, attr_name, None)
        if value is not None:
            return bool(value)
        return get_bool_env(env_name, default=default)

    @property
    def transactions_enabled(self) -> bool:
        """Whether transaction extensions should be enabled."""
        return self._flag(
            "enable_transactions_extensions", "ENABLE_TRANSACTIONS_EXTENSIONS", True
        )

    @property
    def collections_search_enabled(self) -> bool:
        """Whether collection-search extension routes should be enabled."""
        return self._flag(
            "enable_collections_search", "ENABLE_COLLECTIONS_SEARCH", True
        )

    @property
    def collections_search_route_enabled(self) -> bool:
        """Whether the dedicated collections-search endpoint should be enabled."""
        return self._flag(
            "enable_collections_search_route", "ENABLE_COLLECTIONS_SEARCH_ROUTE", False
        )

    @property
    def catalogs_enabled(self) -> bool:
        """Whether multi-tenant catalogs extension routes should be enabled."""
        return self._flag("enable_catalogs_route", "ENABLE_CATALOGS_ROUTE", False)

    @property
    def hide_alternate_parents(self) -> bool:
        """Whether alternate parent links should be hidden in catalog responses."""
        return self._flag("hide_alternate_parents", "HIDE_ALTERNATE_PARENTS", False)

    def get_enabled_extensions(self, key: str) -> list[ApiExtension]:
        """Return the enabled extensions for the named endpoint mapping."""
        extensions_map = getattr(self, f"{key}_map")
        enabled_extensions_keys = getattr(self.settings, "enabled_extensions", None)

        if enabled_extensions_keys is None:
            return list(extensions_map.values())
        else:
            return [
                extension
                for k, extension in extensions_map.items()
                if k in enabled_extensions_keys
            ]

    @cached_property
    def _aggregation_client(self) -> EsAsyncBaseAggregationClient:
        return EsAsyncBaseAggregationClient(
            database=self.database_logic,
            session=self.session,
            settings=self.settings,
        )

    @property
    def aggregation(self) -> list[ApiExtension]:
        """Return the aggregation extension."""
        aggregation_extension = AggregationExtension(
            client=self._aggregation_client,
        )
        aggregation_extension.POST = EsAggregationExtensionPostRequest
        aggregation_extension.GET = EsAggregationExtensionGetRequest
        return [aggregation_extension]

    @property
    def search(self) -> list[ApiExtension]:
        """Return the complete item search extension set."""
        return [*self.transaction, *self.get_enabled_extensions("search")]

    @property
    def item_collection(self) -> list[ApiExtension]:
        """Return the item collection extensions."""
        return self.get_enabled_extensions("item_collection")

    @property
    def extra(self) -> list[ApiExtension]:
        """Return custom user-provided out-of-tree extensions."""
        return self.get_enabled_extensions("extra")

    @property
    def transaction(self) -> list[ApiExtension]:
        """Return transaction extensions when enabled."""
        if not self.transactions_enabled:
            return []

        return [
            TransactionExtension(
                client=TransactionsClient(
                    database=self.database_logic,
                    session=self.session,
                    settings=self.settings,
                ),
                settings=self.settings,
            ),
            BulkTransactionExtension(
                client=BulkTransactionsClient(
                    database=self.database_logic,
                    session=self.session,
                    settings=self.settings,
                )
            ),
        ]

    @property
    def collection_search_extension(self) -> CollectionSearchExtension | None:
        """Return the collection search extension when enabled."""
        collections_search = self.collections_search_enabled
        collections_route = self.collections_search_route_enabled

        if not (collections_search or collections_route):
            return None
        return CollectionSearchExtension.from_extensions(
            self.get_enabled_extensions("collection_search")
        )

    @property
    def collection_search_post_request_model(self) -> Any | None:
        """Return the collection search POST request model when enabled."""
        collections_search = self.collections_search_enabled
        collections_route = self.collections_search_route_enabled

        if not (collections_search or collections_route):
            return None
        return create_post_request_model(
            self.get_enabled_extensions("collection_search")
        )

    @property
    def collections_get_request_model(self) -> Any | None:
        """Return the collections GET request model when available."""
        if self.collection_search_extension is None:
            return None
        return self.collection_search_extension.GET

    @property
    def collection_search(self) -> list[ApiExtension]:
        """Return the collection search extension set when enabled.

        Note: We only return the GET handler (CollectionSearchExtension).
        POST /collections is exclusively handled by TransactionExtension
        when transactions are enabled. This prevents route conflicts and
        ensures POST /collections is only available for creating collections.
        """
        if not self.collections_search_enabled:
            return []

        ext = self.collection_search_extension

        if ext is None:
            return []

        # Only return the GET handler, not the POST handler
        # POST /collections is exclusively for TransactionExtension
        return [ext]

    @property
    def collections_search_route(self) -> list[ApiExtension]:
        """Return the collections search route extension when enabled."""
        if not self.collections_search_route_enabled:
            return []

        get_model = self.collections_get_request_model
        post_model = self.collection_search_post_request_model

        if get_model is None or post_model is None:
            return []

        # Dynamically build conformance classes from enabled extensions
        conformance = ["https://api.stacspec.org/v1.0.0-rc.1/collection-search"]
        for ext in self.get_enabled_extensions("collection_search"):
            conformance.extend(ext.conformance_classes)

        return [
            CollectionsSearchEndpointExtension(
                client=CoreClient(
                    database=self.database_logic,
                    session=self.session,
                    post_request_model=post_model,
                    landing_page_id=os.getenv(
                        "STAC_FASTAPI_LANDING_PAGE_ID", "stac-fastapi"
                    ),
                ),
                settings=self.settings,
                GET=get_model,
                POST=post_model,
                conformance_classes=conformance,
            )
        ]

    @property
    def catalogs(self) -> list[ApiExtension]:
        """Return catalog extensions when the catalogs route is enabled."""
        if not self.catalogs_enabled:
            return []

        try:
            from stac_fastapi_catalogs_extension import (
                CATALOGS_AGGREGATION_CONFORMANCE,
                CATALOGS_CORE_CONFORMANCE,
                CATALOGS_SEARCH_CONFORMANCE,
                CatalogsAggregationExtension,
                CatalogsExtension,
                CatalogsSearchExtension,
                CatalogsTransactionExtension,
            )
            from stac_fastapi_catalogs_extension.types import (
                CatalogChildrenRequest,
                CatalogCollectionItemsRequest,
                CatalogCollectionsRequest,
                CatalogsGetRequest,
                SubCatalogsRequest,
            )

            from stac_fastapi.core.catalogs_client import CatalogsClient
        except ImportError as exc:
            logger.warning(
                "ENABLE_CATALOGS_ROUTE is true, but stac_fastapi_catalogs_extension "
                "is not installed. Please install with: "
                "pip install stac-fastapi-core[catalogs]. Error: %s",
                exc,
            )
            return []

        search_post_request_model = create_post_request_model(self.search)
        core_client = CoreClient(
            database=self.database_logic,
            session=self.session,
            extensions=self.search,
            post_request_model=search_post_request_model,
            landing_page_id=os.getenv("STAC_FASTAPI_LANDING_PAGE_ID", "stac-fastapi"),
        )
        hide_parents = self._flag(
            "hide_alternate_parents", "HIDE_ALTERNATE_PARENTS", False
        )

        # The listing routes take the same `filter` parameters as the routes they
        # mirror: the collections filter for catalogs and collections, the item
        # filter for items.
        collection_filter = [
            ext
            for ext in self.get_enabled_extensions("collection_search")
            if isinstance(ext, CollectionSearchFilterExtension)
        ]
        item_filter = [
            ext
            for ext in self.get_enabled_extensions("item_collection")
            if isinstance(ext, FilterExtension)
        ]

        def with_filter(base_model: Any, extensions: list[ApiExtension]) -> Any:
            if not extensions:
                return base_model
            return create_request_model(
                model_name=f"{base_model.__name__}WithFilter",
                base_model=base_model,
                extensions=extensions,
                request_type="GET",
            )

        # No Query or pagination extensions: the route pages with token and has
        # no `query` parameter, like the collection-search listing it mirrors.
        enabled_keys = getattr(self.settings, "enabled_extensions", None)
        catalog_collections_extensions = [
            extension
            for key, extension in self.collection_search_map.items()
            if key in ("fields", "sort", "free_text", "filter")
            and (enabled_keys is None or key in enabled_keys)
        ]
        # The marker binds the scoped listing to the root's Collection Search
        # class. Only GET /collections with collection search on registers it
        # (the rc.1 base plus simple-query), so route-only mode gets no marker.
        # The library's CATALOGS_COLLECTION_SEARCH_CONFORMANCE is not used: it
        # would add a second, v1.0.0 base class next to rc.1.
        is_scoped_collection_search = self.collections_search_enabled
        scoped_collection_search_classes = (
            [
                CATALOGS_COLLECTION_SEARCH_MARKER,
                CollectionSearchConformanceClasses.COLLECTIONSEARCH.value,
                CollectionSearchConformanceClasses.BASIS.value,
                *(
                    uri
                    for ext in catalog_collections_extensions
                    for uri in ext.conformance_classes
                ),
            ]
            if is_scoped_collection_search
            else []
        )
        # Scoped search, scoped collections and scoped items accept these, so
        # sub-catalog conformance declares them. The scoped listing links the
        # global /collections-sortables, so collection-search#sortables comes
        # only with the marker; item and features sortables have no scoped route.
        scoped_conformance_classes = list(
            dict.fromkeys(
                [
                    *(
                        uri
                        for ext in [
                            *self.search,
                            *catalog_collections_extensions,
                            *item_filter,
                        ]
                        if isinstance(ext, (FilterExtension, SortExtension))
                        for uri in ext.conformance_classes
                        if uri not in SORTABLES_CONFORMANCE_URIS
                    ),
                    *scoped_collection_search_classes,
                ]
            )
        )
        catalogs_client = CatalogsClient(
            database=self.database_logic,
            core_client=core_client,
            transactions_client=TransactionsClient(
                database=self.database_logic,
                session=self.session,
                settings=self.settings,
            ),
            extension_conformance_classes=scoped_conformance_classes,
            aggregation_client=self._aggregation_client,
        )

        # bbox and datetime come with the base Collection Search class, so they
        # are bound exactly when GET /collections binds them.
        catalog_collections_get_request_model = create_request_model(
            model_name="CatalogCollectionsRequestWithParams",
            base_model=CatalogCollectionsRequest,
            extensions=catalog_collections_extensions,
            mixins=(
                [BaseCollectionSearchGetRequest]
                if self.collection_search_extension is not None
                else None
            ),
            request_type="GET",
        )

        extensions: list[ApiExtension] = [
            CatalogsExtension(
                client=catalogs_client,
                settings=self.settings.model_dump(),
                conformance_classes=[
                    *CATALOGS_CORE_CONFORMANCE,
                    *(
                        [CATALOGS_COLLECTION_SEARCH_MARKER]
                        if is_scoped_collection_search
                        else []
                    ),
                ],
                hide_alternate_parents=hide_parents,
                catalogs_get_request_model=with_filter(
                    CatalogsGetRequest, collection_filter
                ),
                catalog_collections_get_request_model=catalog_collections_get_request_model,
                sub_catalogs_get_request_model=with_filter(
                    SubCatalogsRequest, collection_filter
                ),
                catalog_children_get_request_model=with_filter(
                    CatalogChildrenRequest, collection_filter
                ),
                catalog_collection_items_get_request_model=with_filter(
                    CatalogCollectionItemsRequest, item_filter
                ),
            ),
        ]
        if self.transactions_enabled:
            extensions.append(
                CatalogsTransactionExtension(
                    client=catalogs_client,
                    settings=self.settings.model_dump(),
                )
            )
        extensions.append(
            CatalogsSearchExtension(
                client=catalogs_client,
                search_get_request_model=create_get_request_model(self.search),
                search_post_request_model=search_post_request_model,
                conformance_classes=list(CATALOGS_SEARCH_CONFORMANCE),
                settings=self.settings.model_dump(),
                response_class=GeoJSONResponse,
            )
        )
        extensions.append(
            CatalogsAggregationExtension(
                client=catalogs_client,
                aggregate_get_request_model=EsAggregationExtensionGetRequestBase,
                aggregate_post_request_model=EsAggregationExtensionPostRequest,
                settings=self.settings.model_dump(),
                response_class=GeoJSONResponse,
                conformance_classes=CATALOGS_AGGREGATION_CONFORMANCE,
            )
        )
        return extensions
