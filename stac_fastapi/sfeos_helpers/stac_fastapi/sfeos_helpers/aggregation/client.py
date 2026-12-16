"""Client implementation for the STAC API Aggregation Extension."""

from typing import Any
from urllib.parse import unquote_plus, urljoin

import attr
import orjson
from fastapi import HTTPException, Path, Request
from pydantic import ValidationError
from stac_pydantic.shared import BBox
from typing_extensions import Annotated

from stac_fastapi.core.base_database_logic import BaseDatabaseLogic
from stac_fastapi.core.base_settings import ApiBaseSettings
from stac_fastapi.core.datetime_utils import format_datetime_range
from stac_fastapi.core.extensions.aggregation import EsAggregationExtensionPostRequest
from stac_fastapi.core.extensions.filter import (
    CQL2FilterError,
    check_cql2_literals,
    cql2_text_to_json,
)
from stac_fastapi.core.session import Session
from stac_fastapi.extensions.aggregation.client import AsyncBaseAggregationClient
from stac_fastapi.extensions.aggregation.types import Aggregation, AggregationCollection
from stac_fastapi.types.errors import NotFoundError
from stac_fastapi.types.rfc3339 import DateTimeType

from .format import frequency_agg, metric_agg


@attr.s
class EsAsyncBaseAggregationClient(AsyncBaseAggregationClient):
    """Defines a pattern for implementing the STAC aggregation extension with Elasticsearch/OpenSearch."""

    database: BaseDatabaseLogic = attr.ib()
    settings: ApiBaseSettings = attr.ib()
    session: Session = attr.ib(default=attr.Factory(Session.create_from_env))

    # Default aggregations to use if none are specified
    DEFAULT_AGGREGATIONS = [
        {"name": "total_count", "data_type": "integer"},
        {"name": "datetime_max", "data_type": "datetime"},
        {"name": "datetime_min", "data_type": "datetime"},
        {
            "name": "datetime_frequency",
            "data_type": "frequency_distribution",
            "frequency_distribution_data_type": "datetime",
        },
        {
            "name": "collection_frequency",
            "data_type": "frequency_distribution",
            "frequency_distribution_data_type": "string",
        },
        {
            "name": "geometry_geohash_grid_frequency",
            "data_type": "frequency_distribution",
            "frequency_distribution_data_type": "string",
        },
        {
            "name": "geometry_geotile_grid_frequency",
            "data_type": "frequency_distribution",
            "frequency_distribution_data_type": "string",
        },
    ]

    # Geo point aggregations
    GEO_POINT_AGGREGATIONS = [
        {
            "name": "grid_code_frequency",
            "data_type": "frequency_distribution",
            "frequency_distribution_data_type": "string",
        },
    ]

    # Every aggregation the backends can run (the keys of AGGREGATION_MAPPING, with
    # the data types the docs give them). The root ``/aggregations`` advertises this
    # list and the root ``/aggregate`` accepts any name in it, as the Aggregation
    # extension says; a collection's own list restricts its sub-resource routes.
    ALL_AGGREGATIONS = (
        DEFAULT_AGGREGATIONS
        + GEO_POINT_AGGREGATIONS
        + [
            {
                "name": "platform_frequency",
                "data_type": "frequency_distribution",
                "frequency_distribution_data_type": "string",
            },
            {
                "name": "cloud_cover_frequency",
                "data_type": "frequency_distribution",
                "frequency_distribution_data_type": "numeric",
            },
            {
                "name": "sun_elevation_frequency",
                "data_type": "frequency_distribution",
                "frequency_distribution_data_type": "numeric",
            },
            {
                "name": "sun_azimuth_frequency",
                "data_type": "frequency_distribution",
                "frequency_distribution_data_type": "numeric",
            },
            {
                "name": "off_nadir_frequency",
                "data_type": "frequency_distribution",
                "frequency_distribution_data_type": "numeric",
            },
            {
                "name": "centroid_geohash_grid_frequency",
                "data_type": "frequency_distribution",
                "frequency_distribution_data_type": "string",
            },
            {
                "name": "centroid_geohex_grid_frequency",
                "data_type": "frequency_distribution",
                "frequency_distribution_data_type": "string",
            },
            {
                "name": "centroid_geotile_grid_frequency",
                "data_type": "frequency_distribution",
                "frequency_distribution_data_type": "string",
            },
        ]
    )

    # Supported datetime intervals
    SUPPORTED_DATETIME_INTERVAL = [
        "year",
        "quarter",
        "month",
        "week",
        "day",
        "hour",
        "minute",
        "second",
    ]

    # Default datetime interval
    DEFAULT_DATETIME_INTERVAL = "month"

    # Maximum precision values
    MAX_GEOHASH_PRECISION = 12
    MAX_GEOHEX_PRECISION = 15
    MAX_GEOTILE_PRECISION = 29

    async def get_aggregations(
        self, collection_id: str | None = None, **kwargs
    ) -> dict[str, Any]:
        """Get the available aggregations for the root catalog or a collection defined in the STAC JSON.

        If no aggregations are defined, default aggregations are used.

        Args:
            collection_id: Optional collection ID to get aggregations for
            **kwargs: Additional keyword arguments

        Returns:
            dict[str, Any]: A dictionary containing the available aggregations
        """
        request: Request = kwargs.get("request")
        base_url = str(request.base_url) if request else ""
        links = [{"rel": "root", "type": "application/json", "href": base_url}]

        if collection_id is not None:
            collection_endpoint = urljoin(base_url, f"collections/{collection_id}")
            links.extend(
                [
                    {
                        "rel": "collection",
                        "type": "application/json",
                        "href": collection_endpoint,
                    },
                    {
                        "rel": "self",
                        "type": "application/json",
                        "href": urljoin(collection_endpoint + "/", "aggregations"),
                    },
                ]
            )
            if await self.database.check_collection_exists(collection_id) is None:
                collection = await self.database.find_collection(collection_id)
                aggregations = collection.get(
                    "aggregations", self.DEFAULT_AGGREGATIONS.copy()
                )
            else:
                raise IndexError(f"Collection {collection_id} does not exist")
        else:
            links.append(
                {
                    "rel": "self",
                    "type": "application/json",
                    "href": urljoin(base_url, "aggregations"),
                }
            )
            aggregations = self.ALL_AGGREGATIONS.copy()

        return {
            "type": "AggregationCollection",
            "aggregations": aggregations,
            "links": links,
        }

    def extract_precision(
        self, precision: int | None, min_value: int, max_value: int
    ) -> int:
        """Ensure that the aggregation precision value is within a valid range.

        Args:
            precision: The precision value to validate
            min_value: The minimum allowed precision value
            max_value: The maximum allowed precision value

        Returns:
            int: A validated precision value

        Raises:
            HTTPException: If the precision is outside the valid range
        """
        if precision is None:
            return min_value
        if precision < min_value or precision > max_value:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid precision value. Must be between {min_value} and {max_value}",
            )
        return precision

    def extract_date_histogram_interval(self, value: str | None) -> str:
        """Ensure that the interval for the date histogram is valid.

        If no value is provided, the default will be returned.

        Args:
            value: The interval value to validate

        Returns:
            str: A validated date histogram interval

        Raises:
            HTTPException: If the supplied value is not in the supported intervals
        """
        if value is not None:
            if value not in self.SUPPORTED_DATETIME_INTERVAL:
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid datetime interval. Must be one of {self.SUPPORTED_DATETIME_INTERVAL}",
                )
            else:
                return value
        else:
            return self.DEFAULT_DATETIME_INTERVAL

    def get_filter(self, filter, filter_lang):
        """Format the filter parameter in cql2-json or cql2-text.

        Args:
            filter: The filter expression
            filter_lang: The filter language (cql2-json or cql2-text)

        Returns:
            dict: A formatted filter expression

        Raises:
            HTTPException: If the filter language is not supported
        """
        if filter_lang == "cql2-text":
            try:
                return cql2_text_to_json(filter)
            except CQL2FilterError as e:
                raise HTTPException(
                    status_code=400, detail=f"Invalid filter parameter: {e}."
                )
        elif filter_lang == "cql2-json":
            if isinstance(filter, str):
                # Already percent-decoded by Starlette; decoding again would corrupt
                # CQL2 LIKE patterns like "%banks%" ("%ba" is a valid escape).
                try:
                    filter = orjson.loads(filter)
                except orjson.JSONDecodeError:
                    raise HTTPException(
                        status_code=400,
                        detail="Invalid filter parameter: expected valid CQL2 JSON.",
                    )
            try:
                check_cql2_literals(filter)
            except CQL2FilterError as e:
                raise HTTPException(
                    status_code=400, detail=f"Invalid filter parameter: {e}."
                )
            return filter
        else:
            raise HTTPException(
                status_code=400,
                detail=f"Unknown filter-lang: {filter_lang}. Only cql2-json or cql2-text are supported.",
            )

    def ensure_aggregations_requested(self, requested: list[str] | None) -> None:
        """Ensure that at least one aggregation is requested.

        Args:
            requested: The aggregation names requested by the client

        Raises:
            HTTPException: If no aggregation is requested
        """
        if requested is None or requested == []:
            raise HTTPException(
                status_code=400,
                detail="No 'aggregations' found. Use '/aggregations' to return available aggregations",
            )

    def ensure_aggregations_supported(
        self,
        requested: list[str],
        supported_aggregations: list[dict[str, Any]],
        collection_id: str | None = None,
    ) -> None:
        """Ensure that every requested aggregation is supported.

        Args:
            requested: The aggregation names requested by the client
            supported_aggregations: The aggregation definitions supported for this request
            collection_id: Optional collection ID the request is scoped to

        Raises:
            HTTPException: If a requested aggregation is not supported
        """
        supported_names = {x["name"] for x in supported_aggregations}
        for agg_name in requested:
            if agg_name not in supported_names:
                where = (
                    f"by collection {collection_id}"
                    if collection_id
                    else "at catalog level"
                )
                raise HTTPException(
                    status_code=400,
                    detail=f"Aggregation {agg_name} not supported {where}",
                )

    def format_aggregations(
        self,
        result_aggs: dict[str, Any],
        requested: list[str],
        aggregations: list[dict[str, Any]],
    ) -> list[Aggregation]:
        """Format the database results for the requested aggregations.

        Args:
            result_aggs: The aggregations section of the database response
            requested: The aggregation names requested by the client
            aggregations: The aggregation definitions to format, possibly with duplicates

        Returns:
            list[Aggregation]: The formatted aggregations
        """
        aggs: list[Aggregation] = []
        for agg in {frozenset(item.items()): item for item in aggregations}.values():
            if agg["name"] in requested:
                if agg["name"].endswith("_frequency"):
                    aggs.append(
                        frequency_agg(result_aggs, agg["name"], agg["data_type"])
                    )
                else:
                    aggs.append(metric_agg(result_aggs, agg["name"], agg["data_type"]))
        return aggs

    async def aggregate(
        self,
        aggregate_request: EsAggregationExtensionPostRequest | None = None,
        collection_id: Annotated[str, Path(description="Collection ID")] | None = None,
        collections: list[str] | None = [],
        datetime: DateTimeType | None = None,
        intersects: str | None = None,
        filter_lang: str | None = None,
        filter_expr: str | None = None,
        aggregations: str | None = None,
        ids: list[str] | None = None,
        bbox: BBox | None = None,
        centroid_geohash_grid_frequency_precision: int | None = None,
        centroid_geohex_grid_frequency_precision: int | None = None,
        centroid_geotile_grid_frequency_precision: int | None = None,
        geometry_geohash_grid_frequency_precision: int | None = None,
        geometry_geotile_grid_frequency_precision: int | None = None,
        datetime_frequency_interval: str | None = None,
        **kwargs,
    ) -> dict | Exception:
        """Get aggregations from the database."""
        request: Request = kwargs["request"]
        base_url = str(request.base_url)
        path = request.url.path
        search = self.database.make_search()

        if aggregate_request is None:

            base_args = {
                "collections": collections,
                "ids": ids,
                "bbox": bbox,
                "aggregations": aggregations,
                "centroid_geohash_grid_frequency_precision": centroid_geohash_grid_frequency_precision,
                "centroid_geohex_grid_frequency_precision": centroid_geohex_grid_frequency_precision,
                "centroid_geotile_grid_frequency_precision": centroid_geotile_grid_frequency_precision,
                "geometry_geohash_grid_frequency_precision": geometry_geohash_grid_frequency_precision,
                "geometry_geotile_grid_frequency_precision": geometry_geotile_grid_frequency_precision,
                "datetime_frequency_interval": datetime_frequency_interval,
            }

            if collection_id:
                collections = [str(collection_id)]

            if intersects:
                try:
                    base_args["intersects"] = orjson.loads(unquote_plus(intersects))
                except orjson.JSONDecodeError:
                    raise HTTPException(
                        status_code=400,
                        detail="Invalid intersects parameter: expected valid JSON.",
                    )

            if datetime:
                base_args["datetime"] = format_datetime_range(datetime)

            if filter_expr:
                base_args["filter"] = self.get_filter(filter_expr, filter_lang)
            try:
                aggregate_request = EsAggregationExtensionPostRequest(**base_args)
            except ValidationError:
                raise HTTPException(
                    status_code=400, detail="Invalid aggregation parameters."
                )
        else:
            # Workaround for optional path param in POST requests
            if "collections" in path:
                collection_id = path.split("/")[2]

            filter_lang = "cql2-json"
            if aggregate_request.filter_expr:
                aggregate_request.filter_expr = self.get_filter(
                    aggregate_request.filter_expr, filter_lang
                )

        if collection_id:
            if aggregate_request.collections:
                raise HTTPException(
                    status_code=400,
                    detail="Cannot query multiple collections when executing '/collections/<collection_id>/aggregate'. Use '/aggregate' and the collections field instead",
                )
            else:
                aggregate_request.collections = [collection_id]

        self.ensure_aggregations_requested(aggregate_request.aggregations)

        if aggregate_request.ids:
            search = self.database.apply_ids_filter(
                search=search, item_ids=aggregate_request.ids
            )

        if aggregate_request.datetime:
            search, datetime_search = self.database.apply_datetime_filter(
                search=search, datetime=aggregate_request.datetime
            )

        if aggregate_request.bbox:
            bbox = aggregate_request.bbox
            if len(bbox) == 6:
                bbox = [bbox[0], bbox[1], bbox[3], bbox[4]]

            search = self.database.apply_bbox_filter(search=search, bbox=bbox)

        if aggregate_request.intersects:
            search = self.database.apply_intersects_filter(
                search=search, intersects=aggregate_request.intersects
            )

        # The root ``/aggregate`` accepts any aggregation the server can run, even one
        # that applies to no item in the result (Aggregation extension). Only the
        # ``/collections/{collection_id}/aggregate`` routes are limited to what that
        # collection advertises.
        supported_aggregations = self.ALL_AGGREGATIONS
        if aggregate_request.collections:
            search = self.database.apply_collections_filter(
                search=search, collection_ids=aggregate_request.collections
            )
            for col in aggregate_request.collections:
                try:
                    aggregation_info = await self.get_aggregations(
                        collection_id=col, request=request
                    )
                except NotFoundError:
                    if collection_id:  # /collections/{collection_id}/aggregate
                        raise
                    # like /search, skip a missing collection; it has no index to search
                    collections = [c for c in collections if c != col]
                    continue
                if collection_id:  # /collections/{collection_id}/aggregate
                    supported_aggregations = (
                        aggregation_info["aggregations"] + self.DEFAULT_AGGREGATIONS
                    )
                else:
                    # a named collection may advertise an aggregation added to
                    # ``database.aggregation_mapping`` that the shared list lacks
                    known = {x["name"] for x in supported_aggregations}
                    supported_aggregations = supported_aggregations + [
                        x
                        for x in aggregation_info["aggregations"]
                        if x["name"] not in known
                    ]
        self.ensure_aggregations_supported(
            aggregate_request.aggregations, supported_aggregations, collection_id
        )

        def precision_if_sent(value, minimum, maximum):
            """Validate precision when the client sent one, None otherwise."""
            if value is None:
                return None
            return self.extract_precision(value, minimum, maximum)

        if aggregate_request.filter_expr:
            try:
                search, _ = await self.database.apply_cql2_filter(
                    search, aggregate_request.filter_expr
                )
            except Exception as e:
                raise HTTPException(
                    status_code=400, detail=f"Error with cql2 filter: {e}"
                )

        centroid_geohash_grid_precision = precision_if_sent(
            aggregate_request.centroid_geohash_grid_frequency_precision,
            1,
            self.MAX_GEOHASH_PRECISION,
        )

        centroid_geohex_grid_precision = precision_if_sent(
            aggregate_request.centroid_geohex_grid_frequency_precision,
            0,
            self.MAX_GEOHEX_PRECISION,
        )

        centroid_geotile_grid_precision = precision_if_sent(
            aggregate_request.centroid_geotile_grid_frequency_precision,
            0,
            self.MAX_GEOTILE_PRECISION,
        )

        geometry_geohash_grid_precision = precision_if_sent(
            aggregate_request.geometry_geohash_grid_frequency_precision,
            1,
            self.MAX_GEOHASH_PRECISION,
        )

        geometry_geotile_grid_precision = precision_if_sent(
            aggregate_request.geometry_geotile_grid_frequency_precision,
            0,
            self.MAX_GEOTILE_PRECISION,
        )

        datetime_frequency_interval = (
            self.extract_date_histogram_interval(
                aggregate_request.datetime_frequency_interval,
            )
            if aggregate_request.datetime_frequency_interval is not None
            else None
        )

        try:
            db_response = await self.database.aggregate(
                collections,
                aggregate_request.aggregations,
                search,
                centroid_geohash_grid_precision,
                centroid_geohex_grid_precision,
                centroid_geotile_grid_precision,
                geometry_geohash_grid_precision,
                geometry_geotile_grid_precision,
                datetime_frequency_interval,
                aggregate_request.datetime,
            )
        except Exception as error:
            if not isinstance(error, IndexError):
                raise error
        aggs: list[Aggregation] = []
        if db_response:
            aggs = self.format_aggregations(
                db_response.get("aggregations", {}),
                aggregate_request.aggregations,
                supported_aggregations + self.GEO_POINT_AGGREGATIONS,
            )
        links = [
            {"rel": "root", "type": "application/json", "href": base_url},
        ]

        if collection_id:
            collection_endpoint = urljoin(base_url, f"collections/{collection_id}")
            links.extend(
                [
                    {
                        "rel": "collection",
                        "type": "application/json",
                        "href": collection_endpoint,
                    },
                    {
                        "rel": "self",
                        "type": "application/json",
                        "href": urljoin(collection_endpoint + "/", "aggregate"),
                    },
                ]
            )
        else:
            links.append(
                {
                    "rel": "self",
                    "type": "application/json",
                    "href": urljoin(base_url, "aggregate"),
                }
            )
        results = AggregationCollection(
            type="AggregationCollection", aggregations=aggs, links=links
        )

        return results
