"""A module for managing queryable attributes."""

import asyncio
import logging
import os
import time
from typing import Any

from fastapi import HTTPException

from stac_fastapi.core.extensions.filter import DEFAULT_QUERYABLES

logger = logging.getLogger(__name__)


class QueryablesCache:
    """A thread-safe, time-based cache for queryable properties."""

    def __init__(self, database_logic: Any):
        """
        Initialize the QueryablesCache.

        Args:
            database_logic: An instance of a class with a `get_queryables_mapping` method.
        """
        self._db_logic = database_logic
        self._cache: dict[str, list[str]] = {}
        self._all_queryables: set[str] = set()
        self._last_updated: float = 0
        self._lock = asyncio.Lock()
        self.validation_enabled: bool = False
        self.cache_ttl: int = 1800  # How often to refresh cache (in seconds)
        self.reload_settings()

    def reload_settings(self):
        """Reload settings from environment variables."""
        self.validation_enabled = (
            os.getenv("VALIDATE_QUERYABLES", "false").lower() == "true"
        )
        self.cache_ttl = int(os.getenv("QUERYABLES_CACHE_TTL", "1800"))

    async def _update_cache(self):
        """Update the cache with the latest queryables from the database."""
        if not self.validation_enabled:
            return

        async with self._lock:
            if (time.time() - self._last_updated < self.cache_ttl) and self._cache:
                return

            queryables_mapping = await self._db_logic.get_queryables_mapping()
            all_queryables_set = set(queryables_mapping.keys())

            self._all_queryables = all_queryables_set

            self._cache = {"*": list(all_queryables_set)}
            self._last_updated = time.time()

    async def get_all_queryables(self) -> set[str]:
        """
        Return a set of all queryable attributes across all collections.

        This method will update the cache if it's stale or has been cleared.
        """
        if not self.validation_enabled:
            return set()

        if (time.time() - self._last_updated >= self.cache_ttl) or not self._cache:
            await self._update_cache()
        return self._all_queryables

    async def validate(self, fields: set[str]) -> None:
        """
        Validate if the provided fields are queryable.

        Raises HTTPException if invalid fields are found.
        """
        if not self.validation_enabled:
            return

        allowed_fields = await self.get_all_queryables()
        invalid_fields = fields - allowed_fields
        if invalid_fields:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid query fields: {', '.join(sorted(invalid_fields))}. "
                "These fields are not defined in the collection's queryables. "
                "Use the /queryables endpoint to see available fields.",
            )


def get_properties_from_cql2_filter(cql2_filter: dict[str, Any]) -> set[str]:
    """Recursively extract property names from a CQL2 filter.

    Property names are normalized by stripping the 'properties.' and 'assets.'
    prefix if present, to match queryables stored without the prefix.
    """
    props: set[str] = set()
    if "op" in cql2_filter and "args" in cql2_filter:
        for arg in cql2_filter["args"]:
            if isinstance(arg, dict):
                if "op" in arg:
                    props.update(get_properties_from_cql2_filter(arg))
                elif "property" in arg:
                    prop_name = arg["property"]
                    # Strip 'properties.' and 'assets.' prefix if present
                    prop_name = prop_name.removeprefix("properties.")
                    prop_name = prop_name.removeprefix("assets.")
                    props.add(prop_name)
    return props


def merge_queryables(collection_queryables: list[dict]) -> dict:
    """
    Merge a list of queryable schemas into a single queryable schema.

    Args:
        collection_queryables: A list of dicts, each representing a collection's queryables schema.

    Returns:
        A dict representing the merged queryables schema containing baseline STAC properties
        and all properties from the given schemas. If conflicts occur (same property, different types),
        the first encountered property definition is kept and logged at debug level. When definitions
        of the same type and $ref carry enum values, the values are unioned; when one side has no
        enum, the merged definition has none, since the union can't be enumerated.
    """
    merged_properties: dict[str, Any] = DEFAULT_QUERYABLES.copy()

    for schema in collection_queryables:
        props = schema.get("properties", {})
        for prop_name, prop_def in props.items():
            if prop_name in merged_properties:
                existing_def = merged_properties[prop_name]
                # If they contradict in type or $ref, log warning.
                if existing_def.get("type") != prop_def.get("type") or existing_def.get(
                    "$ref"
                ) != prop_def.get("$ref"):
                    # Only warn if they fundamentally differ
                    logger.debug(
                        f"Conflict detected for queryable '{prop_name}'. "
                        f"Keeping existing definition: {existing_def}. Ignoring: {prop_def}."
                    )
                # same type and $ref: enum unions when both sides carry one;
                # a missing enum means the field isn't enumerable, so the
                # union can't be enumerated and the merged definition drops it
                if existing_def.get("type") == prop_def.get(
                    "type"
                ) and existing_def.get("$ref") == prop_def.get("$ref"):
                    if "enum" in existing_def and "enum" in prop_def:
                        enum = list(
                            dict.fromkeys(
                                (existing_def["enum"] or []) + (prop_def["enum"] or [])
                            )
                        )
                        merged_properties[prop_name] = {**existing_def, "enum": enum}
                    elif "enum" in existing_def:
                        merged_properties[prop_name] = {
                            k: v for k, v in existing_def.items() if k != "enum"
                        }
            else:
                merged_properties[prop_name] = prop_def

    return {
        "$schema": "https://json-schema.org/draft/2019-09/schema",
        "$id": "https://example.com/queryables",
        "type": "object",
        "title": "Queryables",
        "properties": merged_properties,
        "additionalProperties": False,
    }
