# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](http://keepachangelog.com/en/1.0.0/)
and this project adheres to [Semantic Versioning](http://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Custom aggregations configured through `STAC_FASTAPI_ES_CUSTOM_AGGREGATIONS` or `STAC_FASTAPI_ES_AGGREGATIONS_FILE` can now include STAC descriptors, allowing them to be advertised by the root `/aggregations` endpoint and executed through the root `/aggregate` endpoint. Collection-level endpoints still require explicit declarations in collection metadata. The original configuration format remains supported for backward compatibility. [#1108](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1108)
- Tests covering `filter-lang=cql2-text` on `GET /collections/{collection_id}/items`, including translation to CQL2 JSON and end-to-end filtering. [#448](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/448)
- Unit tests for `ItemSerializer` and `CollectionSerializer`: link generation and resolution, `STAC_INDEX_ASSETS` `es_key` conversion in both directions, poly-hierarchy link permutations, stored generated-link filtering, and collection defaults. [#425](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/425)

### Fixed

- Catalog responses no longer re-emit stored structural links — `CatalogSerializer` dropped no stored links, so `self`/`root`/`parent`/`child`/`children`/`canonical`/`duplicate` harvested from a generated response and written back round-tripped as duplicates alongside the poly-hierarchy links generated from `parent_ids`, survived unlinks as stale claims, and bypassed `HIDE_ALTERNATE_PARENTS`. Stored `related` links are kept only when they resolve outside this API (same dual-use policy as collections). `GET /catalogs/{catalog_id}` now applies the same shared predicate — previously it dropped *all* stored `related` (losing legitimate external links such as DOIs) while keeping `canonical`/`duplicate`.

## [v8.7.0] - 2026-12-11

### Added

- `?f=parquet|fgb|ndjson` on `GET /search`, `POST /search` and `GET /collections/{collection_id}/items` delegates result materialization to a configured [sfeos-exporter](https://github.com/StacLabs/sfeos-exporter) sidecar and answers `303` to the generated file (or `202` to a job status URL while it runs). Exports cover the full matching set — `limit`, `token` and `sortby` do not apply — capped by `EXPORT_MAX_ITEMS` (default 500000; set `EXPORT_APPLY_LIMIT=true` to crop by the request `limit` instead). New settings: `EXPORTER_URL` (enables the feature), `EXPORT_PUBLIC_BASE` (origin clients use for `/exports/*`; empty expects `/exports` proxied on the SFEOS origin), `EXPORT_MAX_ITEMS`, `EXPORT_WAIT_SECS`, `EXPORT_FORMATS`, `EXPORT_STRIP_ROOT_FIELDS`, `EXPORT_STRIP_LINK_RELS`. `compose.yml` runs an exporter per backend on ports 8001/8002 (`SFEOS_EXPORTER_VERSION`, default 0.3.2). `GET`/`POST /catalogs/{catalog_id}/search` export too — catalogs search delegates to the same path. Requires `httpx` via the new `exporter` extra (`stac-fastapi-elasticsearch[exporter]` / `stac-fastapi-opensearch[exporter]`); without it `?f=` answers `501`, as it does when `EXPORTER_URL` is unset. An unrecognized `f` is ignored when no exporter is configured (as before). `STAC_INDEX_ASSETS=true` requires exporter >= 0.3.2 — it rebuilds the stored `es_key` asset array into the STAC dict and applies `assets.*` exclusions client-side (older releases would emit the array shape and never match those exclusions). [#1085](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1085)
- `sfeos-tools inspect-export` (sfeos-tools v0.9.0+, `export` extra) inspects exported files — row count, CRS, geometry types, schema and a row sample for parquet/fgb/ndjson.

### Fixed

- Rate-limited requests now return `429 Too Many Requests` instead of `500` — `RateLimitExceeded` was raised inside the middleware layer, out of reach of the route exception handler. [#1085](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1085)

## [v8.6.1] - 2026-12-05

### Fixed

- Fixed `intersects` filters of type `GeometryCollection` failing with an HTTP 500 on `/search` and `/aggregate`: the `geometries` member is now converted and sent to Elasticsearch/OpenSearch instead of `"coordinates": null`. [#1068](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1068)

## [v8.6.0] - 2026-12-02

### Added

- `STAC_VALIDATOR_CACHE_DIR` configures the stac-validator disk schema cache. Fill it at image-build time with `stac-validator prefetch` on an example Item and Collection for each set of extensions you write, so validated writes read schemas from disk instead of downloading them. [#1069](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1069)

### Changed

- With `ROOT_QUERYABLES_UNION=true`, the root `/queryables` unions the `enum` values of a property across collections whose definitions agree on `type` and `$ref`, instead of keeping only the first collection's values. A collection whose field can't be enumerated (for example over the unique-value cap) drops `enum` from the union, wherever it resolves, since a subset would wrongly suggest its values are excluded. [#834](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/834)
- The `validator` extra now requires `stac-valid>=4.9.0,<4.10`, the first release with `stac-validator prefetch`. [#1069](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1069)

### Fixed

- The real-time item lookups no longer read an `mget` error for an index as "not there". `DELETE /collections/{collection_id}/items/{item_id}` without `If-Match` now fails with `500` when the lookup errors on any index. Before, an error on every index answered `404`, which a client that treats `404` as already deleted acks, and an error on one of several copies deleted only the readable ones. Under datetime index filtering, an item read, create, update or bulk create that can't confirm the item is absent fails the same way instead of writing a possible duplicate or answering `404`. A copy found in any index still counts as present, and an index deleted after the alias was resolved counts as not holding the item. [#1070](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1070)
- With `ROOT_QUERYABLES_UNION=true`, a collection whose alias denies the mapping read (`403`) stays in the root schema when its group's mapping is read another way. A second `403` in a group backed by a single index reads that index's mapping by name, as before alias reads, so a key denied on every alias but allowed to read the index costs three mapping requests per group instead of one per collection, and the group is no longer dropped. If the index can't be read either, the walk goes on through the remaining aliases. Whichever read succeeds, the group keeps every collection except those whose alias returned `404`; before, a read through a later alias left out the collections denied before it. [#1072](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1072)

## [v8.5.0] - 2026-11-30

### Breaking Changes

- With `ENABLE_STAC_VALIDATOR=true`, a write validated during the request whose STAC schemas can't be downloaded for a transient reason (timeout, connection error, HTTP 408, 429 or 5xx from the schema host) returns `503` and writes nothing. That covers item and collection create, update and patch under `/collections`, FeatureCollection `POST /collections/{collection_id}/items` and `bulk_items`. These writes used to return `400 Invalid item`, so clients that don't retry a `400` dropped them. As before, a base schema that returns 404 or another 4xx is reported as invalid data, and an extension schema that does is skipped. [#1059](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1059)
- With `RAISE_ON_BULK_ERROR=false`, one unreachable schema in a FeatureCollection or `bulk_items` request now fails the whole request with `503` and nothing written. Before, it returned `200`, wrote the items it could validate and reported the rest as errors, and when only an extension host was down it wrote the items without that extension's checks. [#1059](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1059)

### Changed

- Writes deferred to the Redis queue (`VALIDATE_BEFORE_QUEUE=false`) still get `202`. When the queue worker can't download an item's schemas, it leaves that item queued for a later flush and keeps writing the items around and behind it, instead of moving the item to the dead-letter queue, which keeps only its ID. The worker retries such an item once per `QUEUE_FLUSH_INTERVAL`, across flushes, in every other batch, so fresh items keep flowing and a steady stream of them can't postpone the retry. An item still unavailable after `QUEUE_DEFERRED_MAX_AGE` seconds (default one day) goes to the dead-letter queue, as an invalid item does: only its ID is kept, so the sender, which got 202, has to resend it. The worker also maps bulk errors for item IDs containing `|` back to the right item. [#1059](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1059)
- The `validator` extra now requires `stac-valid>=4.8.0,<4.9`, the first release that raises `SchemaFetchTransientError` for these failures. [#1059](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1059)

## [v8.4.0] - 2026-11-25

### Added

- `STAC_FASTAPI_ES_CUSTOM_AGGREGATIONS` and `STAC_FASTAPI_ES_AGGREGATIONS_FILE` declare additional aggregations through configuration, without patching `AGGREGATION_MAPPING`. A configured `date_histogram` keeps its interval unless the request sends `datetime_frequency_interval`, and `precision` is only added to grid aggregations. A configured grid precision is kept unless the request sends one. [#1037](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1037)

### Fixed

- With `ITEMS_INDEX_STRATEGY=shared`, `DELETE /collections/{collection_id}` also removes items left in the shared index by an earlier collection with the same id, and items without a generation. It used to delete only the current generation's items, so the others kept showing up in searches across all collections after the delete and could not be removed through the API. Items of a collection created again during the delete are still left alone. Where `collection_generation` is mapped without doc values, only the current generation's items are deleted, as before. [#1051](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1051)

## [v8.3.0] - 2026-11-20

### Added

- `GET /catalogs/{catalog_id}/collections` accepts `bbox` and `datetime`, which match the collection extents as on `GET /collections`, whenever `GET /collections` accepts them (`ENABLE_COLLECTIONS_SEARCH` or `ENABLE_COLLECTIONS_SEARCH_ROUTE`). The route now takes every parameter of the base Collection Search class, which the scoped Collection Search binding in [multi-tenant-catalogs#20](https://github.com/StacLabs/multi-tenant-catalogs/pull/20) requires before `filter`, `sortby`, `q` or `fields` can be bound there. `BaseDatabaseLogic.get_catalog_collections` gains optional `bbox` and `datetime` parameters; the client passes them only when they are set, so an out-of-tree backend needs them only to serve those two parameters. [#1036](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1036)
- With `ENABLE_COLLECTIONS_SEARCH` on (the default), the landing page and `/catalogs/{catalog_id}/conformance` declare `https://api.stacspec.org/v1.0.0/multi-tenant-catalogs#collection-search`, which binds the Collection Search parameters to `GET /catalogs/{catalog_id}/collections`. The scoped conformance also lists the Collection Search base and `simple-query` classes, the Fields, Free Text, Filter and Sort classes that route accepts, and `collection-search#sortables` when sort is enabled. With only `ENABLE_COLLECTIONS_SEARCH_ROUTE`, the marker is left out, because the landing page then has no `simple-query` class. Two gaps remain: the scoped listing has no collection-queryables link yet, which the spec requires once `#filter` is bound, and the scoped parameters are still accepted when collection search is off. [#1046](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1046)
- `GET /catalogs/{catalog_id}/collections` links `/collections-sortables` with the `http://www.opengis.net/def/rel/ogc/1.0/sortables` relation whenever that route is registered. [#1046](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1046)

### Breaking Changes

- `PATCH /collections/{collection_id}` returns `400` for any JSON Patch operation whose `path` or `from` is `/bbox_shape` (or below it), including a read-only `test` or a `copy` from it, and for a root replace whose value carries `bbox_shape`. Previously `add` stored the client's shape in both validator modes, and with `ENABLE_STAC_VALIDATOR=false` `replace` overwrote it and `remove` deleted it, so `GET /collections?bbox=` matched the wrong area or stopped listing the collection. Merge patch still ignores `bbox_shape`. [#1017](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1017)
- `POST /collections`, `PUT /collections/{collection_id}` and `POST /catalogs/{catalog_id}/collections` no longer read `bbox_shape` from the request body. They still return `201` or `200`, and the stored shape is derived from the collection's spatial extent. [#1017](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1017)
- With `ENABLE_STAC_VALIDATOR=false`, a collection patch whose first extent bbox gives a shape the index rejects (for example `[5, 5, 5, 5]`) now returns `400` and changes nothing. It used to return `200`. [#1017](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1017)

### Changed

- `stac-fastapi-catalogs-extension` is pinned to 1.1.0. `GET /catalogs`, `/catalogs/{catalog_id}/collections`, `/catalogs/{catalog_id}/catalogs` and `/catalogs/{catalog_id}/children` now crop a `limit` above 1000 to 1000, and `/catalogs/{catalog_id}/collections/{collection_id}/items` crops one above 10000 to 10000. They used to return `400`. [#1046](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1046)
- `/collections-sortables` no longer lists `parent_ids`, and `sortby=parent_ids` now returns `400` on `GET /collections`, `GET` and `POST /collections-search`, and `GET /catalogs/{catalog_id}/collections`. Item sorting on `parent_ids` is unchanged. [#1046](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1046)
- With `ROOT_QUERYABLES_UNION=true`, rebuilding the root `/queryables` fetches and parses each items index mapping once, instead of once per collection. Collections that share an index (`ITEMS_INDEX_STRATEGY=shared`) now cost one mapping request in total. Their aliases are resolved in batches, and each collection still gets its own enum values. Each mapping is still read through a collection alias, so an API key with metadata access on the aliases only keeps working. When that alias returns `404` (deleted during the rebuild) or `403`, its collection is left out and the next collection's alias on the same index is read instead, one more request per failed alias. [#1014](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1014)
- Renaming a collection with `ITEMS_INDEX_STRATEGY=datetime` now returns `400`, as it already did with `shared`. The rename used to move the items into an index without aliases, where they could not be fetched or searched. [#1024](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1024)

### Fixed

- A 6-value `bbox` on `GET /collections`, `GET` and `POST /collections-search`, and `GET /catalogs/{catalog_id}/collections` now filters collections by its horizontal bounds. It used to be ignored, so every collection matched. [#1046](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1046)
- With `ITEMS_INDEX_STRATEGY=shared`, two overlapping deletes of a collection followed by a create of the same id no longer let the late delete remove the new collection's items or its alias. Each created collection stores a random `collection_generation` in its document and its items, its alias filters on it, and a delete removes only the items of the generation it started from. A delete that returns `409` after removing the alias puts it back while the collection exists. Collections created by earlier versions keep their term-only alias. Item writes to a collection that has no alias (while it is being created or deleted, or after a delete that did not finish) now return `409`, or fail per item in a bulk response, where they used to create an index named after the alias. With `ENABLE_REDIS_QUEUE=true` such a write is still accepted with `202`, and the worker moves the item to its dead-letter queue (with `RAISE_ON_BULK_ERROR=true` it leaves the batch queued and retries it). `collection_generation` is reserved in every strategy: clients can't set it, and a JSON Patch that addresses it returns `400`. A database-level `update_collection` with `preserve_parent_ids=False` keeps the stored generation, and its write is now conditional on the document it read, so a concurrent change returns `409` (`412` with a version). Upgrade every API replica and the Redis queue worker together, with ingestion paused. [#1010](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1010)
- With `ENABLE_STAC_VALIDATOR=false`, a merge patch that sets `collection` on a collection (for example `{"collection": "b"}` sent to `PATCH /collections/a`) now stores it as a member of collection `a`, as it already did with the validator on and as JSON Patch `add /collection` does. It used to rename the collection to `b` and answer `404`. [#1011](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1011)
- Renaming a collection with `DatabaseLogic.update_collection` keeps every item's ID. The reindex replaced every occurrence of the old collection ID in each document ID, so an item whose ID contained it got the wrong document ID: fetching it returned `404`, and it could overwrite another item. A collection ID containing `'` no longer fails the reindex with a Painless compile error. [#1011](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1011)
- A collection patch with `ENABLE_STAC_VALIDATOR=false` (JSON Patch or merge patch) now rebuilds `bbox_shape` from the patched extent in the same write, and removes it when the extent has no usable bbox. Before, the old shape stayed, so `GET /collections?bbox=` kept matching the previous extent. [#1017](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1017)
- `bbox_shape` is derived when `ENABLE_COLLECTIONS_SEARCH` is unset. Collection search is on by default, but create, update and patch only derived the shape when `ENABLE_COLLECTIONS_SEARCH` or `ENABLE_COLLECTIONS_SEARCH_ROUTE` was explicitly `true`. [#1017](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1017)
- `POST /catalogs/{catalog_id}/collections` now converts a new collection the same way as `POST /collections` before storing it, including assets and relative link hrefs. With `STAC_INDEX_ASSETS=true`, a collection with assets was stored with its assets unconverted, so the request failed with `500` after the write and reading the collection back failed the same way. [#1027](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1027)
- With `STAC_INDEX_ASSETS=true`, `POST /collections` and `POST /catalogs/{catalog_id}/collections` accept a collection with `"assets": null` or `"item_assets": null` and store it without assets. They returned `500`. [#1027](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1027)
- Renaming a collection refreshes its items index first, so items written since the last refresh (for example with `DATABASE_REFRESH=false`) are no longer lost. [#1024](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1024)
- `/catalogs/{catalogId}/conformance` now lists the Filter, CQL2 and Sort classes that the scoped search, collections and items routes accept. They are left out when the filter or sort extension is disabled. Aggregation is not declared, since no scoped aggregate endpoint exists. [#1035](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1035)
- Collection responses under `/catalogs/{catalog_id}/collections` (list, POST, GET and PUT) and collection entries in `/catalogs/{catalog_id}/children` now carry the same `queryables`, `aggregate`, `aggregations` and sortables links as `/collections/{collection_id}`, pointing at the global endpoints. They had none of these links because the catalogs client passed only `CatalogsExtension` to the serializer. [#1032](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1032)
- When the selected item indexes are too many for the request URL, an Elasticsearch search no longer returns items that match none of the branches of a CQL2 `or` filter, and a filter with a single comparison no longer fails with `400`. [#1029](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1029)
- With `ITEMS_INDEX_STRATEGY=datetime`, a CQL2 filter that matches no item index now returns an empty result instead of searching every index, which failed with `400` (`No mapping found for [collection]`). Filters with a branch outside the named collections now return those items as well, among them `collection = 'a' OR id = 'x'`, `collection = 'a' OR datetime > T`, `collection <> 'a'`, `NOT collection = 'a' OR NOT collection = 'b'` and double negations. Such filters search `items_*`. [#990](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/990)
- The landing page and collections now advertise `http://www.opengis.net/def/rel/ogc/1.0/queryables`. Clients following this relation from a catalog-scoped collection reach `/collections/{collection_id}/queryables`. Previously, clients looking for the OGC relation could fall back to a catalog-scoped URL that returned `404`. The short `queryables` relation is deprecated and still points to the same endpoint. [#1034](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1034)

## [v8.2.0] - 2026-11-15

### Added

- `ITEMS_INDEX_STRATEGY` (`simple` or `datetime`) selects how item indexes are laid out. `datetime` replaces `ENABLE_DATETIME_INDEX_FILTERING=true`. If both variables are set and disagree, the API fails at startup, so Helm values overrides that still set `ENABLE_DATETIME_INDEX_FILTERING` must switch to `ITEMS_INDEX_STRATEGY`; the chart's example values files already do. [#1008](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1008)

- `ITEMS_INDEX_STRATEGY=shared` stores the items of all collections in one index, with a filtered alias per collection, for deployments with many small collections. Collection IDs may contain colons, and each alias is named after the SHA-256 hash of the original ID. See [Shared Items Index](README.md#shared-items-index). [#1008](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1008)

### Changed

- Collection IDs of the form `collection_<64 hex digits>` are now rejected with `400` in every strategy, since their alias would match another collection's shared alias. [#1021](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1021)
- Deleting a collection whose ID contains a colon in simple or datetime mode returns `409` while a physical shared items index exists. Retry the deletion in shared mode so its items are cleaned up before its metadata is removed.

### Deprecated

- `ENABLE_DATETIME_INDEX_FILTERING`. It is still read when `ITEMS_INDEX_STRATEGY` is unset. Setting it logs a deprecation warning once, which also names a value that is not a boolean. [#1008](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1008)

### Fixed

- Bulk errors keep the original Item and Collection IDs, including IDs that contain `|`. A FeatureCollection whose database writes all fail now includes `database_errors` in its `400` response. [#1020](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1020)
- Creating a collection no longer leaves the collection behind when creating its items index fails (for example on a client timeout), which made a retried create return `409`. [#1008](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1008)
- With `ENABLE_STAC_VALIDATOR=false`, a JSON Patch that uses the append index `-` on a non-empty list with any operation except `add`, or as a `from` path (for example `remove /links/-`), now fails with `- does not exist in links` instead of an out-of-bounds runtime error. `-` in the middle of a path through a list (for example `/links/-/href`) now fails with `- in links/-/href does not exist` for every operation instead of `dynamic method [java.util.ArrayList, containsKey/1] not found`. The same check now applies to any member of a value that is not an object: in the middle of a path for every operation (for example `/links/title/x` or `/links/-1/x`), and as the last segment for `test`, `replace`, `remove` and `from` paths (for example `remove /links/foo` or `remove /properties/datetime/x`). These used to fail with the same `dynamic method … not found` error and now report `does not exist`. The status code stays `400`, and on an object `-` is still a member name. [#999](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/999)
- `DELETE /collections/{collection_id}/items/{item_id}` without `If-Match` finds the item in real time and deletes it by ID. It used a `delete_by_query`, which only sees refreshed documents: with `DATABASE_REFRESH=false`, a `DELETE` sent before the next refresh answered `204` and left the item in place, and with `DATABASE_REFRESH=wait_for` every item `DELETE` answered `500`. A `DELETE` of an item that doesn't exist now answers `404` also in a collection that has items, where it answered `204`. [#1007](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1007)
- With `ENABLE_STAC_VALIDATOR=false`, a JSON Patch path whose member names contain `'` or `\` (for example `/properties/it's`) now acts on that member instead of failing with `400 script_exception: compile error`. These characters are now escaped in the update script, so a member name can no longer end its string literal and add statements to the script. [#1015](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1015)
- With `ENABLE_STAC_VALIDATOR=false`, a JSON Patch path now decodes `~1` to `/` and `~0` to `~` (RFC 6901), as merge patch and the validator already do: `add /properties/a~1b` writes the member `a/b` instead of `a~1b`, and `remove` acts on `a/b` instead of `a~1b` when both exist. A member whose name contains a literal `~0` or `~1` is now addressed as `~00` or `~01`, so a key stored as `a~1b` by an earlier version is at `/properties/a~01b`. A `~` not followed by `0` or `1` (for example `/properties/a~2b`) now returns `400` before any `If-Match` check, as with the validator on. `remove` and `move` on member names with non-ASCII letters (for example `/properties/café`) no longer fail with a Painless compile error, and a member name such as `--1` is no longer read as an array index, which returned `500`. Only one leading `/` is stripped, so `remove //properties/a~1b` addresses the member `""` and returns `400` instead of removing `/properties/a~1b`. [#1018](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/1018)

### Updated

- Updated stac-fastapi dependencies to v7.1.1 (`stac-fastapi.types`, `stac-fastapi.api`, `stac-fastapi.extensions`). Creates now return a `Location` header with the new resource's URL. A merge patch (`application/merge-patch+json` or `application/json`) on a collection still ignores the backend-owned `parent_ids` and `bbox_shape` fields, which the partial request models now pass through as extra fields. [#1016](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/1016)

## [v8.1.2] - 2026-11-08

### Fixed

- JSON Patch `add` with the append index `-` (for example `/links/-`) appends after the last element, as RFC 6902 requires. It used to fail with `400 script_exception: compile error`, and the index computed for it pointed at the last element instead of the position after it. [#976](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/976)
- JSON Patch on an object member whose name looks like an array index (for example `/properties/01`) now acts on that member instead of returning `400` or acting on `1`. Every operation checked the integer form of the name first, so it returned `400` when only `01` existed and acted on `1` when that member existed too. [#988](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/988)
- JSON Patch `remove` and `move` on paths containing `-` or other non-word characters (for example `/assets/x-y.nc/title`) no longer fail with a Painless compile error. [#988](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/988)
- With `ENABLE_DATETIME_INDEX_FILTERING=true`, listing items of a collection and searching it now return an empty result when no item index matches the collections and datetime, instead of searching every index and failing on the default sort. Collections whose items are still in simple (non-datetime) indexes now return empty results under datetime filtering and must be reindexed into datetime indexes. [#883](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/883)
- With `ENABLE_STAC_VALIDATOR=false`, a JSON Patch now gives the same document as with the validator on, as RFC 6902 requires. Repeated identical `copy`, `move` and `remove` operations all apply instead of only the first, an operation on a path that an earlier operation removed (for example `remove /x` then `replace /x`) fails with `400` instead of succeeding, and `copy` writes a copy of the value, so a later operation on the copy no longer changes the source. The update script is now built as a plain list, and the `ESCommandSet` class in `stac_fastapi.sfeos_helpers.models.patch` is removed. [#952](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/952)
- With `ENABLE_STAC_VALIDATOR=false`, a JSON Patch path through an array element, such as `/properties/bands/0/name`, now works for every operation instead of returning `400`, and `copy` or `test` from a numeric member of an object, such as `/properties/n/1` with `n = {"1": "v"}`, reads that member instead of `null`. A numeric member name in the middle of a path is now read as an array index. An index one past the end of a list, such as `/l/1` on a one-element list, now returns `400` with `1 does not exist` instead of an out-of-bounds script error. [#952](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/952)

- Item search returns its results when the optional count times out, without reading the cancelled count task and raising an HTTP 500. [#997](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/997)

## [v8.1.1] - 2026-10-30

### Fixed

- Collection provider extension fields, such as `processing:lineage`, are preserved on `POST /collections` and `PUT /collections/{collection_id}`. Earlier stac-pydantic versions dropped these fields during request parsing, causing metadata loss or schema validation errors. [stac-utils/stac-pydantic#241](https://github.com/stac-utils/stac-pydantic/issues/241)

### Updated

- Require `stac-pydantic>=3.7.1,<3.8` and update the lockfile to 3.7.1.

## [v8.1.0] - 2026-10-30

### Changed

- The root `GET`/`POST /aggregate` accepts any aggregation the server can run, as the [Aggregation extension](https://github.com/stac-api-extensions/aggregation#aggregations) says for the root endpoint, with or without `collections`; before, it answered `400` for any name outside `DEFAULT_AGGREGATIONS`, such as `platform_frequency` or `centroid_geohex_grid_frequency`, unless every named collection advertised it. `/collections/{collection_id}/aggregate` still accepts only what that collection advertises. The root `/aggregations` now advertises every available aggregation (the sixteen the documentation lists) instead of the seven defaults; a collection's `/aggregations` is unchanged. With `collections` named, the root also accepts an aggregation those collections advertise, as before. The root list is the same on every licence. On a basic Elasticsearch licence, `centroid_geohex_grid_frequency` and the `geometry_*` grids are refused by the engine; `/aggregate` now answers `400` with the engine's reason (`current license is non-compliant for [geo-hex-agg]`) where it answered `500` before, for the two `geometry_*` defaults too.

- `USE_DATETIME_NANOS=false` now also maps item `datetime`, `start_datetime` and `end_datetime` as `date` instead of `date_nanos`, so items dated before 1970 or after 2262 can be stored and searched. The mapping applies to item indexes created after the change; existing deployments reindex their item indexes, as the README describes. A custom mapping for these fields still takes precedence. [#967](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/967)
- Items with `datetime: null` now sort last in the default sort, as they already did with a `sortby` on `properties.datetime`. The default sort used to place them at 1970-01-01, which put them among real dates once dates before 1970 can be stored. Sorts on item `datetime`, `start_datetime` and `end_datetime` now compare values in milliseconds (`numeric_type: date`), so `date` and `date_nanos` indexes sort together and items less than a millisecond apart are ordered by the next sort field. [#967](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/967)
- Creating or replacing a single item (`POST`, `PUT`, and `PATCH` with `ENABLE_STAC_VALIDATOR=true`) that Elasticsearch or OpenSearch rejects now returns `400` with the engine's reason in `detail`, instead of `500`. Rejections include a `datetime`, `start_datetime` or `end_datetime` before 1970 or after 2262 with the default `USE_DATETIME_NANOS=true`, a value that doesn't match the field mapping, and invalid geometry. Writes that `ENABLE_REDIS_QUEUE=true` sends to the queue, `POST` of a FeatureCollection and `bulk_items` report errors as before. [#967](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/967)

### Breaking Changes

- The root `GET`/`POST /aggregate` returns `200` for an aggregation that a named collection does not advertise, where it returned `400 Aggregation X not supported by collection Y` before. A client that used that `400` to learn what a collection supports should read `/collections/{collection_id}/aggregations`, or call `/collections/{collection_id}/aggregate`, which still answers `400`.
- Item search pagination tokens issued before the upgrade no longer resume where they stopped, because item sorts now compare datetimes in milliseconds and break ties on `collection`. A `next` link from a `sortby` search returns `400 Invalid pagination token.`, and one from the default sort may return items already seen. Restart pagination after upgrading. [#967](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/967)
- With `USE_DATETIME=false`, an item search without `datetime` now also returns items that have only a `datetime`. A `datetime` filter still matches only on `start_datetime` and `end_datetime`. [#968](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/968)

### Fixed

- With `USE_DATETIME_NANOS=false`, item searches without `datetime` on `POST /search`, `GET /search` and `GET /collections/{collection_id}/items` returned `400`, because every search added a `0001`–`9999` range that the `date_nanos` mapping rejects. A search without `datetime`, or with an empty one (`?datetime=`), no longer adds a datetime range. [#968](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/968)
- On OpenSearch, a descending `sortby` on `properties.datetime`, `properties.start_datetime` or `properties.end_datetime` no longer times out when its pages reach items without that field. [#967](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/967)
- Item search pagination with `sortby` no longer skips an item when an item with the same `id` in another collection has the same sort values: item sorts now break ties on `collection` after `id`. [#967](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/967)
- The README example for overriding the `datetime` mapping used a top-level path and left item `properties.datetime` unchanged. It now uses `properties.properties.properties`. [#969](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/969)
- With `ENABLE_DATETIME_INDEX_FILTERING=true`, the first size split of a collection whose first index starts before 1970-01-11 no longer creates a historical index with an inverted date range in its alias. [#967](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/967)
- With the default `USE_DATETIME_NANOS=true`, an item `datetime` filter entirely before 1970 or after 2262, such as `1950-01-01T00:00:00Z` or `../1960-01-01T00:00:00Z`, was moved to the edge of that range and returned items dated 1970-01-01 or spanning it. It now returns no items; an interval that overlaps the range is still limited to it. `GET /catalogs/{catalog_id}/collections/{collection_id}/items` failed on such a filter and now behaves the same. [#967](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/967)
- With `USE_DATETIME_NANOS=true`, item `datetime` bounds with more than six fractional digits were cut to microseconds, so `1970-01-01T00:00:00.000000001Z/..` also matched an item dated `1970-01-01T00:00:00Z`. Bounds now keep up to nine fractional digits, and an open or clamped upper bound reaches the last storable value, `2262-04-11T23:47:16.854775807Z`, instead of stopping 807 ns short. [#967](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/967)
- Collection search with `datetime` is no longer limited to 1970–2262 when `USE_DATETIME_NANOS=true`, so `datetime=1955-01-01T00:00:00Z` finds collections whose temporal extent covers 1955. [#967](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/967)
- Collection search with an open-ended `datetime` replaced the open end with 1800-01-01 or 2999-12-31, so `../1700-01-01T00:00:00Z` missed a collection whose temporal extent is 1600–1650. An open end no longer adds a limit on that side. [#967](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/967)
- Quote `STAC_FASTAPI_DESCRIPTION` in affected compose files — the unquoted `SFEOS:` prefix made `docker compose` read each environment list item as a map, so those compose files failed to load. [#963](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/963)
- Items stored without a `bbox`, or with a `null` one (such as items with a `null` geometry), are served without the key instead of with `"bbox": []` or `"bbox": null`, which STAC prohibits for null geometry. [#965](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/965)
- With `USE_DATETIME=false` and `ENABLE_DATETIME_INDEX_FILTERING=true`, `/aggregate` requests, and catalog collection item listings without a `datetime`, no longer return `500`. [#981](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/981)
- A `datetime` bound that can't be represented in UTC, such as `0001-01-01T00:00:00+01:00` or `9999-12-31T23:59:59-01:00`, returns `400` on `GET /search`, `GET /collections` and `GET /aggregate` instead of `500`. [#980](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/980)

## [v8.0.0] - 2026-10-23

### Added

- `GET /catalogs/{catalog_id}/collections` accepts the collection-search `fields`, `sortby` and `q` parameters when the Fields, Sort and FreeText extensions are enabled, as `GET /collections` does. `sortby` orders the catalog's collections (an `id` sort is appended to keep pagination aligned), `q` is a free-text search over `id`, `title`, `description` and `keywords`, and `fields` includes or excludes fields of each returned collection. [#950](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/950)
- ETag and `If-Match` on single items, collections and catalogs, for optimistic locking ([RFC 9110, section 13.1.1](https://www.rfc-editor.org/rfc/rfc9110#section-13.1.1)). `GET`, and the `POST`, `PUT` and `PATCH` responses that return one resource, carry a strong `ETag` for the stored version (primary term, sequence number and a hash of the index), on the direct routes and on `/catalogs/{catalog_id}/collections/{collection_id}` and its items. `PUT`, `PATCH` and `DELETE` on a collection or item, and `PUT` and `DELETE` on a catalog, accept `If-Match`: a tag that is not current returns `412` and writes nothing, and the check and the write are one atomic step in the database. A conditional `DELETE` of a catalog or collection checks the tag before it unlinks children or deletes items. Writes without `If-Match` are unchanged; with `REQUIRE_IF_MATCH=true` they return `428`, as does a bulk upsert, which cannot carry the header. A conditional `PUT` is not queued. With `REQUIRE_IF_MATCH=true` and `ENABLE_REDIS_QUEUE=true`, creates are written directly, because the queue writes with upsert semantics. A retried catalog `DELETE` unlinks children that a failed cleanup left behind. The OpenAPI document describes the header, the parameter and the status codes. [#941](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/941)
- Added option STAC_ITEMS_ALIAS_PREFIX environment variable to allow for multiple versions of item indices. [#736](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/736)
- Added lenient=True to free-text search. [#736](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/736)
- The Multi-Tenant Catalogs listing routes (`GET /catalogs`, `/catalogs/{catalog_id}/collections`, `/catalogs/{catalog_id}/catalogs`, `/catalogs/{catalog_id}/children` and `/catalogs/{catalog_id}/collections/{collection_id}/items`) accept the CQL2 `filter`, `filter-lang` and `filter-crs` query parameters when the filter extension is enabled, through the request models that stac-fastapi-catalogs-extension v1.0.0 lets servers inject. Catalog and collection listings use the collections filter and the item listing uses the item filter, as on the global routes. A filter that does not parse or cannot be translated to a query returns `400`, as on `/search`, and with `VALIDATE_QUERYABLES=true` so does an item filter on a field that is not queryable. Without a `filter` parameter the responses are unchanged. [#909](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/909)
- Sortables endpoints from the sort extension: `GET /sortables` for item search, `GET /collections/{collection_id}/sortables` for collection items, and `GET /collections-sortables` for collection search. Schemas are generated from the backend index mappings and advertise only fields the engine can sort on; a `text` field with a `keyword` sub-field is advertised under its public name, matching the transparent `title` to `title.keyword` sort remapping. `GET /sortables` returns the core STAC sort fields unless `ROOT_QUERYABLES_UNION=true`, in which case it also unions every collection's sortable fields, cached for `SORTABLES_CACHE_TTL` seconds (default 1800). Fields listed in `EXCLUDED_FROM_QUERYABLES` are excluded from sortables too. The endpoints are advertised with `http://www.opengis.net/def/rel/ogc/1.0/sortables` links on the landing page, collection, and `GET /collections` responses, and sorting on a field not declared in an `additionalProperties: false` sortables schema returns `400`. Item sort clauses set `unmapped_type` to the field's mapped engine type (`keyword` for undeclared names) so item indexes that do not map a field contribute their documents as null instead of failing or skewing the order. Alias fields are advertised with their target field's schema, and POST `sortby` entries default `direction` to `asc` and require a non-empty array, per the sort extension schema. `constant_keyword`, `ip` and `version` fields are now advertised as `string` in `/queryables` and sortables schemas (previously the raw engine type was emitted, which is not a valid JSON Schema type). [#937](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/937)

### Changed

- With `ENABLE_DATETIME_INDEX_FILTERING=true` and the Redis item queue enabled, re-queuing an item `id` that already exists in the collection — even under the same `datetime` — is now reported as a conflict and routed to the dead-letter queue instead of silently overwriting the stored item. [#571](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/571)
- `GET`/`POST /catalogs/{catalog_id}/search` now respond with `application/geo+json`, like `/search`, and follow `ENABLE_RESPONSE_MODELS`: with it off (the default) responses are no longer validated against the `ItemCollection` model and now include `numberMatched` and `numberReturned`. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- CQL2 text filters are converted to CQL2 JSON with the [cql2](https://github.com/developmentseed/cql2-rs) library instead of pygeofilter, on every route that accepts `filter-lang=cql2-text`: item search, collection item listing, catalog search, the catalog listing routes, the collection listing and collection search, and aggregation. CQL2 text that pygeofilter refused, such as array functions and temporal operators, now reaches the filter translator, which answers as it does for the same CQL2 JSON. A syntax error still returns `400` with the same detail. pygeofilter and its dependencies (lark, pygeoif, dateparser and others) are no longer installed. CQL2 text that nests deeper than 16 levels, counting each parenthesis and operator, or that holds more than 1000 `AND` and `OR`, returns `400`: cql2 has no depth limit yet, and deeper text can crash the process. [#926](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/926)
- Updated `stac-validator` from v4.5.x to v4.6.1. Removed obsolete global `QUIET_MODE` flag in favor of passing `quiet=True` directly to `get_validator()`. Enhanced error handling to unpack multi-error accumulation exceptions (`FastSTACMultiValidationError` and `FastSTACValidationError`) to surface all field failures per item during batch ingestion, providing more comprehensive validation feedback. [#853](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/853)

### Breaking Changes

- `BaseDatabaseLogic.get_catalog_collections` takes `sort` and `q` arguments; subclasses that do not inherit from the Elasticsearch or OpenSearch `DatabaseLogic` must accept them. [#950](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/950)
- `BaseDatabaseLogic` has four new abstract methods, `get_one_item_with_version`, `find_collection_with_version`, `find_catalog_with_version` and `unlink_catalog_orphans`, and its write methods take a `version` argument. Subclasses that do not inherit from the Elasticsearch or OpenSearch `DatabaseLogic` must implement them. `get_catalog_collection_item` is removed from `BaseDatabaseLogic` and both backends; the catalog-scoped item read uses `get_one_item_with_version`, and nothing else called it. [#941](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/941)
- Uvicorn's auto-reload is now off unless `RELOAD` is `true`, `1`, `yes` or `y`. Before, an unset or unrecognized value turned it on, so the published Docker images, `python -m stac_fastapi.<backend>.app` and the `stac-fastapi-elasticsearch` and `stac-fastapi-opensearch` commands ran in development mode. The compose files for development already set `RELOAD=true`. [#940](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/940)
- `GET /aggregate` and `POST /aggregate` now ignore a `collections` entry that does not exist, as `/search` already does, instead of returning `404`. Requested aggregations are checked against the collections that exist, or against the catalog's aggregations when none does. `/collections/{collection_id}/aggregate` still returns `404` for a missing collection. [#931](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/931)
- CQL2 text binds `AND` tighter than `OR`, as the CQL2 grammar does: `a OR b AND c` now means `a OR (b AND c)`. Before, it meant `(a OR b) AND c`, so such a filter now returns different items. Parentheses give the old reading. [#926](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/926)
- `POST /catalogs/{catalog_id}/collections` and `POST /catalogs/{catalog_id}/catalogs` now return `409 Conflict` when a full Catalog or Collection body is submitted for an `id` that already exists (previously `200 OK` with a `Warning` header). Per the Multi-Tenant Catalogs spec, linking is only defined for a minimal `{"id"}` payload; the error message points clients to `POST {"id": ...}` to link or `PUT` to update. The `Warning` response header added in v7.2.0 for this case is removed. [#814](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/814)
- `PUT /collections/{collection_id}` returns 400 when the body `id` differs from the URI, before database access, instead of renaming the collection and its items. Internal database rename methods remain available. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- `PUT /catalogs/{catalog_id}/collections/{collection_id}` now delegates to the core collection update after its catalog-membership check: it returns `400` when the body `id` differs from the URI and applies the same validation and serialization as `PUT /collections/{collection_id}`. [#813](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/813)
- With `ENABLE_TRANSACTIONS_EXTENSIONS=false`, the catalog write routes (`POST /catalogs`, `PUT`/`DELETE /catalogs/{catalog_id}`, `POST /catalogs/{catalog_id}/collections`, `PUT`/`DELETE /catalogs/{catalog_id}/collections/{collection_id}`, `POST /catalogs/{catalog_id}/catalogs` and `DELETE /catalogs/{catalog_id}/catalogs/{sub_catalog_id}`) and the `multi-tenant-catalogs/transaction` conformance class are no longer exposed when `ENABLE_CATALOGS_ROUTE=true`. Defaults are unchanged. [#813](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/813)
- Wholly conflicting ItemCollection transactions now return `409` in non-strict mode, while mixed or incomplete failures remain `400`; strict mode retains its existing conflict exception precedence. Bulk item errors are serialized with stable `id` and `msg` fields. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- `POST /collections/{collection_id}/bulk_items` treats the path collection as authoritative. An entry whose `collection` names another value (including `[]`, `{}`, `0` or `false`) is reported in `errors` as `{"id": <items key>, "msg": "Item collection 'B' does not match path collection 'A'"}`, or rejects the batch with `400` before any write when `RAISE_ON_BULK_ERROR=true`. Previously such entries were written with `200` into the index of whichever collection the first entry named, keeping their own `collection`, so they could not be read back, and a batch posted to a nonexistent path collection was accepted if its items named an existing one; it now returns `404`. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- `POST /collections-search` now rejects a body `limit` below 1 with `400`, matching `POST /search`. Previously `0` returned `500` and `-1` a backend `400`. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- `GET /collections-search` now validates `datetime` as `GET /collections` does and returns `400` with the same detail. Previously malformed values (e.g. `garbage`, `2020-13-01T00:00:00Z`, `a/b/c`) returned `500`, and empty, inverted (end before start), double-open (`../..`, `/`) or whitespace-padded values returned `200`. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- `BaseDatabaseLogic` has a new abstract method, `check_collection_exists_sync`. Subclasses that do not inherit from the Elasticsearch or OpenSearch `DatabaseLogic` must implement it. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- With `ENABLE_STAC_VALIDATOR=true` and `RAISE_ON_BULK_ERROR` unset or `false`, a `POST /collections/{collection_id}/bulk_items` batch containing items that fail STAC validation is no longer rejected with `400`; the invalid items are reported in `errors` as `{"id": <item id>, "msg": <validator messages>}` and the valid items are written (`200`). `RAISE_ON_BULK_ERROR=true` keeps the whole-batch `400`. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- `POST /catalogs` and `POST /collections` no longer read `parent_ids` from the request body. A client that nested a new catalog or collection that way now gets `201`, but the record is created with no parent and is not listed under the catalog it named. Nest with `POST /catalogs/{catalog_id}/catalogs` or `POST /catalogs/{catalog_id}/collections` instead. [#911](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/911)
- `PATCH /collections/{collection_id}` returns `400` for any JSON Patch operation whose `path` or `from` is `/parent_ids` (or below it), including a read-only `test` or a `copy` from it, and for a root replace whose value carries `parent_ids`. Previously, with `ENABLE_STAC_VALIDATOR=false`, operations writing `/parent_ids` changed the stored membership (linking to any id, existing or not) and `remove` or `move` from it unlinked the collection; with the validator on, some of these returned `200` and were ignored. Merge patch still ignores `parent_ids`. Link and unlink with `/catalogs/{catalog_id}/collections`. [#916](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/916)
- A CQL2 text `TIMESTAMP` or `INTERVAL` date-time with no offset, or with a space for `T`, returns `400`. Neither is valid CQL2, but both were accepted before. [#926](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/926)
- `POST /search`, `POST /aggregate`, `POST /collections-search` and `POST /catalogs/{catalog_id}/search` return `400` for a body `datetime` with neither a start nor an end (`../..`, `/` or `""`), which they answered with `200` before. This comes from stac-pydantic 3.7.0; an interval open at one end is still accepted. [#936](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/936)
- `POST /search` with `"collections": []` returns an empty FeatureCollection instead of all items; an explicitly empty collection scope matches nothing, as it already did on the catalog search routes. `GET /search?collections=` is unchanged because an empty value parses to no constraint. [#935](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/935)
- A CQL2 JSON `date` or `timestamp` that is not a string, such as `{"timestamp": 1}`, and a `timestamp` with no offset, with a space for `T`, or with an offset past `23:59` return `400`, as in CQL2 text. Before, a non-string value returned `200` with no results and a timestamp with no offset was accepted; a space for `T` or an offset past `23:59` returned `500` on item search and aggregation, and `200` with no results on the collection and catalog listings. `GET /catalogs/{catalog_id}/search` on a catalog with no collections now reads `filter` as CQL2 text unless `filter-lang=cql2-json`, as on a catalog with collections, so CQL2 JSON without that parameter, or CQL2 JSON that is not an object, returns `400` instead of `200`. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865) [#915](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/915)
- `PUT /collections/{collection_id}/items/{item_id}` returns `404` for an item that doesn't exist, instead of creating it. The item is looked up in the search index, so a `PUT` right after a `POST` needs `DATABASE_REFRESH=true` or `wait_for`. With `ENABLE_REDIS_QUEUE=true`, a `PUT` returns `404` until the queue worker has indexed the item. [#881](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/881)
- With `ENABLE_DATETIME_INDEX_FILTERING=true`, a queued `PUT` and any `PATCH` (JSON Patch or merge patch, including JSON Patch `copy`/`move` and replacing all of `properties`) return `400` when they change the datetime fields the index uses, as a direct `PUT` already did. To correct a date, delete the item and create it again. [#881](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/881)
- `PUT` returns `400` when the body's `id` or `collection` differs from the path, and `POST /collections/{collection_id}/items` returns `400` for a FeatureCollection whose features name another collection. [#881](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/881)

### Fixed

- With `ENABLE_DATETIME_INDEX_FILTERING=true`, re-ingesting an existing item `id` — via `POST /collections/{collection_id}/items` with a single Item or a FeatureCollection, or through the Redis item queue — no longer writes a second copy when the new `datetime` resolves to a different physical index; it is reported as a `409` conflict (queued items go to the dead-letter queue). `PUT` item updates now bypass the item queue so the datetime-field validation is applied. [#571](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/571)
- With `ENABLE_DATETIME_INDEX_FILTERING=true`, a `PUT` item update that does not change `datetime` now overwrites the document in the physical index that already holds it instead of routing to the current write target, so an index rollover between the original write and the update no longer leaves a duplicate copy under the collection alias. [#571](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/571)
- A collection's item index is now named `items_<collection>_<uuid>` when it is created, as datetime indices already are, instead of `items_<collection>-000001`. Existing indices keep working through their alias. A collection deleted and created again no longer reuses an index name, whose sequence numbers restart, so an `ETag` from before the recreation cannot match. [#941](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/941)
- A CQL2 `filter` that parses but carries no operator, such as `{"property": "title"}`, returns `400` on `GET /collections` instead of `500`: the translator read `query["op"]` directly, so a missing `op` raised `KeyError` past the `except ValueError` guard. The same read had also made the translator's case-normalization of operator names (`IN`, `BETWEEN`, ...) dead code; both use the normalized `op` now. The collections filter path now also converts any structurally malformed filter — a missing `args`, an `args` that is not a list, or a nested node that is not an object — into `400`, as the item-search and catalog filter paths already did.
- A JSON Patch `copy` into an array index now inserts at that index and shifts later elements, as RFC 6902 requires and as `add` and `move` already did, instead of replacing the element. Previously the in-place update script replaced, so a `copy` produced a different document than the in-memory patch path used when `ENABLE_STAC_VALIDATOR=true`.
- With `ENABLE_CATALOGS_ROUTE=true`, a collection read and written back with `PUT` no longer accumulates another copy of its generated `canonical`, `duplicate` and `related` links on each round trip, extending the same deduplication that already covered `queryables`, `aggregate` and `aggregations`. Stored `related` links that are not generated — for example a DOI — are preserved. [#930](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/930)
- A `PATCH` (JSON Patch or merge patch) with `If-Match` now returns `412` rather than `404` when the document the tag refers to has been deleted from its index between the precondition check and the write — for example when the collection was deleted and recreated with the same item. This matches the `document_index != version.index` check that already covered a replacement living in another index. [#939](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/939)
- Items hidden by `HIDE_ITEM_PATH` can be updated: `PUT` and `PATCH` find them, so they can be edited or unhidden. `HIDE_ITEM_PATH` now controls read visibility only. [#881](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/881)
- `GET`/`POST /catalogs/{catalog_id}/search` on a catalog with no collections now runs the same request validation as on a populated catalog: an invalid `token`, `intersects`, `query` or CQL2 `filter` (including an unsupported operator) returns `400` instead of `200` with no features, and a `query` or `filter` field that is not queryable returns `400` with `VALIDATE_QUERYABLES=true`. A GET `collections` parameter outside the catalog's scope now returns `403`, as it does with `POST` and on populated catalogs. A valid request still returns `200` with an empty FeatureCollection. [#935](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/935)
- `/aggregate` links: with `collections` set, the response no longer carries a `collection` link to the last entry, and `self` is `/aggregate`. On `/collections/{collection_id}/aggregate`, `self` is that path, not `/collections/aggregate`. [#931](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/931)
- `fields` no longer returns `500` when it meets response-model validation. `GET`/`POST /catalogs/{catalog_id}/search` with any settings, and `GET`/`POST /search` and `GET /collections/{collection_id}/items` with `ENABLE_RESPONSE_MODELS=true`, now return `200` with the requested projection. Responses with a non-empty `include` or `exclude` skip response-model validation, since projected features need not be valid STAC Items. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- A collection read and written back with `PUT` no longer gets another copy of its `queryables`, `aggregate` and `aggregations` links on each round trip. Stored links with these relations are dropped on read when the server generates them, as stac-fastapi already does for `self` and `root`. [#930](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/930)
- CQL2 text: `NOT LIKE`, `NOT IN` and `NOT BETWEEN` now return the items that do not match; before, they returned the items that match. `NOT` before a parenthesized condition, such as `NOT (a OR b)`, no longer returns `400`. [#926](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/926)
- A CQL2 text `DATE` that is not an RFC 3339 date, or a `TIMESTAMP` that is not an RFC 3339 date-time, returns `400` on every route. Before, `DATE('2000-19-39')` returned `500` on item search and aggregation, and `TIMESTAMP('2020-13-01T00:00:00Z')` was read as January 13. A `TIMESTAMP` is checked as written, so an offset past `23:59` such as `+25:00`, which returned `500` on item search and aggregation, also returns `400`. [#926](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/926)
- An operator that the filter translator does not support, such as `t_intersects`, returns `400` with a detail that names it. Before, the same operator in CQL2 JSON got "Q() can only accept dict with a single query" on search and aggregation, and a backend parsing error on the collection listing. [#926](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/926)
- `GET /collections` returns `400` for a filter that is only `TRUE` or `FALSE`, or CQL2 JSON that is not an object. Before, a CQL2 JSON `false` was ignored and `true` failed with `500`. [#926](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/926)
- CQL2 JSON date literals (`{"date": "2020-01-01"}`) now filter date properties such as `created`; before, Elasticsearch and OpenSearch rejected the query and the request failed with `500`. The datetime index selection reads timestamp literals (`{"timestamp": "..."}`) as their values; before, it read them as the text `{'timestamp': '...'}`. [#926](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/926)
- A CQL2 JSON `date` that is not an RFC 3339 date, a `timestamp` that is not an RFC 3339 date-time, or an `interval` bound that is neither returns `400` on every route that takes a filter, with a detail that names the value. Before, a bad `date` or `timestamp` returned `500` on item search, aggregation and catalog search, and `200` with no results on the collection and catalog listings. `/catalogs/{catalog_id}/search` on a catalog with no collections checks the filter as on any other catalog and returns `400` for an invalid one instead of `200`: GET checks CQL2 text and JSON syntax and literals, and POST checks CQL2 JSON literals. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865) [#915](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/915)
- `POST /search` and `POST /catalogs/{catalog_id}/search` now return `400` for an empty `token` in the request body, as the GET routes already do, instead of restarting at the first page. Valid next tokens are unchanged. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- `POST /search`, `POST /catalogs/{catalog_id}/search` and `POST /collections-search` return `400` instead of `500` for a malformed `limit` query parameter. A query `limit` below 1, which item search answered with `200` and no features, is also rejected. Values above 10000, including a `POST /collections-search` body `limit` that previously returned a backend `400`, are cropped to 10000 as OGC API - Features requires (Req. 22 C). `GET /collections` and `GET /collections-search` also crop a `limit` above 10000 instead of returning a backend `400`. A body `limit` still takes precedence over the query string. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- `GET /catalogs` now returns a `next` link once a page is full, like the other catalog listing routes, and the link keeps the request's query parameters. Before, the response had no `next` link, so clients could not page past the first `limit` catalogs. The pagination token is now the same opaque URL-safe base64 the other catalog routes use, instead of the raw sort values joined with `|`; a hand-built raw token, or any token that is not a list of sort values, is ignored and returns the first page. With the raw format, a catalog id containing `|` would have sent the `next` link back to page 1.
- `GET /collections`, `GET /collections-search` and `POST /collections-search` now use an opaque URL-safe base64 pagination token instead of the sort values joined with `|`. A collection id or sort value containing `|` no longer sends the `next` link back to page 1, and a page ending on a collection whose sort field is missing or empty no longer resumes at the wrong position. A raw token from the old format, or any other invalid token, is ignored and returns the first page. Follows up the review of [#910](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/910).
- `GET /collections`, `GET /collections-search`, `POST /collections-search` and the catalog listing routes (`GET /catalogs`, `/catalogs/{catalog_id}/collections`, `/catalogs/{catalog_id}/catalogs` and `/catalogs/{catalog_id}/children`) no longer return a `next` link on a last page that holds exactly `limit` results, below the 10000 `limit` cap. [#910](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/910)
- `POST /collections/{collection_id}/bulk_items` now writes every item to the path collection. An item whose `collection` is absent, `null` or `""` is written with the path collection instead of returning `500` (a `[]` `collection`, which also returned `500`, is now reported as a mismatch; see Breaking Changes), and a batch naming several collections is no longer written to the index of whichever collection the first item named. A nonexistent path collection returns `404`. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- Datetime-filtering tests now derive index and alias names from `STAC_ITEMS_INDEX_PREFIX`, and the CQL2 datetime filter tests delete their collection even when an assertion fails, so a custom prefix or a single failure no longer cascades into unrelated failures. [#882](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/882)
- Datetime-filtering tests now pass with `ENABLE_STAC_VALIDATOR` either on or off: items get a `start_datetime`/`end_datetime` range that contains their `datetime`, and the ordering test turns the validator on itself. Two alias tests now assert their expected alias instead of returning it, and `test_search_count_timeout` deletes its collection even when it fails, so it can be rerun. [#900](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/900)
- Next links on `/catalogs/{catalog_id}/collections`, `/catalogs/{catalog_id}/catalogs`, `/catalogs/{catalog_id}/children` and `/catalogs/{catalog_id}/collections/{collection_id}/items` keep the request's query parameters. They previously kept only `limit` and `token`, so later pages dropped `type`, `bbox` and `datetime`. [#909](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/909)
- Item search, catalog search and collection item listing now return `400` for malformed pagination tokens, meaning any token that is not a base64-encoded JSON list with one value per sort field. Tokens that decode to `null`, and on OpenSearch to `{}` or `[]`, previously restarted at the first page and are now rejected. Valid next tokens and collection/catalog cursors are unchanged. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- `POST /collections/{collection_id}/bulk_items` now reports values in `items` that are not JSON objects, or that lack a non-empty string `id`, per item in `errors` (keyed by their `items` key) and writes the rest of the batch; with `RAISE_ON_BULK_ERROR=true` the batch is rejected with `400` and nothing is written. Previously these entries returned `500` or were silently counted as skipped. Valid bulk inserts are unchanged. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- `POST /collections-search` now returns `400` instead of `500` when body fields have invalid types or values, such as a non-numeric `limit`, malformed `bbox` or invalid `datetime`. Valid collection searches are unchanged. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- `GET /collections`, `GET /collections-search` and `POST /collections-search` return `400` instead of `500` for a `query` that is not a JSON object of operator objects, such as `5`, `[1]` or `{"title": 5}`. The JSON values `0`, `false`, `""` and `[]`, and operators other than `eq`, `ne`, `neq`, `gt`, `gte`, `lt`, `lte`, `in` and `contains`, which were ignored before (`200` with unfiltered results), now also return `400`. `null` and `{}` still mean no query. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- Aggregation GET requests now return `400` for malformed CQL2 JSON/text filters, malformed intersects JSON, and invalid combinations such as bbox with intersects. POST validation and valid aggregation behavior are preserved. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- Deleting a Catalog now removes its ID from direct child Catalog and Collection parent lists before deleting the Catalog, preserving other parents and resource data. Cleanup is prospective only and requires callers to serialize graph mutations; it does not repair historical orphans or fence concurrent writes. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- GET item search, catalog search and collection item listing now return `400` for malformed JSON query/filter parameters and CQL2 text syntax; search also rejects malformed intersects JSON. Unrelated server failures retain their existing behavior. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- PATCH media types are normalized case-insensitively, merge patches follow RFC 7386 recursion, literal object-member names, empty-object handling and null removal with or without validation, and invalid JSON Patch operations return `400` without leaking a `TypeError`. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- Item and collection PATCH now reject identity, collection-type, and legacy rename changes before direct writes, including missing collection targets. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- Catalog creation uses atomic create-only indexing, and catalog conformance, queryables, unlink and deletion-race paths return `404` for missing catalog resources without overwriting existing documents. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- Make Collection creation atomic in Elasticsearch and OpenSearch: concurrent creations of the same ID return one `201 Created` and one `409 Conflict`, preserving the winner and provisioning its item index only once. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- `PUT /collections/{collection_id}` and validator-enabled `PATCH /collections/{collection_id}` no longer drop a collection's catalog memberships in Elasticsearch and OpenSearch. Stored `parent_ids` are kept, a `parent_ids` in the request body is ignored, and the write is conditional on the version read, retrying on a concurrent link or unlink and returning `409` if conflicts persist. [#813](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/813)
- `POST /collections`, `PUT /collections/{collection_id}` and `PATCH /collections/{collection_id}` responses now include the catalog `related`/`parent` links and other extension links that `GET /collections/{collection_id}` returns; the extension names were being passed as `"str"`. [#813](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/813)
- Linking a collection to a catalog (`POST /catalogs/{catalog_id}/collections` with `{"id"}`) and unlinking it (`DELETE /catalogs/{catalog_id}/collections/{collection_id}`) now update only `parent_ids` in one atomic scripted update, so a concurrent collection `PUT` is no longer overwritten. The update retries on version conflicts and returns `409` if they persist. [#813](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/813)
- Catalog writes no longer overwrite concurrent writes in Elasticsearch and OpenSearch. Linking and unlinking a sub-catalog (`POST /catalogs/{catalog_id}/catalogs` with `{"id"}`, `DELETE /catalogs/{catalog_id}/catalogs/{sub_catalog_id}`) update only `parent_ids` in one atomic scripted update. `PUT /catalogs/{catalog_id}` keeps the stored `parent_ids` and writes conditionally on the version read, retrying on a concurrent link or unlink. Both return `409` if conflicts persist. `create_catalog` is now create-only. [#813](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/813)
- Isolate JSON Patch script parameters so distinct and repeated values are not overwritten during PATCH operations. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- The Elasticsearch and OpenSearch module entrypoints now start when `.env` does not supply `APP_HOST`, `APP_PORT`, and `RELOAD`. Launchers preserve `.env` settings with process environment overrides and defaults of `0.0.0.0`, `8000`, and `true`. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- Fixed `make image-es-os` not rebuilding the dev image (recipe indented with spaces) and disabled the compose rate limit for OpenSearch `make test-*` targets so local catalogs tests don't fail with 429. [#893](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/893)
- `GET /collections`, `GET /collections-search` and `POST /collections-search` now return `200` instead of `500` when the `fields` includes match nothing in a collection, such as `fields=doesnotexist`. Each such collection is returned as `{"id": ...}`, as item search keeps `id` and `collection` for items. Item search output is unchanged. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)
- GET `/search`, `/catalogs/{catalog_id}/search`, `/collections/{collection_id}/items`, `/collections` and `/collections-search`, and `POST /collections-search`, now ignore an empty or sign-only `fields` entry. An empty entry returned `500`, and a bare `+` returned `500` or features with only `id` and `collection`. Now `fields=a,` behaves like `fields=a` and `fields=,` like no `fields`. Valid selectors are unchanged. [#865](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/865)

### Updated

- Updated `stac-pydantic` to `>=3.7,<3.8`. [#936](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/936)
- Replaced `pygeofilter` with `cql2>=0.6.0,<0.7.0`. [#926](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/926)
- Capped `stac-valid` at `<4.7`; it had no upper bound since [#853](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/853).

## [v7.2.0] - 2026-09-19

### Added

- A `Warning` response header is now returned when a full Catalog or Collection body is POSTed to `POST /catalogs/{catalog_id}/collections` or `POST /catalogs/{catalog_id}/catalogs` for an existing `id`. The header indicates that the resource was linked but the posted content was not applied, and points to the `PUT` endpoint for updates. [#814](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/814)

### Breaking Changes

- `POST /catalogs/{catalog_id}/collections` and `POST /catalogs/{catalog_id}/catalogs` now return `200 OK` instead of `201 Created` when linking an existing `id`, and `404 Not Found` when the parent or referenced resource does not exist. `DELETE /catalogs/{id}` returns `404` (instead of `204`) when `id` is not a Catalog, and core `/collections` endpoints return `404` when `id` belongs to a Catalog. [#814](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/814) [#866](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/866)

### Fixed

- `POST /catalogs/{catalog_id}/collections` and `POST /catalogs/{catalog_id}/catalogs` now return `200 OK` when linking an existing resource (previously `201 Created`), per the Multi-Tenant Catalogs spec. `201 Created` is reserved for newly created documents, so clients can distinguish "created" from "linked" responses; a full body POSTed for an existing `id` links the resource without replacing the stored document. [#814](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/814)
- `POST /catalogs/{catalog_id}/catalogs` now returns `404 Not Found` when the parent catalog does not exist, and an `{"id"}` (ObjectUri) payload referencing a nonexistent catalog returns `404` instead of silently creating a stub catalog. [#814](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/814)
- `DELETE /catalogs/{catalog_id}` now verifies the document exists and is a Catalog before deleting, returning `404 Not Found` otherwise. Previously, deleting a catalog whose `id` matched a Collection document silently deleted the Collection, since catalogs and collections share the same index. Catalog writes (`POST /catalogs` and internal catalog updates) now also reject ids that collide with a non-Catalog document with `409 Conflict`, so a catalog operation can never overwrite Collection data. Symmetrically, `find_collection` now verifies `type == "Collection"`, so core `/collections` endpoints no longer return, update, or delete Catalog documents when a catalog's `id` is passed. [#866](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/866)

### Updated

- Updated `stac-fastapi-catalogs-extension` to `v1.0.0`. Conformance classes now advertise `v1.0.0` URIs (replacing `v1.0.0-rc.*`), and every entity in the `/catalogs/{catalog_id}/children` response now includes `root`, `self`, and `parent` links per STAC API - Children v1.0.0. [#863](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/863)

## [v7.1.0] - 2026-09-10

### Added

- Added configurable sort field remapping via `STAC_FASTAPI_ITEMS_SORT_FIELD_REMAPS` (items) and `STAC_FASTAPI_COLLECTIONS_SORT_FIELD_REMAPS` (collections).
- Added file-based sort remap configuration via `STAC_FASTAPI_ITEMS_SORT_FIELD_REMAPS_FILE` and `STAC_FASTAPI_COLLECTIONS_SORT_FIELD_REMAPS_FILE`.
- Added automatic keyword-sort remap detection for explicitly declared text fields with keyword subfields, including collection `title` mappings. [#854](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/854)

### Breaking Changes

- **stac-fastapi v7.0.0 Upgrade:** The `bulk_item_insert` method now returns a structured `BulkTransaction` dictionary with `received`, `success`, `skipped`, and `errors` fields instead of a string message. Code that expects a string response will need to be updated to access the dictionary fields instead. [#858](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/858)

### Changed

- Updated stac-fastapi dependencies to v7.0.0 (`stac-fastapi.types`, `stac-fastapi.api`, `stac-fastapi.extensions`). [#858](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/858)
- Default collection title mappings now index `title` as `text` with a `title.keyword` subfield so collection titles are sortable without custom mapping. [#854](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/854)

## [v7.0.0] - 2026-08-27

### Breaking Changes

- **Application Factory Pattern (#810):** Removed global `app` variables from backend `app.py` modules in favor of `create_app()`. Downstream deployments running Uvicorn/Gunicorn must update their commands to use `create_app` with the `--factory` flag (e.g., `uvicorn stac_fastapi_opensearch.app:create_app --factory`).
- **Dynamic Extension Manager (#792):** Replaced global extension dictionaries with a dynamic dataclass manager. Direct mutation of global extension dictionaries is no longer supported; custom routes or overrides should now be passed via `extra_map` or the new extension manager interface.

### Added

- Added `app.extraContainers` to allow injecting additional sidecar containers into the Deployment.
- Added `app.envFrom` to allow configuring container `envFrom` sources.
- Added `app.extraEnv` to allow adding additional container environment entries. [#796](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/796)

### Changed

- Integrated `uv` for dependency management across local development, Docker containers, and CI/CD pipeline. Updated `pyproject.toml` to use `uv` workspace configuration, Dockerfiles to use the official `uv` image with build cache mounts, and CI/CD workflow to use `astral-sh/setup-uv` action. This ensures consistent, reproducible dependency resolution and faster builds across all environments. [#845](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/845)
- Refactored extension initialization to use a dynamic `Extensions` manager class rather than global dictionaries. This eliminates configuration state leakage across instances and allows developers to easily inject custom out-of-tree endpoints (via `extra_map`) or override core extensions without monkey-patching. [#792](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/792)
- Transitioned backend applications to use the factory pattern (`create_app`), fully supporting Uvicorn's `--factory` flag. This eliminates global state side-effects on import, guarantees memory isolation per worker, and allowed for the removal of extensive state-resetting boilerplate in `conftest.py`. [#810](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/810)

### Fixed

- Fixed Redis pagination for POST requests. Properly handled pagination tokens for the previous, self, and next links in the response. [#808](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/808)
- Fixed Helm chart redis values. Settings are now propagated to the sfeos pod. [#829](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/829)
- Implemented STAC validation for PATCH and PUT requests on Items and Collections. Previously, patch operations bypassed the STAC validator. Now, when `ENABLE_STAC_VALIDATOR=true`, the final item or collection state is computed in-memory and validated prior to any database writes. This guarantees invalid resources are rejected before saving, and uniformly protects both endpoints against invalid JSON Patch (RFC 6902) and Merge Patch payloads.[#827](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/827)

### Updated

- Updated stac-fastapi parent dependencies from v6.3.0 -> v6.3.2 [#786](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/786)
- Updated stac-fastapi parent dependencies from v6.3.2 -> v6.4.1 [#812](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/812)
- Updated stac-fastapi parent dependencies from v6.4.1 -> v6.5.0 [#849](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/849)
- Update sort extension to use new conformance classes in app.py for search, collection search, and item search endpoints [#812](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/812)


## [v6.19.0] - 2026-06-23

### Added

- Added `CatalogsSearchExtension` support to enable scoped search within catalogs and their descendants. Catalog search uses BFS DAG traversal to discover all descendant collections and enforces scope with 403 Forbidden when users request out-of-scope collections. Supports all search parameters (datetime, intersects, sortby, limit, token) via pass-through to core search logic. [#782](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/782)

### Fixed

- Fixed test suite compatibility with FastAPI >= 0.137.0 by applying a monkey-patch to `add_route_dependencies` that safely recurses through `_IncludedRouter` wrappers. Also fixed "shared state leak" in `app_basic_auth` fixture by rebuilding extensions and clients to prevent route mutations from affecting other tests. [#784](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/784)
- Fixed CQL2 `LIKE` filters silently returning no results on `GET /search`, `GET /aggregate`, and `GET /collections` when the search term began with a valid percent-escape (e.g. `%banks%`, `%data%`). Query parameters are already URL-decoded by Starlette, so the extra `unquote_plus` was double-decoding the filter and corrupting those terms; the decoded value is now parsed directly. [#783](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/783)

### Updated

- Updated stac-fastapi parent dependecies from v6.2.1 -> v6.3.0 [#784](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/784)
- Updated `stac-fastapi-catalogs-extension` to `v0.5.0`. [#783](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/783)

## [v6.18.0] - 2026-06-13

### Added

- Added `HIDE_ALTERNATE_PARENTS` environment variable (default `False`) to suppress `rel="related"` and `rel="duplicate"` links for alternate parents in poly-hierarchy. Useful for multi-tenant deployments to prevent information leakage about other tenants. When enabled, only the contextual `rel="parent"` link is advertised. [#768](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/768)
- Added `VALIDATE_BEFORE_QUEUE` environment variable to control validation timing when using Redis queue. When set to `true` (default), validates items on the API thread before queuing for strict data quality. When set to `false`, defers validation to the background worker for maximum API throughput. Applies to single items, feature collections, and item updates. [#742](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/742)
- Added `MAX_BATCH_SIZE` and `MAX_BATCH_ERROR_SIZE` environment variables to enable chunked validation with fail-fast thresholds. When `MAX_BATCH_SIZE` > 0, items are validated in chunks and validation stops immediately if errors exceed `MAX_BATCH_ERROR_SIZE`. This optimizes CPU usage for high-volume ingestion by preventing wasted validation cycles on hopelessly broken payloads. [#742](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/742)
- Added `ENABLE_STAC_VALIDATOR` environment variable to enable strict STAC schema validation on ingestion via the Python `stac-validator`. [#742](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/742)
- Added `[validator]` installation extra to `stac-fastapi-core`, `elasticsearch`, and `opensearch` packages. [#742](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/742)
- Added `ENABLE_TOPOLOGY_VALIDATION` environment variable to enable lightweight pure-Python validation of geospatial data. When enabled, validates all coordinates fall within WGS84 bounds (±180° longitude, ±90° latitude) and detects improper antimeridian crossing in Polygon and MultiPolygon geometries. Provides zero-dependency spatial validation that integrates seamlessly with chunked validation and fail-fast thresholds. [#742](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/742)
- Added `MAX_TOPOLOGY_VERTICES` environment variable to set the maximum number of vertices allowed in polygon rings during topology validation. Defaults to 5000 vertices per ring. Prevents denial-of-service attacks from geometries with excessive vertices that could lock up the API thread. Only applies when `ENABLE_TOPOLOGY_VALIDATION` is enabled. [#742](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/742)

### Updated

- Updated `stac-fastapi-catalogs-extension` to `v0.4.0`. [#768](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/768)

## [v6.17.2] - 2026-06-10

### Updated

- Updated prometheus-fastapi-instrumentator to v8.0. [#770](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/770)

## [v6.17.1] - 2026-06-06

### Fixed

- Use collections index mapping when translating CQL2 filters in `get_all_collections()` to fix wrong field paths for collection fields. [#754](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/754)
- Fixed pagination timeout when searching items with null datetime values (time-range items). Added proper fallback handling for `datetime`, `start_datetime`, and `end_datetime` fields in sort clauses to ensure stable pagination tokens. [#756](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/756)

## [v6.17.0] - 2026-05-25

### Added

- Added test for conformance endpoint in catalogs extension. [#727](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/727)
- Added update scoped collection endpoint. [#744](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/744)
- Helm chart: added `app.image.addSuffix` bool (default `true`) to allow disabling the automatic `-es`/`-os` suffix on the image repository. [#743](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/743)
- Helm chart: added `app.extraVolumeMounts` and `app.extraVolumes` to support mounting additional volumes into the application container. [#743](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/743)

### Fixed

- Use `get_bool_env` instead of `os.getenv` for `ENABLE_DATETIME_INDEX_FILTERING` checks to ensure proper boolean evaluation of the environment variable. [#731](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/731)

### Removed

- geojson-pydantic dependency. [#728](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/728)

### Updated

- Updated catalogs extension to v0.2.0. [#727](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/727)
- Updated catalogs extension to v0.3.0. [#744](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/744)
- Updated error handling and messaging related to the Catalogs extension. [#744](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/744)

## [v6.16.0] - 2026-04-16

### Added

- Updated item index name generator (`index_by_collection_id`) to use hashlib instead of hex encoding. [#661](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/661)
- Added customizable root `/queryables` endpoint with dynamic union (`ROOT_QUERYABLES_UNION`) and static override (`STAC_QUERYABLES_CONFIG`) configuration options. [#612](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/612)
- Added advice to Readme about linking an already existing Collection to a Catalog, simply by POSTing the collection's ID. [#646](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/646)
- Added CQL2 Abstract Syntax Tree (AST) structure for efficient query parsing and datetime-based indexes. [#659](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/659)
- Made `ES_MAX_URL_LENGTH` configurable via environment variable (default: `4096`). This value should match the `http.max_initial_line_length` setting in your Elasticsearch/OpenSearch server configuration. [#656](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/656)
- Added Docker Compose deployment files for quick setup with pre-built images from GHCR. [#707](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/707)
- Added custom mappings integration for Dynamic Templates and Collections. Added logic to merge list of dict for Dynamic Template. [#643](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/643)

### Changed

- Added dependabot to check for updates to gh-actions weekly. [#686](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/686)
- Improved `mappings.py` for code reusability. [#643](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/643)

### Security

- GitHub Actions: Pinned all workflow actions to strict SHA digests to mitigate supply-chain vulnerabilities and resolve Zizmor scanner findings. [#670](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/670)

### Updated

- Updated Elasticsearch version in CI/CD compose.yml to 9.3.2 from 8.19.5 [#688](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/688)
- Updated `elasticsearch[async]` Python dependency from ~=8.19.1 to >=8.19.1,<9.4.0 [#688](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/688)
- Simplified, cleaned up CI/CD GitHub workflow in `cicd.yml` [#688](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/688)
- Updated, loosened fastapi, uvicorn and starlette libraries and moved shared deps to core. [#687](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/687)

## [v6.15.0] - 2026-04-04

### Added

- Added coerce control via `STAC_FASTAPI_ES_COERCE_GLOBAL` env var to enable strict type checking by disabling automatic type conversion at the index level. [#649](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/649)
- Added CQL2 Abstract Syntax Tree (AST) structure for efficient query parsing and datetime-based indexes. [#659](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/659)
- Made `ES_MAX_URL_LENGTH` configurable via environment variable (default: `4096`). This value should match the `http.max_initial_line_length` setting in your Elasticsearch/OpenSearch server configuration. [#656](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/656)

### Fixed

- Fixed bulk duplicate detection: replaced manual `exist_ok` pre-check with ES/OS native `op_type="create"`. Bulk operations now correctly raise `ItemAlreadyExistsError` when `RAISE_ON_BULK_ERROR=true`, or count duplicates as "skipped" when `false`, instead of throwing raw `BulkIndexError`. [#638](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/638)
- Fixed `add_collections_to_body` to handle empty `collection_ids` gracefully, preventing an invalid empty `terms` filter from being added to the query body. [#656](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/656)
- Made Redis queue operations atomic using pipelines (MULTI/EXEC) in `queue_items`, `mark_items_processed`, `remove_item`, and `save_failed_items` to prevent ghost entries where IDs exist in ZSET but data is missing from HASH.
- Added periodic lock refresh (every 60s) to `item_queue_worker` to prevent distributed lock expiration during long-running batch processing. The worker now stops processing when the lock is lost and checks `owned()` before releasing to avoid releasing another worker's lock.


## [v6.14.1] - 2026-03-24

### Added

- Added advice to Readme about linking an already exiting Collection to a Catalog, simply by POSTing the collection's ID. [#646](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/646)
- Add catalogs option to es/os install. [#653](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/653)

### Updated

- Updated POST /catalogs/catalogId/collections endpoint to accept an id of an existing collection to link it to the catalog. [#644](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/644)

### Fixed

- Made the stac-fastapi-catalogs-extension an optional dependency, installable via `stac-fastapi-core[catalogs]`. [#652](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/652)

## [v6.14.0] - 2026-03-19

### Changed

- Updated SFEOS Tools CLI section in README with expanded documentation for `load-data` command and standardized options [#637](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/637)

### Updated

- Updated CI/CD testing to use OpenSearch 3.5.0 instead of 2.19.3. [#631](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/631)
- Refactored serializers and catalog extension to eliminate duplicated code by extracting helper methods: `_create_child_link()` for child link generation, `_set_collection_defaults()` for STAC Collection field initialization, and `_deserialize_assets()` for asset handling. This improves maintainability by centralizing common logic into single-source-of-truth implementations. [#629](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/629)

### Fixed

- Ensure that queryable mapping, when processing CQL2 queries, does not add duplicate fields to ES/OS queries.[#616](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/616)
- Added pagination support to GET `/catalogs/{catalog_id}/collections` endpoint with `limit` (default: 10, max: 100) and `token` parameters. Fixed missing `numberReturned` and `numberMatched` context fields. Normalized error handling. [#632](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/632)
- Fixed `json_patch_item` datetime validation for datetime-based indexes: PATCH operations on datetime fields (`properties/datetime`, `properties/start_datetime`, `properties/end_datetime`) no longer raise an error when the value is unchanged. Validation now compares old and new values before rejecting the operation, consistent with `update_item` (PUT) behavior. [#636](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/636)
- Fixed issue with POST /collections-search cql2-json filter. [#639](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/639)

## [v6.13.0] - 2026-03-14

### Added

- Added `filter_indexes_by_datetime_range` for selecting indexes using range intersection between query `[start_datetime, end_datetime]` and index temporal extent, used when `USE_DATETIME=false`.
- Added Prometheus metrics support via `prometheus-fastapi-instrumentator`. Install the optional extra (`pip install stac-fastapi-elasticsearch[metrics]` or `pip install stac-fastapi-opensearch[metrics]`) to expose a `/metrics` endpoint with request counts, latency histograms, and in-progress gauges. [#622](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/622)
- Implemented the Multi-Tenant Catalogs DAG specification (v1.0.0-beta.4). Structural links (`parent`, `child`) are now dynamically generated at runtime to support true poly-hierarchy. Scoped endpoints now feature locked contextual breadcrumbs (`rel="parent"`) with alternative parents exposed as `rel="related"`. Added `rel="canonical"` and `rel="duplicate"` links to Collections to support graph deduplication, and optimized catalog list endpoints to prevent N+1 queries. [#624](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/624)
- Added datetime-only index filtering: when no collections are specified but a datetime range is provided, `DatetimeBasedIndexSelector` now filters indexes across all collections by the given time range instead of falling back to a wildcard.
- Retry for datetime searches on `NotFoundError` error retry for database connection errors `ConnectionError`, `ConnectionTimeout` to resolve cache race conditions. [#605](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/605)

### Changed

- Improved `item_queue_worker.py` error handling: bulk errors are now logged immediately and failed item IDs are extracted from all bulk operation types.
- Fixed local OS tests fail by setting `DATABASE_REFRESH=true` in Docker Compose so documents are refreshed immediately after create/update/delete operations, preventing stale read-after-write results that caused item update/delete tests to fail.[#627](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/627)

### Fixed

- Fixed application logs not being visible when running via uvicorn by adding `force=True` to `logging.basicConfig`, preventing uvicorn's logging configuration from overriding the application's log setup.

## [v6.12.0] - 2026-02-26

### Added

- Added free-text search (`q` parameter) support to GET `/collections/{collection_id}/items` endpoint. The `q` parameter accepts comma-separated search terms (e.g., `?q=hello,world`) and uses OR logic to match items containing any of the specified terms. Also added support for GET `/search` endpoint with comma-separated values. [#613](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/613)
- Added code to remove `assets.` prefix from queryables, as is done with `properties.`. [#602](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/602)

### Changed

- Modernized free-text search to use `multi_match` query instead of restrictive `query_string` for intelligent text field analysis, supporting tokenization, lowercasing, partial word matching, and typo tolerance via `fuzziness="AUTO"`. Added `FREE_TEXT_FIELDS` environment variable for configurable field searching and field boosting support. [#613](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/613)
- Refactored type hints to use Python 3.10+ syntax (PEP 604): replaced `Optional[X]` with `X | None`, `Dict` with `dict`, `List` with `list`, and removed unused typing imports across all modules. [#607](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/607)

### Updated

### Fixed

- Fixed `numberMatched=null` responses by adding a configurable `COUNT_TIMEOUT` and awaiting the count task with `asyncio.wait_for`, preventing premature returns while avoiding delays to `/search` responses when the count operation is slow.[#610](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/610)
- stac-fastapi libraries to v6.2.1. [#606](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/606)

## [v6.11.0] - 2026-02-18

### Added

- Added Sentry SDK integration for error tracking, performance monitoring, and release tracking with configuration via environment variables. [#601](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/601)
- Added Redis queue for async item processing (`ENABLE_REDIS_QUEUE`) to avoid race conditions when concurrent requests modify index aliases during datetime-based indexing. Includes `item_queue_worker.py` script for processing queued items. [#599](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/599)
- Added configuration variables for Redis queue: `QUEUE_BATCH_SIZE`, `QUEUE_FLUSH_INTERVAL`, `QUEUE_KEY_PREFIX`, `WORKER_POLL_INTERVAL`, `WORKER_MAX_THREADS`. [#599](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/599)
- Moved alias cache from in-memory to Redis for consistency across multiple worker instances. [#599](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/599)

### Changed

- Updated database_logic by removing the hard coded sortable_fields and delegating schema validation to the database. Error handling is included if sorting is requested with invalid fields or bad query syntax is used. [#582](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/582)
- **Breaking Change:** Redis is now required when datetime-based indexing (`ENABLE_DATETIME_INDEX_FILTERING=true`) is enabled. Index alias mappings from ES/OS are cached in Redis, search queries read from cache, while insert operations always fetch fresh aliases from ES/OS and refresh the cache. [#599](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/599)
- Optimized `prepare_bulk_actions` to check index size only for the first item in a batch instead of all items, reducing redundant size checks. [#599](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/599)
- Added index refresh before size check in `is_index_oversized` to ensure recently inserted documents are visible, preventing race conditions. [#599](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/599)

## [v6.10.2] - 2026-02-10

### Fixed

- Fixed `ES_API_KEY` authentication, which was non-functional. The previous implementation set an `x-api-key` header, which is not recognized by Elasticsearch. Now uses the native `api_key` parameter in elasticsearch-py, which correctly sends the `Authorization: ApiKey` header. Also prevents `ValueError` when both API key and basic auth environment variables are set. [#598](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/598)

## [v6.10.1] - 2026-02-04

### Changed

- Updated catalog documentation to clarify that all catalogs use flat canonical endpoints (`/catalogs/{catalog_id}`) regardless of hierarchy depth. Nested routes like `/catalogs/id1/catalogs/id2` are not supported. Child discovery uses `/catalogs/{catalog_id}/catalogs` which returns links to canonical endpoints. [#596](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/596)

### Fixed

- Fixed bulk_sync_prep_create_item to properly detect duplicates across indexes. [#575](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/575)
- Fixed end_datetime selection when splitting indices in a datetime-based indexing strategy. [#591](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/591)

## [v6.10.0] - 2026-01-22

### Added

- Added Helm chart for ES or OS in-cluster deployment [#455](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/455)
- Added configurable hidden item filtering via HIDE_ITEM_PATH environment variable. [#566](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/566)

### Changed

- Added `PUT /catalogs/{catalog_id}` endpoint to update existing catalogs. Allows modification of catalog metadata (title, description, etc.) while preserving internal fields like parent_ids and catalog relationships. [#573](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/573)
- Added catalog poly-hierarchy support with hierarchical catalog endpoints (`GET /catalogs/{catalog_id}/catalogs` and `POST /catalogs/{catalog_id}/catalogs`), enabling unlimited nesting levels and allowing catalogs to belong to multiple parent catalogs simultaneously. Includes cursor-based pagination and performance optimizations. [#573](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/573)
- Added end_datetime alias for datetime-based indexes with use_datetime=false, so that start_datetime/end_datetime queries select a smaller range of indexes (limiting the end) [#537](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/537)

## [v6.9.0] - 2026-01-09

### Added

- Added `STAC_FASTAPI_ES_MAPPINGS_FILE` environment variable to support file-based custom mappings configuration.
- Added configuration-based support for extending Elasticsearch/OpenSearch index mappings via environment variables, allowing users to customize field mappings without code change through `STAC_FASTAPI_ES_CUSTOM_MAPPINGS` environment variable. Also added `STAC_FASTAPI_ES_DYNAMIC_MAPPING` variable to control dynamic mapping behavior. [#546](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/546)

### Changed

- `filter_fields` supports wildcard declarations (`*`) for including and excluding fields, where `properties.*.lat` include would include any extension's with a `lat` attribute.  The same functionality is included in the exclude fields. If field is explicitly included in the include fields it cannot be explicitly excluded. [#567](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/567)

### Fixed

- Optimized test execution by implementing single Docker image for both Elasticsearch and OpenSearch. Tests now reuse a single pre-built image instead of rebuilding for each test suite. [#570](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/570)

### Updated

- Reorganized README configuration reference into logical sections for better readability. [#569](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/569)

## [v6.8.1] - 2025-12-15

### Changed

- Implemented a safety-first deletion policy for the catalogs endpoint to prevent accidental data loss. Collections are now never deleted through the catalogs route; they are only unlinked and automatically adopted by the root catalog if they become orphans. Collection data can only be permanently deleted via the explicit `/collections/{collection_id}` DELETE endpoint. This ensures a clear separation between container (catalog) deletion and content (collection/item) deletion, with data always being preserved through the catalogs API. [#562](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/562)

### Removed

- Removed `cascade` parameter from `DELETE /catalogs/{catalog_id}` endpoint. Collections are no longer deleted when a catalog is deleted; they are unlinked and adopted by root if orphaned. [#562](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/562)

## [v6.8.0] - 2025-12-15

### Added

- Environment variable `VALIDATE_QUERYABLES` to enable/disable validation of queryables in search/filter requests. When set to `true`, search requests will be validated against the defined queryables, returning an error for any unsupported fields. Defaults to `false` for backward compatibility.[#532](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/532)
- Environment variable `QUERYABLES_CACHE_TTL` to configure the TTL (in seconds) for caching queryables. Default is `1800` seconds (30 minutes) to balance performance and freshness of queryables data. [#532](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/532)
- Added optional `/catalogs` route support to enable hierarchical catalog browsing and navigation. [#547](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/547)
- Added DELETE `/catalogs/{catalog_id}/collections/{collection_id}` endpoint to support removing collections from catalogs. When a collection belongs to multiple catalogs, it removes only the specified catalog from the collection's parent_ids. When a collection belongs to only one catalog, the collection is deleted entirely. [#554](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/554)
- Added `parent_ids` internal field to collections to support multi-catalog hierarchies. Collections can now belong to multiple catalogs, with parent catalog IDs stored in this field for efficient querying and management. [#554](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/554)
- Added GET `/catalogs/{catalog_id}/children` endpoint implementing the STAC Children extension for efficient hierarchical catalog browsing. Supports type filtering (?type=Catalog|Collection), pagination, and returns numberReturned/numberMatched counts at the top level. [#558](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/558)
- Implemented context-aware dynamic linking: catalogs use dynamic `rel="children"` links pointing to the `/catalogs/{id}/children` endpoint, and collections have context-dependent `rel="parent"` links (pointing to catalog when accessed via `/catalogs/{id}/collections/{id}`, or root when accessed via `/collections/{id}`). Catalog links are only injected in catalog context. This eliminates race conditions and ensures consistency with parent_ids relationships. [#559](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/559)

### Changed

- Have opensearch datetime, geometry and collections fields defined as constant strings [#553](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/553)

### Fixed

- Fix unawaited coroutine in `stac_fastapi.core.core`. [#551](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/551)
- Parse `ES_TIMEOUT` environment variable as an integer. [#556](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/556)
- Implemented "Smart Unlink" logic in delete_catalog: when cascade=False (default), collections are unlinked from the catalog and become root-level orphans if they have no other parents, rather than being deleted. When cascade=True, collections are deleted entirely. This prevents accidental data loss and supports poly-hierarchy scenarios where collections belong to multiple catalogs. [#557](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/557)
- Fixed delete_catalog to use reverse lookup query on parent_ids field instead of fragile link parsing. This ensures all collections are found and updated correctly, preventing ghost relationships where collections remain tagged with deleted catalogs, especially in large catalogs or pagination scenarios. [#557](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/557)

## [v6.7.6] - 2025-12-04

### Fixed

- Fix incorrect min/max date formatting in `apply_datetime_filter` for `POST` requests. [#539](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/539)
- Fixed datetime filtering for .0Z milliseconds to preserve precision in apply_filter_datetime, ensuring only items exactly within the specified range are returned. [#535](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/535)
- Normalize datetime in POST /search requests to match GET /search behavior. [#543](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/543)
- Fix optional Redis support in core.py. [#549](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/549)

## [v6.7.5] - 2025-11-25

### Added

- Added retry with back-off logic for Redis related functions. [#528](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/528)
- Added nanosecond precision datetime filtering that ensures nanosecond precision support in filtering by datetime. This is configured via the `USE_DATETIME_NANOS` environment variable, while maintaining microseconds compatibility for datetime precision. [#529](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/529)

### Fixed

- Add Redis to be installed in dev environment for local testing [#536](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/536)
- Fix Redis optional dependencies in opensearch and elasticsearch packages [#541](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/541)

### Updated

- Upgrade stac-fastapi parent libraries to v6.1.1 [#541](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/541)

### Removed

- Removed support for Python 3.9, 3.10 as they are no longer supported by stac-fastapi parent libraries [#541](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/541)

## [v6.7.4] - 2025-11-13

### Added

- Environment variable `EXCLUDED_FROM_ITEMS` to exclude specific fields from items endpoint response. Supports comma-separated list of fully qualified field names (e.g., `properties.auth:schemes,properties.storage:schemes`) [#518](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/518)

## [v6.7.3] - 2025-11-07

### Added

- Added validator for `REDIS_MAX_CONNECTIONS` to handle empty or null-like values ("", "null", None) and return None instead. [#519](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/519)

### Removed

- Removed `/collections-search` endpoint from default landing page. It now only shows when `ENABLE_COLLECTIONS_SEARCH_ROUTE` is set to `True`. [#524](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/524)

## [v6.7.2] - 2025-11-04

### Fixed

- Fixed "list index out of range" error when using BETWEEN operator in CQL2-text filters. [#521](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/521)

## [v6.7.1] - 2025-10-31

### Fixed

- Ensure `REDIS_MAX_CONNECTION` can accept `None` and integer value for default number of connection. [#515](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/515)

## [v6.7.0] - 2025-10-27

### Added

- Environment variable `EXCLUDED_FROM_QUERYABLES` to exclude specific fields from queryables endpoint and filtering. Supports comma-separated list of fully qualified field names (e.g., `properties.auth:schemes,properties.storage:schemes`) [#489](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/489)
- Added Redis caching configuration for navigation pagination support, enabling proper `prev` and `next` links in paginated responses. [#488](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/488)

### Changed

### Fixed

- Fixed filter parameter handling for GET `/collections-search` endpoint. Filter parameters (`filter` and `filter-lang`) are now properly passed through and processed. [#511](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/511)
- Fixed `q` parameter in GET `/collections-search` endpoint to be converted to a list format, matching the behavior of the `/collections` endpoint for consistency. [#511](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/511)

### Removed

### Updated

- Improved OpenAPI docs for `/collections-search` GET and POST endpoints. [#508](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/508)

## [v6.6.0] - 2025-10-21

### Added

- Spatial search support for collections via `bbox` parameter on `/collections` endpoint. Collections are now indexed with a `bbox_shape` field (GeoJSON polygon) derived from their spatial extent for efficient geospatial queries when created or updated. [#481](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/481
- Introduced SFEOS Tools (`sfeos_tools/`) - An installable Click-based CLI package for managing SFEOS deployments. Initial command `add-bbox-shape` adds the `bbox_shape` field to existing collections for spatial search compatibility. Install with `pip install sfeos-tools[elasticsearch]` or `pip install sfeos-tools[opensearch]`. [#481](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/481)
- Moved SFEOS Tools to its own repository at [Healy-Hyperspatial/sfeos-tools](https://github.com/Healy-Hyperspatial/sfeos-tools). The CLI package is now maintained separately.
- CloudFerro logo to sponsors and supporters list [#485](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/485)
- Latest news section to README [#485](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/485)
- Python 3.14 support [#500](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/500)

### Changed

- Removed ENV_MAX_LIMIT environment variable; maximum limits are now handled by the default global limit environment variable. [#482](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/482)
- Changed the default and maximum pagination limits for collections/items endpoints. [#482](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/482)
- Removed the `rel=child` links to the collections from the landing page, as the listing was incomplete due to pagination. [#496](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/496)
- Changed to pyproject.toml file from setup.py [#505](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/505)

### Fixed

### Removed

- Removed Elasticsearch 7 from CI/CD test matrix. The project now only tests against Elasticsearch 8 and OpenSearch. [#497](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/497)

### Updated

- Updated Elasticsearch version to 8.19.5 in CI/CD test matrix and compose.yml. [#497](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/497)
- Updated OpenSearch version to 2.19.3 in CI/CD test matrix and compose.yml. [#499](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/499)
- Updated elasticsearh python library to 8.19.1 in setup.py. [#499](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/499)

## [v6.5.1] - 2025-09-30

### Fixed

- Issue where token, query param was not being passed to POST collections search logic [#483](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/483)
- Issue where datetime param was not being passed from POST collections search logic to Elasticsearch [#483](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/483)
- Collections search tests to ensure both GET /collections and GET/POST /collections-search endpoints are tested [#483](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/483)

## [v6.5.0] - 2025-09-29

### Added

- Environment variable `ENABLE_COLLECTIONS_SEARCH_ROUTE` to turn on/off the `/collections-search` endpoint. [#478](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/478)
- POST and GET `/collections-search` endpoint for collections search queries, needed because POST /collections search will not work when the Transactions Extension is enabled. Defaults to `False` [#478](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/478)
- GET `/collections` collection search structured filter extension with support for both cql2-json and cql2-text formats. [#475](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/475)
- GET `/collections` collection search query extension. [#477](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/477)
- GET `/collections` collections search datetime filtering support. [#476](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/476)

### Changed
- Refactored `/collections` endpoint implementation to support both GET and POST methods. [#478](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/478)

### Fixed
- support of disabled nested attributes in the properties dictionary. [#474](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/474)

## [v6.4.0] - 2025-09-24

### Added

- GET `/collections` collection search free text extension ex. `/collections?q=sentinel`. [#470](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/470)
- Added `USE_DATETIME` environment variable to configure datetime search behavior in SFEOS. [#452](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/452)
- GET `/collections` collection search sort extension ex. `/collections?sortby=+id`. [#456](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/456)
- GET `/collections` collection search fields extension ex. `/collections?fields=id,title`. [#465](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/465)
- Improved error messages for sorting on unsortable fields in collection search, including guidance on how to make fields sortable. [#465](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/465)
- Added field alias for `temporal` to enable easier sorting by temporal extent, alongside `extent.temporal.interval`. [#465](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/465)
- Added `ENABLE_COLLECTIONS_SEARCH` environment variable to make collection search extensions optional (defaults to enabled). [#465](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/465)

### Changed

- Fixed a bug where missing `copy()` caused default queryables to be incorrectly enriched by results from previous queries. [#427](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/427)
- Removed non-generic attributes (`cloud_cover`, `cloud_shadow_percentage`, `nodata_pixel_percentage`) not applicable to all collections (e.g., SAR data).[#427](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/427)
- Updated `async_prep_create_item` to support OS item loading with multiple indices.[#427](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/427)
- unified the type of queryables endpoint to `application/schema+json`. [#445](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/445)
- updated `numReturned` & `numMatched` fields in itemCollection return to `numberReturned` & `numberMatched`. [#446](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/446)

## [v6.3.0] - 2025-09-16

### Added

- `STAC_INDEX_ASSETS` environment variable to allow asset serialization to be configurable. [#433](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/433)
- Added the `ENV_MAX_LIMIT` environment variable to SFEOS, allowing overriding of the `MAX_LIMIT`, which controls the `?limit` parameter for returned items and STAC collections. [#434](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/434)
- Sort, Query, and Filter extension and functionality to the item collection route. [#437](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/437)
- Added Fields Extension implementation for the `/collections/{collection_id}/items` endpoint. [#436](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/436)

### Changed

- Changed assets serialization to prevent mapping explosion while allowing asset information to be indexed. [#341](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/341)
- Simplified the item_collection function in core.py, moving the request to the get_search function. [#437](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/437)
- Updated the `format_datetime_range` function to support milliseconds. [#423](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/423)
- Blocked the /collections/{collection_id}/bulk_items endpoint when environmental variable ENABLE_DATETIME_INDEX_FILTERING is set to true. [#438](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/438)

### Fixed

- Fixed issue where sortby was not accepting the default sort, where a + or - was not specified before the field value ie. localhost:8081/collections/{collection_id}/items?sortby=id. [#437](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/437)

## [v6.2.1] - 2025-09-02

### Added

- Added `id` field as secondary sort to sort config to ensure unique pagination tokens. [#421](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/421)
- Added default environment variable `STAC_ITEM_LIMIT` to SFEOS for result limiting of returned items and STAC collections [#419](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/419)

### Changed

- Simplified Patch class and updated patch script creation including adding nest creation for merge patch [#420](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/420)

## [v6.2.0] - 2025-08-27

### Added

- Added comprehensive index management system with dynamic selection and insertion strategies for improved performance and scalability [#405](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/405)
- Added `ENABLE_DATETIME_INDEX_FILTERING` environment variable to enable datetime-based index selection using collection IDs. When enabled, the system creates indexes with UUID-based names and manages them through time-based aliases. Default is `false`. [#405](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/405)
- Added `DATETIME_INDEX_MAX_SIZE_GB` environment variable to set maximum size limit in GB for datetime-based indexes. When an index exceeds this size, a new time-partitioned index will be created. Note: add +20% to target size due to ES/OS compression. Default is `25` GB. Only applies when `ENABLE_DATETIME_INDEX_FILTERING` is enabled. [#405](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/405)
- Added index operations system with unified interface for both Elasticsearch and OpenSearch [#405](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/405):
  - `IndexOperations` class with common index creation and management methods
  - UUID-based physical index naming: `{prefix}_{collection-id}_{uuid4}`
  - Alias management: main collection alias, temporal aliases, and closed index aliases
  - Automatic alias updates when indexes reach size limits
- Added datetime-based index selection strategies with caching support [#405](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/405):
  - `DatetimeBasedIndexSelector` for temporal filtering with intelligent caching
  - `IndexCacheManager` with configurable TTL-based cache expiration (default 1 hour)
  - `IndexAliasLoader` for alias management and cache refresh
  - `UnfilteredIndexSelector` as fallback for returning all available indexes
- Added index insertion strategies with automatic partitioning [#405](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/405):
  - Simple insertion strategy (`SimpleIndexInserter`) for traditional single-index-per-collection approach
  - Datetime-based insertion strategy (`DatetimeIndexInserter`) with time-based partitioning
  - Automatic index size monitoring and splitting when limits exceeded
  - Handling of chronologically early data and bulk operations
- Added index management utilities [#405](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/405):
  - `IndexSizeManager` for size monitoring and overflow handling with compression awareness
  - `DatetimeIndexManager` for datetime-based index operations and validation
  - Factory patterns (`IndexInsertionFactory`, `IndexSelectorFactory`) for strategy creation based on configuration

### Changed

- Added the Datetime-Based Index Management section to the Table of Contents in the readme, updating heading sizes to match the rest of the document [#418](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/418)

## [v6.1.0] - 2025-07-24

### Added

- Added the ability to set timeout for Opensearch and Elasticsearch clients by setting the environmental variable `ES_TIMEOUT` [#408](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/408)
- Added `collection-search#filter` conformance class to CollectionSearchExtension to enable compatibility with stac-auth-proxy collection filtering [#411](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/411)

### Changed

- Updated collection to index logic to support searching a large amount of indices [#412](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/412)
- Updated documentation to reflect use of ES environment variables [#410](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/410)
- Updated documentation to reflect `APP_PORT` in [stac-fastapi-core ApiSettings](https://github.com/stac-utils/stac-fastapi/blob/fa42985255fad0bab7dbe3aadbf1f74cb1635f3a/stac_fastapi/types/stac_fastapi/types/config.py#L30) [#410](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/410)

## [v6.0.0] - 2025-06-22

### Added

- Added support for PATCH update through [RFC 6902](https://datatracker.ietf.org/doc/html/rfc6902) and [RFC 7396](https://datatracker.ietf.org/doc/html/rfc7396) [#291](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/291)

### Changed

- Updated stac-fastapi parent libraries to v6.0.0 [#291](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/291)

## [v5.0.0] - 2025-06-11

### Added

- Created new `sfeos_helpers` package to improve code organization and maintainability [#376](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/376)
- Added introduction section - What is stac-fastapi-elasticsearch-opensearch? - to README [#384](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/384)
- Added support for enum queryables [#390](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/390)

### Changed

- Refactored utility functions into dedicated modules within `sfeos_helpers` [#376](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/376):
  - Created `database` package with specialized modules for index, document, and utility operations
  - Created `aggregation` package for Elasticsearch/OpenSearch-specific aggregation functionality
  - Moved shared logic from core module to helper functions for better code reuse
  - Separated utility functions from constant mappings for clearer code organization
- Updated documentation to reflect recent code refactoring [#376](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/376)
- Improved README documentation with consistent formatting and enhanced sections [#381](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/381):
  - Added sfeos logo and banner
  - Added a comprehensive Quick Start guide
  - Reorganized sections for better navigation
  - Reformatted content with bullet points for improved readability
  - Added more detailed examples for API interaction
- Updated mkdocs/ sfeos doucmentation page [#386](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/386)
- Improved datetime query handling to only check start and end datetime values when datetime is None [#396](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/396)
- Optimize data_loader.py script [#395](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/395)
- Refactored test configuration to use shared app config pattern [#399](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/399)
- Make `orjson` usage more consistent [#402](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/402)

### Fixed

- Added the ability to authenticate with OpenSearch/ElasticSearch with SSL disabled [#388](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/388)

### Removed

- Removed `requests` dev dependency [#395](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/395)

## [v4.2.0] - 2025-05-15

### Added

- Added dynamic queryables mapping for search and aggregations [#375](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/375)
- Added configurable landing page ID `STAC_FASTAPI_LANDING_PAGE_ID` [#352](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/352)
- Added support for `S_CONTAINS`, `S_WITHIN`, `S_DISJOINT` spatial filter operations [#371](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/371)
- Introduced the `DATABASE_REFRESH` environment variable to control whether database operations refresh the index immediately after changes. If set to `true`, changes will be immediately searchable. If set to `false`, changes may not be immediately visible but can improve performance for bulk operations. If set to `wait_for`, changes will wait for the next refresh cycle to become visible. [#370](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/370)
- Added the `ENABLE_TRANSACTIONS_EXTENSIONS` environment variable to enable or disable the Transactions and Bulk Transactions API extensions. When set to `false`, endpoints provided by `TransactionsClient` and `BulkTransactionsClient` are not available. This allows for flexible deployment scenarios and improved API control. [#374](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/374)

### Changed

- Refactored CRUD methods in `TransactionsClient` to use the `validate_refresh` helper method for consistent and reusable handling of the `refresh` parameter. [#370](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/370)

### Fixed

- Fixed an issue where some routes were not passing the `refresh` parameter from `kwargs` to the database logic, ensuring consistent behavior across all CRUD operations. [#370](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/370)

## [v4.1.0] - 2025-05-09

### Added

- Added logging to bulk insertion methods to provide detailed feedback on errors encountered during operations. [#364](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/364)
- Introduced the `RAISE_ON_BULK_ERROR` environment variable to control whether bulk insertion methods raise exceptions on errors (`true`) or log warnings and continue processing (`false`). [#364](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/364)
- Added code coverage reporting to the test suite using pytest-cov. [#87](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/87)

### Changed

- Updated dynamic mapping for items to map long values to double versus float. [#326](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/326)
- Extended Datetime Search to search on start_datetime and end_datetime as well as datetime fields. [#182](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/182)
- Changed item update operation to use Elasticsearch index API instead of delete and create for better efficiency and atomicity. [#75](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/75)
- Bulk insertion via `BulkTransactionsClient` now strictly validates all STAC Items using the Pydantic model before insertion. Any invalid item will immediately raise a `ValidationError`, ensuring consistent validation with single-item inserts and preventing invalid STAC Items from being stored. This validation is enforced regardless of the `RAISE_ON_BULK_ERROR` setting. [#368](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/368)

### Changed

### Fixed

- Refactored `create_item` and `update_item` methods to share unified logic, ensuring consistent conflict detection, validation, and database operations. [#368](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/368)

## [v4.0.0] - 2025-04-23

### Added

- Added support for dynamically-generated queryables based on Elasticsearch/OpenSearch mappings, with extensible metadata augmentation [#351](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/351)
- Included default queryables configuration for seamless integration. [#351](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/351)
- Added support for high-performance direct response mode for both Elasticsearch and Opensearch backends, controlled by the `ENABLE_DIRECT_RESPONSE` environment variable. When enabled (`ENABLE_DIRECT_RESPONSE=true`), endpoints return Starlette Response objects directly, bypassing FastAPI's jsonable_encoder and Pydantic serialization for significantly improved performance on large search responses. **Note:** In this mode, all FastAPI dependencies (including authentication, custom status codes, and validation) are disabled for all routes. Default is `false` for safety. A warning is logged at startup if enabled. See [issue #347](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/347) and [PR #359](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/359).
- Added robust tests for the `ENABLE_DIRECT_RESPONSE` environment variable, covering both Elasticsearch and OpenSearch backends. Tests gracefully handle missing backends by attempting to import both configs and skipping if neither is available. [#359](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/359)

### Changed

- Refactored database logic to reduce duplication [#351](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/351)
- Replaced `fastapi-slim` with `fastapi` dependency [#351](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/351)
- Changed minimum Python version to 3.9 [#354](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/354)
- Updated stac-fastapi api, types, and extensions libraries to 5.1.1 from 3.0.0 and made various associated changes [#354](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/354)
- Changed makefile commands from 'docker-compose' to 'docker compose' [#354](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/354)
- Updated package names in setup.py files to use underscores instead of periods for PEP 625 compliance [#358](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/358)
  - Changed `stac_fastapi.opensearch` to `stac_fastapi_opensearch`
  - Changed `stac_fastapi.elasticsearch` to `stac_fastapi_elasticsearch`
  - Changed `stac_fastapi.core` to `stac_fastapi_core`
  - Updated all related dependencies to use the new naming convention
- Renamed `docker-compose.yml` to `compose.yml` to align with Docker Compose V2 conventions [#358](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/358)
- Removed deprecated `version` field from all compose files [#358](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/358)
- Updated `STAC_FASTAPI_VERSION` environment variables to 4.0.0 in all compose files [#362](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/362)
- Bumped version from 4.0.0a2 to 4.0.0 for the PEP 625 compliant release [#362](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/362)
- Updated dependency requirements to use compatible release specifiers (~=) for more controlled updates while allowing for bug fixes and security patches [#358](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/358)
- Removed elasticsearch-dsl dependency as it's now part of the elasticsearch package since version 8.18.0 [#358](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/358)
- Updated test suite to use `httpx.ASGITransport(app=...)` for FastAPI app testing (removes deprecation warning). [#359](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/359)
- Updated stac-fastapi parent libraries to 5.2.0. [#359](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/359)
- Migrated Elasticsearch index template creation from legacy `put_template` to composable `put_index_template` API in `database_logic.py`. This resolves deprecation warnings and ensures compatibility with Elasticsearch 7.x and 8.x. [#359](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/359)
- Updated all Pydantic models to use `ConfigDict` instead of class-based `Config` for Pydantic v2 compatibility. This resolves deprecation warnings and prepares for Pydantic v3. [#359](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/359)
- Migrated all Pydantic `@root_validator` validators to `@model_validator` for Pydantic v2 compatibility. [#359](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/359)
- Migrated startup event handling from deprecated `@app.on_event("startup")` to FastAPI's recommended lifespan context manager. This removes deprecation warnings and ensures compatibility with future FastAPI versions. [#361](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/361)
- Refactored all boolean environment variable parsing in both Elasticsearch and OpenSearch backends to use the shared `get_bool_env` utility. This ensures robust and consistent handling of environment variables such as `ES_USE_SSL`, `ES_HTTP_COMPRESS`, and `ES_VERIFY_CERTS` across both backends. [#359](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/359)

### Fixed

- Improved performance of `mk_actions` and `filter-links` methods [#351](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/351)
- Fixed inheritance relating to BaseDatabaseSettings and ApiBaseSettings [#355](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/355)
- Fixed delete_item and delete_collection methods return types [#355](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/355)
- Fixed inheritance relating to DatabaseLogic and BaseDatabaseLogic, and ApiBaseSettings [#355](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/355)

## [v3.2.5] - 2025-04-07

### Added

- Option to configure multiple Elasticsearch/OpenSearch hosts and enable `http_compress`. [#349](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/349)

## [v3.2.4] - 2025-03-14

### Added

- Support python 3.13 in SFEOS Core, Opensearch and ElasticSearch. [#330](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/330)

## [v3.2.3] - 2025-02-11

### Changed

- Added note on the use of the default `*` use in route authentication dependecies. [#325](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/325)
- Update item index naming and aliasing to allow capitalisation of collection ids [#329](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/329)
- Bugfixes for the `IsNull` operator and datetime filtering [#330](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/330)

## [v3.2.2] - 2024-12-15

### Changed

- Use base64 encoded JSON string of sort keys as pagination token instead of comma-separated string [#323](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/323)

## [v3.2.1] - 2024-11-14

### Added

- Added `dockerfiles/Dockerfile.ci.os` and `dockerfiles/Dockerfile.ci.es`, along with their respective entrypoints [#311](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/311)

### Changed

- Updated the `publish.yml` workflow to include Docker image publishing to GitHub Container Registry [#311](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/311)
- Improved the README with detailed descriptions of the new Docker images, providing guidance for images. [#311](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/311)
- Aggregation ElasticSearch `total_count` bugfix, moved aggregation text to docs. [#314](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/314)

## [v3.2.0] - 2024-10-09

### Added

- Added `datetime_frequency_interval` parameter for `datetime_frequency` aggregation. [#294](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/294)
- Added rate limiting functionality with configurable limits using environment variable `STAC_FASTAPI_RATE_LIMIT`, example: `500/minute`. [#303](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/303)
- Added publish.yml to automatically publish new releases to PyPI [#305](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/305)

### Changed

- Updated CollectionLinks to generate correct `self` link for collections endpoint. [#297](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/297)
- Refactored aggregation in database logic. [#294](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/294)
- Fixed the `self` link for the `/collections/{collection_id}/aggregations` endpoint. [#295](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/295)

## [v3.1.0] - 2024-09-02

### Added

- Added support for FreeTextExtension. [#227](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/227)

### Changed

- Support escaped backslashes in CQL2 `LIKE` queries, and reject invalid (or incomplete) escape sequences. [#286](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/286)

## [v3.0.0] - 2024-08-14

### Changed

- Aggregation bug fixes [#281](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/281)
- Updated stac-fastapi libraries to v3.0.0 [#282](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/282)

## [v3.0.0a3] - 2024-07-17

### Added

- Added an implementation of the Aggregation Extension. Enables spatial, frequency distribution, and datetime distribution aggregations. [#276](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/276)
- Added support for route depndencies configuration through the STAC_FASTAPI_ROUTE_DEPENDENCIES environment variable, directly or via json file. Allows for fastapi's inbuilt OAuth2 flows to be used as dependencies. Custom dependencies can also be written, see Basic Auth for an example. [#251](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/251)
- Added docker-compose.route_dependencies_file.yml that gives an example of OAuth2 workflow using keycloak as the identity provider. [#251](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/251)
- Added docker-compose.route_dependencies_env.yml that gives an example using the STAC_FASTAPI_ROUTE_DEPENDENCIES environment variable. [#251](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/251)

### Changed

- Updated to stac-fastapi 3.0.0a4. [#275](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/275)
- Converted Basic auth to a route dependency and merged with new route depndencies method. [#251](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/251)
- Updated docker-compose.basic_auth_protected.yml to use STAC_FASTAPI_ROUTE_DEPENDENCIES environment variable. [#251](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/251)

## [v3.0.0a2]

### Added

- Queryables landing page and collection links when the Filter Extension is enabled [#267](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/267)

### Changed

- Updated stac-fastapi libraries to v3.0.0a1 [#265](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/265)
- Updated stac-fastapi libraries to v3.0.0a3 [#269](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/269)
- Converted Basic auth to a route dependency and merged with new route depndencies method. [#251](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/251)
- Updated docker-compose.basic_auth_protected.yml to use STAC_FASTAPI_ROUTE_DEPENDENCIES environment variable. [#251](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/251)

### Fixed

- API sort extension tests [#264](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/264)
- Basic auth permission fix for checking route path instead of absolute path [#266](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/266)
- Remove deprecated filter_fields property, return all properties as default [#269](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/269)

## [v3.0.0a1]

### Changed

- Unskip temporal open window test [#254](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/254)
- Removed deprecated context extension [#255](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/255)
- Remove duplicated code from stac_fastapi.types [#257](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/257)

## [v3.0.0a0]

### Added

- Symlinks from project-specific readme files to main readme [#250](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/250)
- Support for Python 3.12 [#234](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/234)

### Changed

- Updated stac-fastapi parent libraries to v3.0.0a0 [#234](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/234)
- Removed pystac dependency [#234](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/234)

### Fixed

- Fixed issue where paginated search queries would return a `next_token` on the last page [#243](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/243)

## [v2.4.1]

### Added

- A test to ensure that pagination correctly returns expected links, particularly verifying the absence of a 'next' link on the last page of results [#244](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/244)

### Fixed

- Fixed issue where searches return an empty `links` array [#241](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/241)

## [v2.4.0]

### Added

- Added option to include Basic Auth [#232](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/232)

### Changed

- Upgrade stac-fastapi libaries to v2.5.5 [#237](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/237)

### Fixed

- Fixed `POST /collections/test-collection/items` returning an item with an empty links array [#236](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/236)

## [v2.3.0]

### Changed

- Upgraded stac-fastapi libraries to v2.5.3 from v2.4.9 [#172](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/172)

## [v2.2.0]

### Added

- use index templates for Collection and Item indices [#208](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/discussions/208)
- Added API `title`, `version`, and `description` parameters from environment variables `STAC_FASTAPI_TITLE`, `STAC_FASTAPI_VERSION` and `STAC_FASTAPI_DESCRIPTION`, respectively. [#207](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/207)
- Added a `STAC_FASTAPI_ROOT_PATH` environment variable to define the root path. Useful when working with an API gateway or load balancer. [#221](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/221)
- Added mkdocs, pdocs, to generate docs and push to gh pages via workflow. Updated documentation. [#223](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/223)

### Changed

- Updated the pip_docker example to use stac-fastapi.elasticsearch 2.1.0 and the elasticsearch 8.11.0 docker image. [#216](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/216)
- Updated the Data Loader CLI tool to accept a base_url, a data directory, a custom collection id, and an option to use bulk insert. [#218](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/218)
- Changed the default `ca_certs` value to use `certifi.where()` to find the installed certificate authority. [#222](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/222)

### Fixed

- URL encode next href: [#215](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/215)
- Do not overwrite links in Item and Collection objects before persisting in database [#210](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/issues/210)

## [v2.1.0]

### Added

- Added explicit mapping for ID in `ES_COLLECTIONS_MAPPINGS` [#198](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/198)

### Changed

- Removed database logic from core.py all_collections [#196](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/196)
- Changed OpenSearch config ssl_version to SSLv23 [#200](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/200)

### Fixed

## [v2.0.0]

### Added

- Added core library package for common logic [#186](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/186)

### Changed

- Moved Elasticsearch and Opensearch backends into separate packages [#186](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/186)

### Fixed

- Allow additional top-level properties on collections [#191](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/pull/191)

## [v1.1.0]

### Added

- Advanced comparison (LIKE, IN, BETWEEN) operators to the Filter extension [#178](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/178)
- Collection update endpoint no longer delete all sub items [#177](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/177)
- OpenSearch 2.11.1 support [#188](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/188)

### Changed

- Elasticsearch drivers from 7.17.9 to 8.11.0 [#169](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/169)
- Collection update endpoint no longer delete all sub items [#177](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/177)

### Fixed

- Exclude unset fields in search response [#166](https://github.com/stac-utils/stac-fastapi-elasticsearch/issues/166)
- Upgrade stac-fastapi to v2.4.9 [#172](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/172)
- Set correct default filter-lang for GET /search requests [#179](https://github.com/stac-utils/stac-fastapi-elasticsearch/issues/179)

## [v1.0.0]

### Added

- Collection-level Assets to the CollectionSerializer [#148](https://github.com/stac-utils/stac-fastapi-elasticsearch/issues/148)
- Pagination for /collections - GET all collections - route [#164](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/164)
- Examples folder with example docker setup for running sfes from pip [#147](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/147)
- GET /search filter extension queries [#163](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/163)
- Added support for GET /search intersection queries [#158](https://github.com/stac-utils/stac-fastapi-elasticsearch/issues/158)

### Changed

- Update elasticsearch version from 8.1.3 to 8.10.4 in cicd, gh actions [#164](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/164)
- Updated core stac-fastapi libraries to 2.4.8 from 2.4.3 [#151](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/151)
- Use aliases on Elasticsearch indices, add number suffix in index name. [#152](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/152)

### Fixed

- Corrected the closing of client connections in ES index management functions [#132](https://github.com/stac-utils/stac-fastapi-elasticsearch/issues/132)
- Corrected the automatic converstion of float values to int when building Filter Clauses [#135](https://github.com/stac-utils/stac-fastapi-elasticsearch/issues/135)
- Do not index `proj:geometry` field as geo_shape [#154](https://github.com/stac-utils/stac-fastapi-elasticsearch/issues/154)
- Remove unsupported characters from Elasticsearch index names [#153](https://github.com/stac-utils/stac-fastapi-elasticsearch/issues/153)
- Fixed GET /search sortby requests [#25](https://github.com/stac-utils/stac-fastapi-elasticsearch/issues/25)

## [v0.3.0]

### Added

- Added bbox and datetime parameters and functionality to item_collection [#127](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/127)
- Added collection_id parameter to create_item function [#127](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/127)
- Added item_id and collection_id to update_item [#127](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/127)
- The default Collection objects index can be overridden by the `STAC_COLLECTIONS_INDEX` environment variable [#128](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/128)
- The default Item objects index prefix can be overridden by the `STAC_ITEMS_INDEX_PREFIX` environment variable [#128](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/128)
- Fields Extension [#129](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/129)
- Support for Python 3.11 [#131](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/131)

### Changed

- Updated core stac-fastapi libraries to 2.4.3 from 2.3.0 [#127](https://github.com/stac-utils/stac-fastapi-elasticsearch/pull/127)

## [v0.2.0]

### Added

- Filter Extension as GET with CQL2-Text and POST with CQL2-JSON,
  supporting the Basic CQL2 and Basic Spatial Operators conformance classes.
- Added Elasticsearch local config to support snapshot/restore to local filesystem

### Fixed

- Fixed search intersects query.
- Corrected the Sort and Query conformance class URIs.

### Changed

- Default to Python 3.10
- Default to Elasticsearch 8.x
- Collection objects are now stored in `collections` index rather than `stac_collections` index
- Item objects are no longer stored in `stac_items`, but in indices per collection named `items_{collection_id}`
- When using bulk ingest, items will continue to be ingested if any of them fail. Previously, the call would fail
  immediately if any items failed.

## [v0.1.0]

### Changed

- Elasticsearch index mappings updated to be more thorough.
- Endpoints that return items (e.g., /search) now sort the results by 'properties.datetime,id,collection'.
  Previously, there was no sort order defined.
- Db_to_stac serializer moved to core.py for consistency as it existed in both core and database_logic previously.
- Use genexp in execute_search and get_all_collections to return results.
- Added db_to_stac serializer to item_collection method in core.py.

[Unreleased]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v8.7.0...main
[v8.7.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v8.6.1...v8.7.0
[v8.6.1]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v8.6.0...v8.6.1
[v8.6.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v8.5.0...v8.6.0
[v8.5.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v8.4.0...v8.5.0
[v8.4.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v8.3.0...v8.4.0
[v8.3.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v8.2.0...v8.3.0
[v8.2.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v8.1.2...v8.2.0
[v8.1.2]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v8.1.1...v8.1.2
[v8.1.1]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v8.1.0...v8.1.1
[v8.1.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v8.0.0...v8.1.0
[v8.0.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v7.2.0...v8.0.0
[v7.2.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v7.1.0...v7.2.0
[v7.1.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v7.0.0...v7.1.0
[v7.0.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.19.0...v7.0.0
[v6.19.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.18.0...v6.19.0
[v6.18.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.17.2...v6.18.0
[v6.17.2]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.17.1...v6.17.2
[v6.17.1]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.17.0...v6.17.1
[v6.17.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.16.0...v6.17.0
[v6.16.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.15.0...v6.16.0
[v6.15.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.14.1...v6.15.0
[v6.14.1]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.14.0...v6.14.1
[v6.14.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.13.0...v6.14.0
[v6.13.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.12.0...v6.13.0
[v6.12.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.11.2...v6.12.0
[v6.11.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.10.2...v6.11.0
[v6.10.2]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.10.1...v6.10.2
[v6.10.1]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.10.0...v6.10.1
[v6.10.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.9.0...v6.10.0
[v6.9.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.8.1...v6.9.0
[v6.8.1]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.8.0...v6.8.1
[v6.8.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.7.6...v6.8.0
[v6.7.6]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.7.5...v6.7.6
[v6.7.5]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.7.4...v6.7.5
[v6.7.4]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.7.3...v6.7.4
[v6.7.3]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.7.2...v6.7.3
[v6.7.2]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.7.1...v6.7.2
[v6.7.1]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.7.0...v6.7.1
[v6.7.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.6.0...v6.7.0
[v6.6.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.5.1...v6.6.0
[v6.5.1]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.5.0...v6.5.1
[v6.5.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.4.0...v6.5.0
[v6.4.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.3.0...v6.4.0
[v6.3.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.2.1...v6.3.0
[v6.2.1]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.2.0...v6.2.1
[v6.2.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.1.0...v6.2.0
[v6.1.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v6.0.0...v6.1.0
[v6.0.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v5.0.0...v6.0.0
[v5.0.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v4.2.0...v5.0.0
[v4.2.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v4.1.0...v4.2.0
[v4.1.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v4.0.0...v4.1.0
[v4.0.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v3.2.5...v4.0.0
[v3.2.5]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v3.2.4...v3.2.5
[v3.2.4]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v3.2.3...v3.2.4
[v3.2.3]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v3.2.2...v3.2.3
[v3.2.2]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v3.2.1...v3.2.2
[v3.2.1]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v3.2.0...v3.2.1
[v3.2.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v3.1.0...v3.2.0
[v3.1.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v3.0.0...v3.1.0
[v3.0.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v2.4.1...v3.0.0
[v2.4.1]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v2.4.0...v2.4.1
[v2.4.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v2.3.0...v2.4.0
[v2.3.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v2.2.0...v2.3.0
[v2.2.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v2.1.0...v2.2.0
[v2.1.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v2.0.0...v2.1.0
[v2.0.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v1.1.0...v2.0.0
[v1.1.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v1.0.0...v1.1.0
[v1.0.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v0.3.0...v1.0.0
[v0.3.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v0.2.0...v0.3.0
[v0.2.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v0.1.0...v0.2.0
[v0.1.0]: https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/compare/v0.1.0
