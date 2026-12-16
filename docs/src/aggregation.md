## Aggregation

Stac-fastapi-elasticsearch-opensearch supports the STAC API [Aggregation Extension](https://github.com/stac-api-extensions/aggregation). This enables aggregation of points and geometries, as well as frequency distribution aggregation of any other property including dates. Aggregations can be defined at the root Catalog level (`/aggregations`) and at the Collection level (`/<collection_id>/aggregations`). The [Filter Extension](https://github.com/stac-api-extensions/filter) is also fully supported, enabling aggregated returns of search queries. Any query made with `/search` may also be executed with `/aggregate`, provided that the relevant aggregation fields are available.

The root `/aggregations` advertises every aggregation below, and the root `/aggregate` accepts any of them, with or without `collections`. A collection's `/aggregations` returns the aggregations declared in its `aggregations` field (or the defaults when it has none), and `/collections/{collection_id}/aggregate` accepts only those.

On Elasticsearch, `centroid_geohex_grid_frequency` and the `geometry_*` grid aggregations need a licence above basic; on a basic licence `/aggregate` answers `400` with the engine's reason. OpenSearch runs all of them.

A field named `aggregations` should be added to the Collection object for the collection for which the aggregations are available, for example:

```json
"aggregations": [
  {"name": "total_count", "data_type": "integer"},
  {"name": "datetime_frequency", "data_type": "frequency_distribution",
   "frequency_distribution_data_type": "datetime"},
  {"name": "platform_frequency", "data_type": "frequency_distribution",
   "frequency_distribution_data_type": "string"}
]
```

Available aggregations are:

- total_count (count of total items)
- collection_frequency (Item `collection` field)
- platform_frequency (Item.Properties.platform)
- cloud_cover_frequency (Item.Properties.eo:cloud_cover)
- datetime_frequency (Item.Properties.datetime, monthly interval)
- datetime_min (earliest Item.Properties.datetime)
- datetime_max (latest Item.Properties.datetime)
- sun_elevation_frequency (Item.Properties.view:sun_elevation)
- sun_azimuth_frequency (Item.Properties.view:sun_azimuth)
- off_nadir_frequency (Item.Properties.view:off_nadir)
- grid_code_frequency (Item.Properties.grid:code)
- centroid_geohash_grid_frequency ([geohash grid](https://opensearch.org/docs/latest/aggregations/bucket/geohash-grid/)  on Item.Properties.proj:centroid)
- centroid_geohex_grid_frequency ([geohex grid](https://opensearch.org/docs/latest/aggregations/bucket/geohex-grid/) on Item.Properties.proj:centroid)
- centroid_geotile_grid_frequency (geotile on Item.Properties.proj:centroid)
- geometry_geohash_grid_frequency ([geohash grid](https://opensearch.org/docs/latest/aggregations/bucket/geohash-grid/) on Item.geometry)
- geometry_geotile_grid_frequency ([geotile grid](https://opensearch.org/docs/latest/aggregations/bucket/geotile-grid/) on Item.geometry)

### Adding aggregations through configuration

The aggregations the server can run are defined in `AGGREGATION_MAPPING`.
Additional aggregations can be configured without changing the code using
one of the following environment variables:

- `STAC_FASTAPI_ES_CUSTOM_AGGREGATIONS`: a JSON object defining custom aggregations.
- `STAC_FASTAPI_ES_AGGREGATIONS_FILE`: path to a JSON file containing the same configuration, used when the environment variable above is not set.

#### Custom aggregations with STAC descriptors

Custom aggregations can include a STAC descriptor alongside their
Elasticsearch/OpenSearch definition.

For example:

```json
{
  "asset_file_size_sum": {
    "aggregation": {
      "sum": {
        "field": "assets.file:size"
      }
    },
    "data_type": "integer"
  },
  "per_week_frequency": {
    "aggregation": {
      "date_histogram": {
        "field": "properties.datetime",
        "calendar_interval": "week"
      }
    },
    "data_type": "frequency_distribution",
    "frequency_distribution_data_type": "datetime"
  }
}
```

The `aggregation` field contains the Elasticsearch/OpenSearch aggregation
definition.

The `data_type` and `frequency_distribution_data_type` fields describe
the aggregation result according to the STAC Aggregation Extension.

When a valid descriptor is provided:

- The aggregation is added to `AGGREGATION_MAPPING`.
- The aggregation is advertised by the root `/aggregations` endpoint.
- The aggregation can be executed through the root `/aggregate` endpoint,
  with or without a `collections` filter.

Collection-level aggregation endpoints remain controlled by the
collection's `aggregations` field.

To expose a custom aggregation on a collection, it must still be declared
in the collection metadata:

```json
"aggregations": [
  {
    "name": "per_week_frequency",
    "data_type": "frequency_distribution",
    "frequency_distribution_data_type": "datetime"
  }
]
```

A collection that does not advertise this aggregation will not expose
it through `/collections/{collection_id}/aggregations` or accept it through
`/collections/{collection_id}/aggregate`.

#### Backward compatibility

The original configuration format remains supported.

For example:

```json
{
  "asset_file_size_sum": {
    "sum": {
      "field": "assets.file:size"
    }
  },
  "per_week_frequency": {
    "date_histogram": {
      "field": "properties.datetime",
      "calendar_interval": "week"
    }
  }
}
```

These aggregations remain executable when advertised by a collection.

However, without a STAC descriptor, they are not automatically
advertised by the root `/aggregations` endpoint.

To make an aggregation available at the root level independently of
collection metadata, use the enriched configuration format.

Rules:

- Each entry holds exactly one aggregation type. An invalid entry is logged and ignored.
- The response shape depends on the name. A name ending in `_frequency` is returned as buckets, so its type must be one of `terms`, `date_histogram`, `histogram`, `range`, `date_range`, `geohash_grid`, `geotile_grid` or `geohex_grid`. Any other name is returned as a single value, so its type must be one of `sum`, `avg`, `min`, `max`, `value_count` or `cardinality`.
- A `date_histogram` sets exactly one of `calendar_interval` or `fixed_interval`. That interval applies unless the request sends `datetime_frequency_interval`, which then replaces it.
- An entry with the name of a built-in aggregation replaces it.
- Custom aggregations using the enriched format must provide a valid `data_type`. Aggregations with `data_type: "frequency_distribution"` must also provide `frequency_distribution_data_type`.
- Aggregations whose names end in `_frequency` must use `data_type: "frequency_distribution"`. Other aggregation names must use a non-frequency data type.
- Invalid enriched configurations are rejected entirely: neither the aggregation definition nor its STAC descriptor is registered.
- Legacy configurations without descriptors remain supported and can be used through collection-level endpoints when advertised by the collection.  
- The definitions come from the server configuration, never from a request. They can use any feature the backend supports, including scripts, so only trusted operators should set them. The configuration is loaded once at startup; changing it requires a restart.
- A `min` or `max` on a date field is converted to a date value only when the aggregation is declared with `data_type: "datetime"` in the collection's `aggregations` configuration.
- Keyed buckets (`"keyed": true`) are not supported. Such aggregation entries are ignored and an error is logged during configuration loading.
- A grid aggregation's configured precision is used by default. A request-level precision parameter overrides it only when the parameter's grid type matches the aggregation's actual type:

  | Request parameter | Applies only to type |
  |---|---|
  | `centroid_geohash_grid_frequency_precision` | `geohash_grid` |
  | `centroid_geohex_grid_frequency_precision` | `geohex_grid` |
  | `centroid_geotile_grid_frequency_precision` | `geotile_grid` |
  | `geometry_geohash_grid_frequency_precision` | `geohash_grid` |
  | `geometry_geotile_grid_frequency_precision` | `geotile_grid` |

  Precision parameters for other grid types are ignored and the configured precision is preserved. For example, `centroid_geohash_grid_frequency_precision` sent with an aggregation whose configured type is `geotile_grid` has no effect.


