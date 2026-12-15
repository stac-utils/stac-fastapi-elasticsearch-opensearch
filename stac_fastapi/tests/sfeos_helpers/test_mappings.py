"""Tests for custom mappings and custom aggregations configuration.

These tests verify the STAC_FASTAPI_ES_CUSTOM_MAPPINGS and
STAC_FASTAPI_ES_DYNAMIC_MAPPING environment variable functionality, and the
STAC_FASTAPI_ES_CUSTOM_AGGREGATIONS and STAC_FASTAPI_ES_AGGREGATIONS_FILE ones.
"""

import copy
import json

import pytest

from stac_fastapi.sfeos_helpers.mappings import (
    apply_custom_aggregations,
    apply_custom_mappings,
    get_custom_aggregation_descriptors,
    get_mappings,
    load_custom_aggregations,
    merge_dynamic_templates,
    merge_mappings,
    parse_dynamic_mapping_config,
)


class TestMergeMappings:
    """Tests for the merge_mappings function."""

    def test_recursive_merge_preserves_existing_and_adds_new(self):
        """Test recursive merging preserves existing keys and adds new ones at all levels."""
        base = {
            "properties": {
                "properties": {
                    "datetime": {"type": "date_nanos"},
                    "created": {"type": "date"},
                }
            }
        }
        custom = {"properties": {"properties": {"custom_field": {"type": "keyword"}}}}
        merge_mappings(base, custom)

        # Existing fields preserved
        assert base["properties"]["properties"]["datetime"] == {"type": "date_nanos"}
        assert base["properties"]["properties"]["created"] == {"type": "date"}
        # New field added
        assert base["properties"]["properties"]["custom_field"] == {"type": "keyword"}

    def test_custom_overwrites_on_key_collision(self):
        """Test that custom values overwrite base values when keys collide."""
        base = {"level1": {"a": {"type": "date_nanos"}}}
        custom = {"level1": {"a": {"type": "date"}}}
        merge_mappings(base, custom)
        assert base["level1"]["a"] == {"type": "date"}

    def test_merge_adds_properties_to_existing_nested_dict(self):
        """Test that merging adds new properties to existing nested dicts."""
        base = {"geometry": {"type": "geo_shape"}}
        custom = {"geometry": {"ignore_malformed": True}}
        merge_mappings(base, custom)
        assert base == {"geometry": {"type": "geo_shape", "ignore_malformed": True}}

    @pytest.mark.parametrize(
        "base,custom,expected",
        [
            # Dict replaces non-dict
            ({"a": "string"}, {"a": {"nested": "dict"}}, {"a": {"nested": "dict"}}),
            # Non-dict replaces dict
            ({"a": {"nested": "dict"}}, {"a": "string"}, {"a": "string"}),
        ],
        ids=["dict_replaces_non_dict", "non_dict_replaces_dict"],
    )
    def test_type_replacement(self, base, custom, expected):
        """Test that values are replaced when types don't match for merging."""
        merge_mappings(base, custom)
        assert base == expected


class TestMergeDynamicTemplates:
    """Tests for the merge_dynamic_templates function."""

    def test_merge_dynamic_template_by_name(self):
        """Test merge base and custom dynamic templates by matching template names."""
        base = [
            {
                "descriptions": {
                    "match_mapping_type": "string",
                    "match": "description",
                    "mapping": {"type": "text"},
                }
            },
            {
                "titles": {
                    "match_mapping_type": "string",
                    "match": "title",
                    "mapping": {"type": "text"},
                }
            },
        ]
        custom = [
            {
                "titles": {
                    "match_mapping_type": "string",
                    "match": "title",
                    "mapping": {
                        "type": "text",
                        "fields": {"keyword": {"type": "keyword"}},
                    },
                }
            }
        ]
        mappings = merge_dynamic_templates(base, custom)

        # Existing templates preserved
        assert mappings[0] == base[0]
        # New template added
        assert mappings[1] == custom[0]

    def test_merge_dynamic_add_templates(self):
        """Test add custom dynamic templates with base dynamic templates when template with new names are found."""
        base = [{"descriptions": {"match": "description", "mapping": {"type": "text"}}}]
        custom = [{"titles": {"match": "title", "mapping": {"type": "text"}}}]
        mappings = merge_dynamic_templates(base, custom)

        # New value combination of base and custom templates
        assert mappings == [base[0], custom[0]]

    @pytest.mark.parametrize(
        "base,custom",
        [
            # Custom does not have "mapping" field
            (
                [{"titles": {"match": "title", "mapping": {"type": "text"}}}],
                [{"titles": {"match": "title"}}],
            ),
            # Custom does not have one of the required fields for dynamic template
            (
                [{"titles": {"match": "title", "mapping": {"type": "text"}}}],
                [{"Sub-titles": {"mapping": {"type": "keyword"}}}],
            ),
        ],
        ids=[
            "avoid_adding_missing_mapping_field",
            "avoid_adding_missing_required_fields",
        ],
    )
    def test_validation_before_adding(self, base, custom):
        """Test that new templates are not added if they don't meet validation criteria."""
        mappings = merge_dynamic_templates(base, custom)
        assert mappings == base


class TestParseDynamicMappingConfig:
    """Tests for the parse_dynamic_mapping_config function."""

    @pytest.mark.parametrize(
        "input_value,expected",
        [
            (None, True),
            ("true", True),
            ("TRUE", True),
            ("True", True),
            ("false", False),
            ("FALSE", False),
            ("False", False),
            ("strict", "strict"),
            ("STRICT", "strict"),
            ("runtime", "runtime"),
        ],
        ids=[
            "none_defaults_true",
            "true_lowercase",
            "true_uppercase",
            "true_mixed",
            "false_lowercase",
            "false_uppercase",
            "false_mixed",
            "strict_lowercase",
            "strict_uppercase",
            "other_value",
        ],
    )
    def test_parse_dynamic_mapping_config(self, input_value, expected):
        """Test dynamic mapping config parsing for various inputs."""
        assert parse_dynamic_mapping_config(input_value) == expected


class TestApplyCustomMappings:
    """Tests for the apply_custom_mappings function."""

    @pytest.mark.parametrize(
        "custom_json",
        [None, ""],
        ids=["none", "empty_string"],
    )
    def test_no_op_for_empty_input(self, custom_json):
        """Test that None or empty string leaves mappings unchanged."""
        mappings = {"properties": {"id": {"type": "keyword"}}}
        original = {"properties": {"id": {"type": "keyword"}}}
        apply_custom_mappings(mappings, custom_json)
        assert mappings == original

    def test_merges_at_root_level(self):
        """Test that custom mappings are merged at the root level."""
        mappings = {
            "numeric_detection": False,
            "properties": {
                "id": {"type": "keyword"},
                "properties": {"properties": {"datetime": {"type": "date_nanos"}}},
            },
        }
        custom_json = json.dumps(
            {
                "properties": {
                    "properties": {
                        "properties": {"sar:frequency_band": {"type": "keyword"}}
                    },
                    "bbox": {"type": "object", "enabled": False},
                }
            }
        )
        apply_custom_mappings(mappings, custom_json)

        # Existing fields preserved
        assert mappings["properties"]["id"] == {"type": "keyword"}
        assert mappings["properties"]["properties"]["properties"]["datetime"] == {
            "type": "date_nanos"
        }
        # New fields added
        assert mappings["properties"]["properties"]["properties"][
            "sar:frequency_band"
        ] == {"type": "keyword"}
        assert mappings["properties"]["bbox"] == {"type": "object", "enabled": False}

    def test_can_override_dynamic_templates(self):
        """Test that dynamic_templates can be overridden via custom mappings."""
        mappings = {
            "dynamic_templates": [{"old": "template"}],
            "properties": {"id": {"type": "keyword"}},
        }
        custom_json = json.dumps({"dynamic_templates": [{"new": "template"}]})
        apply_custom_mappings(mappings, custom_json)

        assert mappings["dynamic_templates"] == [{"new": "template"}]
        assert mappings["properties"]["id"] == {"type": "keyword"}

    def test_invalid_json_logs_error_and_preserves_mappings(self, caplog):
        """Test that invalid JSON logs an error and doesn't modify mappings."""
        mappings = {"properties": {"id": {"type": "keyword"}}}
        original = {"properties": {"id": {"type": "keyword"}}}
        apply_custom_mappings(mappings, "not valid json")
        assert mappings == original
        assert "Failed to parse STAC_FASTAPI_ES_CUSTOM_MAPPINGS JSON" in caplog.text


class TestGetItemsMappings:
    """Tests for the get_mappings function."""

    @pytest.mark.parametrize(
        "dynamic_mapping,expected",
        [
            ("true", True),
            ("false", False),
            ("strict", "strict"),
        ],
        ids=["dynamic_true", "dynamic_false", "dynamic_strict"],
    )
    def test_dynamic_mapping_values(self, dynamic_mapping, expected):
        """Test dynamic mapping configuration with various values."""
        mappings = get_mappings(dynamic_mapping=dynamic_mapping)
        assert mappings["dynamic"] == expected

    def test_custom_mappings_merged_preserving_defaults(self):
        """Test that custom mappings are merged while preserving default fields."""
        custom = json.dumps(
            {
                "properties": {
                    "properties": {"properties": {"custom:field": {"type": "keyword"}}}
                }
            }
        )
        mappings = get_mappings(custom_mappings=custom)

        # Custom field added
        assert mappings["properties"]["properties"]["properties"]["custom:field"] == {
            "type": "keyword"
        }
        # Default fields preserved
        assert mappings["properties"]["id"] == {"type": "keyword"}
        assert mappings["properties"]["geometry"] == {"type": "geo_shape"}
        assert mappings["properties"]["properties"]["properties"]["datetime"] == {
            "type": "date_nanos"
        }

    def test_custom_can_override_defaults(self):
        """Test that custom mappings can override default field types."""
        custom = json.dumps(
            {
                "properties": {
                    "properties": {"properties": {"datetime": {"type": "date"}}}
                }
            }
        )
        mappings = get_mappings(custom_mappings=custom)
        assert mappings["properties"]["properties"]["properties"]["datetime"] == {
            "type": "date"
        }

    @pytest.mark.parametrize(
        "use_datetime_nanos,expected_type",
        [("true", "date_nanos"), ("false", "date")],
    )
    def test_datetime_fields_follow_use_datetime_nanos(
        self, monkeypatch, use_datetime_nanos, expected_type
    ):
        """USE_DATETIME_NANOS selects date_nanos or date for the item datetime fields."""
        monkeypatch.setenv("USE_DATETIME_NANOS", use_datetime_nanos)
        props = get_mappings()["properties"]["properties"]["properties"]
        for field in ("datetime", "start_datetime", "end_datetime"):
            assert props[field] == {"type": expected_type}

    def test_custom_mapping_overrides_use_datetime_nanos(self, monkeypatch):
        """A custom mapping for a datetime field wins over USE_DATETIME_NANOS."""
        monkeypatch.setenv("USE_DATETIME_NANOS", "false")
        custom = json.dumps(
            {
                "properties": {
                    "properties": {"properties": {"datetime": {"type": "date_nanos"}}}
                }
            }
        )
        props = get_mappings(custom_mappings=custom)["properties"]["properties"][
            "properties"
        ]
        assert props["datetime"] == {"type": "date_nanos"}
        assert props["start_datetime"] == {"type": "date"}

    def test_returns_independent_copies(self):
        """Test that each call returns a new independent copy of mappings."""
        mappings1 = get_mappings()
        mappings2 = get_mappings()
        mappings1["properties"]["test"] = "value"
        assert "test" not in mappings2["properties"]

    def test_has_required_base_structure(self):
        """Test that returned mappings have required base structure."""
        mappings = get_mappings()
        assert "numeric_detection" in mappings
        assert "dynamic_templates" in mappings
        assert all(
            key in mappings["properties"] for key in ["id", "collection", "geometry"]
        )


class TestSTACExtensionUseCases:
    """Integration tests for real-world STAC extension use cases."""

    @pytest.mark.parametrize(
        "extension_name,custom_fields",
        [
            (
                "sar",
                {
                    "properties": {
                        "properties": {
                            "properties": {
                                "sar:frequency_band": {"type": "keyword"},
                                "sar:center_frequency": {"type": "float"},
                                "sar:polarizations": {"type": "keyword"},
                            }
                        }
                    }
                },
            ),
            (
                "cube",
                {
                    "properties": {
                        "properties": {
                            "properties": {
                                "cube:dimensions": {"type": "object", "enabled": False},
                                "cube:variables": {"type": "object", "enabled": False},
                            }
                        }
                    }
                },
            ),
        ],
        ids=["sar_extension", "cube_extension"],
    )
    def test_add_extension_fields(self, extension_name, custom_fields):
        """Test adding STAC extension fields via custom mappings."""
        mappings = get_mappings(custom_mappings=json.dumps(custom_fields))

        props = mappings["properties"]["properties"]["properties"]
        for field_name, field_config in custom_fields["properties"]["properties"][
            "properties"
        ].items():
            assert props[field_name] == field_config
        # Default fields still present
        assert props["datetime"] == {"type": "date_nanos"}

    def test_performance_optimization_with_disabled_dynamic_mapping(self):
        """Test disabling dynamic mapping with selective field indexing."""
        query_fields = {
            "properties": {
                "properties": {
                    "properties": {
                        "platform": {"type": "keyword"},
                        "eo:cloud_cover": {"type": "float"},
                    }
                }
            }
        }
        mappings = get_mappings(
            dynamic_mapping="false", custom_mappings=json.dumps(query_fields)
        )

        assert mappings["dynamic"] is False
        props = mappings["properties"]["properties"]["properties"]
        assert props["platform"] == {"type": "keyword"}
        assert props["eo:cloud_cover"] == {"type": "float"}


SUM_AGGREGATION = {"sum": {"field": "assets.file:size"}}


class TestApplyCustomAggregations:
    """Tests for the apply_custom_aggregations function."""

    @pytest.mark.parametrize(
        "custom_json",
        [None, ""],
        ids=["none", "empty_string"],
    )
    def test_no_op_for_empty_input(self, custom_json):
        """Test that None or empty string leaves aggregations unchanged."""
        aggregations = {"total_count": {"value_count": {"field": "id"}}}
        original = copy.deepcopy(aggregations)
        apply_custom_aggregations(aggregations, custom_json)
        assert aggregations == original

    def test_adds_new_aggregation(self):
        """Test that a custom aggregation is added next to the existing ones."""
        aggregations = {"total_count": {"value_count": {"field": "id"}}}
        custom_json = json.dumps({"asset_file_size_sum": SUM_AGGREGATION})
        apply_custom_aggregations(aggregations, custom_json)
        assert aggregations["asset_file_size_sum"] == SUM_AGGREGATION
        assert aggregations["total_count"] == {"value_count": {"field": "id"}}

    def test_custom_overwrites_builtin_on_name_collision(self):
        """Test that a custom aggregation overwrites a built-in one with the same name."""
        aggregations = {"total_count": {"value_count": {"field": "id"}}}
        custom_json = json.dumps({"total_count": {"cardinality": {"field": "id"}}})
        apply_custom_aggregations(aggregations, custom_json)
        assert aggregations["total_count"] == {"cardinality": {"field": "id"}}

    @pytest.mark.parametrize(
        "custom_json",
        ["not valid json", "[]", '"text"'],
        ids=["invalid_json", "json_array", "json_string"],
    )
    def test_invalid_configuration_logs_error_and_preserves_aggregations(
        self, caplog, custom_json
    ):
        """Test that an invalid configuration logs an error and changes nothing."""
        aggregations = {"total_count": {"value_count": {"field": "id"}}}
        original = copy.deepcopy(aggregations)
        apply_custom_aggregations(aggregations, custom_json)
        assert aggregations == original
        assert "STAC_FASTAPI_ES_CUSTOM_AGGREGATIONS" in caplog.text

    @pytest.mark.parametrize(
        "name,entry",
        [
            ("bad_aggregation", 1),
            ("bad_aggregation", {}),
            ("bad_aggregation", {"sum": {"field": "x"}, "avg": {"field": "x"}}),
            ("bad_aggregation", {"sum": 1}),
            ("plain_stats", {"stats": {"field": "x"}}),
            ("plain_terms", {"terms": {"field": "x"}}),
            ("sum_frequency", {"sum": {"field": "x"}}),
            ("day_frequency", {"date_histogram": {"field": "x"}}),
            (
                "day_frequency",
                {
                    "date_histogram": {
                        "field": "x",
                        "calendar_interval": "day",
                        "fixed_interval": "1d",
                    }
                },
            ),
            (
                "keyed_frequency",
                {"range": {"field": "x", "ranges": [{"to": 5}], "keyed": True}},
            ),
            (
                "keyed_histogram_frequency",
                {"histogram": {"field": "x", "interval": 5, "keyed": True}},
            ),
        ],
        ids=[
            "not_an_object",
            "empty_body",
            "two_types",
            "type_without_object",
            "stats_under_plain_name",
            "terms_under_plain_name",
            "sum_under_frequency_name",
            "histogram_without_interval",
            "histogram_with_two_intervals",
            "keyed_range",
            "keyed_histogram",
        ],
    )
    def test_invalid_entry_is_skipped_and_logged(self, caplog, name, entry):
        """Test that an invalid entry is skipped while valid ones are still added."""
        aggregations = {}
        custom_json = json.dumps({name: entry, "asset_file_size_sum": SUM_AGGREGATION})
        apply_custom_aggregations(aggregations, custom_json)
        assert name not in aggregations
        assert aggregations["asset_file_size_sum"] == SUM_AGGREGATION
        assert f"Ignoring custom aggregation '{name}'" in caplog.text

    def test_date_histogram_with_a_fixed_interval_is_valid(self):
        """Test that a configured date_histogram interval is accepted."""
        aggregations = {}
        entry = {
            "date_histogram": {"field": "properties.datetime", "fixed_interval": "1d"}
        }
        apply_custom_aggregations(
            aggregations, json.dumps({"per_day_frequency": entry})
        )
        assert aggregations["per_day_frequency"] == entry

    def test_enriched_aggregation_is_accepted(self):
        """Test that an enriched aggregation is added to the mapping."""
        aggregations = {}

        body = {
            "date_histogram": {
                "field": "properties.datetime",
                "calendar_interval": "month",
            }
        }

        custom_json = json.dumps(
            {
                "datetime_fallback_frequency": {
                    "aggregation": body,
                    "data_type": "frequency_distribution",
                    "frequency_distribution_data_type": "datetime",
                }
            }
        )

        apply_custom_aggregations(aggregations, custom_json)

        assert aggregations["datetime_fallback_frequency"] == body

    def test_enriched_aggregation_with_invalid_descriptor_is_rejected(self, caplog):
        """Test that an invalid descriptor rejects the entire aggregation."""
        aggregations = {}

        custom_json = json.dumps(
            {
                "datetime_fallback_frequency": {
                    "aggregation": {
                        "date_histogram": {
                            "field": "properties.datetime",
                            "calendar_interval": "month",
                        }
                    },
                    "data_type": "invalid_type",
                    "frequency_distribution_data_type": "datetime",
                }
            }
        )

        apply_custom_aggregations(aggregations, custom_json)

        assert "datetime_fallback_frequency" not in aggregations
        assert "Ignoring custom aggregation" in caplog.text

    @pytest.mark.parametrize(
        "name,data_type",
        [
            ("custom_frequency", "integer"),
            ("custom_count", "frequency_distribution"),
        ],
    )
    def test_enriched_aggregation_with_inconsistent_descriptor_is_rejected(
        self, caplog, name, data_type
    ):
        """Reject descriptors inconsistent with the aggregation name."""
        aggregations = {}

        body = (
            {"terms": {"field": "collection"}}
            if name.endswith("_frequency")
            else {"value_count": {"field": "id"}}
        )

        config = {
            "aggregation": body,
            "data_type": data_type,
        }

        if data_type == "frequency_distribution":
            config["frequency_distribution_data_type"] = "string"

        apply_custom_aggregations(
            aggregations,
            json.dumps({name: config}),
        )

        assert name not in aggregations
        assert f"Ignoring custom aggregation '{name}'" in caplog.text


class TestLoadCustomAggregations:
    """Tests for the load_custom_aggregations function."""

    ENV = "STAC_FASTAPI_ES_CUSTOM_AGGREGATIONS"
    FILE = "STAC_FASTAPI_ES_AGGREGATIONS_FILE"

    @pytest.fixture(autouse=True)
    def clean_environment(self, monkeypatch):
        """Make sure no aggregation configuration leaks between tests."""
        monkeypatch.delenv(self.ENV, raising=False)
        monkeypatch.delenv(self.FILE, raising=False)

    def test_no_configuration_leaves_aggregations_unchanged(self):
        """Test that nothing happens when no variable is set."""
        aggregations = {}
        load_custom_aggregations(aggregations)
        assert aggregations == {}

    def test_reads_json_from_environment(self, monkeypatch):
        """Test that the JSON string variable is applied."""
        monkeypatch.setenv(self.ENV, json.dumps({"a_sum": SUM_AGGREGATION}))
        aggregations = {}
        load_custom_aggregations(aggregations)
        assert aggregations == {"a_sum": SUM_AGGREGATION}

    def test_reads_json_from_file(self, monkeypatch, tmp_path):
        """Test that the file variable is applied when the JSON variable is unset."""
        path = tmp_path / "aggregations.json"
        path.write_text(json.dumps({"a_sum": SUM_AGGREGATION}))
        monkeypatch.setenv(self.FILE, str(path))
        aggregations = {}
        load_custom_aggregations(aggregations)
        assert aggregations == {"a_sum": SUM_AGGREGATION}

    def test_environment_takes_precedence_over_file(self, monkeypatch, tmp_path):
        """Test that the JSON variable wins when both variables are set."""
        path = tmp_path / "aggregations.json"
        path.write_text(json.dumps({"from_file": SUM_AGGREGATION}))
        monkeypatch.setenv(self.FILE, str(path))
        monkeypatch.setenv(self.ENV, json.dumps({"from_env": SUM_AGGREGATION}))
        aggregations = {}
        load_custom_aggregations(aggregations)
        assert set(aggregations) == {"from_env"}


class TestGetCustomAggregationDescriptors:
    """Tests for custom STAC aggregation descriptors."""

    def test_valid_descriptor(self, monkeypatch):
        """A valid enriched aggregation exposes its STAC descriptor."""
        config = {
            "datetime_fallback_frequency": {
                "aggregation": {
                    "date_histogram": {
                        "field": "properties.datetime",
                        "calendar_interval": "month",
                    }
                },
                "data_type": "frequency_distribution",
                "frequency_distribution_data_type": "datetime",
            }
        }

        monkeypatch.setenv(
            "STAC_FASTAPI_ES_CUSTOM_AGGREGATIONS",
            json.dumps(config),
        )

        descriptors = get_custom_aggregation_descriptors()

        assert descriptors == [
            {
                "name": "datetime_fallback_frequency",
                "data_type": "frequency_distribution",
                "frequency_distribution_data_type": "datetime",
            }
        ]

    def test_legacy_format_has_no_descriptor(self, monkeypatch):
        """Legacy aggregations remain valid without a STAC descriptor."""
        monkeypatch.setenv(
            "STAC_FASTAPI_ES_CUSTOM_AGGREGATIONS",
            json.dumps({"asset_file_size_sum": SUM_AGGREGATION}),
        )

        assert get_custom_aggregation_descriptors() == []

    def test_invalid_descriptor_is_skipped(self, monkeypatch):
        """An invalid descriptor is not advertised."""
        config = {
            "datetime_fallback_frequency": {
                "aggregation": {
                    "date_histogram": {
                        "field": "properties.datetime",
                        "calendar_interval": "month",
                    }
                },
                "data_type": "invalid_type",
            }
        }

        monkeypatch.setenv(
            "STAC_FASTAPI_ES_CUSTOM_AGGREGATIONS",
            json.dumps(config),
        )

        assert get_custom_aggregation_descriptors() == []
