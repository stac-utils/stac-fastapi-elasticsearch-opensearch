"""Tests for Redis queue worker validation.

Tests that the background worker correctly validates items pulled from the queue,
sends invalid items to the DLQ, and only inserts valid items into the database.
"""

import asyncio
import sys
import uuid
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest

_repo_root = Path(__file__).resolve()
while _repo_root != _repo_root.parent and not (_repo_root / "scripts").is_dir():
    _repo_root = _repo_root.parent
if str(_repo_root) not in sys.path:
    sys.path.insert(0, str(_repo_root))

from scripts.item_queue_worker import ItemQueueWorker  # noqa: E402
from stac_fastapi.core.exceptions import QueuedSuccess  # noqa: E402
from stac_fastapi.core.redis_utils import AsyncRedisQueueManager  # noqa: E402
from stac_fastapi.sfeos_helpers.search_engine import DatetimeIndexInserter  # noqa: E402
from stac_fastapi.types.errors import NotFoundError  # noqa: E402

from ..conftest import MockRequest, create_item, refresh_indices  # noqa: E402


@pytest.mark.asyncio
async def test_worker_validates_items_in_queue(
    txn_client, core_client, load_test_data, monkeypatch: pytest.MonkeyPatch
):
    """Test that worker validates items pulled from queue and sends invalid to DLQ."""
    from ..conftest import create_collection

    monkeypatch.setenv("ENABLE_STAC_VALIDATOR", "true")
    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")
    monkeypatch.setenv("VALIDATE_BEFORE_QUEUE", "false")

    try:
        # Create a test collection
        test_collection = load_test_data("test_collection.json")
        test_collection["id"] = f"test-collection-worker-{uuid.uuid4()}"
        await create_collection(txn_client, test_collection)

        # Create a base item
        base_item = load_test_data("test_item.json")
        base_item["collection"] = test_collection["id"]
        if "datetime" not in base_item.get("properties", {}):
            base_item["properties"]["datetime"] = "2020-01-01T00:00:00Z"

        # Valid item 1
        valid_item_1 = deepcopy(base_item)
        valid_item_1["id"] = "valid-item-1"

        # Valid item 2
        valid_item_2 = deepcopy(base_item)
        valid_item_2["id"] = "valid-item-2"

        # Invalid item (STAC validator error)
        invalid_item = deepcopy(base_item)
        invalid_item["id"] = "invalid-item-worker"
        invalid_item["stac_extensions"] = [
            "https://stac-extensions.github.io/eo/v2.0.0/schema.json",
            "https://stac-extensions.github.io/projection/v1.0.0/schema.json",
        ]

        feature_collection = {
            "type": "FeatureCollection",
            "features": [valid_item_1, valid_item_2, invalid_item],
        }

        # 1. Queue the items
        from ..conftest import create_item

        with pytest.raises(QueuedSuccess) as exc_info:
            await create_item(txn_client, feature_collection)
        assert exc_info.value.payload["status"] == "queued"

        # 2. Verify they actually made it to the queue
        queue_manager = await AsyncRedisQueueManager.create()
        try:
            pending_items = await queue_manager.get_pending_items(test_collection["id"])
            assert len(pending_items) == 3, "Items were not successfully queued"

            # 3. RUN THE REAL WORKER
            worker = ItemQueueWorker()
            await worker._init_queue_manager()
            try:
                # Tell the worker to process the collection
                await worker._flush_collection(test_collection["id"])
            finally:
                await worker.queue_manager.close()

            # 4. Verify DLQ has the invalid item (Direct Redis query!)
            failed_key = queue_manager._get_failed_set_key(test_collection["id"])
            failed_ids = await queue_manager.redis.smembers(failed_key)

            # Redis might return bytes, safely decode them
            failed_ids_str = {
                fid.decode("utf-8") if isinstance(fid, bytes) else fid
                for fid in failed_ids
            }
            assert (
                "invalid-item-worker" in failed_ids_str
            ), "Invalid item was not sent to DLQ"
            assert len(failed_ids_str) == 1

            # 5. Verify Database has ONLY the valid items
            db_items, _, _ = await core_client.database.execute_search(
                search=core_client.database.make_search(),
                limit=10,
                token=None,
                sort=None,
                collection_ids=[test_collection["id"]],
                datetime_search="",
            )
            db_item_ids = {item["id"] for item in list(db_items)}

            assert "valid-item-1" in db_item_ids
            assert "valid-item-2" in db_item_ids
            assert "invalid-item-worker" not in db_item_ids

        finally:
            await queue_manager.close()

    finally:
        try:
            await txn_client.delete_collection(test_collection["id"])
        except Exception:
            pass


@pytest.mark.asyncio
async def test_worker_only_inserts_valid_items(
    txn_client, core_client, load_test_data, monkeypatch: pytest.MonkeyPatch
):
    """Test a mixed batch with multiple valid and invalid items."""
    from ..conftest import create_collection

    monkeypatch.setenv("ENABLE_STAC_VALIDATOR", "true")
    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")
    monkeypatch.setenv("VALIDATE_BEFORE_QUEUE", "false")

    try:
        test_collection = load_test_data("test_collection.json")
        test_collection["id"] = f"test-collection-db-{uuid.uuid4()}"
        await create_collection(txn_client, test_collection)

        base_item = load_test_data("test_item.json")
        base_item["collection"] = test_collection["id"]
        if "datetime" not in base_item.get("properties", {}):
            base_item["properties"]["datetime"] = "2020-01-01T00:00:00Z"

        items_to_queue = []

        # 3 Valid items
        for i in range(3):
            valid_item = deepcopy(base_item)
            valid_item["id"] = f"valid-item-{i}"
            items_to_queue.append(valid_item)

        # 2 Invalid items
        for i in range(2):
            invalid_item = deepcopy(base_item)
            invalid_item["id"] = f"invalid-item-{i}"
            invalid_item["stac_extensions"] = [
                "https://stac-extensions.github.io/eo/v2.0.0/schema.json"
            ]
            items_to_queue.append(invalid_item)

        feature_collection = {
            "type": "FeatureCollection",
            "features": items_to_queue,
        }

        # 1. Queue items
        from ..conftest import create_item

        with pytest.raises(QueuedSuccess) as exc_info:
            await create_item(txn_client, feature_collection)
        assert exc_info.value.payload["status"] == "queued"

        queue_manager = await AsyncRedisQueueManager.create()
        try:
            pending_items = await queue_manager.get_pending_items(test_collection["id"])
            assert len(pending_items) == 5

            # 2. RUN THE REAL WORKER
            worker = ItemQueueWorker()
            await worker._init_queue_manager()
            try:
                await worker._flush_collection(test_collection["id"])
            finally:
                await worker.queue_manager.close()

            # 3. Verify Database
            db_items, _, _ = await core_client.database.execute_search(
                search=core_client.database.make_search(),
                limit=10,
                token=None,
                sort=None,
                collection_ids=[test_collection["id"]],
                datetime_search="",
            )
            db_item_ids = {item["id"] for item in list(db_items)}

            assert len(db_item_ids) == 3
            assert {"valid-item-0", "valid-item-1", "valid-item-2"}.issubset(
                db_item_ids
            )

            # 4. Verify DLQ (Direct Redis query!)
            failed_key = queue_manager._get_failed_set_key(test_collection["id"])
            failed_ids = await queue_manager.redis.smembers(failed_key)
            failed_ids_str = {
                fid.decode("utf-8") if isinstance(fid, bytes) else fid
                for fid in failed_ids
            }

            assert len(failed_ids_str) == 2
            assert {"invalid-item-0", "invalid-item-1"}.issubset(failed_ids_str)

        finally:
            await queue_manager.close()

    finally:
        try:
            await txn_client.delete_collection(test_collection["id"])
        except Exception:
            pass


@pytest.mark.asyncio
async def test_worker_handles_all_invalid_batch(
    txn_client, core_client, load_test_data, monkeypatch: pytest.MonkeyPatch
):
    """Test that worker safely skips database insertion if every item is invalid."""
    from ..conftest import create_collection

    monkeypatch.setenv("ENABLE_STAC_VALIDATOR", "true")
    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")
    monkeypatch.setenv("VALIDATE_BEFORE_QUEUE", "false")

    try:
        test_collection = load_test_data("test_collection.json")
        test_collection["id"] = f"test-collection-all-invalid-{uuid.uuid4()}"
        await create_collection(txn_client, test_collection)

        base_item = load_test_data("test_item.json")
        base_item["collection"] = test_collection["id"]
        if "datetime" not in base_item.get("properties", {}):
            base_item["properties"]["datetime"] = "2020-01-01T00:00:00Z"

        # 3 entirely invalid items
        items_to_queue = []
        for i in range(3):
            invalid_item = deepcopy(base_item)
            invalid_item["id"] = f"completely-invalid-{i}"
            invalid_item["stac_extensions"] = [
                "https://stac-extensions.github.io/eo/v2.0.0/schema.json"
            ]
            items_to_queue.append(invalid_item)

        feature_collection = {
            "type": "FeatureCollection",
            "features": items_to_queue,
        }

        # 1. Queue items
        from ..conftest import create_item

        with pytest.raises(QueuedSuccess) as exc_info:
            await create_item(txn_client, feature_collection)
        assert exc_info.value.payload["status"] == "queued"

        queue_manager = await AsyncRedisQueueManager.create()
        try:
            pending_items = await queue_manager.get_pending_items(test_collection["id"])
            assert len(pending_items) == 3

            # 2. RUN THE REAL WORKER
            worker = ItemQueueWorker()
            await worker._init_queue_manager()
            try:
                await worker._flush_collection(test_collection["id"])
            finally:
                await worker.queue_manager.close()

            # 3. Verify Database is empty for this collection
            db_items, _, _ = await core_client.database.execute_search(
                search=core_client.database.make_search(),
                limit=10,
                token=None,
                sort=None,
                collection_ids=[test_collection["id"]],
                datetime_search="",
            )
            db_items_list = list(db_items)
            assert (
                len(db_items_list) == 0
            ), "Database should be empty since all items were invalid"

            # 4. Verify DLQ has everything (Direct Redis query!)
            failed_key = queue_manager._get_failed_set_key(test_collection["id"])
            failed_ids = await queue_manager.redis.smembers(failed_key)
            failed_ids_str = {
                fid.decode("utf-8") if isinstance(fid, bytes) else fid
                for fid in failed_ids
            }

            assert len(failed_ids_str) == 3
            assert {
                "completely-invalid-0",
                "completely-invalid-1",
                "completely-invalid-2",
            }.issubset(failed_ids_str)

        finally:
            await queue_manager.close()

    finally:
        try:
            await txn_client.delete_collection(test_collection["id"])
        except Exception:
            pass


@pytest.mark.asyncio
async def test_safe_mode_validate_before_queue(
    txn_client, core_client, load_test_data, monkeypatch: pytest.MonkeyPatch
):
    """Test safe mode: queue enabled, validation on API thread before queuing.

    This test verifies the default safe configuration where:
    - ENABLE_REDIS_QUEUE=true: Items are queued for async processing
    - VALIDATE_BEFORE_QUEUE=true: API thread validates before queuing (default)

    This ensures data quality upfront at the cost of slightly higher API latency.
    Invalid items are rejected immediately and never reach the queue.
    """
    from ..conftest import create_collection

    monkeypatch.setenv("ENABLE_STAC_VALIDATOR", "true")
    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")
    monkeypatch.setenv("VALIDATE_BEFORE_QUEUE", "true")

    try:
        test_collection = load_test_data("test_collection.json")
        test_collection["id"] = f"test-safe-mode-{uuid.uuid4()}"
        await create_collection(txn_client, test_collection)

        base_item = load_test_data("test_item.json")
        base_item["collection"] = test_collection["id"]
        if "datetime" not in base_item.get("properties", {}):
            base_item["properties"]["datetime"] = "2020-01-01T00:00:00Z"

        # Create a valid item
        valid_item = deepcopy(base_item)
        valid_item["id"] = "safe-mode-valid-item"

        # Create an invalid item (will be rejected on API thread)
        invalid_item = deepcopy(base_item)
        invalid_item["id"] = "safe-mode-invalid-item"
        invalid_item["stac_extensions"] = [
            "https://stac-extensions.github.io/eo/v2.0.0/schema.json"
        ]

        feature_collection = {
            "type": "FeatureCollection",
            "features": [valid_item, invalid_item],
        }

        # 1. Queue the items (validation happens on API thread)
        from ..conftest import create_item

        with pytest.raises(QueuedSuccess) as exc_info:
            await create_item(txn_client, feature_collection)
        assert exc_info.value.payload["status"] == "queued"

        # 2. Verify only valid item made it to the queue (invalid rejected on API thread)
        queue_manager = await AsyncRedisQueueManager.create()
        try:
            pending_items = await queue_manager.get_pending_items(test_collection["id"])
            pending_ids = {item["id"] for item in pending_items}

            # Only valid item should be queued
            assert "safe-mode-valid-item" in pending_ids
            assert "safe-mode-invalid-item" not in pending_ids
            assert len(pending_ids) == 1, "Only valid item should reach the queue"

            # 3. Run the worker (no validation needed, already done on API thread)
            worker = ItemQueueWorker()
            await worker._init_queue_manager()
            try:
                await worker._flush_collection(test_collection["id"])
            finally:
                await worker.queue_manager.close()

            # 4. Verify valid item was inserted
            db_items, _, _ = await core_client.database.execute_search(
                search=core_client.database.make_search(),
                limit=10,
                token=None,
                sort=None,
                collection_ids=[test_collection["id"]],
                datetime_search="",
            )
            db_item_ids = {item["id"] for item in list(db_items)}
            assert "safe-mode-valid-item" in db_item_ids
            assert "safe-mode-invalid-item" not in db_item_ids

        finally:
            await queue_manager.close()

    finally:
        try:
            await txn_client.delete_collection(test_collection["id"])
        except Exception:
            pass


@pytest.mark.asyncio
async def test_performance_mode_deferred_validation(
    txn_client, core_client, load_test_data, monkeypatch: pytest.MonkeyPatch
):
    """Test high-throughput mode: queue enabled, validation deferred to worker.

    This test verifies the performance-optimized configuration where:
    - ENABLE_REDIS_QUEUE=true: Items are queued immediately for async processing
    - VALIDATE_BEFORE_QUEUE=false: API thread skips validation (worker validates later)

    This maximizes API throughput at the cost of delayed error detection.
    """
    from ..conftest import create_collection

    monkeypatch.setenv("ENABLE_STAC_VALIDATOR", "true")
    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")
    monkeypatch.setenv("VALIDATE_BEFORE_QUEUE", "false")

    try:
        test_collection = load_test_data("test_collection.json")
        test_collection["id"] = f"test-perf-mode-{uuid.uuid4()}"
        await create_collection(txn_client, test_collection)

        base_item = load_test_data("test_item.json")
        base_item["collection"] = test_collection["id"]
        if "datetime" not in base_item.get("properties", {}):
            base_item["properties"]["datetime"] = "2020-01-01T00:00:00Z"

        # Create a valid item
        valid_item = deepcopy(base_item)
        valid_item["id"] = "perf-mode-valid-item"

        feature_collection = {
            "type": "FeatureCollection",
            "features": [valid_item],
        }

        # 1. Queue the item (no validation on API thread)
        from ..conftest import create_item

        with pytest.raises(QueuedSuccess) as exc_info:
            await create_item(txn_client, feature_collection)
        assert exc_info.value.payload["status"] == "queued"

        # 2. Verify item made it to the queue without validation
        queue_manager = await AsyncRedisQueueManager.create()
        try:
            pending_items = await queue_manager.get_pending_items(test_collection["id"])
            assert len(pending_items) == 1, "Item should be queued immediately"

            # 3. Run the worker to validate and insert
            worker = ItemQueueWorker()
            await worker._init_queue_manager()
            try:
                await worker._flush_collection(test_collection["id"])
            finally:
                await worker.queue_manager.close()

            # 4. Verify item was inserted (valid item passes worker validation)
            db_items, _, _ = await core_client.database.execute_search(
                search=core_client.database.make_search(),
                limit=10,
                token=None,
                sort=None,
                collection_ids=[test_collection["id"]],
                datetime_search="",
            )
            db_item_ids = {item["id"] for item in list(db_items)}
            assert "perf-mode-valid-item" in db_item_ids

        finally:
            await queue_manager.close()

    finally:
        try:
            await txn_client.delete_collection(test_collection["id"])
        except Exception:
            pass


@pytest.mark.datetime_filtering
@pytest.mark.asyncio
async def test_update_item_with_queue_returns_queued_response(
    txn_client, core_client, load_test_data, monkeypatch: pytest.MonkeyPatch
):
    """Test that update_item with queue enabled returns a queued status message."""
    from stac_pydantic import api

    from ..conftest import create_collection

    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")

    # 1. Create collection and initial item
    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = f"test-collection-update-queue-{uuid.uuid4()}"
    await create_collection(txn_client, test_collection)

    base_item = load_test_data("test_item.json")
    base_item["collection"] = test_collection["id"]
    base_item["id"] = "update-queue-item"
    if "datetime" not in base_item.get("properties", {}):
        base_item["properties"]["datetime"] = "2020-01-01T00:00:00Z"

    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "false")
    await create_item(txn_client, base_item)
    await refresh_indices(txn_client)
    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")

    # 2. Update the item with queue enabled
    updated_item = deepcopy(base_item)
    updated_item["properties"]["foo"] = "bar"

    # Under datetime index filtering queued updates are bypassed: the write
    # goes straight to the database and returns the serialized item.
    datetime_filtering = isinstance(
        txn_client.database.async_index_inserter, DatetimeIndexInserter
    )
    if datetime_filtering:
        result = await txn_client.update_item(
            collection_id=test_collection["id"],
            item_id="update-queue-item",
            item=api.Item(**updated_item),
            request=MockRequest(),
        )
        assert result["id"] == "update-queue-item"
        assert result["properties"]["foo"] == "bar"
    else:
        with pytest.raises(QueuedSuccess) as exc_info:
            await txn_client.update_item(
                collection_id=test_collection["id"],
                item_id="update-queue-item",
                item=api.Item(**updated_item),
                request=MockRequest(),
            )

        # 3. Assert response payload is the serialized STAC item
        payload = exc_info.value.payload
        assert payload["id"] == "update-queue-item"
        assert payload["properties"]["foo"] == "bar"

    # 4. Verify the item's queue state
    queue_manager = await AsyncRedisQueueManager.create()
    try:
        pending_items = await queue_manager.get_pending_items(test_collection["id"])
        pending_ids = {item["id"] for item in pending_items}
        if datetime_filtering:
            assert "update-queue-item" not in pending_ids
        else:
            assert "update-queue-item" in pending_ids

        pending_item = deepcopy(base_item)
        pending_item["id"] = "pending-only-item"
        with pytest.raises(QueuedSuccess):
            await create_item(txn_client, pending_item)

        pending_before = await queue_manager.get_pending_items(test_collection["id"])
        pending_update = deepcopy(pending_item)
        pending_update["properties"]["foo"] = "must not queue"
        with pytest.raises(NotFoundError):
            await txn_client.update_item(
                collection_id=test_collection["id"],
                item_id=pending_item["id"],
                item=api.Item(**pending_update),
                request=MockRequest(),
            )

        assert (
            await queue_manager.get_pending_items(test_collection["id"])
            == pending_before
        )
        pending_ids = await queue_manager.get_pending_item_ids(test_collection["id"])
        assert pending_item["id"] in pending_ids
        assert pending_ids.count(pending_item["id"]) == 1
    finally:
        await queue_manager.remove_item(test_collection["id"], "update-queue-item")
        await queue_manager.remove_item(test_collection["id"], "pending-only-item")
        await queue_manager.close()


@pytest.mark.asyncio
async def test_worker_leaves_item_with_unreachable_schema_queued_and_writes_siblings(
    txn_client, core_client, load_test_data, monkeypatch: pytest.MonkeyPatch, tmp_path
):
    """An item whose schema host is down stays queued; the rest are written now."""
    import requests
    from stac_validator import fast_validator

    from ..conftest import create_collection

    unreachable = "https://unreachable.example/v1.0.0/schema.json"
    monkeypatch.setenv("ENABLE_STAC_VALIDATOR", "true")
    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")
    monkeypatch.setenv("VALIDATE_BEFORE_QUEUE", "false")
    monkeypatch.setattr(fast_validator, "SCHEMA_CACHE", {})
    monkeypatch.setattr(fast_validator, "VALIDATOR_CACHE", {})
    monkeypatch.setattr(fast_validator, "VALIDATOR_BUILDS", {})
    monkeypatch.setattr(fast_validator, "LOCAL_SCHEMA_DIR", str(tmp_path))
    real_get = fast_validator.SCHEMA_HTTP_SESSION.get
    requested = []

    host_is_down = True

    def get(url, *args, **kwargs):
        requested.append(url)
        if url.startswith(unreachable):
            if host_is_down:
                raise requests.ConnectionError(f"schema host unreachable: {url}")
            response = requests.Response()
            response.status_code = 200
            response._content = b'{"type": "object"}'
            return response
        return real_get(url, *args, **kwargs)

    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = f"test-collection-outage-{uuid.uuid4()}"
    queue_manager = await AsyncRedisQueueManager.create()
    try:
        await create_collection(txn_client, test_collection)
        reachable_item = load_test_data("test_item.json")
        reachable_item["id"] = "b-reachable-schema-item"
        reachable_item["collection"] = test_collection["id"]
        unreachable_item = deepcopy(reachable_item)
        unreachable_item["id"] = "a-unreachable-schema-item"
        unreachable_item["stac_extensions"] = [
            *unreachable_item.get("stac_extensions", []),
            unreachable,
        ]
        next_batch_item = deepcopy(reachable_item)
        next_batch_item["id"] = "c-reachable-schema-item"
        with pytest.raises(QueuedSuccess):
            await create_item(
                txn_client,
                {
                    "type": "FeatureCollection",
                    "features": [unreachable_item, reachable_item, next_batch_item],
                },
            )

        monkeypatch.setattr(fast_validator.SCHEMA_HTTP_SESSION, "get", get)
        worker = ItemQueueWorker()
        # Queue order (same datetime, so by ID): the unreachable item shares the
        # first batch with a healthy one, and another healthy one follows
        worker.settings.QUEUE_BATCH_SIZE = 2
        await worker._init_queue_manager()
        try:
            await worker._flush_collection(test_collection["id"])

            assert unreachable in requested
            pending = await queue_manager.get_pending_items(test_collection["id"])
            assert [item["id"] for item in pending] == ["a-unreachable-schema-item"]
            failed_key = queue_manager._get_failed_set_key(test_collection["id"])
            assert await queue_manager.redis.smembers(failed_key) == set()
            await refresh_indices(txn_client)
            for item_id in ("b-reachable-schema-item", "c-reachable-schema-item"):
                stored = await core_client.database.get_one_item(
                    test_collection["id"], item_id
                )
                assert stored["id"] == item_id
            with pytest.raises(NotFoundError):
                await core_client.database.get_one_item(
                    test_collection["id"], "a-unreachable-schema-item"
                )

            host_is_down = False
            # A flush interval later, the next flush retries it
            deferred = worker._get_state(test_collection["id"]).deferred
            for item_id in deferred:
                deferred[item_id] -= worker.settings.QUEUE_FLUSH_INTERVAL
            await worker._flush_collection(test_collection["id"])
        finally:
            await worker.queue_manager.close()

        assert await queue_manager.get_pending_items(test_collection["id"]) == []
        await refresh_indices(txn_client)
        stored = await core_client.database.get_one_item(
            test_collection["id"], "a-unreachable-schema-item"
        )
        assert stored["id"] == "a-unreachable-schema-item"
    finally:
        await queue_manager.mark_items_processed(
            test_collection["id"],
            [
                "a-unreachable-schema-item",
                "b-reachable-schema-item",
                "c-reachable-schema-item",
            ],
        )
        await queue_manager.redis.delete(
            queue_manager._get_failed_set_key(test_collection["id"])
        )
        await queue_manager.redis.srem(
            queue_manager._get_failed_collections_key(), test_collection["id"]
        )
        await queue_manager.close()
        try:
            await txn_client.delete_collection(test_collection["id"])
        except Exception:
            pass


@pytest.mark.asyncio
async def test_worker_retries_deferred_item_within_a_long_flush(
    txn_client, core_client, load_test_data, monkeypatch: pytest.MonkeyPatch, tmp_path
):
    """A deferred item is retried once a flush interval passes, without a new flush."""
    import requests
    from stac_validator import fast_validator

    from scripts import item_queue_worker

    from ..conftest import create_collection

    unreachable = "https://unreachable.example/v1.0.0/schema.json"
    monkeypatch.setenv("ENABLE_STAC_VALIDATOR", "true")
    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")
    monkeypatch.setenv("VALIDATE_BEFORE_QUEUE", "false")
    monkeypatch.setattr(fast_validator, "SCHEMA_CACHE", {})
    monkeypatch.setattr(fast_validator, "VALIDATOR_CACHE", {})
    monkeypatch.setattr(fast_validator, "VALIDATOR_BUILDS", {})
    monkeypatch.setattr(fast_validator, "LOCAL_SCHEMA_DIR", str(tmp_path))
    real_get = fast_validator.SCHEMA_HTTP_SESSION.get
    host = {"is_down": True, "deferred_while_down": False}

    def get(url, *args, **kwargs):
        if url.startswith(unreachable):
            if host["is_down"]:
                raise requests.ConnectionError(f"schema host unreachable: {url}")
            response = requests.Response()
            response.status_code = 200
            response._content = b'{"type": "object"}'
            return response
        return real_get(url, *args, **kwargs)

    validate = ItemQueueWorker._validate_deferring_unavailable

    async def validate_then_recover(items):
        valid, errors, deferred_ids = await validate(items)
        if deferred_ids:
            host.update(is_down=False, deferred_while_down=True)
        return valid, errors, deferred_ids

    monkeypatch.setattr(
        ItemQueueWorker,
        "_validate_deferring_unavailable",
        staticmethod(validate_then_recover),
    )
    # Each clock reading is a flush interval later than the last
    clock = iter(range(0, 10**9, 3600))
    monkeypatch.setattr(
        item_queue_worker, "time", SimpleNamespace(monotonic=lambda: next(clock))
    )

    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = f"test-collection-retry-{uuid.uuid4()}"
    item_ids = ["a-unreachable-schema-item", "b-reachable-schema-item"]
    queue_manager = await AsyncRedisQueueManager.create()
    try:
        await create_collection(txn_client, test_collection)
        healthy_item = load_test_data("test_item.json")
        healthy_item["id"] = item_ids[1]
        healthy_item["collection"] = test_collection["id"]
        deferred_item = deepcopy(healthy_item)
        deferred_item["id"] = item_ids[0]
        deferred_item["stac_extensions"] = [
            *deferred_item.get("stac_extensions", []),
            unreachable,
        ]
        with pytest.raises(QueuedSuccess):
            await create_item(
                txn_client,
                {
                    "type": "FeatureCollection",
                    "features": [deferred_item, healthy_item],
                },
            )

        monkeypatch.setattr(fast_validator.SCHEMA_HTTP_SESSION, "get", get)
        worker = ItemQueueWorker()
        worker.settings.QUEUE_BATCH_SIZE = 1
        await worker._init_queue_manager()
        try:
            await worker._flush_collection(test_collection["id"])
        finally:
            await worker.queue_manager.close()

        assert host["deferred_while_down"]
        assert await queue_manager.get_pending_items(test_collection["id"]) == []
        await refresh_indices(txn_client)
        for item_id in item_ids:
            stored = await core_client.database.get_one_item(
                test_collection["id"], item_id
            )
            assert stored["id"] == item_id
    finally:
        await queue_manager.mark_items_processed(test_collection["id"], item_ids)
        await queue_manager.close()
        try:
            await txn_client.delete_collection(test_collection["id"])
        except Exception:
            pass


@pytest.mark.asyncio
async def test_slow_persistent_outage_does_not_starve_items_behind_it(
    txn_client, core_client, load_test_data, monkeypatch: pytest.MonkeyPatch, tmp_path
):
    """Two full batches that stay unavailable can't keep a healthy item behind them out."""
    import requests
    from stac_validator import fast_validator

    from scripts import item_queue_worker

    from ..conftest import create_collection

    unreachable = "https://unreachable.example/v1.0.0/schema.json"
    monkeypatch.setenv("ENABLE_STAC_VALIDATOR", "true")
    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")
    monkeypatch.setenv("VALIDATE_BEFORE_QUEUE", "false")
    monkeypatch.setattr(fast_validator, "SCHEMA_CACHE", {})
    monkeypatch.setattr(fast_validator, "VALIDATOR_CACHE", {})
    monkeypatch.setattr(fast_validator, "VALIDATOR_BUILDS", {})
    monkeypatch.setattr(fast_validator, "LOCAL_SCHEMA_DIR", str(tmp_path))
    real_get = fast_validator.SCHEMA_HTTP_SESSION.get

    def get(url, *args, **kwargs):
        if url.startswith(unreachable):
            raise requests.ConnectionError(f"schema host unreachable: {url}")
        return real_get(url, *args, **kwargs)

    # Each clock reading is a flush interval later than the last, as when
    # retrying a batch against a hanging host outlasts the interval
    clock = iter(range(0, 10**9, 3600))
    monkeypatch.setattr(
        item_queue_worker, "time", SimpleNamespace(monotonic=lambda: next(clock))
    )

    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = f"test-collection-starve-{uuid.uuid4()}"
    unavailable_ids = [
        "a1-unreachable",
        "a2-unreachable",
        "b1-unreachable",
        "b2-unreachable",
    ]
    healthy_id = "c-reachable"
    queue_manager = await AsyncRedisQueueManager.create()
    try:
        await create_collection(txn_client, test_collection)
        healthy_item = load_test_data("test_item.json")
        healthy_item["id"] = healthy_id
        healthy_item["collection"] = test_collection["id"]
        features = []
        for item_id in unavailable_ids:
            item = deepcopy(healthy_item)
            item["id"] = item_id
            item["stac_extensions"] = [*item.get("stac_extensions", []), unreachable]
            features.append(item)
        with pytest.raises(QueuedSuccess):
            await create_item(
                txn_client,
                {"type": "FeatureCollection", "features": [*features, healthy_item]},
            )

        monkeypatch.setattr(fast_validator.SCHEMA_HTTP_SESSION, "get", get)
        worker = ItemQueueWorker()
        worker.settings.QUEUE_BATCH_SIZE = 2
        await worker._init_queue_manager()
        try:
            await asyncio.wait_for(
                worker._flush_collection(test_collection["id"]), timeout=60
            )
        finally:
            await worker.queue_manager.close()

        pending = await queue_manager.get_pending_items(test_collection["id"])
        assert sorted(item["id"] for item in pending) == unavailable_ids
        failed_key = queue_manager._get_failed_set_key(test_collection["id"])
        assert await queue_manager.redis.smembers(failed_key) == set()
        await refresh_indices(txn_client)
        stored = await core_client.database.get_one_item(
            test_collection["id"], healthy_id
        )
        assert stored["id"] == healthy_id
    finally:
        await queue_manager.mark_items_processed(
            test_collection["id"], [*unavailable_ids, healthy_id]
        )
        await queue_manager.close()
        try:
            await txn_client.delete_collection(test_collection["id"])
        except Exception:
            pass


@pytest.mark.asyncio
async def test_item_unavailable_past_max_age_goes_to_dlq(
    txn_client, core_client, load_test_data, monkeypatch: pytest.MonkeyPatch, tmp_path
):
    """An item left queued longer than QUEUE_DEFERRED_MAX_AGE goes to the DLQ."""
    import time

    import requests
    from stac_validator import fast_validator

    from ..conftest import create_collection

    unreachable = "https://unreachable.example/v1.0.0/schema.json"
    monkeypatch.setenv("ENABLE_STAC_VALIDATOR", "true")
    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")
    monkeypatch.setenv("VALIDATE_BEFORE_QUEUE", "false")
    monkeypatch.setattr(fast_validator, "SCHEMA_CACHE", {})
    monkeypatch.setattr(fast_validator, "VALIDATOR_CACHE", {})
    monkeypatch.setattr(fast_validator, "VALIDATOR_BUILDS", {})
    monkeypatch.setattr(fast_validator, "LOCAL_SCHEMA_DIR", str(tmp_path))
    real_get = fast_validator.SCHEMA_HTTP_SESSION.get

    def get(url, *args, **kwargs):
        if url.startswith(unreachable):
            raise requests.ConnectionError(f"schema host unreachable: {url}")
        return real_get(url, *args, **kwargs)

    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = f"test-collection-max-age-{uuid.uuid4()}"
    old_id, new_id, healthy_id = "a-unavailable-old", "b-unavailable-new", "c-reachable"
    queue_manager = await AsyncRedisQueueManager.create()
    deferred_key = queue_manager._get_deferred_key(test_collection["id"])
    try:
        await create_collection(txn_client, test_collection)
        healthy_item = load_test_data("test_item.json")
        healthy_item["id"] = healthy_id
        healthy_item["collection"] = test_collection["id"]
        unavailable = {}
        for item_id in (old_id, new_id):
            item = deepcopy(healthy_item)
            item["id"] = item_id
            item["stac_extensions"] = [*item.get("stac_extensions", []), unreachable]
            unavailable[item_id] = item
        with pytest.raises(QueuedSuccess):
            await create_item(
                txn_client,
                {
                    "type": "FeatureCollection",
                    "features": [*unavailable.values(), healthy_item],
                },
            )
        # First left queued two days ago, by an earlier flush or worker
        await queue_manager.redis.hset(deferred_key, old_id, time.time() - 2 * 86400)

        monkeypatch.setattr(fast_validator.SCHEMA_HTTP_SESSION, "get", get)
        worker = ItemQueueWorker()
        worker.settings.QUEUE_BATCH_SIZE = 3
        await worker._init_queue_manager()
        try:
            await worker._flush_collection(test_collection["id"])
        finally:
            await worker.queue_manager.close()

        pending = await queue_manager.get_pending_items(test_collection["id"])
        assert [item["id"] for item in pending] == [new_id]
        failed_key = queue_manager._get_failed_set_key(test_collection["id"])
        assert {
            m.decode() if isinstance(m, bytes) else m
            for m in await queue_manager.redis.smembers(failed_key)
        } == {old_id}
        assert await queue_manager.redis.hexists(deferred_key, new_id)
        assert not await queue_manager.redis.hexists(deferred_key, old_id)
        await refresh_indices(txn_client)
        stored = await core_client.database.get_one_item(
            test_collection["id"], healthy_id
        )
        assert stored["id"] == healthy_id

        # A new version of the item starts its wait again
        await queue_manager.queue_items(test_collection["id"], unavailable[new_id])
        assert not await queue_manager.redis.hexists(deferred_key, new_id)
    finally:
        await queue_manager.mark_items_processed(
            test_collection["id"], [old_id, new_id, healthy_id]
        )
        await queue_manager.redis.delete(
            queue_manager._get_failed_set_key(test_collection["id"])
        )
        await queue_manager.redis.srem(
            queue_manager._get_failed_collections_key(), test_collection["id"]
        )
        await queue_manager.close()
        try:
            await txn_client.delete_collection(test_collection["id"])
        except Exception:
            pass


@pytest.mark.asyncio
async def test_later_flush_waits_a_flush_interval_before_retrying_deferred_items(
    txn_client, load_test_data, monkeypatch: pytest.MonkeyPatch, tmp_path
):
    """A full batch of deferred items isn't retried on every poll."""
    import requests
    from stac_validator import fast_validator

    from scripts import item_queue_worker

    from ..conftest import create_collection

    unreachable = "https://unreachable.example/v1.0.0/schema.json"
    monkeypatch.setenv("ENABLE_STAC_VALIDATOR", "true")
    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")
    monkeypatch.setenv("VALIDATE_BEFORE_QUEUE", "false")
    monkeypatch.setattr(fast_validator, "SCHEMA_CACHE", {})
    monkeypatch.setattr(fast_validator, "VALIDATOR_CACHE", {})
    monkeypatch.setattr(fast_validator, "VALIDATOR_BUILDS", {})
    monkeypatch.setattr(fast_validator, "LOCAL_SCHEMA_DIR", str(tmp_path))
    real_get = fast_validator.SCHEMA_HTTP_SESSION.get
    unreachable_calls = []

    def get(url, *args, **kwargs):
        if url.startswith(unreachable):
            unreachable_calls.append(url)
            raise requests.ConnectionError(f"schema host unreachable: {url}")
        return real_get(url, *args, **kwargs)

    now = [0.0]
    monkeypatch.setattr(
        item_queue_worker, "time", SimpleNamespace(monotonic=lambda: now[0])
    )

    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = f"test-collection-poll-{uuid.uuid4()}"
    item_ids = ["a-unreachable", "b-unreachable"]
    queue_manager = await AsyncRedisQueueManager.create()
    try:
        await create_collection(txn_client, test_collection)
        features = []
        for item_id in item_ids:
            item = load_test_data("test_item.json")
            item["id"] = item_id
            item["collection"] = test_collection["id"]
            item["stac_extensions"] = [*item.get("stac_extensions", []), unreachable]
            features.append(item)
        with pytest.raises(QueuedSuccess):
            await create_item(
                txn_client, {"type": "FeatureCollection", "features": features}
            )

        monkeypatch.setattr(fast_validator.SCHEMA_HTTP_SESSION, "get", get)
        worker = ItemQueueWorker()
        worker.settings.QUEUE_BATCH_SIZE = 2
        await worker._init_queue_manager()
        try:
            await worker._flush_collection(test_collection["id"])
            first = len(unreachable_calls)
            assert first > 0

            # The next poll: a full batch is queued, but no flush interval has passed
            now[0] = 1.0
            assert await worker._should_flush(test_collection["id"])
            await worker._flush_collection(test_collection["id"])
            assert len(unreachable_calls) == first

            now[0] = 1.0 + worker.settings.QUEUE_FLUSH_INTERVAL
            await worker._flush_collection(test_collection["id"])
            second = len(unreachable_calls)
            assert second > first

            # A new version of an item is tried at once
            now[0] += 1.0
            await queue_manager.queue_items(test_collection["id"], features[0])
            await worker._flush_collection(test_collection["id"])
            assert len(unreachable_calls) > second
        finally:
            await worker.queue_manager.close()

        pending = await queue_manager.get_pending_items(test_collection["id"])
        assert sorted(item["id"] for item in pending) == item_ids
    finally:
        await queue_manager.mark_items_processed(test_collection["id"], item_ids)
        await queue_manager.close()
        try:
            await txn_client.delete_collection(test_collection["id"])
        except Exception:
            pass


@pytest.mark.asyncio
async def test_deferred_item_is_retried_while_fresh_items_keep_batches_full(
    txn_client, load_test_data, monkeypatch: pytest.MonkeyPatch, tmp_path
):
    """Full batches of fresh items don't hold back a due retry, or its age check."""
    import requests
    from stac_validator import fast_validator

    from scripts import item_queue_worker

    from ..conftest import create_collection

    unreachable = "https://unreachable.example/v1.0.0/schema.json"
    monkeypatch.setenv("ENABLE_STAC_VALIDATOR", "true")
    monkeypatch.setenv("ENABLE_REDIS_QUEUE", "true")
    monkeypatch.setenv("VALIDATE_BEFORE_QUEUE", "false")
    monkeypatch.setattr(fast_validator, "SCHEMA_CACHE", {})
    monkeypatch.setattr(fast_validator, "VALIDATOR_CACHE", {})
    monkeypatch.setattr(fast_validator, "VALIDATOR_BUILDS", {})
    monkeypatch.setattr(fast_validator, "LOCAL_SCHEMA_DIR", str(tmp_path))
    real_get = fast_validator.SCHEMA_HTTP_SESSION.get

    def get(url, *args, **kwargs):
        if url.startswith(unreachable):
            raise requests.ConnectionError(f"schema host unreachable: {url}")
        return real_get(url, *args, **kwargs)

    # Each clock reading is a flush interval later, so a deferred item is due at once
    clock = iter(range(0, 10**9, 3600))
    monkeypatch.setattr(
        item_queue_worker, "time", SimpleNamespace(monotonic=lambda: next(clock))
    )

    test_collection = load_test_data("test_collection.json")
    test_collection["id"] = f"test-collection-load-{uuid.uuid4()}"
    unavailable_id = "a-unreachable"
    fresh_ids = [f"h{i}-reachable" for i in range(7)]
    queue_manager = await AsyncRedisQueueManager.create()
    try:
        await create_collection(txn_client, test_collection)
        features = []
        for item_id in [unavailable_id, *fresh_ids]:
            item = load_test_data("test_item.json")
            item["id"] = item_id
            item["collection"] = test_collection["id"]
            if item_id == unavailable_id:
                item["stac_extensions"] = [
                    *item.get("stac_extensions", []),
                    unreachable,
                ]
            features.append(item)
        with pytest.raises(QueuedSuccess):
            await create_item(
                txn_client, {"type": "FeatureCollection", "features": features}
            )

        monkeypatch.setattr(fast_validator.SCHEMA_HTTP_SESSION, "get", get)
        worker = ItemQueueWorker()
        worker.settings.QUEUE_BATCH_SIZE = 2
        batches = []
        validate = worker._validate_deferring_unavailable

        async def record(items):
            batches.append([item["id"] for item in items])
            return await validate(items)

        worker._validate_deferring_unavailable = record
        await worker._init_queue_manager()
        try:
            await asyncio.wait_for(
                worker._flush_collection(test_collection["id"]), timeout=60
            )
        finally:
            await worker.queue_manager.close()

        tries = [i for i, batch in enumerate(batches) if unavailable_id in batch]
        last_fresh = max(
            i for i, batch in enumerate(batches) if set(batch) & set(fresh_ids)
        )
        assert len(tries) >= 2
        assert tries[1] < last_fresh
        pending = await queue_manager.get_pending_items(test_collection["id"])
        assert [item["id"] for item in pending] == [unavailable_id]
    finally:
        await queue_manager.mark_items_processed(
            test_collection["id"], [unavailable_id, *fresh_ids]
        )
        await queue_manager.close()
        try:
            await txn_client.delete_collection(test_collection["id"])
        except Exception:
            pass
