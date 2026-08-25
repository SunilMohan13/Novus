"""
Tests for weaviate-manager's batch insert accounting.

`batch_insert` used to look for `failed_objects` on the object yielded by
`col.batch.dynamic()`. In weaviate-client 4.x that object is a `_BatchCollection`,
which has no such attribute, so the `hasattr` guard was never true and every batch
was reported as fully successful — including batches Weaviate had rejected outright.
The failures are recorded on the collection's batch namespace instead, and these
tests pin that the count follows the rejections rather than the send attempts.
"""

from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from tests.conftest import load_service_module

weaviate_client = load_service_module("weaviate-manager", "services.weaviate_client")


class _FakeBatch:
    """Stand-in for `_BatchCollection`: accepts objects, exposes no `failed_objects`."""

    def __init__(self, sink: list) -> None:
        self._sink = sink

    def add_object(self, properties, vector) -> None:
        self._sink.append((properties, vector))


class _FakeBatchNamespace:
    """Stand-in for `_BatchCollectionWrapper`, which is where rejections surface."""

    def __init__(self, failures: list) -> None:
        self.failed_objects = failures
        self.sent: list = []

    def dynamic(self):
        batch = _FakeBatch(self.sent)

        @contextmanager
        def _ctx():
            yield batch

        return _ctx()


class _FakeCollection:
    def __init__(self, failures: list) -> None:
        # A plain attribute, mirroring the real client, so `col.batch` is stable
        # across accesses and the rejections recorded during the `with` block are
        # still readable after it exits.
        self.batch = _FakeBatchNamespace(failures)


class _FakeClient:
    def __init__(self, collection: _FakeCollection) -> None:
        self.collections = SimpleNamespace(get=lambda name: collection)


@pytest.fixture
def manager():
    settings = SimpleNamespace(
        vector_dimensions=1536,
        enable_native_multi_tenancy=False,
    )
    return weaviate_client.WeaviateManager(settings)


def _chunks(count: int) -> list[dict]:
    return [
        {
            "chunk_id": f"chunk-{i}",
            "text": f"Neighbour {i} stuck in EXSTART.",
            "tenant_id": "tenant-a",
            "metadata": {},
        }
        for i in range(count)
    ]


def _rejection(message: str):
    return SimpleNamespace(message=message, object_=None, original_uuid=None)


async def test_rejected_objects_are_subtracted_from_the_success_count(manager):
    manager.client = _FakeClient(
        _FakeCollection([_rejection("unsupported strategy in segment")])
    )

    indexed = await manager.batch_insert("DocChunk", _chunks(3), [[0.0] * 1536] * 3)

    assert indexed == 2


async def test_a_fully_rejected_batch_reports_no_successes(manager):
    failures = [_rejection("shard unavailable") for _ in range(3)]
    manager.client = _FakeClient(_FakeCollection(failures))

    indexed = await manager.batch_insert("DocChunk", _chunks(3), [[0.0] * 1536] * 3)

    assert indexed == 0


async def test_a_clean_batch_reports_every_object(manager):
    collection = _FakeCollection([])
    manager.client = _FakeClient(collection)

    indexed = await manager.batch_insert("DocChunk", _chunks(3), [[0.0] * 1536] * 3)

    assert indexed == 3
    assert len(collection.batch.sent) == 3


async def test_rejection_reasons_are_logged(manager, caplog):
    manager.client = _FakeClient(
        _FakeCollection([_rejection("unsupported strategy in segment")])
    )

    with caplog.at_level("ERROR"):
        await manager.batch_insert("DocChunk", _chunks(2), [[0.0] * 1536] * 2)

    assert "unsupported strategy in segment" in caplog.text
