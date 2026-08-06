"""
Shared pytest fixtures for Novus unit and integration tests.
"""

from __future__ import annotations

import importlib
import importlib.util
import sys
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "services" / "shared"))
sys.path.insert(0, str(ROOT / "services" / "api-gateway"))
sys.path.append(str(ROOT / "services" / "knowledge-compiler" / "app" / "services"))
sys.path.append(str(ROOT / "services" / "knowledge-freshness" / "app" / "services"))


def load_service_module(service: str, dotted_path: str) -> ModuleType:
    """
    Import one module out of a service's ``app`` package, in isolation.

    Two problems make the obvious ``sys.path`` approach unusable:

    1. Every service names its package ``app``, so the first service imported wins
       the name and the next one fails. Paired with ``importorskip`` that surfaces
       as a *skip*, meaning a test can quietly stop running because of an unrelated
       test's imports.
    2. Several services' ``__init__.py`` eagerly import every sibling module, so
       reaching one pure-logic function drags in the service's entire runtime
       dependency set.

    So the package levels are registered as synthetic namespace packages under a
    unique alias and only the requested leaf module is executed. Relative imports
    inside the leaf (``from ..config import Settings``) still resolve, because the
    synthetic packages carry the right ``__path__``.

    Args:
        service: Directory name under ``services/``, e.g. ``"weaviate-manager"``.
        dotted_path: Module path within the package, e.g. ``"services.weaviate_client"``.
    """
    service_root = ROOT / "services" / service
    package_dir = service_root / "app"
    if not package_dir.is_dir():
        raise ModuleNotFoundError(f"{package_dir} does not exist")

    alias = f"{service.replace('-', '_')}_app"
    full_name = f"{alias}.{dotted_path}"
    if full_name in sys.modules:
        return sys.modules[full_name]

    # Deliberately no sys.path mutation: putting a service root on the path would
    # make its `app` package resolvable as a bare `app`, which is what shadows
    # api-gateway's `app.security` for every test collected afterwards.

    # Synthetic namespace packages for `alias` and each intermediate level.
    directory = package_dir
    package_name = alias
    for part in ("", *dotted_path.split(".")[:-1]):
        if part:
            directory = directory / part
            package_name = f"{package_name}.{part}"
        if package_name not in sys.modules:
            namespace = ModuleType(package_name)
            namespace.__path__ = [str(directory)]  # type: ignore[attr-defined]
            sys.modules[package_name] = namespace

    leaf = dotted_path.split(".")[-1]
    spec = importlib.util.spec_from_file_location(full_name, directory / f"{leaf}.py")
    if spec is None or spec.loader is None:
        raise ModuleNotFoundError(f"Cannot load {directory / f'{leaf}.py'}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[full_name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        del sys.modules[full_name]
        raise
    return module


@pytest.fixture(autouse=True)
def _reset_embedding_dimension_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ensure embedding dimension cache does not leak between tests."""
    from embedding_config import get_embedding_dimension

    get_embedding_dimension.cache_clear()
    monkeypatch.delenv("EMBEDDING_DIMENSION", raising=False)


@pytest.fixture
def mock_redis() -> MagicMock:
    """In-memory Redis mock with pipeline support for rate limiter tests."""
    store: dict[str, dict[str, float]] = {}

    redis = MagicMock()

    def _pipeline() -> MagicMock:
        pipe = MagicMock()
        ops: list[tuple[str, tuple[Any, ...]]] = []

        def _record(name: str, *args: Any) -> MagicMock:
            ops.append((name, args))
            return pipe

        pipe.zremrangebyscore = MagicMock(side_effect=lambda *a: _record("zremrangebyscore", *a))
        pipe.zadd = MagicMock(side_effect=lambda *a: _record("zadd", *a))
        pipe.zcard = MagicMock(side_effect=lambda *a: _record("zcard", *a))
        pipe.expire = MagicMock(side_effect=lambda *a: _record("expire", *a))

        def _execute() -> list[Any]:
            key = None
            count = 0
            for op, args in ops:
                if op == "zadd":
                    key = args[0]
                    store.setdefault(key, {})
                    store[key][args[1]] = next(iter(args[1].values()))
                elif op == "zcard" and key:
                    count = len(store.get(key, {}))
            return [None, None, count, True]

        pipe.execute = MagicMock(side_effect=_execute)
        return pipe

    redis.pipeline = MagicMock(side_effect=_pipeline)
    redis.get = AsyncMock(return_value=None)
    redis.set = AsyncMock(return_value=True)
    redis.setex = AsyncMock(return_value=True)
    redis.ping = AsyncMock(return_value=True)
    return redis


@pytest.fixture
def mock_mongo() -> MagicMock:
    """Motor-style MongoDB mock with insert/update helpers."""
    mongo = MagicMock()
    db = MagicMock()
    collection = MagicMock()
    collection.insert_one = AsyncMock(return_value=MagicMock(inserted_id="test-id"))
    collection.update_one = AsyncMock(return_value=MagicMock(modified_count=1))
    collection.delete_many = AsyncMock(return_value=MagicMock(deleted_count=0))
    db.get_collection = MagicMock(return_value=collection)
    db.command = AsyncMock(return_value={"ok": 1})
    mongo.get_database = MagicMock(return_value=db)
    mongo.close = MagicMock()
    return mongo


@pytest.fixture
def mock_kafka_message() -> MagicMock:
    """Kafka ConsumerRecord-like message for DLQ tests."""
    message = MagicMock()
    message.offset = 42
    message.key = b"tenant-a"
    message.value = b'{"event_id": "evt-1"}'
    message.metadata = MagicMock(partition=0, offset=42)
    return message


@pytest.fixture
def mock_kafka_producer() -> MagicMock:
    """Kafka producer mock capturing DLQ publishes."""
    producer = MagicMock()
    producer.send = MagicMock()
    producer.flush = MagicMock()
    return producer


@pytest.fixture
def mock_kafka_consumer() -> MagicMock:
    """Kafka consumer mock with poll/commit hooks."""
    consumer = MagicMock()
    consumer.poll = MagicMock(return_value={})
    consumer.commit = MagicMock()
    consumer.commit_async = MagicMock()
    consumer.close = MagicMock()
    return consumer
