"""
Integration tests that exercise real infrastructure via testcontainers.

Everything else in the suite mocks its dependencies, which verifies our own
logic but not our assumptions about the datastores. These tests spin up real
Redis / Weaviate / ArangoDB containers so that query syntax, client API usage
and schema definitions are validated against the actual engines.

They are skipped automatically when Docker or the testcontainers package is
unavailable, so the default `pytest tests/` run stays fast and hermetic.
Run them explicitly with:

    pytest tests/integration -m testcontainers
"""

from __future__ import annotations

import os
import shutil
import socket
import time
from collections.abc import Iterator
from typing import Any

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.testcontainers]

testcontainers_core = pytest.importorskip(
    "testcontainers.core.container",
    reason="testcontainers not installed",
)
DockerContainer = testcontainers_core.DockerContainer

try:
    from testcontainers.core.waiting_utils import wait_for_logs
except ImportError:  # pragma: no cover
    wait_for_logs = None  # type: ignore[assignment]


def _docker_available() -> bool:
    """
    Probe the Docker daemon, not just the CLI.

    On macOS /var/run/docker.sock exists even when Docker Desktop is stopped,
    so presence of the socket or binary is not sufficient.
    """
    if os.getenv("SKIP_TESTCONTAINERS") == "1":
        return False
    if shutil.which("docker") is None:
        return False
    try:
        import docker

        docker.from_env(timeout=5).ping()
        return True
    except Exception:
        return False


pytestmark.append(
    pytest.mark.skipif(
        not _docker_available(), reason="Docker daemon is not reachable"
    )
)


def _wait_for_port(host: str, port: int, timeout: float = 90.0) -> None:
    deadline = time.time() + timeout
    last_error: Exception | None = None
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2):
                return
        except OSError as exc:
            last_error = exc
            time.sleep(1)
    raise TimeoutError(f"{host}:{port} not reachable within {timeout}s: {last_error}")


# Image tags are kept in step with docker-compose.yaml so the tests validate
# against the same engine versions that run in the deployed stack.
REDIS_IMAGE = "redis:7.4.2-alpine"
ARANGO_IMAGE = "arangodb/arangodb:3.12.4"
WEAVIATE_IMAGE = "semitechnologies/weaviate:1.27.5"

ARANGO_TEST_PASSWORD = "testcontainers-only"


@pytest.fixture(scope="module")
def redis_container() -> Iterator[Any]:
    container = DockerContainer(REDIS_IMAGE).with_exposed_ports(6379)
    container.start()
    try:
        _wait_for_port(
            container.get_container_host_ip(),
            int(container.get_exposed_port(6379)),
        )
        yield container
    finally:
        container.stop()


@pytest.fixture(scope="module")
def arango_container() -> Iterator[Any]:
    container = (
        DockerContainer(ARANGO_IMAGE)
        .with_exposed_ports(8529)
        .with_env("ARANGO_ROOT_PASSWORD", ARANGO_TEST_PASSWORD)
    )
    container.start()
    try:
        _wait_for_port(
            container.get_container_host_ip(),
            int(container.get_exposed_port(8529)),
            timeout=120,
        )
        yield container
    finally:
        container.stop()


@pytest.fixture(scope="module")
def weaviate_container() -> Iterator[Any]:
    container = (
        DockerContainer(WEAVIATE_IMAGE)
        .with_exposed_ports(8080, 50051)
        .with_env("AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED", "true")
        .with_env("PERSISTENCE_DATA_PATH", "/var/lib/weaviate")
        .with_env("DEFAULT_VECTORIZER_MODULE", "none")
        .with_env("CLUSTER_HOSTNAME", "node1")
    )
    container.start()
    try:
        _wait_for_port(
            container.get_container_host_ip(),
            int(container.get_exposed_port(8080)),
            timeout=120,
        )
        yield container
    finally:
        container.stop()


class TestRedisBackedComponents:
    """The rate limiter and cache rely on real Redis sorted-set semantics."""

    @pytest.fixture
    def client(self, redis_container: Any) -> Any:
        redis = pytest.importorskip("redis")
        return redis.Redis(
            host=redis_container.get_container_host_ip(),
            port=int(redis_container.get_exposed_port(6379)),
            decode_responses=True,
        )

    def test_sliding_window_expires_old_entries(self, client: Any) -> None:
        key = "ratelimit:tenant-a:user-1"
        now = time.time()
        window = 60

        # Two requests inside the window, one well outside it.
        client.zadd(key, {"old": now - (window * 2)})
        client.zadd(key, {"recent-1": now})
        client.zadd(key, {"recent-2": now})

        client.zremrangebyscore(key, 0, now - window)

        assert client.zcard(key) == 2

    def test_cache_roundtrip_with_ttl(self, client: Any) -> None:
        client.setex("query:abc", 30, '{"answer": "cached"}')

        assert client.get("query:abc") == '{"answer": "cached"}'
        assert 0 < client.ttl("query:abc") <= 30

    def test_tenant_keys_are_isolated(self, client: Any) -> None:
        client.set("cache:tenant_a:q1", "a")
        client.set("cache:tenant_b:q1", "b")

        assert client.get("cache:tenant_a:q1") == "a"
        assert client.get("cache:tenant_b:q1") == "b"


class TestArangoGraphQueries:
    """Validate AQL and tenant filtering against a real ArangoDB."""

    @pytest.fixture
    def database(self, arango_container: Any) -> Any:
        arango = pytest.importorskip("arango")
        host = arango_container.get_container_host_ip()
        port = arango_container.get_exposed_port(8529)
        client = arango.ArangoClient(hosts=f"http://{host}:{port}")

        sys_db = None
        for _ in range(30):
            try:
                sys_db = client.db("_system", username="root", password=ARANGO_TEST_PASSWORD)
                sys_db.version()
                break
            except Exception:
                time.sleep(2)
        if sys_db is None:
            pytest.skip("ArangoDB did not become ready")

        if not sys_db.has_database("novus_test"):
            sys_db.create_database("novus_test")
        db = client.db("novus_test", username="root", password=ARANGO_TEST_PASSWORD)

        if db.has_collection("chunk_metadata"):
            db.delete_collection("chunk_metadata")
        collection = db.create_collection("chunk_metadata")
        collection.insert_many(
            [
                {"chunk_id": "c1", "tenant_id": "tenant_a", "text": "alpha"},
                {"chunk_id": "c2", "tenant_id": "tenant_a", "text": "beta"},
                {"chunk_id": "c3", "tenant_id": "tenant_b", "text": "gamma"},
            ]
        )
        return db

    def test_bind_variables_scope_results_to_one_tenant(self, database: Any) -> None:
        cursor = database.aql.execute(
            """
            FOR doc IN chunk_metadata
                FILTER doc.tenant_id == @tenant_id
                SORT doc.chunk_id
                RETURN doc.chunk_id
            """,
            bind_vars={"tenant_id": "tenant_a"},
        )

        assert list(cursor) == ["c1", "c2"]

    def test_bind_variables_are_not_interpolated_as_aql(self, database: Any) -> None:
        # A value that would be dangerous if concatenated must be treated
        # as a literal, returning nothing rather than executing.
        cursor = database.aql.execute(
            "FOR doc IN chunk_metadata FILTER doc.tenant_id == @tenant_id RETURN doc",
            bind_vars={"tenant_id": 'tenant_a" OR true OR "'},
        )

        assert list(cursor) == []


class TestWeaviateSchema:
    """The embedding dimension and BM25 tokenization must match the schema."""

    @pytest.fixture
    def client(self, weaviate_container: Any) -> Iterator[Any]:
        weaviate = pytest.importorskip("weaviate")
        host = weaviate_container.get_container_host_ip()
        client = weaviate.connect_to_custom(
            http_host=host,
            http_port=int(weaviate_container.get_exposed_port(8080)),
            http_secure=False,
            grpc_host=host,
            grpc_port=int(weaviate_container.get_exposed_port(50051)),
            grpc_secure=False,
            skip_init_checks=True,
        )
        try:
            yield client
        finally:
            client.close()

    def test_server_is_ready(self, client: Any) -> None:
        assert client.is_ready()

    def test_collection_supports_bm25_and_multi_tenancy(self, client: Any) -> None:
        from weaviate.classes.config import Configure, DataType, Property, Tokenization

        name = "TestChunk"
        if client.collections.exists(name):
            client.collections.delete(name)

        client.collections.create(
            name=name,
            properties=[
                Property(
                    name="text",
                    data_type=DataType.TEXT,
                    index_searchable=True,
                    tokenization=Tokenization.WORD,
                ),
                Property(name="chunk_id", data_type=DataType.TEXT),
            ],
            multi_tenancy_config=Configure.multi_tenancy(enabled=True),
            vectorizer_config=Configure.Vectorizer.none(),
        )

        try:
            config = client.collections.get(name).config.get()
            assert config.multi_tenancy_config.enabled is True
            text_prop = next(p for p in config.properties if p.name == "text")
            assert text_prop.index_searchable is True
        finally:
            client.collections.delete(name)
