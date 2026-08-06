"""
Guards that the pdf-processing-service compose block and its Settings agree.

Settings is configured with ``extra="allow"`` so it can share the project-wide
.env file. The side effect is that a variable the service no longer reads is
accepted in silence — which is how the compose block ended up carefully tuning
DOCLING_PROCESS_WORKERS and DOCLING_PAGES_PER_CHUNK long after both had been
deleted. Nothing warned, and the settings that were actually in force were the
defaults.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from tests.conftest import load_service_module

ROOT = Path(__file__).resolve().parents[2]
SERVICE = "pdf-processing-service"

pdf_config = load_service_module(SERVICE, "config")


@pytest.fixture(scope="module")
def compose_service():
    compose = yaml.safe_load((ROOT / "docker-compose.yaml").read_text())
    return compose["services"][SERVICE]


@pytest.fixture(scope="module")
def compose_env(compose_service):
    """The block's `KEY=value` entries, as a mapping of key to raw value."""
    entries = {}
    for item in compose_service.get("environment") or []:
        key, _, value = str(item).partition("=")
        entries[key.strip()] = value.strip()
    return entries


@pytest.fixture(scope="module")
def settings_fields():
    return set(pdf_config.OptimizedSettings.model_fields)


# Variables consumed by libraries, by the container, or read directly with os.getenv
# rather than through Settings. These are exempt from the phantom-variable check
# because the check exists to catch dead *tuning* knobs, not to require that every
# value routes through pydantic.
#
# TRANSFORMERS_CACHE is deliberately absent: the variable was removed upstream by
# transformers, HF_HOME supersedes it, and nothing sets it any more. Leaving it here
# would let it be reintroduced silently.
INFRASTRUCTURE_KEYS = frozenset(
    {
        "PYTHONPATH",
        "HF_HOME",
        "TORCH_HOME",
        "TORCH_NUM_THREADS",
        "PYTORCH_ENABLE_MPS_FALLBACK",
        "DOCLING_CACHE_DIR",
        # Read by app/services/docling_pipeline.py via os.getenv, and by docling
        # itself, to load layout/TableFormer weights from the shared model volume
        # instead of downloading them per worker.
        "DOCLING_ARTIFACTS_PATH",
        # Read by tiktoken to locate the cl100k_base vocabulary. Must resolve, or
        # token counting silently degrades to a character estimate and every chunk
        # is sized against the wrong number.
        "TIKTOKEN_CACHE_DIR",
        # Read by huggingface_hub. Forces the plain HTTPS endpoints instead of the
        # Xet CDN, which is not reachable behind the egress allow-list.
        "HF_HUB_DISABLE_XET",
    }
)


class TestNoPhantomVariables:
    def test_every_variable_is_read_by_the_service(self, compose_env, settings_fields):
        unread = {
            key
            for key in compose_env
            if key not in INFRASTRUCTURE_KEYS and key.lower() not in settings_fields
        }
        assert not unread, (
            "compose sets variables the service does not read, so they look like "
            f"tuning and do nothing: {sorted(unread)}"
        )

    @pytest.mark.parametrize(
        "removed",
        [
            "DOCLING_PROCESS_WORKERS",
            "DOCLING_PAGES_PER_CHUNK",
            "PROCESSING_MODE",
            "MAX_WORKERS",
            "ENABLE_PARALLEL_PROCESSING",
            "WORKER_MEMORY_LIMIT_MB",
            "ENABLE_QUALITY_FILTERING",
        ],
    )
    def test_the_deleted_knobs_are_gone(self, compose_env, removed):
        assert removed not in compose_env


class TestThroughputSettings:
    def test_document_concurrency_is_set_explicitly(self, compose_env):
        """Parallelism is across documents; leaving it default silently serialises."""
        assert "DOCLING_DOCUMENT_CONCURRENCY" in compose_env

    def test_docling_threads_are_set_rather_than_inherited(self, compose_env):
        """
        Unset, Docling reads OMP_NUM_THREADS, which the service seeds from
        TORCH_NUM_THREADS — so a low TORCH_NUM_THREADS halves inference parallelism
        without mentioning inference.
        """
        assert "DOCLING_NUM_THREADS" in compose_env

    def test_the_kafka_poll_interval_outlasts_a_slow_document(self, compose_env):
        """
        If the poll interval is shorter than a document takes, the consumer is
        evicted mid-document and the work is redone by another member forever.
        """
        poll_interval_s = int(compose_env["KAFKA_MAX_POLL_INTERVAL_MS"]) / 1000
        document_timeout = int(compose_env["DOCLING_DOCUMENT_TIMEOUT"].split(":-")[-1].rstrip("}"))

        assert poll_interval_s > document_timeout

    def test_the_tokenizer_follows_the_embedding_model(self, compose_env):
        """
        Sizing chunks with a different tokenizer than the embedder means max_tokens
        describes a limit nothing enforces, and chunks get truncated at embed time.
        """
        assert "PRIMARY_EMBEDDING_MODEL" in compose_env["DOCLING_TOKENIZER_MODEL"]


class TestHealthcheck:
    def test_the_healthcheck_runs_the_worker_probe(self, compose_service):
        """
        It used to curl /health on the metrics port, which prometheus_client does not
        serve, so the container was permanently unhealthy.
        """
        test = compose_service["healthcheck"]["test"]
        assert test == ["CMD", "python", "-m", "app.healthcheck"]

    def test_the_start_period_covers_a_cold_model_load(self, compose_service):
        start_period = compose_service["healthcheck"]["start_period"]
        assert int(str(start_period).rstrip("s")) >= 120


class TestResources:
    def test_memory_headroom_exists_for_each_concurrent_document(
        self, compose_service, compose_env
    ):
        """
        Each warm worker holds its own layout and TableFormer weights, so memory is
        what bounds concurrency. Under-provisioning shows up as OOM kills mid-upload.
        """
        limit = compose_service["deploy"]["resources"]["limits"]["memory"]
        limit_gb = int(str(limit).rstrip("Gg"))
        concurrency = int(compose_env["DOCLING_DOCUMENT_CONCURRENCY"].split(":-")[-1].rstrip("}"))

        assert limit_gb >= 2 * concurrency
