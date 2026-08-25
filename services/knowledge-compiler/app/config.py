"""Configuration for the Knowledge Compiler worker."""

import os
from functools import lru_cache


class Settings:
    """Environment-driven settings for knowledge-compiler."""

    def __init__(self) -> None:
        self.service_name: str = "knowledge-compiler"
        self.service_version: str = "1.0.0"

        # Kafka
        self.kafka_bootstrap_servers: str = os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
        )
        self.kafka_consumer_group: str = os.getenv(
            "KAFKA_CONSUMER_GROUP", "knowledge-compiler"
        )
        self.kafka_input_topic: str = os.getenv(
            "KAFKA_KNOWLEDGE_INPUT_TOPIC", "embedding_events"
        )
        self.kafka_knowledge_topic: str = os.getenv(
            "KAFKA_KNOWLEDGE_TOPIC", "knowledge_events"
        )
        self.kafka_status_topic: str = os.getenv(
            "KAFKA_STATUS_TOPIC", "status_events"
        )
        self.kafka_community_topic: str = os.getenv(
            "KAFKA_COMMUNITY_TOPIC", "knowledge_events"
        )

        # ArangoDB
        self.arango_url: str = os.getenv("ARANGO_URL", "http://arangodb:8529")
        self.arango_username: str = os.getenv("ARANGO_USERNAME", "root")
        self.arango_password: str = os.getenv("ARANGO_PASSWORD", "novus123")
        self.arango_database: str = os.getenv("ARANGO_DATABASE", "novus")
        self.use_unified_graph_schema: bool = (
            os.getenv("USE_UNIFIED_GRAPH_SCHEMA", "true").lower() == "true"
        )

        # Extraction
        self.entity_confidence_threshold: float = float(
            os.getenv("ENTITY_CONFIDENCE_THRESHOLD", "0.6")
        )
        self.max_chunks_per_event: int = int(
            os.getenv("KNOWLEDGE_MAX_CHUNKS_PER_EVENT", "50")
        )

        # LLM
        self.llm_provider: str = os.getenv("LLM_PROVIDER", "openai")
        self.graph_llm_model: str = os.getenv("GRAPH_LLM_MODEL", "gpt-4")

        # Hierarchical GraphRAG community detection
        self.community_detection_enabled: bool = (
            os.getenv("COMMUNITY_DETECTION_ENABLED", "true").lower() == "true"
        )
        self.community_run_once: bool = (
            os.getenv("COMMUNITY_RUN_ONCE", "false").lower() == "true"
        )
        self.community_detection_interval_seconds: int = int(
            os.getenv("COMMUNITY_DETECTION_INTERVAL_SECONDS", "3600")
        )
        self.community_algorithm: str = os.getenv("COMMUNITY_ALGORITHM", "labelpropagation")
        self.community_prefer_pregel: bool = (
            os.getenv("COMMUNITY_PREFER_PREGEL", "true").lower() == "true"
        )
        self.community_pregel_timeout_seconds: int = int(
            os.getenv("COMMUNITY_PREGEL_TIMEOUT_SECONDS", "120")
        )
        self.community_max_levels: int = int(os.getenv("COMMUNITY_MAX_LEVELS", "2"))
        self.community_min_size: int = int(os.getenv("COMMUNITY_MIN_SIZE", "2"))
        self.community_max_summaries: int = int(os.getenv("COMMUNITY_MAX_SUMMARIES", "50"))
        self.community_tenants: str = os.getenv("COMMUNITY_TENANTS", "")
        self.community_metrics_port: int = int(os.getenv("COMMUNITY_METRICS_PORT", "8011"))


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
