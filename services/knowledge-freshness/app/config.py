"""Configuration for the Knowledge Freshness worker."""

import os
from functools import lru_cache


class Settings:
    """Environment-driven settings for knowledge-freshness."""

    def __init__(self) -> None:
        self.service_name: str = "knowledge-freshness"
        self.service_version: str = "1.0.0"

        # Kafka
        self.kafka_bootstrap_servers: str = os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
        )
        self.kafka_consumer_group: str = os.getenv(
            "KAFKA_CONSUMER_GROUP", "knowledge-freshness"
        )
        self.kafka_validation_topic: str = os.getenv(
            "KAFKA_VALIDATION_TOPIC", "validation_events"
        )
        self.kafka_staleness_topic: str = os.getenv(
            "KAFKA_STALENESS_TOPIC", "knowledge_stale_events"
        )

        # ArangoDB
        self.arango_url: str = os.getenv("ARANGO_URL", "http://arangodb:8529")
        self.arango_username: str = os.getenv("ARANGO_USERNAME", "root")
        self.arango_password: str = os.getenv("ARANGO_PASSWORD", "novus123")
        self.arango_database: str = os.getenv("ARANGO_DATABASE", "novus")

        # Freshness policy
        self.freshness_ttl_seconds: int = int(
            os.getenv("FRESHNESS_TTL_SECONDS", "2592000")
        )
        self.freshness_half_life_seconds: int = int(
            os.getenv("FRESHNESS_HALF_LIFE_SECONDS", "1209600")
        )
        self.freshness_min_score: float = float(os.getenv("FRESHNESS_MIN_SCORE", "0.25"))
        self.freshness_scan_interval_seconds: int = int(
            os.getenv("FRESHNESS_SCAN_INTERVAL_SECONDS", "1800")
        )
        self.freshness_scan_limit: int = int(os.getenv("FRESHNESS_SCAN_LIMIT", "5000"))
        self.freshness_max_events_per_scan: int = int(
            os.getenv("FRESHNESS_MAX_EVENTS_PER_SCAN", "500")
        )
        self.freshness_tenants: str = os.getenv("FRESHNESS_TENANTS", "")
        self.metrics_port: int = int(os.getenv("METRICS_PORT", "8010"))


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
