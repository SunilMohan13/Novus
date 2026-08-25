"""Configuration for the Knowledge Validator worker."""

import os
from functools import lru_cache


class Settings:
    def __init__(self) -> None:
        self.service_name: str = "knowledge-validator"
        self.service_version: str = "1.0.0"

        self.kafka_bootstrap_servers: str = os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
        )
        self.kafka_consumer_group: str = os.getenv(
            "KAFKA_CONSUMER_GROUP", "knowledge-validator"
        )
        self.kafka_knowledge_topic: str = os.getenv(
            "KAFKA_KNOWLEDGE_TOPIC", "knowledge_events"
        )
        self.kafka_validation_topic: str = os.getenv(
            "KAFKA_VALIDATION_TOPIC", "validation_events"
        )
        self.kafka_staleness_topic: str = os.getenv(
            "KAFKA_STALENESS_TOPIC", "knowledge_stale_events"
        )

        self.arango_url: str = os.getenv("ARANGO_URL", "http://arangodb:8529")
        self.arango_username: str = os.getenv("ARANGO_USERNAME", "root")
        self.arango_password: str = os.getenv("ARANGO_PASSWORD", "novus123")
        self.arango_database: str = os.getenv("ARANGO_DATABASE", "novus")

        self.min_entities_threshold: int = int(
            os.getenv("VALIDATION_MIN_ENTITIES", "0")
        )
        self.min_confidence: float = float(
            os.getenv("VALIDATION_MIN_CONFIDENCE", "0.5")
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
