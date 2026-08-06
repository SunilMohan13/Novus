import os

# No automatic .env loading - use explicit Docker environment variables

class Settings:
    """Custom settings class that only loads specific environment variables"""
    
    def __init__(self):
        self.service_name: str = "arangodb-updater"
        self.service_version: str = "1.0.0"

        # Kafka
        self.kafka_bootstrap_servers: str = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        self.kafka_embedding_topic: str = os.getenv('KAFKA_EMBEDDING_TOPIC', 'embedding_events')
        self.kafka_status_topic: str = os.getenv('KAFKA_STATUS_TOPIC', 'status_updates')
        self.kafka_consumer_group: str = os.getenv('KAFKA_CONSUMER_GROUP', 'arangodb-updaters')

        # ArangoDB
        self.arango_url: str = os.getenv('ARANGO_URL', 'http://arangodb:8529')
        self.arango_username: str = os.getenv('ARANGO_USERNAME', 'root')
        self.arango_password: str = os.getenv('ARANGO_PASSWORD', 'novus123')
        self.arango_database: str = os.getenv('ARANGO_DATABASE', 'novus_kg')
        self.nodes_collection: str = os.getenv('NODES_COLLECTION', 'nodes')
        self.edges_collection: str = os.getenv('EDGES_COLLECTION', 'edges')
        self.graph_name: str = os.getenv('GRAPH_NAME', 'novus_graph')

        # Redis (optional cache)
        self.redis_url: str = os.getenv('REDIS_URL', 'redis://redis:6379/0')

        # Extraction
        self.entity_confidence_threshold: float = float(os.getenv('ENTITY_CONFIDENCE_THRESHOLD', '0.6'))

        # Phase 3 unified graph schema (replaces dynamic nodes_{topic} collections)
        self.use_unified_graph_schema: bool = (
            os.getenv('USE_UNIFIED_GRAPH_SCHEMA', 'false').lower() == 'true'
        )

def get_settings() -> Settings:
    return Settings()

