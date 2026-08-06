"""ArangoDB client for the Knowledge Freshness Engine."""

from __future__ import annotations

import logging
from typing import Optional

from arango import ArangoClient

from ..config import Settings, get_settings

logger = logging.getLogger(__name__)


class FreshnessArangoService:
    """ArangoDB access for freshness scoring and verification stamps."""

    def __init__(self, settings: Optional[Settings] = None) -> None:
        self.settings = settings or get_settings()
        self.client: Optional[ArangoClient] = None
        self.db = None

    async def initialize(self) -> None:
        self.client = ArangoClient(hosts=self.settings.arango_url)
        self.db = self.client.db(
            self.settings.arango_database,
            username=self.settings.arango_username,
            password=self.settings.arango_password,
        )
        logger.info("Knowledge-freshness ArangoDB connected")

    async def close(self) -> None:
        if self.client:
            self.client.close()
