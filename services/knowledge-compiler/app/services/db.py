"""
ArangoDB client for knowledge-compiler using unified graph schema.
"""

from __future__ import annotations

import logging
from typing import Optional

from arango import ArangoClient

from ..config import Settings, get_settings

try:
    from novus_shared.unified_graph_schema import UnifiedGraphSchema
except ImportError:
    import os
    import sys

    sys.path.append(os.path.join(os.path.dirname(__file__), "../../../shared"))
    from unified_graph_schema import UnifiedGraphSchema  # type: ignore

logger = logging.getLogger(__name__)


class CompilerArangoService(UnifiedGraphSchema):
    """ArangoDB service for knowledge-compiler unified schema writes."""

    def __init__(self, settings: Optional[Settings] = None) -> None:
        self.settings = settings or get_settings()
        self.client: Optional[ArangoClient] = None
        UnifiedGraphSchema.__init__(self, None, self.settings)

    async def initialize(self) -> None:
        self.client = ArangoClient(hosts=self.settings.arango_url)
        sys_db = self.client.db(
            "_system",
            username=self.settings.arango_username,
            password=self.settings.arango_password,
        )
        if not sys_db.has_database(self.settings.arango_database):
            sys_db.create_database(self.settings.arango_database)
        self.db = self.client.db(
            self.settings.arango_database,
            username=self.settings.arango_username,
            password=self.settings.arango_password,
        )
        self.ensure_unified_schema()
        logger.info("Knowledge-compiler ArangoDB initialized (unified schema)")

    async def close(self) -> None:
        if self.client:
            self.client.close()
