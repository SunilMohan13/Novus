"""Re-export unified graph schema from shared package."""

try:
    from novus_shared.unified_graph_schema import (
        DOCUMENT_METADATA_COLLECTION,
        ENTITIES_COLLECTION,
        RELATIONS_COLLECTION,
        UNIFIED_GRAPH_NAME,
        UnifiedGraphSchema,
    )
except ImportError:
    import os
    import sys

    sys.path.append(os.path.join(os.path.dirname(__file__), "../../../shared"))
    from unified_graph_schema import (  # type: ignore
        DOCUMENT_METADATA_COLLECTION,
        ENTITIES_COLLECTION,
        RELATIONS_COLLECTION,
        UNIFIED_GRAPH_NAME,
        UnifiedGraphSchema,
    )

__all__ = [
    "DOCUMENT_METADATA_COLLECTION",
    "ENTITIES_COLLECTION",
    "RELATIONS_COLLECTION",
    "UNIFIED_GRAPH_NAME",
    "UnifiedGraphSchema",
]
