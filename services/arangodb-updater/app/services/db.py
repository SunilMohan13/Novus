import logging
from typing import Optional, Dict, Any, List
from datetime import datetime, timezone
from arango import ArangoClient
from arango.exceptions import ArangoError

from ..config import Settings

try:
    from .unified_schema import UnifiedGraphSchema
except ImportError:
    from novus_shared.unified_graph_schema import UnifiedGraphSchema  # type: ignore

logger = logging.getLogger(__name__)

class ArangoService:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.client: Optional[ArangoClient] = None
        self.db = None
        self.nodes = None
        self.edges = None
        self.graph = None
        self.unified: Optional[UnifiedGraphSchema] = None
        
        # Enhanced metadata for comprehensive tracking
        self.metadata_collections = {
            "documents": "document_metadata",
            "chunks": "chunk_metadata", 
            "summaries": "summary_metadata",
            "relationships": "relationship_metadata"
        }

    async def initialize(self):
        try:
            self.client = ArangoClient(hosts=self.settings.arango_url)
            sys_db = self.client.db("_system", username=self.settings.arango_username, password=self.settings.arango_password)
            if not sys_db.has_database(self.settings.arango_database):
                sys_db.create_database(self.settings.arango_database)
            self.db = self.client.db(self.settings.arango_database, username=self.settings.arango_username, password=self.settings.arango_password)
            self.unified = UnifiedGraphSchema(self.db, self.settings)
            if self.settings.use_unified_graph_schema:
                self.unified.ensure_unified_schema()
                logger.info("Unified graph schema enabled (entities, relations, document_metadata)")
            # Dynamic collection creation will be handled per-document below
            logger.info("ArangoDB initialized (dynamic collections supported)")
            # Ensure base graph for legacy default collections if they exist
            try:
                if self.db.has_collection("nodes") and self.db.has_collection("edges"):
                    self.ensure_base_graph()
            except Exception:
                pass
        except Exception as e:
            logger.error(f"ArangoDB init failed: {e}")
            raise

    async def ensure_enhanced_collections(self):
        """Ensure enhanced metadata collections exist for comprehensive tracking"""
        try:
            for collection_type, collection_name in self.metadata_collections.items():
                if not self.db.has_collection(collection_name):
                    self.db.create_collection(collection_name)
                    logger.info(f"Created metadata collection: {collection_name}")
            
            # Create indexes for better performance
            await self._create_performance_indexes()
            
        except Exception as e:
            logger.error(f"Failed to ensure enhanced collections: {e}")
            raise

    async def _create_performance_indexes(self):
        """Create indexes for better query performance"""
        try:
            index_configs = [
                ("document_metadata", ["tenant_id", "event_id"]),
                ("chunk_metadata", ["document_id", "chunk_id"]),
                ("summary_metadata", ["document_id", "summary_type"]),
                ("relationship_metadata", ["source_id", "target_id", "relationship_type"])
            ]
            
            for collection_name, fields in index_configs:
                if self.db.has_collection(collection_name):
                    collection = self.db.collection(collection_name)
                    try:
                        collection.add_hash_index(fields=fields, unique=False)
                        logger.debug(f"Added index on {fields} for {collection_name}")
                    except Exception as e:
                        logger.debug(f"Index creation skipped for {collection_name}: {e}")
                        
        except Exception as e:
            logger.warning(f"Index creation failed: {e}")

    async def store_document_metadata(self, 
                                    event_id: str,
                                    tenant_id: str, 
                                    document_info: Dict[str, Any],
                                    processing_metadata: Dict[str, Any]) -> str:
        """Store comprehensive document metadata"""
        try:
            await self.ensure_enhanced_collections()
            
            doc_collection = self.db.collection(self.metadata_collections["documents"])
            
            document_record = {
                "_key": event_id,
                "event_id": event_id,
                "tenant_id": tenant_id,
                "document_title": document_info.get("title", ""),
                "document_type": document_info.get("type", "pdf"),
                "file_size": document_info.get("file_size", 0),
                "page_count": document_info.get("page_count", 0),
                "processing_method": processing_metadata.get("processing_method", "standard"),
                "content_types": processing_metadata.get("content_types", []),
                "total_chunks": processing_metadata.get("total_chunks", 0),
                "total_embeddings": processing_metadata.get("total_embeddings", 0),
                "processing_timestamp": datetime.now(timezone.utc).isoformat(),
                "processing_status": "completed",
                "quality_scores": processing_metadata.get("quality_scores", {}),
                "summary_generated": processing_metadata.get("summary_generated", False),
                **document_info  # Include all additional document metadata
            }
            
            # Upsert document record
            doc_collection.insert(document_record, overwrite=True)
            
            logger.info(f"Stored document metadata for {event_id}")
            return event_id
            
        except Exception as e:
            logger.error(f"Failed to store document metadata: {e}")
            raise

    async def store_chunk_relationships(self, 
                                      document_id: str,
                                      chunks: List[Dict[str, Any]]) -> List[str]:
        """Store chunk metadata and relationships to document"""
        try:
            await self.ensure_enhanced_collections()
            
            chunk_collection = self.db.collection(self.metadata_collections["chunks"])
            relationship_collection = self.db.collection(self.metadata_collections["relationships"])
            
            stored_ids = []
            
            for i, chunk in enumerate(chunks):
                chunk_id = chunk.get("chunk_id", f"{document_id}_chunk_{i}")
                
                # Store chunk metadata
                chunk_record = {
                    "_key": chunk_id,
                    "chunk_id": chunk_id,
                    "document_id": document_id,
                    "chunk_index": i,
                    "text_length": len(chunk.get("text", "")),
                    "chunk_type": chunk.get("chunk_type", "section"),
                    "content_type": chunk.get("metadata", {}).get("content_type", "text"),
                    "section_title": chunk.get("metadata", {}).get("section_title"),
                    "heading_level": chunk.get("metadata", {}).get("heading_level"),
                    "page_number": chunk.get("metadata", {}).get("page_number"),
                    "quality_score": chunk.get("chunk_quality_score", 0.5),
                    "embedding_model": chunk.get("embedding_model"),
                    "embedding_dimensions": chunk.get("embedding_dimensions"),
                    "weaviate_id": chunk.get("weaviate_id"),
                    "created_at": datetime.now(timezone.utc).isoformat(),
                    "processing_metadata": chunk.get("metadata", {})
                }
                
                chunk_collection.insert(chunk_record, overwrite=True)
                
                # Create document-chunk relationship
                relationship_record = {
                    "_key": f"{document_id}_to_{chunk_id}",
                    "source_id": document_id,
                    "target_id": chunk_id,
                    "relationship_type": "contains_chunk",
                    "sequence_order": i,
                    "confidence": 1.0,
                    "created_at": datetime.now(timezone.utc).isoformat()
                }
                
                relationship_collection.insert(relationship_record, overwrite=True)
                stored_ids.append(chunk_id)
            
            logger.info(f"Stored {len(stored_ids)} chunk relationships for document {document_id}")
            return stored_ids
            
        except Exception as e:
            logger.error(f"Failed to store chunk relationships: {e}")
            raise

    async def store_summary_metadata(self,
                                   document_id: str,
                                   summary_data: Dict[str, Any]) -> str:
        """Store document and chunk summary metadata"""
        try:
            await self.ensure_enhanced_collections()
            
            summary_collection = self.db.collection(self.metadata_collections["summaries"])
            
            summary_id = f"{document_id}_summary"
            
            summary_record = {
                "_key": summary_id,
                "summary_id": summary_id,
                "document_id": document_id,
                "summary_type": "document_level",
                "summary_text": summary_data.get("document_summary", ""),
                "summary_method": summary_data.get("method", "llm_generated"),
                "chunk_summaries_count": len(summary_data.get("chunk_summaries", [])),
                "key_topics": summary_data.get("key_topics", []),
                "technical_concepts": summary_data.get("technical_concepts", []),
                "created_at": datetime.now(timezone.utc).isoformat(),
                "quality_metrics": summary_data.get("quality_metrics", {})
            }
            
            summary_collection.insert(summary_record, overwrite=True)
            
            # Create document-summary relationship
            relationship_collection = self.db.collection(self.metadata_collections["relationships"])
            relationship_record = {
                "_key": f"{document_id}_to_{summary_id}",
                "source_id": document_id,
                "target_id": summary_id,
                "relationship_type": "has_summary",
                "confidence": 1.0,
                "created_at": datetime.now(timezone.utc).isoformat()
            }
            
            relationship_collection.insert(relationship_record, overwrite=True)
            
            logger.info(f"Stored summary metadata for document {document_id}")
            return summary_id
            
        except Exception as e:
            logger.error(f"Failed to store summary metadata: {e}")
            raise

    async def create_semantic_relationships(self, 
                                          chunk_similarities: List[Dict[str, Any]],
                                          threshold: float = 0.7) -> int:
        """Create semantic relationships between chunks based on similarity"""
        try:
            await self.ensure_enhanced_collections()
            
            relationship_collection = self.db.collection(self.metadata_collections["relationships"])
            created_count = 0
            
            for similarity in chunk_similarities:
                if similarity.get("score", 0) >= threshold:
                    source_id = similarity.get("source_chunk_id")
                    target_id = similarity.get("target_chunk_id")
                    score = similarity.get("score")
                    
                    if source_id and target_id and source_id != target_id:
                        relationship_record = {
                            "_key": f"{source_id}_similar_to_{target_id}",
                            "source_id": source_id,
                            "target_id": target_id,
                            "relationship_type": "semantically_similar",
                            "similarity_score": score,
                            "confidence": score,
                            "created_at": datetime.now(timezone.utc).isoformat(),
                            "metadata": {
                                "similarity_method": similarity.get("method", "embedding"),
                                "threshold_used": threshold
                            }
                        }
                        
                        relationship_collection.insert(relationship_record, overwrite=True)
                        created_count += 1
            
            logger.info(f"Created {created_count} semantic relationships")
            return created_count
            
        except Exception as e:
            logger.error(f"Failed to create semantic relationships: {e}")
            return 0

    async def query_document_context(self, 
                                   document_id: str,
                                   include_chunks: bool = True,
                                   include_summaries: bool = True) -> Dict[str, Any]:
        """Query comprehensive context for a document"""
        try:
            await self.ensure_enhanced_collections()
            
            context = {
                "document": None,
                "chunks": [],
                "summaries": [],
                "relationships": []
            }
            
            # Get document metadata
            doc_collection = self.db.collection(self.metadata_collections["documents"])
            try:
                context["document"] = doc_collection.get(document_id)
            except Exception:
                logger.warning(f"Document {document_id} not found in metadata")
            
            # Get relationships for this document
            relationship_collection = self.db.collection(self.metadata_collections["relationships"])
            
            if include_chunks:
                # Query chunks related to this document
                aql_chunks = """
                FOR rel IN @@rel_collection
                    FILTER rel.source_id == @doc_id AND rel.relationship_type == "contains_chunk"
                    FOR chunk IN @@chunk_collection
                        FILTER chunk._key == rel.target_id
                        RETURN {
                            relationship: rel,
                            chunk: chunk
                        }
                """
                
                chunk_results = self.db.aql.execute(
                    aql_chunks,
                    bind_vars={
                        "@rel_collection": self.metadata_collections["relationships"],
                        "@chunk_collection": self.metadata_collections["chunks"],
                        "doc_id": document_id
                    }
                )
                
                context["chunks"] = list(chunk_results)
            
            if include_summaries:
                # Query summaries related to this document
                aql_summaries = """
                FOR rel IN @@rel_collection
                    FILTER rel.source_id == @doc_id AND rel.relationship_type == "has_summary"
                    FOR summary IN @@summary_collection
                        FILTER summary._key == rel.target_id
                        RETURN {
                            relationship: rel,
                            summary: summary
                        }
                """
                
                summary_results = self.db.aql.execute(
                    aql_summaries,
                    bind_vars={
                        "@rel_collection": self.metadata_collections["relationships"],
                        "@summary_collection": self.metadata_collections["summaries"],
                        "doc_id": document_id
                    }
                )
                
                context["summaries"] = list(summary_results)
            
            logger.info(f"Retrieved context for document {document_id}")
            return context
            
        except Exception as e:
            logger.error(f"Failed to query document context: {e}")
            return {"error": str(e)}

    async def find_related_chunks(self, 
                                chunk_id: str,
                                relationship_types: List[str] = None,
                                max_depth: int = 2) -> List[Dict[str, Any]]:
        """Find chunks related to a given chunk through graph traversal"""
        try:
            await self.ensure_enhanced_collections()
            
            if not relationship_types:
                relationship_types = ["semantically_similar", "contains_chunk", "references"]
            
            # AQL query for graph traversal
            aql_query = """
            FOR vertex, edge, path IN @min_depth..@max_depth OUTBOUND @start_vertex @@rel_collection
                FILTER edge.relationship_type IN @rel_types
                FOR chunk IN @@chunk_collection
                    FILTER chunk._key == vertex._key
                    RETURN {
                        chunk: chunk,
                        relationship: edge,
                        path_length: LENGTH(path.edges),
                        path: path
                    }
            """
            
            results = self.db.aql.execute(
                aql_query,
                bind_vars={
                    "@rel_collection": self.metadata_collections["relationships"],
                    "@chunk_collection": self.metadata_collections["chunks"],
                    "start_vertex": f"{self.metadata_collections['chunks']}/{chunk_id}",
                    "rel_types": relationship_types,
                    "min_depth": 1,
                    "max_depth": max_depth
                }
            )
            
            related_chunks = list(results)
            logger.info(f"Found {len(related_chunks)} related chunks for {chunk_id}")
            return related_chunks
            
        except Exception as e:
            logger.error(f"Failed to find related chunks: {e}")
            return []

    async def get_tenant_statistics(self, tenant_id: str) -> Dict[str, Any]:
        """Get comprehensive statistics for a tenant"""
        try:
            await self.ensure_enhanced_collections()
            
            stats = {
                "tenant_id": tenant_id,
                "document_count": 0,
                "chunk_count": 0,
                "relationship_count": 0,
                "content_type_breakdown": {},
                "processing_methods": {},
                "quality_scores": {"avg": 0, "min": 0, "max": 0}
            }
            
            # Document statistics
            doc_collection = self.db.collection(self.metadata_collections["documents"])
            doc_query = """
            FOR doc IN @@collection
                FILTER doc.tenant_id == @tenant_id
                COLLECT content_types = doc.content_types, method = doc.processing_method
                WITH COUNT INTO doc_count
                RETURN {
                    content_types: content_types,
                    processing_method: method,
                    count: doc_count
                }
            """
            
            doc_results = self.db.aql.execute(
                doc_query,
                bind_vars={
                    "@collection": self.metadata_collections["documents"],
                    "tenant_id": tenant_id
                }
            )
            
            for result in doc_results:
                stats["document_count"] += result["count"]
                method = result["processing_method"]
                if method in stats["processing_methods"]:
                    stats["processing_methods"][method] += result["count"]
                else:
                    stats["processing_methods"][method] = result["count"]
            
            # Chunk statistics with quality scores
            chunk_query = """
            FOR doc IN @@doc_collection
                FILTER doc.tenant_id == @tenant_id
                FOR chunk IN @@chunk_collection
                    FILTER chunk.document_id == doc.event_id
                    COLLECT content_type = chunk.content_type
                    AGGREGATE count = COUNT(), 
                             avg_quality = AVERAGE(chunk.quality_score),
                             min_quality = MIN(chunk.quality_score),
                             max_quality = MAX(chunk.quality_score)
                    RETURN {
                        content_type: content_type,
                        count: count,
                        avg_quality: avg_quality,
                        min_quality: min_quality,
                        max_quality: max_quality
                    }
            """
            
            chunk_results = self.db.aql.execute(
                chunk_query,
                bind_vars={
                    "@doc_collection": self.metadata_collections["documents"],
                    "@chunk_collection": self.metadata_collections["chunks"],
                    "tenant_id": tenant_id
                }
            )
            
            total_quality_sum = 0
            total_chunks = 0
            min_quality = float('inf')
            max_quality = 0
            
            for result in chunk_results:
                content_type = result["content_type"]
                count = result["count"]
                
                stats["chunk_count"] += count
                stats["content_type_breakdown"][content_type] = count
                
                total_quality_sum += result["avg_quality"] * count
                total_chunks += count
                min_quality = min(min_quality, result["min_quality"])
                max_quality = max(max_quality, result["max_quality"])
            
            if total_chunks > 0:
                stats["quality_scores"] = {
                    "avg": total_quality_sum / total_chunks,
                    "min": min_quality if min_quality != float('inf') else 0,
                    "max": max_quality
                }
            
            # Relationship statistics
            rel_query = """
            FOR doc IN @@doc_collection
                FILTER doc.tenant_id == @tenant_id
                FOR rel IN @@rel_collection
                    FILTER rel.source_id == doc.event_id OR 
                           STARTS_WITH(rel.source_id, CONCAT(doc.event_id, "_chunk_"))
                    COLLECT rel_type = rel.relationship_type WITH COUNT INTO rel_count
                    RETURN {
                        relationship_type: rel_type,
                        count: rel_count
                    }
            """
            
            rel_results = self.db.aql.execute(
                rel_query,
                bind_vars={
                    "@doc_collection": self.metadata_collections["documents"],
                    "@rel_collection": self.metadata_collections["relationships"],
                    "tenant_id": tenant_id
                }
            )
            
            stats["relationship_types"] = {}
            for result in rel_results:
                rel_type = result["relationship_type"]
                count = result["count"]
                stats["relationship_count"] += count
                stats["relationship_types"][rel_type] = count
            
            logger.info(f"Generated statistics for tenant {tenant_id}")
            return stats
            
        except Exception as e:
            logger.error(f"Failed to get tenant statistics: {e}")
            return {"error": str(e)}

    def ensure_dynamic_collections(self, topic: str, device: str, version: str):
        """
        Ensure dynamic collections for nodes and edges exist based on metadata.

        Skipped when USE_UNIFIED_GRAPH_SCHEMA=true; unified schema uses fixed collections.
        """
        if self.settings.use_unified_graph_schema:
            if self.unified:
                self.unified.ensure_unified_schema()
            return "entities", "relations"
        nodes_collection = f"nodes_{topic}_{device}_{version}".replace(" ", "_")
        edges_collection = f"edges_{topic}_{device}_{version}".replace(" ", "_")
        if not self.db.has_collection(nodes_collection):
            self.db.create_collection(nodes_collection)
        if not self.db.has_collection(edges_collection):
            self.db.create_collection(edges_collection, edge=True)
        # Ensure a named graph is present for UI exploration
        try:
            self.ensure_dynamic_graph(topic, device, version, nodes_collection, edges_collection)
        except Exception as e:
            logger.warning(f"Failed to ensure dynamic graph for {topic}/{device}/{version}: {e}")
        return nodes_collection, edges_collection

    def ensure_dynamic_graph(self, topic: str, device: str, version: str, nodes_collection: str = None, edges_collection: str = None) -> str:
        """
        Ensure an Arango named graph exists that wires the dynamic nodes/edges collections.
        Returns the graph name.
        """
        graph_name = f"graph_{topic}_{device}_{version}".replace(" ", "_")
        try:
            if not nodes_collection or not edges_collection:
                nodes_collection, edges_collection = self.ensure_dynamic_collections(topic, device, version)
            if not self.db.has_graph(graph_name):
                graph = self.db.create_graph(graph_name)
                graph.create_edge_definition(edge_collection=edges_collection, from_vertex_collections=[nodes_collection], to_vertex_collections=[nodes_collection])
            else:
                # Ensure edge definition exists (idempotent attempt)
                graph = self.db.graph(graph_name)
                try:
                    graph.create_edge_definition(edge_collection=edges_collection, from_vertex_collections=[nodes_collection], to_vertex_collections=[nodes_collection])
                except Exception:
                    pass
            return graph_name
        except Exception as e:
            logger.warning(f"ensure_dynamic_graph failed for {graph_name}: {e}")
            return graph_name

    def ensure_base_graph(self) -> str:
        """
        Ensure a base graph named 'knowledge_graph' connects 'edges' between 'nodes'.
        """
        graph_name = "knowledge_graph"
        try:
            if not self.db.has_graph(graph_name):
                graph = self.db.create_graph(graph_name)
                graph.create_edge_definition(edge_collection="edges", from_vertex_collections=["nodes"], to_vertex_collections=["nodes"])
            else:
                graph = self.db.graph(graph_name)
                try:
                    graph.create_edge_definition(edge_collection="edges", from_vertex_collections=["nodes"], to_vertex_collections=["nodes"])
                except Exception:
                    pass
            return graph_name
        except Exception as e:
            logger.warning(f"ensure_base_graph failed: {e}")
            return graph_name

    def upsert_node_dynamic(self, key: str, node_type: str, payload: dict, topic: str, device: str, version: str) -> str:
        nodes_collection, _ = self.ensure_dynamic_collections(topic, device, version)
        nodes = self.db.collection(nodes_collection)
        doc_key = key
        try:
            if nodes.has(doc_key):
                nodes.update_match({"_key": doc_key}, payload)
            else:
                nodes.insert({"_key": doc_key, **payload})
        except Exception as e:
            try:
                nodes.update_match({"_key": doc_key}, payload)
            except Exception as update_e:
                logger.error(f"Both insert and update failed for key {doc_key}: {update_e}")
                raise
        return doc_key

    def upsert_edge_dynamic(self, from_key: str, to_key: str, edge_type: str, payload: dict, topic: str, device: str, version: str) -> str:
        nodes_collection, edges_collection = self.ensure_dynamic_collections(topic, device, version)
        edges = self.db.collection(edges_collection)
        edge_key = f"{edge_type}_{from_key}_{to_key}"
        edge_doc = {
            "_key": edge_key,
            "_from": f"{nodes_collection}/{from_key}",
            "_to": f"{nodes_collection}/{to_key}",
            "type": edge_type,
            **payload,
        }
        try:
            if edges.has(edge_key):
                edges.update_match({"_key": edge_key}, edge_doc)
            else:
                edges.insert(edge_doc)
        except Exception as e:
            try:
                edges.update_match({"_key": edge_key}, edge_doc)
            except Exception as update_e:
                logger.error(f"Both edge insert and update failed for key {edge_key}: {update_e}")
                raise
        return edge_key

    def upsert_chunk_node_dynamic(self, chunk: dict, topic: str, device: str, version: str) -> str:
        """
        Upsert a chunk node with raw text, summary, metadata for Graph RAG.
        """
        if self.settings.use_unified_graph_schema and self.unified:
            chunk_id = str(chunk.get("chunk_id"))
            tenant_id = chunk.get("tenant_id") or (chunk.get("provenance") or {}).get("tenant_id", "default")
            event_id = chunk.get("event_id") or (chunk.get("provenance") or {}).get("event_id")
            return self.unified.upsert_entity(
                tenant_id=tenant_id,
                name=f"chunk_{chunk_id}",
                entity_type="Chunk",
                source_chunk_id=chunk_id,
                document_id=event_id,
                confidence=1.0,
                properties={
                    "text": chunk.get("text"),
                    "summary": chunk.get("summary"),
                    "topic": topic,
                    "device": device,
                    "version": version,
                },
            )
        nodes_collection, _ = self.ensure_dynamic_collections(topic, device, version)
        nodes = self.db.collection(nodes_collection)
        chunk_id = str(chunk.get("chunk_id"))
        if not chunk_id:
            raise ValueError("chunk_id missing in chunk payload")
        key = f"chunk_{chunk_id}"
        payload = {
            "_key": key,
            "type": "Chunk",
            "chunk_id": chunk_id,
            "text": chunk.get("text"),
            "summary": chunk.get("summary"),
            "device": (chunk.get("metadata") or {}).get("device"),
            "topic": (chunk.get("metadata") or {}).get("topic"),
            "version": (chunk.get("metadata") or {}).get("version"),
            "page_number": chunk.get("page_number"),
            "chunk_index": chunk.get("chunk_index"),
            "weaviate_class": (chunk.get("metadata") or {}).get("weaviate_collection") or None,
            "provenance": {
                "event_id": chunk.get("event_id"),
                "tenant_id": chunk.get("tenant_id"),
            },
        }
        try:
            if nodes.has(key):
                nodes.update_match({"_key": key}, payload)
            else:
                nodes.insert(payload)
        except Exception as e:
            try:
                nodes.update_match({"_key": key}, payload)
            except Exception as update_e:
                logger.error(f"Both insert and update failed for chunk {key}: {update_e}")
                raise
        return key

    def upsert_node(self, key: str, node_type: str, payload: dict) -> str:
        # Use the key as provided (it's already formatted in KGUpdater)
        doc_key = key
        try:
            if self.nodes.has(doc_key):
                self.nodes.update_match({"_key": doc_key}, payload)
            else:
                self.nodes.insert({"_key": doc_key, **payload})
        except Exception as e:
            # If insert fails due to constraint violation, try update instead
            logger.warning(f"Insert failed for key {doc_key}, attempting update: {e}")
            try:
                self.nodes.update_match({"_key": doc_key}, payload)
            except Exception as update_e:
                logger.error(f"Both insert and update failed for key {doc_key}: {update_e}")
                raise
        return doc_key

    def upsert_edge(self, from_key: str, to_key: str, edge_type: str, payload: dict) -> str:
        edge_key = f"{edge_type}_{from_key}_{to_key}"
        edge_doc = {
            "_key": edge_key,
            "_from": f"{self.settings.nodes_collection}/{from_key}",
            "_to": f"{self.settings.nodes_collection}/{to_key}",
            "type": edge_type,
            **payload,
        }
        try:
            if self.edges.has(edge_key):
                self.edges.update_match({"_key": edge_key}, edge_doc)
            else:
                self.edges.insert(edge_doc)
        except Exception as e:
            # If insert fails due to constraint violation, try update instead
            logger.warning(f"Edge insert failed for key {edge_key}, attempting update: {e}")
            try:
                self.edges.update_match({"_key": edge_key}, edge_doc)
            except Exception as update_e:
                logger.error(f"Both edge insert and update failed for key {edge_key}: {update_e}")
                raise
        return edge_key

