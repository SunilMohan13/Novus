import logging
from typing import Dict, Any, List
from datetime import datetime, timezone
from .db import ArangoService

logger = logging.getLogger(__name__)

class KGUpdater:
    def __init__(self, db: ArangoService):
        self.db = db

    async def process_document_knowledge_graph(self, 
                                             event_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Comprehensive knowledge graph processing for a document
        """
        try:
            event_id = event_data.get("event_id")
            tenant_id = event_data.get("tenant_id")
            embedded_chunks = event_data.get("embedded_chunks", [])
            original_metadata = event_data.get("original_metadata", {})
            storage_results = event_data.get("storage_results", [])
            
            logger.info(f"Processing knowledge graph for event {event_id} with {len(embedded_chunks)} chunks")
            
            # 1. Store document metadata (including LLM-extracted dynamic metadata)
            # Helper function to extract value from dict or return raw value
            def extract_value(field_data, default=None):
                if isinstance(field_data, dict):
                    return field_data.get("value", default)
                return field_data if field_data is not None else default
            
            document_info = {
                # Basic document info
                "title": original_metadata.get("title", ""),
                "file_size": original_metadata.get("file_size", 0),
                "page_count": original_metadata.get("page_count", 0),
                "source_path": original_metadata.get("source_path", ""),
                "upload_timestamp": original_metadata.get("upload_timestamp", ""),
                
                # NEW: LLM-extracted dynamic metadata from metadata_extractor.py
                "domain": extract_value(original_metadata.get("domain")),
                "document_type": extract_value(original_metadata.get("document_type")),
                "main_topics": original_metadata.get("main_topics", []),
                "sub_topics": original_metadata.get("sub_topics", []),
                "key_entities": original_metadata.get("key_entities", []),
                "confidence_overall": original_metadata.get("confidence_overall", 0.0),
                "language": extract_value(original_metadata.get("language")),
                "date_range": original_metadata.get("date_range"),
                "summary": original_metadata.get("summary", ""),
                "word_count": original_metadata.get("word_count", 0),
                
                # LEGACY: Keep old field names for backward compatibility
                "topics": original_metadata.get("main_topics", []),  # Alias for main_topics
                "entities": original_metadata.get("key_entities", []),  # Alias for key_entities
                "confidence_score": original_metadata.get("confidence_overall", 0.0),  # Alias
                "extraction_method": original_metadata.get("extraction_method"),
                
                # PDF metadata
                "pdf_title": original_metadata.get("pdf_title"),
                "pdf_author": original_metadata.get("pdf_author"),
                "pdf_subject": original_metadata.get("pdf_subject"),
                "pdf_creator": original_metadata.get("pdf_creator"),
                
                # Detailed extraction results (if available)
                "filename_signals": original_metadata.get("filename_signals", {}),
                "content_signals": original_metadata.get("content_signals", {}),
                "ml_entities": original_metadata.get("ml_entities", {}),
                "confidence_components": original_metadata.get("confidence_components", {})
            }
            
            processing_metadata = {
                "processing_method": "enhanced_docling",
                "content_types": list(set(chunk.get("metadata", {}).get("content_type", "text") 
                                        for chunk in embedded_chunks)),
                "total_chunks": len(embedded_chunks),
                "total_embeddings": sum(1 for chunk in embedded_chunks if chunk.get("embedding")),
                "quality_scores": {
                    "avg": sum(chunk.get("chunk_quality_score", 0.5) for chunk in embedded_chunks) / len(embedded_chunks) if embedded_chunks else 0,
                    "distribution": self._calculate_quality_distribution(embedded_chunks)
                },
                "summary_generated": any(chunk.get("summary") for chunk in embedded_chunks),
                "storage_results": storage_results
            }
            
            document_id = await self.db.store_document_metadata(
                event_id, tenant_id, document_info, processing_metadata
            )
            
            # 2. Store chunk relationships
            chunk_ids = await self.db.store_chunk_relationships(document_id, embedded_chunks)
            
            # 3. Store summary metadata if available
            summary_data = self._extract_summary_data(embedded_chunks, original_metadata)
            if summary_data:
                summary_id = await self.db.store_summary_metadata(document_id, summary_data)
            
            # 4. Create semantic relationships between chunks
            chunk_similarities = self._calculate_chunk_similarities(embedded_chunks)
            semantic_relationships = await self.db.create_semantic_relationships(
                chunk_similarities, threshold=0.7
            )
            
            # 5. Extract and store entities and relationships from content
            entity_relationships = await self._extract_content_relationships(embedded_chunks)
            
            # 6. Create legacy triple relationships for backward compatibility
            legacy_triples = self._generate_legacy_triples(embedded_chunks, original_metadata)
            legacy_count = self.upsert_from_triples(
                legacy_triples, 
                {"event_id": event_id, "tenant_id": tenant_id},
                original_metadata.get("topic", "general"),
                original_metadata.get("device", "unknown"),
                original_metadata.get("version", "1.0")
            )
            
            result = {
                "document_id": document_id,
                "chunks_processed": len(chunk_ids),
                "semantic_relationships": semantic_relationships,
                "entity_relationships": entity_relationships,
                "legacy_triples": legacy_count,
                "processing_timestamp": datetime.now(timezone.utc).isoformat(),
                "success": True
            }
            
            logger.info(f"Knowledge graph processing completed for {event_id}: {result}")
            return result
            
        except Exception as e:
            logger.error(f"Knowledge graph processing failed for {event_data.get('event_id')}: {e}")
            return {
                "success": False,
                "error": str(e),
                "event_id": event_data.get("event_id")
            }

    def _calculate_quality_distribution(self, chunks: List[Dict[str, Any]]) -> Dict[str, int]:
        """Calculate distribution of quality scores"""
        distribution = {"high": 0, "medium": 0, "low": 0}
        
        for chunk in chunks:
            score = chunk.get("chunk_quality_score", 0.5)
            # Ensure score is a valid number
            if score is None or not isinstance(score, (int, float)):
                score = 0.5
                
            if score >= 0.8:
                distribution["high"] += 1
            elif score >= 0.5:
                distribution["medium"] += 1
            else:
                distribution["low"] += 1
        
        return distribution

    def _extract_summary_data(self, chunks: List[Dict[str, Any]], metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Extract summary data from chunks and metadata"""
        chunk_summaries = [chunk.get("summary") for chunk in chunks if chunk.get("summary")]
        document_summary = metadata.get("document_summary")
        
        if not chunk_summaries and not document_summary:
            return None
        
        # Extract key topics and technical concepts from summaries
        all_text = " ".join(filter(None, chunk_summaries + ([document_summary] if document_summary else [])))
        
        # Simple keyword extraction (could be enhanced with NLP)
        technical_keywords = ["configure", "protocol", "interface", "command", "error", "procedure", "system"]
        technical_concepts = [kw for kw in technical_keywords if kw.lower() in all_text.lower()]
        
        return {
            "document_summary": document_summary or "",
            "chunk_summaries": chunk_summaries,
            "method": "llm_generated",
            "key_topics": list(set(chunk.get("metadata", {}).get("section_title", "") 
                                 for chunk in chunks if chunk.get("metadata", {}).get("section_title"))),
            "technical_concepts": technical_concepts,
            "quality_metrics": {
                "summary_coverage": len(chunk_summaries) / len(chunks) if chunks else 0,
                "avg_summary_length": (sum(len(s) for s in chunk_summaries if s) / len(chunk_summaries)) if chunk_summaries else 0
            }
        }

    def _calculate_chunk_similarities(self, chunks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Calculate semantic similarities between chunks"""
        similarities = []
        
        # Simple implementation - in practice, this would use embedding similarity
        for i, chunk_a in enumerate(chunks):
            for j, chunk_b in enumerate(chunks[i+1:], i+1):
                # Mock similarity calculation based on content type and section
                score = 0.0
                
                # Same content type increases similarity
                if (chunk_a.get("metadata", {}).get("content_type") == 
                    chunk_b.get("metadata", {}).get("content_type")):
                    score += 0.3
                
                # Same section increases similarity
                if (chunk_a.get("metadata", {}).get("section_title") == 
                    chunk_b.get("metadata", {}).get("section_title")):
                    score += 0.4
                
                # Adjacent chunks are more similar
                page_a = chunk_a.get("metadata", {}).get("page_number")
                page_b = chunk_b.get("metadata", {}).get("page_number")
                
                # Only calculate page difference if both pages are valid numbers
                if (page_a is not None and page_b is not None and 
                    isinstance(page_a, (int, float)) and isinstance(page_b, (int, float))):
                    if abs(page_a - page_b) <= 1:
                        score += 0.2
                
                if score >= 0.5:  # Only store meaningful similarities
                    similarities.append({
                        "source_chunk_id": chunk_a.get("chunk_id"),
                        "target_chunk_id": chunk_b.get("chunk_id"),
                        "score": score,
                        "method": "content_based"
                    })
        
        return similarities

    async def _extract_content_relationships(self, chunks: List[Dict[str, Any]]) -> int:
        """Extract relationships from chunk content"""
        try:
            # This is a simplified implementation - could be enhanced with NLP
            relationships_created = 0
            
            for chunk in chunks:
                text = chunk.get("text", "")
                chunk_id = chunk.get("chunk_id")
                
                # Look for explicit references to other sections/procedures
                reference_patterns = [
                    "see section", "refer to", "as described in", "according to",
                    "configure as", "similar to", "based on"
                ]
                
                for pattern in reference_patterns:
                    if pattern.lower() in text.lower():
                        # In a real implementation, this would extract the actual references
                        # and create relationships to referenced chunks/concepts
                        relationships_created += 1
                        break
            
            logger.info(f"Extracted {relationships_created} content relationships")
            return relationships_created
            
        except Exception as e:
            logger.error(f"Content relationship extraction failed: {e}")
            return 0

    def _generate_legacy_triples(self, chunks: List[Dict[str, Any]], metadata: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Generate legacy-format triples for backward compatibility"""
        triples = []
        
        document_entity = {
            "type": "Document", 
            "name": metadata.get("title", "Unknown Document")
        }
        
        for chunk in chunks:
            chunk_entity = {
                "type": "Chunk",
                "name": chunk.get("chunk_id", "")
            }
            
            # Document contains chunk
            triples.append({
                "subject": document_entity,
                "predicate": "contains",
                "object": chunk_entity,
                "confidence": 1.0
            })
            
            # Content type relationships
            content_type = chunk.get("metadata", {}).get("content_type", "text")
            if content_type != "text":
                content_entity = {
                    "type": "ContentType",
                    "name": content_type.capitalize()
                }
                
                triples.append({
                    "subject": chunk_entity,
                    "predicate": "has_content_type",
                    "object": content_entity,
                    "confidence": 0.9
                })
            
            # Section relationships
            section_title = chunk.get("metadata", {}).get("section_title")
            if section_title:
                section_entity = {
                    "type": "Section",
                    "name": section_title
                }
                
                triples.append({
                    "subject": chunk_entity,
                    "predicate": "belongs_to_section",
                    "object": section_entity,
                    "confidence": 0.8
                })
        
        return triples

    def upsert_from_triples(self, triples: List[Dict[str, Any]], provenance: Dict[str, Any], topic: str, device: str, version: str) -> int:
        upserts = 0
        for t in triples:
            subj = t["subject"]
            obj = t["object"]
            pred = t["predicate"]
            conf = t.get("confidence", 0.5)
            subj_key = f"{subj['type'].lower()}_{subj.get('name', subj.get('key','unknown'))}".replace(" ", "_")
            obj_key = f"{obj['type'].lower()}_{obj.get('name', obj.get('key','unknown'))}".replace(" ", "_")
            self.db.upsert_node_dynamic(subj_key, subj['type'], {
                "_key": subj_key,
                "type": subj['type'],
                "name": subj.get('name', subj.get('key')),
                "provenance": provenance
            }, topic, device, version)
            self.db.upsert_node_dynamic(obj_key, obj['type'], {
                "_key": obj_key,
                "type": obj['type'],
                "name": obj.get('name', obj.get('key')),
                "provenance": provenance
            }, topic, device, version)
            self.db.upsert_edge_dynamic(subj_key, obj_key, pred, {"confidence": conf, "provenance": provenance}, topic, device, version)
            upserts += 1
        return upserts

