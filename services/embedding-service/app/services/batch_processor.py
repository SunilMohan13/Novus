import asyncio
import logging
from typing import List, Dict, Any
import xxhash
from pybloom_live import BloomFilter

from ..config import Settings

logger = logging.getLogger(__name__)

class BatchProcessor:
    """
    Service for processing chunks in batches with deduplication and optimization
    """
    
    def __init__(self, settings: Settings):
        self.settings = settings

    async def initialize(self):
        """Initialize batch processor"""
        try:
            logger.info("Batch processor initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize batch processor: {e}")
            raise

    async def process_chunks(
        self,
        chunks: List[Dict[str, Any]],
        tenant_id: str,
        original_metadata: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """
        Process chunks with optimization and enhancement
        """
        try:
            logger.info(f"Processing {len(chunks)} chunks for tenant {tenant_id}")
            
            # Validate chunks
            valid_chunks = await self._validate_chunks(chunks)
            
            # Deduplicate chunks
            if len(valid_chunks) > 1:
                deduplicated_chunks = await self._deduplicate_chunks(valid_chunks)
            else:
                deduplicated_chunks = valid_chunks
            
            # Enhance chunks with additional metadata
            enhanced_chunks = await self._enhance_chunks(
                deduplicated_chunks, tenant_id, original_metadata
            )
            
            # Optimize chunk order for embedding efficiency
            optimized_chunks = await self._optimize_chunk_order(enhanced_chunks)
            
            logger.info(f"Processed {len(optimized_chunks)} chunks (reduced from {len(chunks)})")
            return optimized_chunks
            
        except Exception as e:
            logger.error(f"Failed to process chunks: {e}")
            return chunks  # Return original chunks on failure

    async def _validate_chunks(self, chunks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Validate chunks and filter out invalid ones
        """
        valid_chunks = []
        
        for chunk in chunks:
            try:
                # Check required fields
                if not chunk.get('text') or not chunk.get('chunk_id'):
                    logger.warning(f"Chunk missing required fields: {chunk.get('chunk_id')}")
                    continue
                
                # Check text length
                text = chunk.get('text', '')
                if len(text.strip()) < 10:  # Minimum text length
                    logger.warning(f"Chunk text too short: {chunk.get('chunk_id')}")
                    continue
                
                # Check for valid text content (not just whitespace/special chars)
                if not self._has_meaningful_content(text):
                    logger.warning(f"Chunk has no meaningful content: {chunk.get('chunk_id')}")
                    continue
                
                valid_chunks.append(chunk)
                
            except Exception as e:
                logger.warning(f"Error validating chunk: {e}")
                continue
        
        logger.info(f"Validated {len(valid_chunks)} out of {len(chunks)} chunks")
        return valid_chunks

    def _has_meaningful_content(self, text: str) -> bool:
        """
        Check if text has meaningful content
        """
        # Remove whitespace and common meaningless characters
        cleaned = text.strip()
        
        # Must have some alphabetic characters
        alpha_chars = sum(1 for c in cleaned if c.isalpha())
        if alpha_chars < 5:
            return False
        
        # Must not be mostly punctuation
        punct_chars = sum(1 for c in cleaned if not c.isalnum() and not c.isspace())
        if punct_chars > len(cleaned) * 0.7:
            return False
        
        return True

    async def _deduplicate_chunks(self, chunks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Remove duplicate chunks using Bloom filter for efficient deduplication.
        
        Uses xxHash for fast hashing (~10x faster than MD5) and Bloom filter
        for memory-efficient duplicate detection with acceptable false positive rate.
        """
        try:
            if not chunks:
                return chunks
            
            # Initialize Bloom filter with expected capacity and 1% false positive rate
            expected_items = len(chunks)
            bloom = BloomFilter(capacity=expected_items, error_rate=0.01)
            
            unique_chunks = []
            duplicate_count = 0
            
            for chunk in chunks:
                text = chunk.get('text', '')
                
                if not text or not text.strip():
                    logger.debug(f"Skipping empty chunk: {chunk.get('chunk_id')}")
                    continue
                
                # Normalize text for comparison (lowercase, strip whitespace)
                normalized_text = text.strip().lower()
                
                # Use xxHash for fast hashing (much faster than MD5)
                content_hash = xxhash.xxh64(normalized_text.encode()).digest()
                
                # Check Bloom filter for duplicates
                if content_hash not in bloom:
                    bloom.add(content_hash)
                    unique_chunks.append(chunk)
                else:
                    duplicate_count += 1
                    logger.debug(f"Removed duplicate chunk: {chunk.get('chunk_id')}")
            
            dedup_percentage = (duplicate_count / len(chunks) * 100) if chunks else 0
            logger.info(f"Deduplication: {len(chunks)} -> {len(unique_chunks)} chunks ({dedup_percentage:.1f}% duplicates removed)")
            
            return unique_chunks
            
        except Exception as e:
            logger.error(f"Deduplication failed: {e}")
            # Return original chunks on failure
            return chunks

    async def _enhance_chunks(
        self,
        chunks: List[Dict[str, Any]],
        tenant_id: str,
        original_metadata: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """
        Enhance chunks with additional metadata and processing info
        """
        enhanced_chunks = []
        
        for i, chunk in enumerate(chunks):
            try:
                # Add processing metadata
                chunk['processing_metadata'] = {
                    'tenant_id': tenant_id,
                    'batch_index': i,
                    'total_in_batch': len(chunks),
                    'processing_stage': 'embedding_preparation'
                }
                
                # Merge with original document metadata
                if 'metadata' not in chunk:
                    chunk['metadata'] = {}
                chunk['metadata'].update(original_metadata)
                
                # Add content statistics
                text = chunk.get('text', '')
                chunk['content_stats'] = {
                    'char_count': len(text),
                    'word_count': len(text.split()),
                    'line_count': len(text.splitlines()),
                    'has_code_blocks': '```' in text or 'router' in text.lower(),
                    'has_error_codes': bool(chunk.get('extracted_error_codes')),
                    'has_commands': bool(chunk.get('extracted_commands'))
                }
                
                # Add content type classification
                chunk['content_classification'] = self._classify_chunk_content(chunk)
                
                enhanced_chunks.append(chunk)
                
            except Exception as e:
                logger.warning(f"Error enhancing chunk {chunk.get('chunk_id')}: {e}")
                enhanced_chunks.append(chunk)  # Add original chunk
        
        return enhanced_chunks

    def _classify_chunk_content(self, chunk: Dict[str, Any]) -> Dict[str, Any]:
        """
        Classify the content type of a chunk
        """
        text = chunk.get('text', '').lower()
        
        classification = {
            'primary_type': 'general',
            'secondary_types': [],
            'confidence': 0.5
        }
        
        # Configuration content
        if any(keyword in text for keyword in ['configure', 'configuration', 'interface', 'router']):
            classification['primary_type'] = 'configuration'
            classification['confidence'] = 0.8
        
        # Troubleshooting content
        elif any(keyword in text for keyword in ['troubleshoot', 'debug', 'error', 'problem']):
            classification['primary_type'] = 'troubleshooting'
            classification['confidence'] = 0.8
        
        # Command reference
        elif any(keyword in text for keyword in ['show', 'debug', 'command']):
            classification['primary_type'] = 'command_reference'
            classification['confidence'] = 0.7
        
        # Procedure/steps
        elif any(keyword in text for keyword in ['step', 'procedure', 'follow']):
            classification['primary_type'] = 'procedure'
            classification['confidence'] = 0.8
        
        # Add secondary types
        if chunk.get('is_procedure'):
            classification['secondary_types'].append('procedural')
        
        if chunk.get('contains_commands'):
            classification['secondary_types'].append('command_heavy')
        
        if chunk.get('contains_error_codes'):
            classification['secondary_types'].append('error_related')
        
        return classification

    async def _optimize_chunk_order(self, chunks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Optimize chunk order for efficient embedding generation
        """
        try:
            # Group chunks by content type for batch efficiency
            grouped_chunks = {}
            
            for chunk in chunks:
                content_type = chunk.get('content_classification', {}).get('primary_type', 'general')
                if content_type not in grouped_chunks:
                    grouped_chunks[content_type] = []
                grouped_chunks[content_type].append(chunk)
            
            # Reorder: process similar content types together
            optimized_chunks = []
            
            # Priority order for content types
            priority_order = ['configuration', 'procedure', 'command_reference', 'troubleshooting', 'general']
            
            for content_type in priority_order:
                if content_type in grouped_chunks:
                    # Sort by length within type (shorter first for faster processing)
                    type_chunks = sorted(
                        grouped_chunks[content_type],
                        key=lambda x: len(x.get('text', ''))
                    )
                    optimized_chunks.extend(type_chunks)
            
            # Add any remaining chunks
            for content_type, type_chunks in grouped_chunks.items():
                if content_type not in priority_order:
                    optimized_chunks.extend(type_chunks)
            
            logger.debug(f"Optimized chunk order: {len(optimized_chunks)} chunks")
            return optimized_chunks
            
        except Exception as e:
            logger.error(f"Chunk order optimization failed: {e}")
            return chunks

    async def create_embedding_batches(
        self,
        chunks: List[Dict[str, Any]],
        batch_size: int
    ) -> List[List[Dict[str, Any]]]:
        """
        Create optimal batches for embedding generation
        """
        try:
            batches = []
            
            # Create batches while trying to keep similar content together
            current_batch = []
            current_batch_size = 0
            
            for chunk in chunks:
                # Estimate token count (rough approximation)
                estimated_tokens = len(chunk.get('text', '').split()) * 1.3
                
                # Check if adding this chunk would exceed batch size
                if (current_batch_size + estimated_tokens > batch_size * 1000 and 
                    len(current_batch) > 0):
                    
                    batches.append(current_batch)
                    current_batch = [chunk]
                    current_batch_size = estimated_tokens
                else:
                    current_batch.append(chunk)
                    current_batch_size += estimated_tokens
            
            # Add final batch
            if current_batch:
                batches.append(current_batch)
            
            logger.info(f"Created {len(batches)} embedding batches")
            return batches
            
        except Exception as e:
            logger.error(f"Failed to create embedding batches: {e}")
            # Fallback: simple chunking
            return [chunks[i:i + batch_size] for i in range(0, len(chunks), batch_size)]
