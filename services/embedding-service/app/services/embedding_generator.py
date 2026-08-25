"""
Embedding generation service for the Novus platform.

This module provides high-quality text embedding generation using multiple models,
caching strategies, and intelligent fallback mechanisms for optimal performance.
"""

import asyncio
import logging
import pickle
import time
from typing import List, Dict, Any, Optional, Tuple

import numpy as np
import openai
import redis.asyncio as redis
import xxhash
from sentence_transformers import SentenceTransformer
from tenacity import retry, stop_after_attempt, wait_exponential

from ..config import Settings

# Setup logger early
logger = logging.getLogger(__name__)

# Import shared utilities
try:
    # Try importing as installed package (Docker/production)
    from novus_shared import BaseServiceException, ExternalServiceException, PrometheusMetrics
except ImportError:
    # Fallback to relative import for development
    import os
    import sys
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../../shared'))
    from exceptions import BaseServiceException, ExternalServiceException
    from prometheus_metrics import PrometheusMetrics

# Import shared DimensionProjector from llm-service (mounted at /app/llm_service)
try:
    from llm_service.core.dimension_projector import DimensionProjector
except ImportError:
    # Last resort: define a minimal fallback DimensionProjector
    import logging as _logging
    _fallback_logger = _logging.getLogger(__name__)
    _fallback_logger.error("Failed to import DimensionProjector from llm-service - service will not function correctly!")
    # Define minimal stub to prevent import errors
    class DimensionProjector:
        def __init__(self, *args, **kwargs):
            _fallback_logger.error("Using stub DimensionProjector - this should not happen in production!")
        async def initialize(self):
            pass
        def project(self, embedding):
            return embedding

# DimensionProjector import complete

# EmbeddingGenerator class is defined below after removing the broken DimensionProjector fallback
class EmbeddingGenerator:
    """
    Service for generating embeddings using multiple models with fallback support.
    
    Provides intelligent text embedding generation with support for OpenAI models,
    local transformer models, caching, and content-type specific optimizations.
    """
    
    def __init__(self, settings: Settings, metrics: Optional[PrometheusMetrics] = None):
        """
        Initialize the embedding generator.
        
        Args:
            settings: Service configuration settings
            metrics: Optional Prometheus metrics instance
        """
        logger.info("=== Initializing EmbeddingGenerator ===")
        self.settings = settings
        self.metrics = metrics
        self.openai_client = None
        self.local_models: Dict[str, SentenceTransformer] = {}
        self.redis_client = None
        self.dimension_projectors: Dict[str, DimensionProjector] = {}  # Cache projectors by dimension key
        
        # Log configuration details for debugging
        logger.info(f"Primary embedding model: {getattr(settings, 'primary_embedding_model', 'NOT SET')}")
        logger.info(f"Fallback embedding model: {getattr(settings, 'fallback_embedding_model', 'NOT SET')}")
        logger.info(f"OpenAI API key present: {bool(getattr(settings, 'openai_api_key', None))}")
        logger.info(f"OpenAI API URL: {getattr(settings, 'openai_api_url', 'NOT SET')}")
        logger.info(f"OpenAI timeout: {getattr(settings, 'openai_timeout', 'NOT SET')}")
        logger.info(f"OpenAI batch size: {getattr(settings, 'openai_embedding_batch_size', 'NOT SET')}")
        logger.info(f"Enable embedding cache: {getattr(settings, 'enable_embedding_cache', 'NOT SET')}")
        logger.info(f"Enable local fallback: {getattr(settings, 'enable_local_fallback', 'NOT SET')}")
        logger.info(f"Redis URL: {getattr(settings, 'redis_url', 'NOT SET')}")
        logger.info("=== EmbeddingGenerator initialized ===")
        
        # Log OpenAI API key length for debugging (without exposing the key)
        if hasattr(settings, 'openai_api_key') and settings.openai_api_key:
            key_length = len(settings.openai_api_key)
            logger.info(f"OpenAI API key length: {key_length} characters")
            if settings.openai_api_key.startswith('sk-'):
                logger.info("OpenAI API key format appears correct (starts with 'sk-')")
            else:
                logger.warning("OpenAI API key format may be incorrect (does not start with 'sk-')")
        
        # Content type specific configurations
        self.content_type_models = getattr(settings, 'content_type_models', {
            "text": settings.primary_embedding_model,
            "code": settings.primary_embedding_model,
            "table": settings.fallback_embedding_model,
            "title": settings.fallback_embedding_model,
        })
        
        # Performance tracking
        self.model_performance: Dict[str, Dict[str, float]] = {}
        self.cache_hit_rate = 0.0
        self.total_requests = 0
        self.cache_hits = 0

    async def initialize(self):
        """Initialize embedding models and clients"""
        try:
            logger.info("=== Starting EmbeddingGenerator initialization ===")
            
            # Initialize OpenAI client if API key is provided
            if self.settings.openai_api_key:
                logger.info("OpenAI API key found, initializing OpenAI client...")
                
                # Configure OpenAI client for enterprise API
                client_config = {
                    "api_key": self.settings.openai_api_key,
                    "timeout": self.settings.openai_timeout
                }
                logger.info(f"OpenAI timeout setting: {self.settings.openai_timeout}")
                
                # Add enterprise API base URL if available
                if self.settings.openai_api_url:
                    client_config["base_url"] = self.settings.openai_api_url
                    logger.info(f"Using enterprise OpenAI API endpoint: {self.settings.openai_api_url}")
                else:
                    logger.info("Using default OpenAI API endpoint (no custom URL configured)")
                
                logger.info("Creating OpenAI AsyncClient with configuration...")
                self.openai_client = openai.AsyncOpenAI(**client_config)
                logger.info("OpenAI client created successfully - connection will be tested on first use")
                logger.info("OpenAI client initialized with enterprise configuration")
            else:
                logger.warning("No OpenAI API key provided - OpenAI embeddings will not be available")
            
            # Initialize Redis for caching if enabled
            if self.settings.enable_embedding_cache:
                logger.info("Embedding cache enabled, initializing Redis connection...")
                logger.info(f"Redis URL: {self.settings.redis_url}")
                
                self.redis_client = redis.from_url(
                    self.settings.redis_url,
                    encoding="utf-8",
                    decode_responses=False  # Keep binary for embeddings
                )
                
                # Test Redis connection
                logger.info("Testing Redis connection...")
                await self.redis_client.ping()
                logger.info("Redis cache initialized and connection test successful")
            else:
                logger.info("Embedding cache disabled")
            
            # Pre-load local fallback models.
            #
            # Pre-loading is an optimisation, not a requirement: the fallback path loads any
            # missing model on demand. Downloading these weights reaches out to Hugging Face,
            # which fails on networks that inspect TLS or have no egress at all — and when
            # that failure propagated, an unusable *fallback* took down the whole worker even
            # though the primary provider was fine. So warn and carry on.
            if self.settings.enable_local_fallback:
                logger.info("Local fallback enabled, pre-loading fallback models...")
                preload = [self.settings.fallback_embedding_model]
                tertiary = getattr(self.settings, 'tertiary_embedding_model', None)
                if tertiary and tertiary != self.settings.fallback_embedding_model:
                    preload.append(tertiary)

                for model_name in preload:
                    try:
                        await self._load_local_model(model_name)
                        logger.info(f"Fallback model pre-loaded successfully: {model_name}")
                    except Exception as preload_error:
                        logger.warning(
                            f"Could not pre-load fallback model {model_name}: {preload_error}. "
                            "It will be retried on first use; the primary provider is unaffected."
                        )
            else:
                logger.info("Local fallback disabled")
            
            # Initialize dimension projectors for fallback models
            if self.settings.enable_dimension_projection:
                logger.info("Initializing dimension projectors...")
                await self._initialize_projectors()
                logger.info("Dimension projectors initialized successfully")
            
            logger.info("=== EmbeddingGenerator initialization completed successfully ===")
            
        except Exception as e:
            logger.error(f"=== EmbeddingGenerator initialization FAILED ===")
            logger.error(f"Error type: {type(e).__name__}")
            logger.error(f"Error message: {e}")
            logger.error(f"Full error details: {str(e)}")
            
            # Log specific error details for common issues
            if "authentication" in str(e).lower() or "unauthorized" in str(e).lower():
                logger.error("Authentication error - check your OpenAI API key and permissions")
            elif "timeout" in str(e).lower():
                logger.error("Timeout error - check network connectivity and timeout settings")
            elif "base_url" in str(e).lower() or "endpoint" in str(e).lower():
                logger.error("URL/endpoint error - check your OpenAI API URL configuration")
            elif "model" in str(e).lower():
                logger.error("Model error - check if the specified model is available for your account")
                
            raise

    async def generate_embeddings(self, chunks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Generate embeddings for a list of chunks (new format: chunk_id, text, summary, metadata, etc)
        """
        start_time = time.time()
        try:
            if not chunks:
                logger.info("No chunks provided for embedding generation")
                return chunks
                
            logger.info(f"=== Starting embedding generation for {len(chunks)} chunks ===")
            
            # Log configuration for debugging
            await self._log_configuration_debug()
            
            texts = [chunk.get('text', '') for chunk in chunks]
            
            # Log sample chunk for debugging
            if chunks:
                sample_chunk = chunks[0]
                logger.info(f"Sample chunk keys: {list(sample_chunk.keys())}")
                sample_text = sample_chunk.get('text', '')[:200] + "..." if len(sample_chunk.get('text', '')) > 200 else sample_chunk.get('text', '')
                logger.info(f"Sample chunk text: '{sample_text}'")
            
            # Filter out empty texts
            valid_texts = [text for text in texts if text and text.strip()]
            logger.info(f"Valid texts for embedding: {len(valid_texts)}/{len(texts)}")
            
            if not valid_texts:
                logger.warning("No valid texts found for embedding generation")
                return chunks
            
            active_model = self.settings.active_embedding_model()
            logger.info(
                f"Using embedding provider '{self.settings.embedding_provider}' "
                f"with model: {active_model}"
            )
            embeddings = await self._generate_batch_embeddings(
                valid_texts, active_model
            )

            # Add embeddings to chunks
            embedding_idx = 0
            for i, chunk in enumerate(chunks):
                text = chunk.get('text', '')
                if text and text.strip():
                    if embedding_idx < len(embeddings):
                        chunk['embedding'] = embeddings[embedding_idx]
                        chunk['embedding_model'] = active_model
                        chunk['embedding_dimensions'] = len(embeddings[embedding_idx])
                        logger.debug(f"Added embedding to chunk {i}: {len(embeddings[embedding_idx])} dimensions")
                        embedding_idx += 1
                    else:
                        logger.warning(f"No embedding available for chunk {i}")
                else:
                    logger.warning(f"Chunk {i} has empty text, skipping embedding")
            
            total_duration = time.time() - start_time
            logger.info(f"=== Embedding generation completed in {total_duration:.3f}s ===")
            logger.info(f"Successfully processed {embedding_idx} chunks with embeddings")
            
            return chunks
            
        except Exception as e:
            total_duration = time.time() - start_time
            logger.error(f"=== Embedding generation FAILED after {total_duration:.3f}s ===")
            logger.error(f"Error: {e}")
            logger.error(f"Error type: {type(e).__name__}")
            
            # Only fall back to the local model when the configured provider IS local.
            # When provider == "openai", silently switching to local would poison the
            # vector store with embeddings from a different model/space than the
            # query-service uses, so we fail loudly instead.
            if self.settings.embedding_provider == "local" and self.settings.enable_local_fallback:
                logger.info("Attempting local fallback embedding generation...")
                return await self._generate_fallback_embeddings(chunks)
            else:
                logger.error(
                    "Embedding generation failed for provider "
                    f"'{self.settings.embedding_provider}'. Cross-provider fallback is "
                    "disabled to keep ingestion and query embeddings in the same space."
                )
                raise

    async def _initialize_projectors(self):
        """Initialize dimension projectors for local models."""
        try:
            target_dim = self.settings.target_embedding_dimension
            
            # Create projector for fallback model (768d → 1536d)
            fallback_dim = self.settings.embedding_dimensions.get(self.settings.fallback_embedding_model, 768)
            if fallback_dim != target_dim:
                projector_key = f"{fallback_dim}_{target_dim}"
                if projector_key not in self.dimension_projectors:
                    projector = DimensionProjector(
                        input_dim=fallback_dim,
                        output_dim=target_dim,
                        method=self.settings.projection_method,
                        redis_client=self.redis_client,
                        cache_key=self.settings.projection_cache_key
                    )
                    await projector.initialize()
                    self.dimension_projectors[projector_key] = projector
                    logger.info(f"Initialized projector: {fallback_dim}d → {target_dim}d")
            
            # Create projector for tertiary model if needed (384d → 1536d)
            if hasattr(self.settings, 'tertiary_embedding_model'):
                tertiary_dim = self.settings.embedding_dimensions.get(self.settings.tertiary_embedding_model, 384)
                if tertiary_dim != target_dim:
                    projector_key = f"{tertiary_dim}_{target_dim}"
                    if projector_key not in self.dimension_projectors:
                        projector = DimensionProjector(
                            input_dim=tertiary_dim,
                            output_dim=target_dim,
                            method=self.settings.projection_method,
                            redis_client=self.redis_client,
                            cache_key=self.settings.projection_cache_key
                        )
                        await projector.initialize()
                        self.dimension_projectors[projector_key] = projector
                        logger.info(f"Initialized projector: {tertiary_dim}d → {target_dim}d")
            
            logger.info(f"Total projectors initialized: {len(self.dimension_projectors)}")
            
        except Exception as e:
            logger.error(f"Failed to initialize projectors: {e}")
            raise
    
    async def _log_configuration_debug(self):
        """Log current configuration for debugging purposes"""
        try:
            logger.info("=== Configuration Debug Information ===")
            logger.info(f"Primary model: {getattr(self.settings, 'primary_embedding_model', 'NOT SET')}")
            logger.info(f"Fallback model: {getattr(self.settings, 'fallback_embedding_model', 'NOT SET')}")
            logger.info(f"OpenAI client initialized: {self.openai_client is not None}")
            logger.info(f"Redis client initialized: {self.redis_client is not None}")
            logger.info(f"Local models loaded: {list(self.local_models.keys())}")
            logger.info(f"Dimension projectors: {list(self.dimension_projectors.keys())}")
            logger.info(f"Cache enabled: {getattr(self.settings, 'enable_embedding_cache', 'NOT SET')}")
            logger.info(f"Local fallback enabled: {getattr(self.settings, 'enable_local_fallback', 'NOT SET')}")
            logger.info(f"Projection enabled: {getattr(self.settings, 'enable_dimension_projection', 'NOT SET')}")
            logger.info(f"OpenAI batch size: {getattr(self.settings, 'openai_embedding_batch_size', 'NOT SET')}")
            logger.info(f"Local batch size: {getattr(self.settings, 'local_batch_size', 'NOT SET')}")
            logger.info("=== End Configuration Debug ===")
            
        except Exception as e:
            logger.error(f"Error during configuration debug logging: {e}")

    async def _generate_batch_embeddings(self, texts: List[str], model_name: str, content_type: str = "text") -> List[List[float]]:
        """
        Generate embeddings for a batch of texts with dynamic batch sizing and error recovery.
        
        Args:
            texts: List of text strings to embed
            model_name: Model to use for embedding generation
            content_type: Content type for cache optimization
            
        Returns:
            List of embedding vectors
        """
        start_time = time.time()
        try:
            logger.info(f"=== Starting batch embedding generation ===")
            logger.info(f"Input texts count: {len(texts)}")
            logger.info(f"Target model: {model_name}")
            logger.info(f"Content type: {content_type}")
            logger.info(f"Cache enabled: {self.settings.enable_embedding_cache}")
            
            # Check cache first
            cached_embeddings = []
            uncached_texts = []
            uncached_indices = []
            cache_hits = 0
            
            if self.settings.enable_embedding_cache:
                logger.info("Checking cache for existing embeddings...")
                cache_start_time = time.time()
                
                for i, text in enumerate(texts):
                    cache_key = self._get_cache_key(text, model_name, content_type)
                    cached_embedding = await self._get_cached_embedding(cache_key)
                    
                    if cached_embedding is not None:
                        cached_embeddings.append((i, cached_embedding))
                        cache_hits += 1
                        logger.debug(f"Cache HIT for text {i}")
                    else:
                        uncached_texts.append(text)
                        uncached_indices.append(i)
                        logger.debug(f"Cache MISS for text {i}")
                
                cache_duration = time.time() - cache_start_time
                cache_hit_rate = (cache_hits / len(texts)) * 100 if texts else 0
                logger.info(f"Cache check completed in {cache_duration:.3f}s")
                logger.info(f"Cache hits: {cache_hits}/{len(texts)} ({cache_hit_rate:.1f}%)")
                logger.info(f"Texts needing generation: {len(uncached_texts)}")
            else:
                uncached_texts = texts
                uncached_indices = list(range(len(texts)))
                logger.info("Cache disabled - all texts need generation")
            
            # Generate embeddings for uncached texts
            new_embeddings = []
            if uncached_texts:
                logger.info(f"Generating embeddings for {len(uncached_texts)} uncached texts")
                
                # Log sample uncached text for debugging
                if uncached_texts:
                    sample_text = uncached_texts[0][:200] + "..." if len(uncached_texts[0]) > 200 else uncached_texts[0]
                    logger.info(f"Sample uncached text: '{sample_text}'")
                
                generation_start_time = time.time()
                
                if model_name.startswith('text-embedding'):
                    logger.info(f"Using OpenAI API for model: {model_name}")
                    new_embeddings = await self._generate_openai_embeddings(uncached_texts, model_name)
                else:
                    logger.info(f"Using local model: {model_name}")
                    new_embeddings = await self._generate_local_embeddings(uncached_texts, model_name)
                
                generation_duration = time.time() - generation_start_time
                logger.info(f"Embedding generation completed in {generation_duration:.3f}s")
                logger.info(f"Generated {len(new_embeddings)} new embeddings")
                
                if new_embeddings:
                    # Log stats about generated embeddings
                    first_embedding = new_embeddings[0]
                    embedding_dims = len(first_embedding)
                    avg_magnitude = np.mean([np.linalg.norm(emb) for emb in new_embeddings[:5]])  # Sample first 5
                    logger.info(f"New embedding dimensions: {embedding_dims}")
                    logger.info(f"Average magnitude (first 5): {avg_magnitude:.4f}")
                
                # Cache new embeddings
                if self.settings.enable_embedding_cache:
                    logger.info("Caching newly generated embeddings...")
                    cache_store_start = time.time()
                    cached_count = 0
                    
                    for text, embedding in zip(uncached_texts, new_embeddings):
                        try:
                            cache_key = self._get_cache_key(text, model_name, content_type)
                            await self._cache_embedding(cache_key, embedding, content_type)
                            cached_count += 1
                        except Exception as cache_error:
                            logger.warning(f"Failed to cache embedding: {cache_error}")
                    
                    cache_store_duration = time.time() - cache_store_start
                    logger.info(f"Cached {cached_count}/{len(new_embeddings)} embeddings in {cache_store_duration:.3f}s")
            else:
                logger.info("All embeddings found in cache - no generation needed")
            
            # Combine cached and new embeddings
            logger.info("Combining cached and new embeddings...")
            all_embeddings = [None] * len(texts)
            
            # Place cached embeddings
            for idx, embedding in cached_embeddings:
                all_embeddings[idx] = embedding
                logger.debug(f"Placed cached embedding at index {idx}")
            
            # Place new embeddings
            for i, embedding in enumerate(new_embeddings):
                original_idx = uncached_indices[i]
                all_embeddings[original_idx] = embedding
                logger.debug(f"Placed new embedding at index {original_idx}")
            
            # Validate all embeddings are present
            final_embeddings = [emb for emb in all_embeddings if emb is not None]
            
            if len(final_embeddings) != len(texts):
                logger.error(f"Embedding count mismatch: expected {len(texts)}, got {len(final_embeddings)}")
                missing_indices = [i for i, emb in enumerate(all_embeddings) if emb is None]
                logger.error(f"Missing embeddings at indices: {missing_indices}")
            
            total_duration = time.time() - start_time
            logger.info(f"=== Batch embedding generation completed ===")
            logger.info(f"Total embeddings: {len(final_embeddings)}")
            logger.info(f"Total duration: {total_duration:.3f}s")
            logger.info(f"Cache hit rate: {cache_hits}/{len(texts)} ({(cache_hits/len(texts)*100) if texts else 0:.1f}%)")
            
            return final_embeddings
            
        except Exception as e:
            total_duration = time.time() - start_time
            logger.error(f"=== Batch embedding generation FAILED ===")
            logger.error(f"Error after {total_duration:.3f}s: {e}")
            logger.error(f"Error type: {type(e).__name__}")
            logger.error(f"Model: {model_name}")
            logger.error(f"Texts count: {len(texts)}")
            raise

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=4, max=10))
    async def _generate_openai_embeddings(self, texts: List[str], model_name: str) -> List[List[float]]:
        """
        Generate embeddings using OpenAI API with retry logic
        """
        start_time = time.time()
        try:
            logger.info(f"=== Starting OpenAI embedding generation ===")
            logger.info(f"Model: {model_name}")
            logger.info(f"Number of texts: {len(texts)}")
            logger.info(f"Batch size: {self.settings.openai_embedding_batch_size}")
            
            if not self.openai_client:
                logger.error("OpenAI client not initialized - cannot generate embeddings")
                raise ValueError("OpenAI client not initialized")
            
            logger.info("OpenAI client is available, proceeding with embedding generation")
            
            # Dynamic batch sizing based on text length
            avg_text_length = sum(len(t) for t in texts) / len(texts) if texts else 0
            
            # Adjust batch size based on text length to avoid token limits
            if avg_text_length > 2000:
                batch_size = min(self.settings.openai_embedding_batch_size, 50)
                logger.info(f"Large texts detected (avg: {avg_text_length:.0f} chars), reducing batch size to {batch_size}")
            elif avg_text_length > 1000:
                batch_size = min(self.settings.openai_embedding_batch_size, 75)
            else:
                batch_size = self.settings.openai_embedding_batch_size
            
            all_embeddings = []
            failed_indices = []  # Track failed embeddings for retry
            total_batches = (len(texts) + batch_size - 1) // batch_size
            logger.info(f"Processing {total_batches} batches with dynamic size {batch_size}")
            
            for batch_idx in range(0, len(texts), batch_size):
                batch_texts = texts[batch_idx:batch_idx + batch_size]
                current_batch = (batch_idx // batch_size) + 1
                
                logger.info(f"Processing batch {current_batch}/{total_batches} with {len(batch_texts)} texts")
                
                # Log sample text (truncated for privacy)
                if batch_texts:
                    sample_text = batch_texts[0][:100] + "..." if len(batch_texts[0]) > 100 else batch_texts[0]
                    logger.info(f"Sample text from batch: '{sample_text}'")
                
                batch_start_time = time.time()
                
                try:
                    logger.info(f"Making OpenAI API call for batch {current_batch}...")
                    
                    response = await self.openai_client.embeddings.create(
                        model=model_name,
                        input=batch_texts
                    )
                    
                    batch_duration = time.time() - batch_start_time
                    logger.info(f"OpenAI API call completed for batch {current_batch} in {batch_duration:.2f}s")
                    
                    # Validate response
                    if not response or not response.data:
                        logger.error(f"Invalid response from OpenAI API for batch {current_batch}")
                        logger.error(f"Response: {response}")
                        raise ValueError("Invalid response from OpenAI API")
                    
                    logger.info(f"Received {len(response.data)} embeddings in response")
                    
                    # Log usage information
                    if hasattr(response, 'usage') and response.usage:
                        logger.info(f"OpenAI usage for batch {current_batch}: "
                                  f"prompt_tokens={response.usage.prompt_tokens}, "
                                  f"total_tokens={response.usage.total_tokens}")
                    
                    # Extract embeddings and validate
                    batch_embeddings = []
                    for i, data in enumerate(response.data):
                        if not data.embedding:
                            logger.error(f"Empty embedding at index {i} in batch {current_batch}")
                            continue
                        
                        embedding = data.embedding
                        
                        # Validate embedding
                        if len(embedding) == 0:
                            logger.error(f"Zero-length embedding at index {i} in batch {current_batch}")
                            continue
                        
                        # Check for invalid values
                        if any(not np.isfinite(val) for val in embedding):
                            logger.error(f"Invalid values in embedding at index {i} in batch {current_batch}")
                            continue
                        
                        batch_embeddings.append(embedding)
                        
                        # Log embedding stats for first embedding in batch
                        if i == 0:
                            embedding_array = np.array(embedding)
                            logger.info(f"Embedding dimensions: {len(embedding)}")
                            logger.info(f"Embedding magnitude: {np.linalg.norm(embedding_array):.4f}")
                            logger.info(f"Embedding mean: {np.mean(embedding_array):.6f}")
                            logger.info(f"Embedding std: {np.std(embedding_array):.6f}")
                    
                    logger.info(f"Successfully processed {len(batch_embeddings)} embeddings from batch {current_batch}")
                    all_embeddings.extend(batch_embeddings)
                    
                except Exception as batch_error:
                    logger.error(f"Error processing batch {current_batch}: {batch_error}")
                    logger.error(f"Batch error type: {type(batch_error).__name__}")
                    
                    # Log specific error details
                    if hasattr(batch_error, 'response'):
                        logger.error(f"HTTP status: {getattr(batch_error.response, 'status_code', 'N/A')}")
                        logger.error(f"Response headers: {getattr(batch_error.response, 'headers', 'N/A')}")
                        try:
                            error_body = getattr(batch_error.response, 'text', 'N/A')
                            if callable(error_body):
                                error_body = error_body()
                            logger.error(f"Response body: {error_body}")
                        except:
                            logger.error("Could not get response body")
                    
                    # Log OpenAI specific error details
                    if hasattr(batch_error, 'code'):
                        logger.error(f"OpenAI error code: {batch_error.code}")
                    if hasattr(batch_error, 'type'):
                        logger.error(f"OpenAI error type: {batch_error.type}")
                    if hasattr(batch_error, 'param'):
                        logger.error(f"OpenAI error param: {batch_error.param}")
                    
                    # Track failed indices for retry or fallback
                    for i in range(len(batch_texts)):
                        failed_indices.append(batch_idx + i)
                    
                    # Continue processing other batches instead of failing entirely
                    logger.warning(f"Batch {current_batch} failed, will use fallback for {len(batch_texts)} texts")
                    continue
            
            # Check if we have any failed embeddings that need fallback
            if failed_indices:
                # In the strict single-provider model, OpenAI batch failures must NOT be
                # silently backfilled with local/random vectors: doing so mixes embedding
                # spaces within a collection. Fail loudly so retries/alerts kick in and the
                # store stays consistent with what the query-service uses.
                if self.settings.embedding_provider == "openai":
                    raise ExternalServiceException(
                        f"OpenAI embedding generation failed for {len(failed_indices)} "
                        "texts; refusing to backfill with a different embedding model "
                        "(embedding_provider=openai).",
                        service_name="openai",
                    )
                logger.warning(f"Total failed embeddings: {len(failed_indices)}, attempting fallback generation")
                # Generate fallback embeddings for failed texts
                for failed_idx in failed_indices:
                    try:
                        fallback_embedding = await self._generate_fallback_embedding(texts[failed_idx])
                        all_embeddings.insert(failed_idx, fallback_embedding)
                        logger.info(f"Generated fallback embedding for text {failed_idx}")
                    except Exception as fallback_error:
                        logger.error(f"Fallback also failed for text {failed_idx}: {fallback_error}")
                        # Use random normalized vector as last resort
                        emergency_embedding = self._create_random_normalized_embedding(
                            self.settings.target_embedding_dimension
                        )
                        all_embeddings.insert(failed_idx, emergency_embedding)
            
            total_duration = time.time() - start_time
            logger.info(f"=== OpenAI embedding generation completed ===")
            logger.info(f"Total embeddings generated: {len(all_embeddings)}")
            logger.info(f"Total duration: {total_duration:.2f}s")
            logger.info(f"Average per embedding: {total_duration/len(all_embeddings):.3f}s")
            
            return all_embeddings
            
        except Exception as e:
            total_duration = time.time() - start_time
            logger.error(f"=== OpenAI embedding generation FAILED ===")
            logger.error(f"Error after {total_duration:.2f}s: {e}")
            logger.error(f"Error type: {type(e).__name__}")
            logger.error(f"Error details: {str(e)}")
            
            # Log retry information if this is a retry
            if hasattr(e, 'retry_state'):
                logger.error(f"Retry attempt: {e.retry_state.attempt_number}")
                logger.error(f"Next retry in: {e.retry_state.next_action}")
            
            raise

    async def _generate_local_embeddings(self, texts: List[str], model_name: str) -> List[List[float]]:
        """
        Generate embeddings using local SentenceTransformer model
        """
        start_time = time.time()
        try:
            logger.info(f"=== Starting local embedding generation ===")
            logger.info(f"Model: {model_name}")
            logger.info(f"Number of texts: {len(texts)}")
            logger.info(f"Local batch size: {self.settings.local_batch_size}")
            
            # Load model if not already loaded
            if model_name not in self.local_models:
                logger.info(f"Model {model_name} not loaded, loading now...")
                await self._load_local_model(model_name)
            else:
                logger.info(f"Model {model_name} already loaded and ready")
            
            model = self.local_models[model_name]
            
            # Generate embeddings in batches
            batch_size = self.settings.local_batch_size
            all_embeddings = []
            total_batches = (len(texts) + batch_size - 1) // batch_size
            logger.info(f"Processing {total_batches} batches with size {batch_size}")
            
            for batch_idx in range(0, len(texts), batch_size):
                batch_texts = texts[batch_idx:batch_idx + batch_size]
                current_batch = (batch_idx // batch_size) + 1
                
                logger.info(f"Processing local batch {current_batch}/{total_batches} with {len(batch_texts)} texts")
                
                batch_start_time = time.time()
                
                # Run in thread pool to avoid blocking
                batch_embeddings = await asyncio.get_event_loop().run_in_executor(
                    None, model.encode, batch_texts
                )
                
                batch_duration = time.time() - batch_start_time
                logger.info(f"Local batch {current_batch} completed in {batch_duration:.3f}s")
                
                # Convert numpy arrays to lists
                batch_embeddings_list = [emb.tolist() for emb in batch_embeddings]
                all_embeddings.extend(batch_embeddings_list)
                
                # Log stats for first batch
                if current_batch == 1 and batch_embeddings_list:
                    first_embedding = batch_embeddings_list[0]
                    embedding_dims = len(first_embedding)
                    avg_magnitude = np.mean([np.linalg.norm(emb) for emb in batch_embeddings_list[:3]])
                    logger.info(f"Local embedding dimensions: {embedding_dims}")
                    logger.info(f"Average magnitude (first 3): {avg_magnitude:.4f}")
                
                logger.info(f"Generated {len(batch_embeddings_list)} embeddings in batch {current_batch}")

            # Project local embeddings to the shared target dimension so they occupy the
            # SAME space the query-service produces for the local provider. Uses the
            # Redis-backed projector cached in self.dimension_projectors.
            all_embeddings = self._project_to_target_dimension(all_embeddings)

            total_duration = time.time() - start_time
            logger.info(f"=== Local embedding generation completed ===")
            logger.info(f"Total embeddings generated: {len(all_embeddings)}")
            logger.info(f"Total duration: {total_duration:.3f}s")
            logger.info(f"Average per embedding: {total_duration/len(all_embeddings):.4f}s")
            
            return all_embeddings
            
        except Exception as e:
            total_duration = time.time() - start_time
            logger.error(f"=== Local embedding generation FAILED ===")
            logger.error(f"Error after {total_duration:.3f}s: {e}")
            logger.error(f"Error type: {type(e).__name__}")
            logger.error(f"Model: {model_name}")
            logger.error(f"Texts count: {len(texts)}")
            raise

    def _project_to_target_dimension(self, embeddings: List[List[float]]) -> List[List[float]]:
        """Project a list of embeddings to the configured target dimension.

        Uses the shared, Redis-backed projector (self.dimension_projectors) so that a
        given (source_dim -> target_dim) projection matches the one the query-service
        loads from the same Redis cache key. No-op when projection is disabled or the
        source already matches the target dimension.
        """
        if not embeddings:
            return embeddings

        if not getattr(self.settings, "enable_dimension_projection", False):
            return embeddings

        target_dim = self.settings.target_embedding_dimension
        source_dim = len(embeddings[0])
        if source_dim == target_dim:
            return embeddings

        projector_key = f"{source_dim}_{target_dim}"
        projector = self.dimension_projectors.get(projector_key)
        if projector is None:
            logger.warning(
                f"No projector for {projector_key}; using emergency dimension adjustment. "
                "Local ingestion and query embeddings may not match until projectors are initialized."
            )
            projected: List[List[float]] = []
            for emb in embeddings:
                adjusted = self._emergency_dimension_adjustment(np.array(emb, dtype=np.float32), target_dim)
                projected.append(adjusted.tolist() if hasattr(adjusted, "tolist") else list(adjusted))
            return projected

        projected = []
        for emb in embeddings:
            vec = projector.project(np.array(emb, dtype=np.float32))
            projected.append(vec.tolist() if hasattr(vec, "tolist") else list(vec))
        return projected

    async def _load_local_model(self, model_name: str):
        """
        Load a local SentenceTransformer model
        """
        start_time = time.time()
        try:
            logger.info(f"=== Loading local model: {model_name} ===")
            
            if model_name in self.local_models:
                logger.info(f"Model {model_name} already loaded")
                return
            
            logger.info(f"Downloading/loading model from transformers library...")
            
            # Load model in thread pool
            model = await asyncio.get_event_loop().run_in_executor(
                None,
                SentenceTransformer,
                model_name
            )
            
            load_duration = time.time() - start_time
            self.local_models[model_name] = model
            
            # Test the model with a sample input
            logger.info("Testing loaded model...")
            test_start = time.time()
            test_embedding = model.encode(["test embedding"])
            test_duration = time.time() - test_start
            
            logger.info(f"Model {model_name} loaded successfully in {load_duration:.2f}s")
            logger.info(f"Test embedding generated in {test_duration:.3f}s")
            logger.info(f"Model output dimensions: {len(test_embedding[0])}")
            logger.info(f"Total loaded models: {list(self.local_models.keys())}")
            
        except Exception as e:
            load_duration = time.time() - start_time
            logger.error(f"Failed to load local model {model_name} after {load_duration:.2f}s: {e}")
            logger.error(f"Error type: {type(e).__name__}")
            raise

    async def get_performance_summary(self) -> Dict[str, Any]:
        """
        Get comprehensive performance summary for debugging
        """
        try:
            logger.info("=== Generating Performance Summary ===")
            
            summary = {
                "timestamp": time.time(),
                "configuration": {
                    "primary_model": getattr(self.settings, 'primary_embedding_model', 'NOT SET'),
                    "fallback_model": getattr(self.settings, 'fallback_embedding_model', 'NOT SET'),
                    "cache_enabled": getattr(self.settings, 'enable_embedding_cache', False),
                    "local_fallback_enabled": getattr(self.settings, 'enable_local_fallback', False),
                    "openai_batch_size": getattr(self.settings, 'openai_embedding_batch_size', 'NOT SET'),
                    "local_batch_size": getattr(self.settings, 'local_batch_size', 'NOT SET'),
                },
                "client_status": {
                    "openai_client_initialized": self.openai_client is not None,
                    "redis_client_initialized": self.redis_client is not None,
                    "local_models_loaded": list(self.local_models.keys()),
                    "local_models_count": len(self.local_models),
                },
                "performance_metrics": {
                    "cache_hit_rate": getattr(self, 'cache_hit_rate', 0.0),
                    "total_requests": getattr(self, 'total_requests', 0),
                    "cache_hits": getattr(self, 'cache_hits', 0),
                },
                "model_performance": getattr(self, 'model_performance', {}),
            }
            
            # Test OpenAI connectivity if available
            if self.openai_client:
                try:
                    test_start = time.time()
                    test_response = await self.openai_client.embeddings.create(
                        model=self.settings.primary_embedding_model,
                        input=["performance test"]
                    )
                    test_duration = time.time() - test_start
                    
                    summary["openai_connectivity"] = {
                        "status": "SUCCESS",
                        "test_duration": test_duration,
                        "response_dimensions": len(test_response.data[0].embedding),
                        "usage": {
                            "prompt_tokens": test_response.usage.prompt_tokens,
                            "total_tokens": test_response.usage.total_tokens,
                        } if hasattr(test_response, 'usage') and test_response.usage else None
                    }
                    
                except Exception as test_error:
                    summary["openai_connectivity"] = {
                        "status": "FAILED",
                        "error": str(test_error),
                        "error_type": type(test_error).__name__
                    }
            else:
                summary["openai_connectivity"] = {"status": "NOT_INITIALIZED"}
            
            # Test Redis connectivity if available
            if self.redis_client:
                try:
                    redis_start = time.time()
                    await self.redis_client.ping()
                    redis_duration = time.time() - redis_start
                    
                    summary["redis_connectivity"] = {
                        "status": "SUCCESS",
                        "ping_duration": redis_duration
                    }
                except Exception as redis_error:
                    summary["redis_connectivity"] = {
                        "status": "FAILED",
                        "error": str(redis_error),
                        "error_type": type(redis_error).__name__
                    }
            else:
                summary["redis_connectivity"] = {"status": "NOT_INITIALIZED"}
            
            logger.info("Performance summary generated successfully")
            return summary
            
        except Exception as e:
            logger.error(f"Failed to generate performance summary: {e}")
            return {"error": str(e), "error_type": type(e).__name__}

    async def _generate_fallback_embeddings(self, chunks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Generate embeddings using fallback model
        """
        try:
            logger.warning("Using fallback embedding model")
            
            texts = [chunk.get('text', '') for chunk in chunks]
            embeddings = await self._generate_local_embeddings(
                texts, self.settings.fallback_embedding_model
            )
            
            # Add embeddings to chunks
            for i, chunk in enumerate(chunks):
                if i < len(embeddings):
                    chunk['embedding'] = embeddings[i]
                    chunk['embedding_model'] = self.settings.fallback_embedding_model
                    chunk['embedding_dimensions'] = len(embeddings[i])
            
            return chunks
            
        except Exception as e:
            logger.error(f"Fallback embedding generation failed: {e}")
            return chunks  # Return chunks without embeddings

    def _get_cache_key(self, text: str, model_name: str, content_type: str = "text") -> str:
        """
        Generate cache key for text and model combination using xxHash for speed.
        
        Args:
            text: Input text
            model_name: Model name
            content_type: Content type for TTL optimization
            
        Returns:
            Cache key string
        """
        # Use xxHash (much faster than MD5, ~10x speed improvement)
        text_hash = xxhash.xxh64(text.encode()).hexdigest()
        # Include cache version for invalidation on model updates
        cache_version = "v2"  # Increment when changing embedding logic
        return f"embedding:{cache_version}:{model_name}:{content_type}:{text_hash}"

    async def _get_cached_embedding(self, cache_key: str) -> Optional[List[float]]:
        """
        Get cached embedding from Redis
        """
        try:
            if not self.redis_client:
                return None
            
            cached_data = await self.redis_client.get(cache_key)
            if cached_data:
                # Deserialize numpy array
                embedding_array = np.frombuffer(cached_data, dtype=np.float32)
                return embedding_array.tolist()
            
            return None
            
        except Exception as e:
            logger.warning(f"Failed to get cached embedding: {e}")
            return None

    async def _cache_embedding(self, cache_key: str, embedding: List[float], content_type: str = "text"):
        """
        Cache embedding in Redis with content-type based TTL.
        
        Args:
            cache_key: Cache key
            embedding: Embedding vector
            content_type: Content type for TTL optimization
        """
        try:
            if not self.redis_client:
                return
            
            # Serialize as numpy array for efficient storage
            embedding_array = np.array(embedding, dtype=np.float32)
            embedding_bytes = embedding_array.tobytes()
            
            # Content-type based TTL (technical content cached longer)
            ttl_multipliers = {
                "technical": 2.0,    # 48 hours
                "code": 2.0,         # 48 hours
                "configuration": 1.5, # 36 hours
                "text": 1.0,         # 24 hours (default)
                "summary": 0.5       # 12 hours (changes more frequently)
            }
            
            ttl_multiplier = ttl_multipliers.get(content_type, 1.0)
            ttl = int(self.settings.cache_ttl * ttl_multiplier)
            
            await self.redis_client.setex(
                cache_key,
                ttl,
                embedding_bytes
            )
            
        except Exception as e:
            logger.warning(f"Failed to cache embedding: {e}")

    async def validate_embedding(self, embedding: List[float]) -> bool:
        """
        Validate embedding quality
        """
        try:
            if not embedding:
                return False
            
            # Check for NaN or infinite values
            if any(not np.isfinite(val) for val in embedding):
                return False
            
            # Check embedding magnitude (should not be zero vector)
            magnitude = np.linalg.norm(embedding)
            if magnitude < 1e-6:
                return False
            
            return True
            
        except Exception as e:
            logger.warning(f"Embedding validation failed: {e}")
            return False

    async def embed_texts(self, texts: List[str], content_type: str = "text") -> List[List[float]]:
        """
        Enhanced embedding generation with content-type awareness and optimization
        """
        try:
            if not texts:
                return []
            
            logger.info(f"Generating {content_type} embeddings for {len(texts)} texts")
            
            # Choose optimal model based on content type
            model_name = self._select_optimal_model(content_type)
            
            # Pre-process texts based on content type
            processed_texts = self._preprocess_texts(texts, content_type)
            
            # Generate embeddings with enhanced batching
            embeddings = await self._generate_batch_embeddings(processed_texts, model_name)
            
            # Post-process embeddings
            validated_embeddings = []
            for i, embedding in enumerate(embeddings):
                if await self.validate_embedding(embedding):
                    validated_embeddings.append(embedding)
                else:
                    logger.warning(f"Invalid embedding for text {i}, generating fallback")
                    # Generate fallback embedding
                    fallback_embedding = await self._generate_fallback_embedding(processed_texts[i])
                    validated_embeddings.append(fallback_embedding)
            
            logger.info(f"Generated {len(validated_embeddings)} validated embeddings")
            return validated_embeddings
            
        except Exception as e:
            logger.error(f"Enhanced embedding generation failed: {e}")
            raise

    def _select_optimal_model(self, content_type: str) -> str:
        """Select optimal embedding model based on content type"""
        model_mapping = {
            "technical": "text-embedding-ada-002",  # Better for technical content
            "structured": "text-embedding-ada-002", # Good for tables/structured data
            "mixed": "text-embedding-ada-002",      # General purpose
            "summary": self.settings.primary_embedding_model,  # Use primary for summaries
            "text": self.settings.primary_embedding_model       # Default
        }
        
        return model_mapping.get(content_type, self.settings.primary_embedding_model)

    def _preprocess_texts(self, texts: List[str], content_type: str) -> List[str]:
        """Preprocess texts based on content type for optimal embedding"""
        processed = []
        
        for text in texts:
            if not text:
                processed.append("")
                continue
                
            # Clean and normalize text
            cleaned_text = text.strip()
            
            if content_type == "technical":
                # Preserve technical formatting and terminology
                cleaned_text = self._preserve_technical_formatting(cleaned_text)
            elif content_type == "structured":
                # Convert structured data to natural language
                cleaned_text = self._structured_to_natural(cleaned_text)
            
            # Truncate if too long (preserve important parts)
            if len(cleaned_text) > 8000:  # Conservative limit for embeddings
                cleaned_text = self._smart_truncate(cleaned_text, content_type)
            
            processed.append(cleaned_text)
        
        return processed

    def _preserve_technical_formatting(self, text: str) -> str:
        """Preserve technical formatting that's important for embeddings"""
        # Preserve command structures, configuration formats, etc.
        import re
        
        # Preserve code blocks
        text = re.sub(r'```(\w+)?\n(.*?)\n```', r'[CODE:\1] \2 [/CODE]', text, flags=re.DOTALL)
        
        # Preserve technical identifiers (IP addresses, protocols, etc.)
        text = re.sub(r'\b(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})\b', r'[IP:\1]', text)
        
        return text

    def _structured_to_natural(self, text: str) -> str:
        """Convert structured data to more natural language for better embeddings"""
        # Convert table-like structures to sentences
        import re
        
        # Convert pipe-separated tables to sentences
        if '|' in text and text.count('\n') > 2:
            lines = text.split('\n')
            natural_text = []
            for line in lines:
                if '|' in line:
                    parts = [part.strip() for part in line.split('|') if part.strip()]
                    if len(parts) >= 2:
                        natural_text.append(f"{parts[0]} is {' '.join(parts[1:])}")
                else:
                    natural_text.append(line)
            return ' '.join(natural_text)
        
        return text

    def _smart_truncate(self, text: str, content_type: str) -> str:
        """Smart truncation that preserves important content"""
        if len(text) <= 8000:
            return text
        
        if content_type in ["technical", "structured"]:
            # For technical content, prefer beginning and end
            return text[:4000] + "\n[... content truncated ...]\n" + text[-3000:]
        else:
            # For general text, prefer beginning
            return text[:7500] + "\n[... content truncated ...]"

    async def _generate_fallback_embedding(self, text: str) -> List[float]:
        """
        Generate fallback embedding using local model with dimension projection.
        
        Tries multiple fallback levels:
        1. Primary fallback model (all-mpnet-base-v2, 768d) → project to 1536d
        2. Tertiary fallback model (all-MiniLM-L6-v2, 384d) → project to 1536d
        3. Random normalized vector (better than zeros for similarity search)
        
        Args:
            text: Input text
            
        Returns:
            Embedding vector of target dimension (1536d)
        """
        target_dim = self.settings.target_embedding_dimension
        
        try:
            if not self.settings.enable_local_fallback:
                logger.warning("Local fallback disabled, using random normalized vector")
                return self._create_random_normalized_embedding(target_dim)
            
            # Try primary fallback model
            try:
                logger.info(f"Attempting primary fallback: {self.settings.fallback_embedding_model}")
                fallback_model = self.local_models.get(self.settings.fallback_embedding_model)
                
                if not fallback_model:
                    await self._load_local_model(self.settings.fallback_embedding_model)
                    fallback_model = self.local_models.get(self.settings.fallback_embedding_model)
                
                if fallback_model:
                    # Generate embedding
                    embedding = fallback_model.encode([text])[0]
                    embedding_dim = len(embedding)
                    logger.info(f"Generated fallback embedding: {embedding_dim}d")
                    
                    # Project to target dimension if needed
                    if embedding_dim != target_dim and self.settings.enable_dimension_projection:
                        projector_key = f"{embedding_dim}_{target_dim}"
                        projector = self.dimension_projectors.get(projector_key)
                        
                        if projector:
                            embedding = projector.project(embedding)
                            logger.info(f"Projected embedding: {embedding_dim}d → {target_dim}d")
                        else:
                            logger.warning(f"No projector found for {projector_key}, using emergency projection")
                            embedding = self._emergency_dimension_adjustment(embedding, target_dim)
                    
                    # Convert to list and validate
                    embedding_list = embedding.tolist() if hasattr(embedding, 'tolist') else list(embedding)
                    
                    if await self.validate_embedding(embedding_list):
                        logger.info("Primary fallback embedding validation: SUCCESS")
                        return embedding_list
                    else:
                        logger.warning("Primary fallback embedding validation: FAILED")
                        
            except Exception as fallback_error:
                logger.error(f"Primary fallback failed: {fallback_error}")
            
            # Try tertiary fallback model if available
            if hasattr(self.settings, 'tertiary_embedding_model'):
                try:
                    logger.info(f"Attempting tertiary fallback: {self.settings.tertiary_embedding_model}")
                    tertiary_model = self.local_models.get(self.settings.tertiary_embedding_model)
                    
                    if not tertiary_model:
                        await self._load_local_model(self.settings.tertiary_embedding_model)
                        tertiary_model = self.local_models.get(self.settings.tertiary_embedding_model)
                    
                    if tertiary_model:
                        embedding = tertiary_model.encode([text])[0]
                        embedding_dim = len(embedding)
                        logger.info(f"Generated tertiary embedding: {embedding_dim}d")
                        
                        # Project to target dimension
                        if embedding_dim != target_dim and self.settings.enable_dimension_projection:
                            projector_key = f"{embedding_dim}_{target_dim}"
                            projector = self.dimension_projectors.get(projector_key)
                            
                            if projector:
                                embedding = projector.project(embedding)
                                logger.info(f"Projected embedding: {embedding_dim}d → {target_dim}d")
                            else:
                                embedding = self._emergency_dimension_adjustment(embedding, target_dim)
                        
                        embedding_list = embedding.tolist() if hasattr(embedding, 'tolist') else list(embedding)
                        
                        if await self.validate_embedding(embedding_list):
                            logger.info("Tertiary fallback embedding validation: SUCCESS")
                            return embedding_list
                            
                except Exception as tertiary_error:
                    logger.error(f"Tertiary fallback failed: {tertiary_error}")
            
            # Final fallback: random normalized vector (better than zeros)
            logger.warning("All fallback attempts failed, using random normalized vector")
            return self._create_random_normalized_embedding(target_dim)
            
        except Exception as e:
            logger.error(f"Fallback embedding generation completely failed: {e}")
            return self._create_random_normalized_embedding(target_dim)
    
    def _emergency_dimension_adjustment(self, embedding: np.ndarray, target_dim: int) -> np.ndarray:
        """Emergency dimension adjustment when projector is not available."""
        current_dim = len(embedding)
        
        if current_dim == target_dim:
            return embedding
        
        if target_dim > current_dim:
            # Repeat and truncate
            repeats = (target_dim + current_dim - 1) // current_dim
            adjusted = np.tile(embedding, repeats)[:target_dim]
        else:
            # Truncate
            adjusted = embedding[:target_dim]
        
        # Normalize
        norm = np.linalg.norm(adjusted)
        if norm > 0:
            adjusted = adjusted / norm
        
        return adjusted
    
    def _create_random_normalized_embedding(self, dimension: int) -> List[float]:
        """
        Create a random normalized embedding vector.
        
        This is better than a zero vector for semantic search as it:
        - Maintains proper magnitude (unit length)
        - Provides neutral similarity scores (~0.0) with other vectors
        - Doesn't break retrieval systems that assume non-zero vectors
        
        Args:
            dimension: Target embedding dimension
            
        Returns:
            Random normalized vector of specified dimension
        """
        # Generate random vector from standard normal distribution
        random_vector = np.random.randn(dimension).astype(np.float32)
        
        # Normalize to unit length
        norm = np.linalg.norm(random_vector)
        normalized_vector = random_vector / max(norm, 1e-8)
        
        logger.warning(f"Generated random normalized {dimension}d vector as emergency fallback")
        return normalized_vector.tolist()

    async def rerank_by_relevance(self, 
                                query: str, 
                                results: List[Dict[str, Any]], 
                                top_k: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        Enhanced reranking using cross-encoder for better relevance scoring
        """
        try:
            if not results or len(results) <= 1:
                return results
            
            logger.info(f"Reranking {len(results)} results for query relevance")
            
            # Extract texts for reranking
            texts = []
            for result in results:
                # Combine multiple text fields for better reranking
                text_parts = []
                
                if 'text' in result:
                    text_parts.append(result['text'])
                if 'summary' in result:
                    text_parts.append(f"Summary: {result['summary']}")
                if 'metadata' in result and 'title' in result['metadata']:
                    text_parts.append(f"Title: {result['metadata']['title']}")
                
                combined_text = ' '.join(text_parts)
                texts.append(combined_text[:2000])  # Limit for cross-encoder
            
            # Get reranking scores
            scores = await self._compute_rerank_scores(query, texts)
            
            # Combine with existing scores if available
            for i, result in enumerate(results):
                if i < len(scores):
                    original_score = result.get('score', 0.0)
                    rerank_score = scores[i]
                    
                    # Weighted combination of scores
                    combined_score = (0.6 * rerank_score) + (0.4 * original_score)
                    result['score'] = combined_score
                    result['rerank_score'] = rerank_score
                    result['original_score'] = original_score
            
            # Sort by combined score
            reranked_results = sorted(results, key=lambda x: x.get('score', 0), reverse=True)
            
            # Apply top_k limit if specified
            if top_k:
                reranked_results = reranked_results[:top_k]
            
            logger.info(f"Reranking completed, returning top {len(reranked_results)} results")
            return reranked_results
            
        except Exception as e:
            logger.error(f"Reranking failed: {e}")
            # Return original results if reranking fails
            return results[:top_k] if top_k else results

    async def _compute_rerank_scores(self, query: str, texts: List[str]) -> List[float]:
        """Compute reranking scores using cross-encoder model"""
        try:
            # Try to use a cross-encoder model for reranking
            if hasattr(self, '_rerank_model') and self._rerank_model:
                model = self._rerank_model
            else:
                # Load cross-encoder model on demand
                from sentence_transformers import CrossEncoder
                model_name = getattr(self.settings, 'rerank_model', 'cross-encoder/ms-marco-MiniLM-L-6-v2')
                model = CrossEncoder(model_name)
                self._rerank_model = model
            
            # Prepare query-text pairs
            pairs = [[query, text] for text in texts]
            
            # Get scores
            scores = model.predict(pairs)
            
            # Normalize scores to 0-1 range
            if len(scores) > 1:
                min_score, max_score = min(scores), max(scores)
                if max_score > min_score:
                    scores = [(score - min_score) / (max_score - min_score) for score in scores]
            
            return scores.tolist() if hasattr(scores, 'tolist') else list(scores)
            
        except Exception as e:
            logger.warning(f"Cross-encoder reranking failed: {e}, using similarity fallback")
            return await self._similarity_rerank_fallback(query, texts)

    async def _similarity_rerank_fallback(self, query: str, texts: List[str]) -> List[float]:
        """Fallback reranking using embedding similarity"""
        try:
            # Generate embeddings for query and texts
            query_embedding = await self._generate_batch_embeddings([query], self.settings.primary_embedding_model)
            text_embeddings = await self._generate_batch_embeddings(texts, self.settings.primary_embedding_model)
            
            if not query_embedding or not text_embeddings:
                return [0.5] * len(texts)  # Neutral scores
            
            query_vec = np.array(query_embedding[0])
            
            # Calculate cosine similarities
            similarities = []
            for text_embedding in text_embeddings:
                text_vec = np.array(text_embedding)
                similarity = np.dot(query_vec, text_vec) / (np.linalg.norm(query_vec) * np.linalg.norm(text_vec))
                similarities.append(max(0, similarity))  # Ensure non-negative
            
            return similarities
            
        except Exception as e:
            logger.error(f"Similarity fallback reranking failed: {e}")
            return [0.5] * len(texts)  # Return neutral scores

    async def compute_similarities(self, query_embedding: List[float], candidate_embeddings: List[List[float]]) -> List[float]:
        """Compute cosine similarities between query and candidate embeddings"""
        try:
            if not query_embedding or not candidate_embeddings:
                return []
            
            query_vec = np.array(query_embedding)
            similarities = []
            
            for candidate_embedding in candidate_embeddings:
                candidate_vec = np.array(candidate_embedding)
                
                # Compute cosine similarity
                dot_product = np.dot(query_vec, candidate_vec)
                query_norm = np.linalg.norm(query_vec)
                candidate_norm = np.linalg.norm(candidate_vec)
                
                if query_norm > 0 and candidate_norm > 0:
                    similarity = dot_product / (query_norm * candidate_norm)
                    similarities.append(max(0, similarity))  # Ensure non-negative
                else:
                    similarities.append(0.0)
            
            return similarities
            
        except Exception as e:
            logger.error(f"Similarity computation failed: {e}")
            return [0.0] * len(candidate_embeddings)
