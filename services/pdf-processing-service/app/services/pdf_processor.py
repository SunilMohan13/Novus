"""
Optimized PDF processor with enhanced performance, parallel processing, and clean architecture.

This module provides a completely refactored PDF processing pipeline with:
- Intelligent parallel processing for large PDFs
- Optimized chunking strategies
- Enhanced error handling and recovery
- Comprehensive logging with correlation IDs
- Memory-efficient processing
- Robust DocLing integration
"""

import asyncio
import logging
import hashlib
import time
import os
import tempfile
import uuid
from typing import List, Dict, Any, Optional, Tuple, AsyncGenerator
from datetime import datetime, timezone
from dataclasses import dataclass, field
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
import concurrent.futures
import multiprocessing as mp
from contextlib import asynccontextmanager
import warnings

import fitz  # PyMuPDF
import numpy as np
from PIL import Image
from transformers import AutoTokenizer
from transformers.utils import logging as hf_logging

from ..config import OptimizedSettings as Settings
from ..monitoring import (
    record_docling_stage_duration, record_processing_speed,
    record_chunk_generation_speed, set_worker_utilization, update_memory_usage,
    record_deduplication_metrics, record_token_processing_rate
)

# Suppress noisy warnings
hf_logging.set_verbosity_error()
warnings.filterwarnings("ignore", message=r".*Token indices sequence length is longer.*")

logger = logging.getLogger(__name__)


@dataclass
class ProcessingContext:
    """Enhanced processing context with correlation tracking"""
    event_id: str
    tenant_id: str
    correlation_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    start_time: float = field(default_factory=time.time)
    metadata: Dict[str, Any] = field(default_factory=dict)
    stage_timers: Dict[str, float] = field(default_factory=dict)
    
    def log_info(self, message: str, **kwargs):
        """Log with correlation context"""
        logger.info(f"[{self.correlation_id}] {message}", extra=kwargs)
    
    def log_error(self, message: str, **kwargs):
        """Log error with correlation context"""
        logger.error(f"[{self.correlation_id}] {message}", extra=kwargs)
    
    def log_debug(self, message: str, **kwargs):
        """Log debug with correlation context"""
        logger.debug(f"[{self.correlation_id}] {message}", extra=kwargs)


@dataclass
class ChunkingStrategy:
    """Intelligent chunking strategy based on PDF characteristics"""
    pages_per_chunk: int
    max_tokens_per_chunk: int
    overlap_tokens: int
    use_parallel: bool
    worker_count: int
    
    @classmethod
    def determine_strategy(cls, page_count: int, file_size_mb: float, settings: Settings) -> 'ChunkingStrategy':
        """Determine optimal chunking strategy based on PDF characteristics"""
        
        # Base strategy
        pages_per_chunk = settings.docling_pages_per_chunk
        max_tokens = settings.docling_max_tokens
        overlap = settings.docling_overlap_tokens
        
        # Adjust based on PDF size
        if page_count > 200:
            # Very large PDF - use larger chunks to reduce overhead
            pages_per_chunk = min(120, pages_per_chunk * 2)
            max_tokens = min(2000, max_tokens * 1.5)
        elif page_count < 20:
            # Small PDF - use smaller chunks for better granularity
            pages_per_chunk = max(10, pages_per_chunk // 2)
            max_tokens = max(800, max_tokens * 0.8)
        
        # Determine parallelization - more aggressive for large PDFs
        use_parallel = (
            page_count >= 10 and  # Reduced threshold from 15 to 10
            file_size_mb >= 1.0 and  # Reduced threshold from 3.0 to 1.0
            settings.enable_parallel_processing and
            not settings.enable_ocr  # Disable parallel if OCR is enabled
        )
        
        # Auto-detect optimal worker count
        if settings.docling_process_workers == 0:
            # Auto-detect based on system resources and PDF size
            optimal_workers = min(
                max(2, os.cpu_count() // 2),  # Use half of available CPUs, minimum 2
                max(1, page_count // pages_per_chunk),  # One worker per chunk
                6  # Maximum 6 workers to avoid resource exhaustion
            )
        else:
            optimal_workers = settings.docling_process_workers
            
        worker_count = optimal_workers if use_parallel else 1
        
        return cls(
            pages_per_chunk=int(pages_per_chunk),
            max_tokens_per_chunk=int(max_tokens),
            overlap_tokens=int(overlap),
            use_parallel=use_parallel,
            worker_count=worker_count
        )


class OptimizedDoclingWorker:
    """Optimized worker for DocLing processing with enhanced error handling"""
    
    @staticmethod
    def process_chunk(args: Tuple[str, str, Dict[str, Any], str]) -> List[Tuple[str, int, str, Dict[str, Any], str]]:
        """
        Process a PDF chunk with DocLing - optimized worker function
        
        Args:
            args: (pdf_path, event_id, config, correlation_id)
            
        Returns:
            List of processed chunks: (chunk_id, sub_index, text, metadata, pdf_path)
        """
        pdf_path, event_id, config, correlation_id = args
        
        # Set up logging context
        worker_logger = logging.getLogger(f"{__name__}.worker")
        
        def log_with_context(level, message, **kwargs):
            getattr(worker_logger, level)(f"[{correlation_id}] {message}", **kwargs)
        
        try:
            log_with_context("info", f"Starting DocLing processing for {pdf_path}")
            
            # Validate input file
            if not os.path.exists(pdf_path):
                raise FileNotFoundError(f"PDF file not found: {pdf_path}")
            
            # Set optimal environment variables for this worker
            torch_threads = max(1, min(4, config.get("torch_num_threads", 2)))  # Limit threads per worker
            os.environ.setdefault("OMP_NUM_THREADS", str(torch_threads))
            os.environ.setdefault("MKL_NUM_THREADS", str(torch_threads))
            os.environ.setdefault("TOKENIZERS_PARALLELISM", "false")  # Avoid warnings in multiprocessing
            
            # Optimize for CPU processing
            os.environ.setdefault("PYTORCH_ENABLE_MPS_FALLBACK", "1")
            os.environ.setdefault("TRANSFORMERS_OFFLINE", "0")  # Allow model downloads if needed
            
            # Set model cache directory to avoid re-downloads
            cache_dir = "/tmp/model_cache"
            easyocr_cache = "/tmp/model_cache/easyocr"
            os.makedirs(cache_dir, exist_ok=True)
            os.makedirs(easyocr_cache, exist_ok=True)
            os.environ.setdefault("TRANSFORMERS_CACHE", cache_dir)
            os.environ.setdefault("HF_HOME", cache_dir)
            os.environ.setdefault("EASYOCR_MODULE_PATH", easyocr_cache)
            
            # Import DocLing components (inside worker to avoid serialization issues)
            from langchain_docling import DoclingLoader
            from docling.chunking import HybridChunker
            from langchain_docling.loader import ExportType
            from docling.document_converter import DocumentConverter, PdfFormatOption
            from docling.datamodel.pipeline_options import PdfPipelineOptions
            from docling.datamodel.base_models import InputFormat
            import fcntl
            import time
            
            # Initialize tokenizer with robust locking to prevent concurrent downloads
            tokenizer_lock_file = f"{cache_dir}/tokenizer.lock"
            max_retries = 3
            retry_count = 0
            
            while retry_count < max_retries:
                try:
                    with open(tokenizer_lock_file, 'w') as lock_file:
                        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                        tokenizer = AutoTokenizer.from_pretrained("BAAI/bge-base-en-v1.5")
                        break
                except (IOError, BlockingIOError):
                    # Another process is downloading, wait and retry
                    retry_count += 1
                    wait_time = min(10 * retry_count, 30)  # Progressive backoff
                    log_with_context("info", f"Waiting {wait_time}s for model download (attempt {retry_count}/{max_retries})")
                    time.sleep(wait_time)
                    
                    if retry_count == max_retries:
                        # Final attempt without lock
                        tokenizer = AutoTokenizer.from_pretrained("BAAI/bge-base-en-v1.5")
            
            # CRITICAL: Create DocumentConverter with OCR DISABLED to prevent EasyOCR loading
            log_with_context("info", "Creating DocumentConverter with OCR DISABLED")
            pdf_pipeline_options = PdfPipelineOptions(
                do_ocr=False,  # CRITICAL: Disable OCR to save ~2GB RAM and prevent EasyOCR downloads
                do_table_structure=True,  # Keep table extraction
            )
            
            # Create custom DocumentConverter with OCR disabled
            custom_converter = DocumentConverter(
                format_options={
                    InputFormat.PDF: PdfFormatOption(pipeline_options=pdf_pipeline_options)
                }
            )
            log_with_context("info", "DocumentConverter created with OCR DISABLED")
            
            # Create DocLing loader with custom converter (OCR disabled) and chunker
            loader = DoclingLoader(
                file_path=[pdf_path],
                converter=custom_converter,  # Pass our custom converter with OCR disabled
                export_type=ExportType.DOC_CHUNKS,
                chunker=HybridChunker(
                    tokenizer="BAAI/bge-base-en-v1.5",
                    max_tokens=config.get("max_tokens", 1500),
                    overlap_tokens=config.get("overlap_tokens", 200),
                    split_by_title=config.get("split_by_title", True),
                    split_by_page=config.get("split_by_page", False),
                ),
            )
            log_with_context("info", "DoclingLoader created with custom OCR-disabled converter")
            
            # Process chunks
            chunks = loader.load()
            log_with_context("info", f"DocLing processed {len(chunks)} raw chunks")
            
            # Convert to optimized format
            processed_chunks = []
            for i, chunk in enumerate(chunks):
                try:
                    content = chunk.page_content or ""
                    metadata = chunk.metadata or {}
                    
                    # Skip empty or too-short chunks
                    if len(content.strip()) < config.get("min_text_length", 50):
                        continue
                    
                    # Apply intelligent text splitting if needed
                    sub_chunks = OptimizedDoclingWorker._intelligent_text_split(
                        content, 
                        config.get("max_tokens", 1500),
                        tokenizer
                    )
                    
                    for sub_index, sub_text in enumerate(sub_chunks):
                        if not sub_text.strip():
                            continue
                        
                        # Generate stable chunk ID
                        chunk_id = hashlib.sha256(
                            f"{event_id}_{i}_{sub_index}_{sub_text[:100]}".encode()
                        ).hexdigest()[:16]
                        
                        # Enhanced metadata
                        chunk_metadata = {
                            "chunk_type": metadata.get("chunk_type", "section"),
                            "section_title": metadata.get("title", ""),
                            "heading_level": metadata.get("heading_level"),
                            "page_number": metadata.get("page_number"),
                            "source_chunk_index": i,
                            "token_count": len(tokenizer.encode(sub_text, add_special_tokens=False)),
                            "processing_timestamp": datetime.now(timezone.utc).isoformat(),
                        }
                        
                        processed_chunks.append((chunk_id, sub_index, sub_text, chunk_metadata, pdf_path))
                
                except Exception as e:
                    log_with_context("warning", f"Error processing chunk {i}: {e}")
                    continue
            
            log_with_context("info", f"Successfully processed {len(processed_chunks)} chunks")
            return processed_chunks
            
        except Exception as e:
            log_with_context("error", f"DocLing worker failed: {e}")
            return []
    
    @staticmethod
    def _intelligent_text_split(text: str, max_tokens: int, tokenizer) -> List[str]:
        """Intelligent text splitting with sentence and paragraph awareness"""
        if not text:
            return []
        
        # Quick token check
        tokens = tokenizer.encode(text, add_special_tokens=False)
        if len(tokens) <= max_tokens:
            return [text]
        
        # Split by paragraphs first
        paragraphs = text.split('\n\n')
        chunks = []
        current_chunk = ""
        current_tokens = 0
        
        for paragraph in paragraphs:
            paragraph = paragraph.strip()
            if not paragraph:
                continue
            
            para_tokens = tokenizer.encode(paragraph, add_special_tokens=False)
            para_token_count = len(para_tokens)
            
            if current_tokens + para_token_count <= max_tokens:
                current_chunk += ("\n\n" if current_chunk else "") + paragraph
                current_tokens += para_token_count
            else:
                if current_chunk:
                    chunks.append(current_chunk)
                
                # Handle oversized paragraphs
                if para_token_count > max_tokens:
                    # Split by sentences
                    import re
                    sentences = re.split(r'(?<=[.!?])\s+', paragraph)
                    temp_chunk = ""
                    temp_tokens = 0
                    
                    for sentence in sentences:
                        sent_tokens = len(tokenizer.encode(sentence, add_special_tokens=False))
                        
                        if temp_tokens + sent_tokens <= max_tokens:
                            temp_chunk += (" " if temp_chunk else "") + sentence
                            temp_tokens += sent_tokens
                        else:
                            if temp_chunk:
                                chunks.append(temp_chunk)
                            temp_chunk = sentence
                            temp_tokens = sent_tokens
                    
                    current_chunk = temp_chunk
                    current_tokens = temp_tokens
                else:
                    current_chunk = paragraph
                    current_tokens = para_token_count
        
        if current_chunk:
            chunks.append(current_chunk)
        
        return chunks if chunks else [text[:2000]]  # Fallback


class PDFProcessor:
    """
    Optimized PDF processor with intelligent parallel processing and enhanced monitoring
    """
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self._setup_environment()
    
    def _setup_environment(self):
        """Setup optimal environment for PDF processing"""
        # Set thread limits to prevent CPU oversubscription
        torch_threads = self.settings.auto_torch_threads if hasattr(self.settings, 'auto_torch_threads') else max(1, self.settings.torch_num_threads or 2)
        os.environ.setdefault("OMP_NUM_THREADS", str(torch_threads))
        os.environ.setdefault("MKL_NUM_THREADS", str(torch_threads))
        os.environ.setdefault("TOKENIZERS_PARALLELISM", str(self.settings.tokenizers_parallelism).lower())
        
        # Set torch threads if available
        try:
            import torch
            # Use auto-detected value or fall back to 2
            torch_threads = self.settings.auto_torch_threads if hasattr(self.settings, 'auto_torch_threads') else max(1, self.settings.torch_num_threads or 2)
            torch.set_num_threads(torch_threads)
        except ImportError:
            pass
    
    async def initialize(self):
        """Initialize processor with cleanup and validation"""
        try:
            logger.info("Initializing optimized PDF processor")
            
            # Clean up any stale resources
            await self._cleanup_stale_resources()
            
            # Validate dependencies
            await self._validate_dependencies()
            
            logger.info("Optimized PDF processor initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize optimized PDF processor: {e}")
            raise
    
    async def process_pdf(
        self,
        pdf_content: bytes,
        metadata: Dict[str, Any],
        event_id: str,
        tenant_id: str
    ) -> List[Dict[str, Any]]:
        """
        Process PDF with intelligent optimization and comprehensive monitoring
        """
        context = ProcessingContext(event_id=event_id, tenant_id=tenant_id, metadata=metadata)
        
        # Use the global metrics instance to avoid duplication
        from ..monitoring import get_metrics
        metrics = get_metrics()
        
        # Manual session tracking
        import time
        session_start = time.time()
        
        try:
            context.log_info(f"Starting optimized PDF processing ({len(pdf_content)} bytes)")
            
            # Stage 1: PDF Analysis and Strategy Determination
            metrics.start_stage("pdf_analysis")
            strategy = await self._analyze_and_plan(pdf_content, context)
            analysis_duration = metrics.end_stage("pdf_analysis")
            
            context.log_info(f"Processing strategy: {strategy.pages_per_chunk} pages/chunk, "
                            f"{strategy.worker_count} workers, parallel={strategy.use_parallel}")
            
            # Stage 2: PDF Preparation and Chunking
            metrics.start_stage("pdf_preparation")
            pdf_chunks = await self._prepare_pdf_chunks(pdf_content, strategy, context)
            prep_duration = metrics.end_stage("pdf_preparation")
            
            # Stage 3: Parallel DocLing Processing
            metrics.start_stage("docling_processing")
            raw_chunks = await self._process_chunks_parallel(pdf_chunks, strategy, context)
            processing_duration = metrics.end_stage("docling_processing")
            
            # Stage 4: Post-processing and Optimization
            metrics.start_stage("post_processing")
            final_chunks = await self._post_process_chunks(raw_chunks, metadata, context)
            post_duration = metrics.end_stage("post_processing")
            
            # Record comprehensive metrics
            total_pages = sum(chunk.get("page_count", 0) for chunk in pdf_chunks)
            total_tokens = sum(chunk.get("token_count", 0) for chunk in final_chunks)
            
            metrics.record_processing_results(
                pages=total_pages,
                chunks_before=len(raw_chunks),
                chunks_after=len(final_chunks),
                workers_used=strategy.worker_count,
                total_tokens=total_tokens
            )
            
            context.log_info(f"Processing completed: {total_pages} pages → {len(final_chunks)} chunks "
                            f"(analysis: {analysis_duration:.2f}s, prep: {prep_duration:.2f}s, "
                            f"processing: {processing_duration:.2f}s, post: {post_duration:.2f}s)")
            
            return final_chunks
                
        except Exception as e:
            context.log_error(f"PDF processing failed: {e}")
            # Record error metrics
            if 'metrics' in locals():
                metrics.requests_total.labels(
                    tenant_id=tenant_id,
                    status="error",
                    processing_mode="optimized"
                ).inc()
            raise
        finally:
            # Cleanup temporary resources
            if 'pdf_chunks' in locals():
                await self._cleanup_temp_files([chunk["path"] for chunk in pdf_chunks])
            
            # Record session metrics
            if 'session_start' in locals() and 'metrics' in locals():
                total_duration = time.time() - session_start
                metrics.processing_duration.labels(
                    tenant_id=tenant_id,
                    processing_mode="optimized",
                    pdf_size_category="medium"
                ).observe(total_duration)
    
    async def _analyze_and_plan(self, pdf_content: bytes, context: ProcessingContext) -> ChunkingStrategy:
        """Analyze PDF and determine optimal processing strategy"""
        try:
            # Create temporary file for analysis
            with tempfile.NamedTemporaryFile(delete=False, suffix=".pdf") as tmp_file:
                tmp_file.write(pdf_content)
                tmp_path = tmp_file.name
            
            try:
                # Quick PDF analysis
                doc = fitz.open(tmp_path)
                page_count = doc.page_count
                file_size_mb = len(pdf_content) / (1024 * 1024)
                
                # Sample a few pages to estimate complexity
                complexity_score = await self._estimate_pdf_complexity(doc)
                doc.close()
                
                context.log_info(f"PDF analysis: {page_count} pages, {file_size_mb:.1f}MB, "
                                f"complexity: {complexity_score:.2f}")
                
                # Determine strategy
                strategy = ChunkingStrategy.determine_strategy(page_count, file_size_mb, self.settings)
                
                # Adjust strategy based on complexity
                if complexity_score > 1.5:  # Very high complexity - reduce chunk size but keep parallel
                    strategy.pages_per_chunk = max(15, strategy.pages_per_chunk // 3)
                    strategy.worker_count = min(strategy.worker_count, 2)  # Limit workers but don't disable
                    context.log_info("Adjusted strategy for very high-complexity PDF")
                elif complexity_score > 0.8:  # High complexity - optimize for parallel processing
                    strategy.pages_per_chunk = max(20, strategy.pages_per_chunk // 2)
                    # Keep parallel processing enabled but with smaller chunks
                    context.log_info("Adjusted strategy for high-complexity PDF")
                
                return strategy
                
            finally:
                os.unlink(tmp_path)
                
        except Exception as e:
            context.log_error(f"PDF analysis failed: {e}")
            # Return conservative strategy
            return ChunkingStrategy(
                pages_per_chunk=20,
                max_tokens_per_chunk=1200,
                overlap_tokens=150,
                use_parallel=False,
                worker_count=1
            )
    
    async def _estimate_pdf_complexity(self, doc: fitz.Document) -> float:
        """Estimate PDF complexity based on content analysis"""
        try:
            sample_pages = min(5, doc.page_count)
            total_score = 0.0
            
            for i in range(0, doc.page_count, max(1, doc.page_count // sample_pages)):
                page = doc[i]
                
                # Count different content types
                text_blocks = len(page.get_text_blocks())
                images = len(page.get_images())
                drawings = len(page.get_drawings())
                
                # Calculate complexity score (0-1)
                page_score = min(1.0, (images * 0.3 + drawings * 0.2 + text_blocks * 0.01))
                total_score += page_score
            
            return total_score / sample_pages
            
        except Exception:
            return 0.5  # Default moderate complexity
    
    async def _prepare_pdf_chunks(
        self, 
        pdf_content: bytes, 
        strategy: ChunkingStrategy, 
        context: ProcessingContext
    ) -> List[Dict[str, Any]]:
        """Prepare PDF chunks for processing"""
        
        # Save main PDF
        with tempfile.NamedTemporaryFile(delete=False, suffix=".pdf") as tmp_file:
            tmp_file.write(pdf_content)
            main_pdf_path = tmp_file.name
        
        try:
            doc = fitz.open(main_pdf_path)
            page_count = doc.page_count
            
            if page_count <= strategy.pages_per_chunk:
                # Small PDF - process as single chunk
                doc.close()
                return [{
                    "path": main_pdf_path,
                    "page_range": (0, page_count),
                    "page_count": page_count
                }]
            
            # Large PDF - create optimized chunks
            chunks = []
            for i in range(0, page_count, strategy.pages_per_chunk):
                end_page = min(i + strategy.pages_per_chunk, page_count)
                
                # Create chunk PDF
                with tempfile.NamedTemporaryFile(delete=False, suffix=".pdf") as chunk_file:
                    chunk_doc = fitz.open()
                    for page_num in range(i, end_page):
                        chunk_doc.insert_pdf(doc, from_page=page_num, to_page=page_num)
                    chunk_doc.save(chunk_file.name)
                    chunk_doc.close()
                    
                    chunks.append({
                        "path": chunk_file.name,
                        "page_range": (i, end_page),
                        "page_count": end_page - i
                    })
            
            doc.close()
            context.log_info(f"Created {len(chunks)} PDF chunks for processing")
            return chunks
            
        except Exception as e:
            context.log_error(f"PDF chunk preparation failed: {e}")
            # Cleanup on error
            try:
                os.unlink(main_pdf_path)
            except:
                pass
            raise
    
    async def _process_chunks_parallel(
        self,
        pdf_chunks: List[Dict[str, Any]],
        strategy: ChunkingStrategy,
        context: ProcessingContext
    ) -> List[Tuple[str, int, str, Dict[str, Any], str]]:
        """Process PDF chunks with intelligent parallelization"""
        
        # Prepare worker configuration
        worker_config = {
            "max_tokens": strategy.max_tokens_per_chunk,
            "overlap_tokens": strategy.overlap_tokens,
            "split_by_title": self.settings.docling_split_by_title,
            "split_by_page": self.settings.docling_split_by_page,
            "torch_num_threads": self.settings.torch_num_threads,
            "min_text_length": self.settings.min_text_length,
        }
        
        # Prepare worker arguments
        worker_args = [
            (chunk["path"], context.event_id, worker_config, context.correlation_id)
            for chunk in pdf_chunks
        ]
        
        all_chunks = []
        
        if strategy.use_parallel and len(pdf_chunks) > 1:
            context.log_info(f"Starting parallel processing with {strategy.worker_count} workers")
            
            try:
                # Use process pool for CPU-intensive DocLing processing with improved error handling
                executor = ProcessPoolExecutor(
                    max_workers=strategy.worker_count,
                    mp_context=mp.get_context('spawn')  # Use spawn for better isolation
                )
                
                # Store executor reference for graceful shutdown
                if hasattr(context, 'worker_instance'):
                    context.worker_instance._current_executor = executor
                
                try:
                    # Submit all tasks
                    future_to_args = {
                        executor.submit(OptimizedDoclingWorker.process_chunk, args): args 
                        for args in worker_args
                    }
                    
                    # Collect results with timeout and better error handling
                    timeout = self.settings.docling_processing_timeout
                    completed = 0
                    failed_chunks = []
                    
                    for future in as_completed(future_to_args, timeout=timeout):
                        try:
                            # Increased timeout per chunk to handle large documents
                            result = future.result(timeout=600)  # 10 minute per chunk timeout
                            all_chunks.extend(result)
                            completed += 1
                            context.log_info(f"Completed chunk {completed}/{len(pdf_chunks)}")
                            
                        except concurrent.futures.TimeoutError:
                            failed_args = future_to_args[future]
                            context.log_error(f"Chunk processing timed out after 10 minutes")
                            failed_chunks.append(failed_args)
                            completed += 1
                            
                        except concurrent.futures.process.BrokenProcessPool as e:
                            failed_args = future_to_args[future]
                            context.log_error(f"Process pool broken for chunk: {e}")
                            failed_chunks.append(failed_args)
                            completed += 1
                            
                        except Exception as e:
                            failed_args = future_to_args[future]
                            context.log_error(f"Parallel processing failed for chunk: {e}")
                            failed_chunks.append(failed_args)
                            completed += 1
                    
                    # Process failed chunks sequentially as fallback
                    if failed_chunks:
                        context.log_info(f"Processing {len(failed_chunks)} failed chunks sequentially")
                        for i, failed_args in enumerate(failed_chunks):
                            try:
                                result = OptimizedDoclingWorker.process_chunk(failed_args)
                                all_chunks.extend(result)
                                context.log_info(f"Fallback processing succeeded for chunk {i + 1}/{len(failed_chunks)}")
                            except Exception as e2:
                                context.log_error(f"Fallback processing also failed: {e2}")
                
                finally:
                    # Ensure executor is properly shut down
                    executor.shutdown(wait=True, cancel_futures=False)
                    
                    # Clear executor reference
                    if hasattr(context, 'worker_instance'):
                        context.worker_instance._current_executor = None
                            
            except Exception as e:
                context.log_error(f"Parallel processing failed: {e}")
                # Fall back to sequential processing
                context.log_info("Falling back to sequential processing")
                for i, args in enumerate(worker_args):
                    try:
                        result = OptimizedDoclingWorker.process_chunk(args)
                        all_chunks.extend(result)
                        context.log_info(f"Sequential processing chunk {i+1}/{len(worker_args)}")
                    except Exception as e2:
                        context.log_error(f"Sequential processing failed for chunk {i+1}: {e2}")
        else:
            # Sequential processing
            context.log_info("Using sequential processing")
            for i, args in enumerate(worker_args):
                try:
                    result = OptimizedDoclingWorker.process_chunk(args)
                    all_chunks.extend(result)
                    context.log_info(f"Processed chunk {i+1}/{len(worker_args)}")
                except Exception as e:
                    context.log_error(f"Sequential processing failed for chunk {i+1}: {e}")
        
        context.log_info(f"DocLing processing completed: {len(all_chunks)} raw chunks")
        return all_chunks
    
    async def _post_process_chunks(
        self,
        raw_chunks: List[Tuple[str, int, str, Dict[str, Any], str]],
        metadata: Dict[str, Any],
        context: ProcessingContext
    ) -> List[Dict[str, Any]]:
        """Post-process chunks with deduplication and quality filtering"""
        
        processed_chunks = []
        seen_hashes = set()
        
        for chunk_id, sub_index, text, chunk_meta, pdf_path in raw_chunks:
            if not text or len(text.strip()) < self.settings.min_text_length:
                continue
            
            # Enhanced deduplication
            if self.settings.enable_chunk_deduplication:
                content_hash = hashlib.sha256(text.strip().lower().encode()).hexdigest()[:16]
                if content_hash in seen_hashes:
                    continue
                seen_hashes.add(content_hash)
            
            # Build final chunk
            final_chunk_id = chunk_id if sub_index == 0 else f"{chunk_id}_{sub_index}"
            
            chunk = {
                "chunk_id": final_chunk_id,
                "text": text,
                "chunk_type": chunk_meta.get("chunk_type", "section"),
                "section_title": chunk_meta.get("section_title"),
                "heading_level": chunk_meta.get("heading_level"),
                "page_number": chunk_meta.get("page_number"),
                "token_count": chunk_meta.get("token_count", 0),
                "metadata": {**metadata, **chunk_meta},
                "event_id": context.event_id,
                "tenant_id": context.tenant_id,
                "processing_timestamp": datetime.now(timezone.utc).isoformat(),
                "correlation_id": context.correlation_id,
            }
            
            # Add summary if enabled
            if self.settings.enable_async_summary_generation:
                chunk["summary"] = await self._generate_chunk_summary(text)
            
            processed_chunks.append(chunk)
        
        context.log_info(f"Post-processing: {len(raw_chunks)} → {len(processed_chunks)} chunks "
                        f"(deduplication: {len(raw_chunks) - len(processed_chunks)} removed)")
        
        return processed_chunks
    
    async def _generate_chunk_summary(self, text: str) -> str:
        """Generate intelligent extractive summary"""
        import re
        
        # Split into sentences
        sentences = re.split(r'[.!?]+', text)
        sentences = [s.strip() for s in sentences if s.strip()]
        
        if len(sentences) <= 2:
            return text[:200] + "..." if len(text) > 200 else text
        
        # Extract key sentences (first, last, and longest)
        summary_sentences = [sentences[0]]
        
        if len(sentences) > 2:
            # Add longest sentence (likely most informative)
            longest = max(sentences[1:-1], key=len, default="")
            if longest and longest not in summary_sentences:
                summary_sentences.append(longest)
        
        if len(sentences) > 1 and sentences[-1] not in summary_sentences:
            summary_sentences.append(sentences[-1])
        
        summary = ". ".join(summary_sentences)
        return summary[:400] + "..." if len(summary) > 400 else summary
    
    async def _cleanup_temp_files(self, file_paths: List[str]):
        """Clean up temporary files"""
        for file_path in file_paths:
            try:
                if os.path.exists(file_path):
                    os.unlink(file_path)
            except Exception as e:
                logger.warning(f"Failed to cleanup temp file {file_path}: {e}")
    
    async def _cleanup_stale_resources(self):
        """Clean up stale resources and lock files"""
        try:
            # Clean up EasyOCR lock files
            lock_files = ["/tmp/easyocr_init.lock"]
            for lock_file in lock_files:
                if os.path.exists(lock_file):
                    try:
                        os.unlink(lock_file)
                        logger.info(f"Removed stale lock file: {lock_file}")
                    except Exception as e:
                        logger.warning(f"Failed to remove lock file {lock_file}: {e}")
            
            # Clean up temporary model files
            import glob
            temp_patterns = [
                "/tmp/easyocr_models/*.tmp",
                "/tmp/easyocr_models/temp.zip*",
                "/tmp/*.pdf.tmp"
            ]
            
            for pattern in temp_patterns:
                for temp_file in glob.glob(pattern):
                    try:
                        os.unlink(temp_file)
                        logger.debug(f"Cleaned up temp file: {temp_file}")
                    except Exception:
                        pass
                        
        except Exception as e:
            logger.warning(f"Cleanup failed: {e}")
    
    async def _validate_dependencies(self):
        """Validate that all required dependencies are available"""
        try:
            # Test DocLing import
            from langchain_docling import DoclingLoader
            from docling.chunking import HybridChunker
            
            # Test tokenizer
            from transformers import AutoTokenizer
            tokenizer = AutoTokenizer.from_pretrained("BAAI/bge-base-en-v1.5")
            
            # Test PyMuPDF
            import fitz
            
            logger.info("All dependencies validated successfully")
            
        except Exception as e:
            logger.error(f"Dependency validation failed: {e}")
            raise
