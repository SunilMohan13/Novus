#!/usr/bin/env python3
"""
LLM-Based Dynamic Metadata Extractor for Upload Service Pipeline

An intelligent metadata extractor using LLM model that processes PDFs through 
a multi-stage pipeline with deterministic preprocessing, intelligent LLM routing, and 
retrieval-optimized output for vector databases.

Architecture: 8-Stage Pipeline
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Stage 1: Layout-Aware PDF Parsing
    • Extracts text blocks with font information and spatial coordinates
    • Identifies headings, tables, and document structure
    • Extracts table of contents (TOC) if present

Stage 2: Hybrid Semantic-Structural Chunking
    • Creates intelligent chunks (200-800 words) respecting document structure
    • Preserves heading boundaries and section context
    • Maintains chunk metadata (page numbers, position, context)

Stage 3: Deterministic Feature Extraction
    • Extracts entities using spaCy NER (high confidence)
    • Identifies dates, currencies, citations with regex
    • Detects language, keywords, and structural patterns
    • Analyzes chunk complexity for routing decisions

Stage 3.5: Intelligent Routing & Complexity Classification
    • Classifies chunks as SIMPLE, MODERATE, or COMPLEX
    • Routes only high-value chunks to LLM (93% reduction)
    • Skips tables, lists, and repetitive content
    • Strategic sampling across document sections

Stage 4: LLM Metadata Inference
    • Processes selected chunks with LLM model
    • Extracts semantic metadata (topics, summaries, intent)
    • Document-level synthesis from chunk results
    • Anti-hallucination safeguards with deterministic anchoring

Stage 5: Validation & Normalization
    • JSON schema validation
    • Cross-validation between deterministic and LLM results
    • Entity deduplication and quality filtering
    • Confidence score adjustments for conflicts

Stage 6: Confidence Scoring & Provenance
    • Weighted confidence calculation
    • Provenance tracking (LLM vs deterministic)
    • Processing time and token usage metrics

Stage 7: Document-Level Aggregation
    • Aggregates chunk metadata into document metadata
    • Weighted voting (LLM results prioritized 3x)
    • Entity frequency analysis (2+ mentions threshold)
    • Date range and language detection

Stage 8: Retrieval-Optimized Output Generation
    • Filters noisy entities (OCR artifacts, table headers)
    • Keeps top 12 high-quality entities (quality score based)
    • Limits sub-topics to 8 unique items
    • Separates retrieval metadata from diagnostics
    • ~60% size reduction optimized for vector databases
"""

import logging
import re
import time
import json
import os
import asyncio
import hashlib
import uuid
from datetime import datetime
from typing import Dict, Any, Optional, List, Tuple
from collections import defaultdict, Counter
from dataclasses import dataclass, field, asdict

import fitz  # PyMuPDF

# Optional ML imports
try:
    import spacy
    SPACY_AVAILABLE = True
except ImportError:
    SPACY_AVAILABLE = False
    print("WARNING: spaCy not available - NER extraction disabled")

try:
    from dateutil.parser import parse as parse_date
    DATEUTIL_AVAILABLE = True
except ImportError:
    DATEUTIL_AVAILABLE = False
    print("WARNING: python-dateutil not available - date parsing limited")

try:
    from langdetect import detect, detect_langs
    LANGDETECT_AVAILABLE = True
except ImportError:
    LANGDETECT_AVAILABLE = False
    print("WARNING: langdetect not available - language detection disabled")

try:
    import yake
    YAKE_AVAILABLE = True
except ImportError:
    YAKE_AVAILABLE = False
    print("WARNING: yake not available - keyword extraction disabled")

try:
    import jsonschema
    JSONSCHEMA_AVAILABLE = True
except ImportError:
    JSONSCHEMA_AVAILABLE = False
    print("WARNING: jsonschema not available - schema validation disabled")

# Import LLM provider from shared llm-service
try:
    # Import from llm_service.exports (matches volume mount structure)
    # Volume mount: ./services/llm-service/app:/app/llm_service:ro
    # This mounts the app/ directory directly to /app/llm_service
    from llm_service.exports import get_llm
    LLM_AVAILABLE = True
    print("INFO: LLM provider imported successfully from 'llm_service.exports'")
except ImportError as e1:
    print(f"ERROR: Could not import from llm_service.exports: {e1}")
    LLM_AVAILABLE = False
    get_llm = None
    print("WARNING: LLM provider not available - LLM features disabled")

# Import shared utilities
try:
    from novus_shared import PrometheusMetrics
except ImportError:
    try:
        import sys
        sys.path.append(os.path.join(os.path.dirname(__file__), '../../../shared'))
        from prometheus_metrics import PrometheusMetrics
    except ImportError:
        PrometheusMetrics = None

logger = logging.getLogger(__name__)


def _env_int(name: str, default: int) -> int:
    """Read an integer tuning knob from the environment, falling back on bad input."""
    try:
        return int(os.environ[name])
    except (KeyError, ValueError):
        return default


# =============================================================================
# Tuning Constants
# =============================================================================
#
# SINGLE_CALL_WORD_LIMIT is the pipeline's most important number. Below it, a document
# is small enough that a deterministic digest of its own text is a faithful stand-in for
# per-chunk LLM summaries, so document metadata is produced in exactly one LLM call.
#
# Above it, the map-reduce path runs: selected chunks are summarised individually and
# those summaries feed the same synthesis prompt.
#
# The limit exists because per-chunk calls were nearly free of value on small documents.
# Once document synthesis succeeds, DocumentAggregator sources main_topic, document_type,
# domain, summary and sub_topics from it, so on a 6-page paper the eight preceding chunk
# calls only slightly improved the input of the ninth. 12000 words is roughly 25 pages of
# prose, and the digest of a document that size still fits a normal context window.
SINGLE_CALL_WORD_LIMIT = _env_int("METADATA_SINGLE_CALL_WORD_LIMIT", 12000)

# Ceiling on per-chunk LLM calls in the map-reduce path.
MAX_LLM_CHUNKS = _env_int("METADATA_MAX_LLM_CHUNKS", 12)

# Per-chunk calls are independent, so they run concurrently. The bound protects the
# shared llm-service from a burst when a large manual arrives.
LLM_CHUNK_CONCURRENCY = _env_int("METADATA_LLM_CONCURRENCY", 4)

CHUNK_LLM_TIMEOUT_SECONDS = _env_int("METADATA_CHUNK_TIMEOUT", 30)
DOC_SYNTHESIS_TIMEOUT_SECONDS = _env_int("METADATA_SYNTHESIS_TIMEOUT", 60)

# Digest sizing for the single-call content representation.
DIGEST_CHAR_BUDGET = _env_int("METADATA_DIGEST_CHAR_BUDGET", 18000)
MIN_DIGEST_CHARS_PER_CHUNK = 300
MAX_DIGEST_SECTIONS = 40
MAX_OUTLINE_ITEMS = 25


# =============================================================================
# Data Classes for Type Safety
# =============================================================================

@dataclass
class LayoutBlock:
    """Represents a single text block from PDF with layout information."""
    text: str
    bbox: Tuple[float, float, float, float]
    font_size: float
    font_weight: str  # normal, bold
    block_type: str  # heading, paragraph, table, figure_caption
    page_num: int
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class LayoutDocument:
    """Complete document layout structure."""
    blocks: List[LayoutBlock]
    toc: Optional[List[Dict[str, Any]]]
    metadata: Dict[str, Any]
    page_count: int
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "blocks": [b.to_dict() for b in self.blocks],
            "toc": self.toc,
            "metadata": self.metadata,
            "page_count": self.page_count
        }


@dataclass
class DocumentChunk:
    """A semantic chunk of the document."""
    id: str
    text: str
    chunk_type: str  # title, section, table, figure, paragraph
    page_num: int
    bbox: Tuple[float, float, float, float]
    context: Dict[str, Any]  # prev_heading, next_heading, doc_title
    word_count: int
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class DeterministicFeatures:
    """Features extracted deterministically (high confidence)."""
    entities: List[Dict[str, Any]] = field(default_factory=list)
    dates: List[Dict[str, Any]] = field(default_factory=list)
    citations: List[str] = field(default_factory=list)
    keywords: List[str] = field(default_factory=list)
    language: Dict[str, Any] = field(default_factory=dict)
    has_table: bool = False
    structural_type: str = "paragraph"
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class ChunkMetadata:
    """Metadata extracted for a single chunk."""
    chunk_id: str
    main_topic: Optional[Dict[str, Any]] = None
    sub_topics: List[Dict[str, Any]] = field(default_factory=list)
    summary: Optional[Dict[str, Any]] = None
    entities: List[Dict[str, Any]] = field(default_factory=list)
    document_type: Optional[Dict[str, Any]] = None
    tone: Optional[Dict[str, Any]] = None
    intent: Optional[Dict[str, Any]] = None
    dates: List[Dict[str, Any]] = field(default_factory=list)
    domain: Optional[Dict[str, Any]] = None
    key_points: List[str] = field(default_factory=list)
    technical_level: Optional[Dict[str, Any]] = None
    confidence_overall: float = 0.0
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class Provenance:
    """Tracking information for transparency."""
    deterministic_flags: List[str] = field(default_factory=list)
    llm_prompt_hash: Optional[str] = None
    extraction_method: str = "deterministic_only"
    processing_time: float = 0.0
    llm_tokens_used: Optional[int] = None
    confidence_adjustments: List[Dict[str, Any]] = field(default_factory=list)
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


# =============================================================================
# Stage 1: Layout-Aware PDF Parsing
# =============================================================================

class LayoutParser:
    """Extract PDF with structural information (fonts, headings, coordinates, tables)."""
    
    def __init__(self, logger: logging.Logger):
        self.logger = logger
    
    def parse_pdf(self, pdf_bytes: bytes, filename: str = "document.pdf") -> LayoutDocument:
        """
        Parse PDF and extract layout-aware structure.
        
        Args:
            pdf_bytes: PDF file content as bytes
            filename: Original filename for context
            
        Returns:
            LayoutDocument with blocks, TOC, and metadata
        """
        self.logger.info(f"[Stage 1] Parsing PDF layout: {filename}")
        start_time = time.time()
        
        try:
            doc = fitz.open(stream=pdf_bytes, filetype="pdf")
            
            # Extract PDF metadata
            pdf_metadata = doc.metadata or {}
            metadata = {
                "filename": filename,
                "title": pdf_metadata.get("title", ""),
                "author": pdf_metadata.get("author", ""),
                "subject": pdf_metadata.get("subject", ""),
                "creator": pdf_metadata.get("creator", ""),
                "page_count": doc.page_count
            }
            
            # Extract blocks from all pages
            blocks = []
            for page_num in range(doc.page_count):
                page = doc.load_page(page_num)
                page_blocks = self._extract_page_blocks(page, page_num)
                blocks.extend(page_blocks)
            
            # Identify headings based on font size
            blocks = self._identify_headings(blocks)
            
            # Extract table of contents
            toc = self._extract_toc(doc)
            
            doc.close()
            
            layout_doc = LayoutDocument(
                blocks=blocks,
                toc=toc,
                metadata=metadata,
                page_count=metadata["page_count"]
            )
            
            self.logger.info(f"[Stage 1] Parsed {len(blocks)} blocks from {metadata['page_count']} pages in {time.time() - start_time:.2f}s")
            
            return layout_doc
            
        except Exception as e:
            self.logger.error(f"[Stage 1] PDF parsing failed: {e}")
            raise
    
    def _extract_page_blocks(self, page: fitz.Page, page_num: int) -> List[LayoutBlock]:
        """Extract text blocks from a single page with layout info."""
        blocks = []
        
        # Get text blocks with font information
        text_dict = page.get_text("dict")
        
        for block in text_dict.get("blocks", []):
            if block.get("type") == 0:  # Text block
                # Extract lines and their fonts
                block_text = ""
                font_sizes = []
                font_weights = []
                
                for line in block.get("lines", []):
                    for span in line.get("spans", []):
                        block_text += span.get("text", "")
                        font_sizes.append(span.get("size", 12))
                        font_flags = span.get("flags", 0)
                        # Check if bold (flag & 16)
                        is_bold = (font_flags & 16) == 16
                        font_weights.append("bold" if is_bold else "normal")
                    block_text += "\n"
                
                if block_text.strip():
                    avg_font_size = sum(font_sizes) / len(font_sizes) if font_sizes else 12
                    has_bold = "bold" in font_weights
                    
                    layout_block = LayoutBlock(
                        text=block_text.strip(),
                        bbox=(block["bbox"][0], block["bbox"][1], block["bbox"][2], block["bbox"][3]),
                        font_size=avg_font_size,
                        font_weight="bold" if has_bold else "normal",
                        block_type="paragraph",  # Will be refined later
                        page_num=page_num
                    )
                    blocks.append(layout_block)
        
        return blocks
    
    def _identify_headings(self, blocks: List[LayoutBlock]) -> List[LayoutBlock]:
        """Identify heading blocks based on font size."""
        if not blocks:
            return blocks
        
        # Calculate font size statistics
        font_sizes = [b.font_size for b in blocks]
        avg_font_size = sum(font_sizes) / len(font_sizes)
        
        # Heuristic: font_size > avg + 2 = heading
        heading_threshold = avg_font_size + 2
        
        for block in blocks:
            if block.font_size > heading_threshold or (block.font_weight == "bold" and len(block.text) < 100):
                block.block_type = "heading"
        
        return blocks
    
    def _extract_toc(self, doc: fitz.Document) -> Optional[List[Dict[str, Any]]]:
        """Extract table of contents if present."""
        try:
            toc_raw = doc.get_toc()
            if toc_raw:
                toc = []
                for level, title, page_num in toc_raw:
                    toc.append({
                        "level": level,
                        "title": title,
                        "page": page_num
                    })
                return toc
        except:
            pass
        
        return None


# =============================================================================
# Stage 2: Hybrid Semantic-Structural Chunking
# =============================================================================

class HybridChunker:
    """Create intelligent chunks that respect document structure and size limits."""
    
    def __init__(self, logger: logging.Logger, min_words: int = 200, max_words: int = 800):
        self.logger = logger
        self.min_words = min_words
        self.max_words = max_words
    
    def chunk_document(self, layout_doc: LayoutDocument) -> List[DocumentChunk]:
        """
        Chunk document using hybrid semantic-structural approach.
        
        Args:
            layout_doc: Parsed layout document
            
        Returns:
            List of DocumentChunk objects
        """
        self.logger.info(f"[Stage 2] Chunking document with {len(layout_doc.blocks)} blocks")
        start_time = time.time()
        
        chunks = []
        current_chunk_blocks = []
        current_words = 0
        doc_title = layout_doc.metadata.get("title", "")
        previous_heading = ""
        
        for i, block in enumerate(layout_doc.blocks):
            block_words = len(block.text.split())
            
            # Rule 1: Title/First page blocks -> separate chunk
            if i < 3 and block.page_num == 0:
                if current_chunk_blocks:
                    chunk = self._create_chunk(current_chunk_blocks, doc_title, previous_heading, "")
                    chunks.append(chunk)
                    current_chunk_blocks = []
                    current_words = 0
                
                chunk = self._create_chunk([block], doc_title, "", "", chunk_type="title")
                chunks.append(chunk)
                continue
            
            # Rule 2: Heading -> new chunk boundary
            if block.block_type == "heading" and current_words > self.min_words:
                if current_chunk_blocks:
                    chunk = self._create_chunk(current_chunk_blocks, doc_title, previous_heading, block.text)
                    chunks.append(chunk)
                    current_chunk_blocks = []
                    current_words = 0
                previous_heading = block.text
            
            # Add block to current chunk
            current_chunk_blocks.append(block)
            current_words += block_words
            
            # Rule 5: Size limit reached -> create chunk
            if current_words >= self.max_words:
                next_heading = ""
                if i + 1 < len(layout_doc.blocks) and layout_doc.blocks[i + 1].block_type == "heading":
                    next_heading = layout_doc.blocks[i + 1].text
                
                chunk = self._create_chunk(current_chunk_blocks, doc_title, previous_heading, next_heading)
                chunks.append(chunk)
                current_chunk_blocks = []
                current_words = 0
        
        # Final chunk
        if current_chunk_blocks:
            chunk = self._create_chunk(current_chunk_blocks, doc_title, previous_heading, "")
            chunks.append(chunk)
        
        self.logger.info(f"[Stage 2] Created {len(chunks)} chunks in {time.time() - start_time:.2f}s")
        
        return chunks
    
    def _create_chunk(
        self, 
        blocks: List[LayoutBlock], 
        doc_title: str,
        prev_heading: str,
        next_heading: str,
        chunk_type: str = "section"
    ) -> DocumentChunk:
        """Create a DocumentChunk from blocks."""
        text = "\n\n".join(b.text for b in blocks)
        word_count = len(text.split())
        
        # Use first block's location
        first_block = blocks[0]
        
        chunk = DocumentChunk(
            id=f"chunk-{uuid.uuid4().hex[:8]}",
            text=text,
            chunk_type=chunk_type,
            page_num=first_block.page_num,
            bbox=first_block.bbox,
            context={
                "doc_title": doc_title,
                "prev_heading": prev_heading,
                "next_heading": next_heading,
                "block_count": len(blocks)
            },
            word_count=word_count
        )
        
        return chunk


# =============================================================================
# Stage 3: Deterministic Feature Extraction
# =============================================================================

class DeterministicExtractor:
    """Extract reliable anchors before LLM to prevent hallucination."""
    
    def __init__(self, logger: logging.Logger):
        self.logger = logger
        self.nlp = None
        self.keyword_extractor = None
        
        # Load spaCy if available.
        #
        # The model is no longer installed as a pip wheel -- it is ~590MB and was
        # baked into every layer of the image. It now lives on the shared
        # novus_model_cache volume under $SPACY_DATA, downloaded once by the
        # model-warmer service.
        #
        # Both lookups are attempted, in this order:
        #   1. $SPACY_DATA/<name>, the volume location.
        #   2. The bare model name, which resolves only if the wheel happens to be
        #      installed. Kept so a locally built image with the old requirements,
        #      or a developer who ran `python -m spacy download`, still works.
        #
        # A failure here is logged as a warning rather than raised, matching the
        # previous behaviour: extract_features() degrades to regex-only anchors
        # when self.nlp is None instead of failing the upload.
        if SPACY_AVAILABLE:
            model_name = os.getenv("SPACY_MODEL", "en_core_web_lg")
            spacy_data = os.getenv("SPACY_DATA", "/models/spacy")
            candidates = [os.path.join(spacy_data, model_name), model_name]

            for candidate in candidates:
                if os.path.isabs(candidate) and not os.path.isdir(candidate):
                    continue
                try:
                    self.nlp = spacy.load(candidate)
                    self.logger.info(f"[Stage 3] Loaded spaCy model: {candidate}")
                    break
                except Exception as e:
                    self.logger.debug(f"[Stage 3] spaCy load failed for {candidate}: {e}")

            if self.nlp is None:
                self.logger.warning(
                    f"[Stage 3] Failed to load spaCy model {model_name!r}. Tried "
                    f"{candidates}. NER-based anchors are disabled; extraction "
                    f"falls back to regex only. If this is unexpected, check that "
                    f"the model-warmer service populated {spacy_data}."
                )
        
        # Load YAKE if available
        if YAKE_AVAILABLE:
            self.keyword_extractor = yake.KeywordExtractor(
                lan="en",
                n=3,  # max ngram size
                dedupLim=0.9,
                top=10
            )
    
    def extract_features(self, chunk: DocumentChunk) -> DeterministicFeatures:
        """
        Extract deterministic features from a chunk.
        
        Args:
            chunk: Document chunk to process
            
        Returns:
            DeterministicFeatures with extracted information
        """
        text = chunk.text
        
        features = DeterministicFeatures()
        
        # Extract entities with spaCy NER
        if self.nlp:
            features.entities = self._extract_entities(text)
        
        # Extract dates
        features.dates = self._extract_dates(text)
        
        # Extract citations
        features.citations = self._extract_citations(text)
        
        # Extract keywords
        if self.keyword_extractor:
            features.keywords = self._extract_keywords(text)
        
        # Detect language
        if LANGDETECT_AVAILABLE:
            features.language = self._detect_language(text)
        
        # Detect structural type
        features.structural_type = self._detect_structural_type(text)
        
        # Detect if has table (simple heuristic)
        features.has_table = self._has_table_pattern(text)
        
        return features
    
    def _extract_entities(self, text: str) -> List[Dict[str, Any]]:
        """Extract named entities using spaCy."""
        if not self.nlp:
            return []
        
        try:
            # Limit text length for performance
            text_sample = text[:5000] if len(text) > 5000 else text
            doc = self.nlp(text_sample)
            
            entities = []
            for ent in doc.ents:
                if ent.label_ in ["PERSON", "ORG", "PRODUCT", "GPE", "LAW", "DATE", "MONEY", "PERCENT"]:
                    entities.append({
                        "text": ent.text,
                        "type": ent.label_,
                        "start": ent.start_char,
                        "end": ent.end_char,
                        "confidence": 0.85  # spaCy entities are high confidence
                    })
            
            return entities[:20]  # Limit to top 20
            
        except Exception as e:
            self.logger.warning(f"Entity extraction failed: {e}")
            return []
    
    def _extract_dates(self, text: str) -> List[Dict[str, Any]]:
        """Extract dates using regex patterns."""
        dates = []
        
        # Date patterns
        patterns = [
            # ISO format: 2024-10-12
            (r'\b\d{4}-\d{2}-\d{2}\b', 'iso'),
            # US format: 10/12/2024, 10-12-2024
            (r'\b\d{1,2}[-/]\d{1,2}[-/]\d{4}\b', 'us'),
            # Written: January 5, 2024
            (r'\b(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2},?\s+\d{4}\b', 'written'),
            # Short written: Jan 5, 2024
            (r'\b(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\.?\s+\d{1,2},?\s+\d{4}\b', 'short_written'),
        ]
        
        for pattern, date_type in patterns:
            matches = re.finditer(pattern, text, re.IGNORECASE)
            for match in matches:
                raw_date = match.group()
                iso_date = self._normalize_date(raw_date)
                
                dates.append({
                    "raw": raw_date,
                    "iso": iso_date,
                    "confidence": 0.9,
                    "source": "deterministic"
                })
        
        # Deduplicate by ISO date and limit
        seen = set()
        unique_dates = [d for d in dates if d["iso"] and d["iso"] not in seen and not seen.add(d["iso"])]
        return unique_dates[:10]
    
    def _normalize_date(self, date_str: str) -> Optional[str]:
        """Normalize date string to ISO 8601 format."""
        if not DATEUTIL_AVAILABLE:
            return None
        
        try:
            dt = parse_date(date_str, fuzzy=True)
            return dt.date().isoformat()
        except:
            return None
    
    def _extract_citations(self, text: str) -> List[str]:
        """Extract citations (DOI, arXiv, numbered refs)."""
        citations = []
        
        # DOI pattern
        doi_pattern = r'\b10\.\d{4,}/[^\s]+'
        citations.extend(re.findall(doi_pattern, text))
        
        # arXiv pattern
        arxiv_pattern = r'\barXiv:\d{4}\.\d{4,5}\b'
        citations.extend(re.findall(arxiv_pattern, text, re.IGNORECASE))
        
        # Numbered references: [1], (Smith 2020)
        ref_pattern = r'\[\d+\]|\([A-Z][a-z]+\s+\d{4}\)'
        citations.extend(re.findall(ref_pattern, text))
        
        return list(set(citations))[:10]
    
    def _extract_keywords(self, text: str) -> List[str]:
        """Extract keywords using YAKE."""
        if not self.keyword_extractor:
            return []
        
        try:
            # Limit text for performance
            text_sample = text[:3000] if len(text) > 3000 else text
            keywords_scores = self.keyword_extractor.extract_keywords(text_sample)
            keywords = [kw for kw, score in keywords_scores]
            return keywords[:10]
        except Exception as e:
            self.logger.warning(f"Keyword extraction failed: {e}")
            return []
    
    def _detect_language(self, text: str) -> Dict[str, Any]:
        """Detect language of text."""
        try:
            lang = detect(text[:1000])  # Use first 1000 chars
            langs = detect_langs(text[:1000])
            confidence = langs[0].prob if langs else 0.5
            
            return {
                "code": lang,
                "confidence": confidence
            }
        except:
            return {"code": "en", "confidence": 0.5}
    
    def _detect_structural_type(self, text: str) -> str:
        """Detect structural type (paragraph, list, code, table)."""
        # Simple heuristics
        lines = text.split('\n')
        
        # List detection: multiple lines starting with bullets or numbers
        list_pattern = r'^\s*[-*•]\s+|^\s*\d+[\.)]\s+'
        list_lines = sum(1 for line in lines if re.match(list_pattern, line))
        if list_lines > 3:
            return "list"
        
        # Code detection: monospace indicators, indentation patterns
        if any(keyword in text.lower() for keyword in ['def ', 'function ', 'class ', 'import ', '#!/']):
            return "code"
        
        # Table detection
        if self._has_table_pattern(text):
            return "table"
        
        return "paragraph"
    
    def _has_table_pattern(self, text: str) -> bool:
        """Detect if text contains table patterns."""
        # Simple heuristic: multiple lines with tab or | separators
        lines = text.split('\n')
        separator_lines = sum(1 for line in lines if '\t' in line or '|' in line)
        return separator_lines > 2


# =============================================================================
# Stage 3.5: Chunk Complexity Classification (Intelligent Routing)
# =============================================================================

class ChunkComplexityClassifier:
    """
    Classify chunks by complexity to determine LLM processing strategy.
    
    Complexity Levels:
    - SIMPLE: Skip LLM (tables, lists, TOC, repetitive content)
    - MODERATE: Sample selectively (standard paragraphs)
    - COMPLEX: Always process with LLM (narrative, abstracts, summaries)
    """
    
    def __init__(self, logger: logging.Logger):
        self.logger = logger
    
    def classify_chunk(
        self,
        chunk: DocumentChunk,
        features: DeterministicFeatures,
        chunk_index: int,
        total_chunks: int
    ) -> Tuple[str, float, Dict[str, Any]]:
        """
        Classify chunk complexity and return routing decision.
        
        Args:
            chunk: Document chunk to classify
            features: Deterministic features extracted from chunk
            chunk_index: Index of chunk in document
            total_chunks: Total number of chunks
            
        Returns:
            Tuple of (complexity_level, importance_score, signals)
        """
        signals = {}
        score = 0.0
        
        # Signal 1: Structural type (from deterministic features)
        if features.structural_type in ["table", "list", "toc"]:
            signals["is_structured"] = True
            score -= 30  # SIMPLE
        elif features.structural_type == "code":
            signals["is_code"] = True
            score -= 20  # SIMPLE
        
        # Signal 2: Has table pattern
        if features.has_table:
            signals["has_table"] = True
            score -= 25  # SIMPLE
        
        # Signal 3: Word count (very short or very long)
        word_count = chunk.word_count
        if word_count < 100:
            signals["very_short"] = True
            score -= 15  # SIMPLE (fragment)
        elif word_count > 600:
            signals["very_long"] = True
            score += 10  # More likely COMPLEX
        elif 200 <= word_count <= 400:
            score += 5  # Sweet spot for MODERATE
        
        # Signal 4: Sentence complexity
        sentences = chunk.text.split('.')
        avg_sentence_length = sum(len(s.split()) for s in sentences) / max(len(sentences), 1)
        if avg_sentence_length > 25:
            signals["complex_sentences"] = True
            score += 15  # COMPLEX
        elif avg_sentence_length < 10:
            signals["simple_sentences"] = True
            score -= 10  # SIMPLE
        
        # Signal 5: Entity density (high = complex)
        entity_density = len(features.entities) / max(word_count, 1) * 100
        if entity_density > 5:
            signals["high_entity_density"] = True
            score += 10  # COMPLEX
        elif entity_density < 1:
            signals["low_entity_density"] = True
            score -= 5
        
        # Signal 6: Keyword diversity
        keyword_count = len(features.keywords)
        if keyword_count > 10:
            signals["high_keyword_diversity"] = True
            score += 10  # COMPLEX
        elif keyword_count < 3:
            signals["low_keyword_diversity"] = True
            score -= 5
        
        # Signal 7: Chunk type
        if chunk.chunk_type == "title":
            signals["is_title"] = True
            score += 20  # COMPLEX (important)
        
        # Signal 8: Position in document (strategic chunks)
        relative_position = chunk_index / max(total_chunks - 1, 1)
        if chunk_index < 5:
            signals["is_beginning"] = True
            score += 15  # COMPLEX (intro/abstract)
        elif chunk_index >= total_chunks - 3:
            signals["is_ending"] = True
            score += 12  # COMPLEX (conclusion)
        elif 0.45 <= relative_position <= 0.55:
            signals["is_midpoint"] = True
            score += 5  # Slightly important
        
        # Signal 9: Has heading context
        if chunk.context.get("prev_heading") or chunk.context.get("next_heading"):
            signals["has_heading_context"] = True
            score += 8  # More structured, slightly more important
        
        # Signal 10: Repetitive content detection (simple heuristic)
        words = chunk.text.lower().split()
        unique_word_ratio = len(set(words)) / max(len(words), 1)
        if unique_word_ratio < 0.3:
            signals["repetitive_content"] = True
            score -= 20  # SIMPLE
        
        # Determine complexity level based on score
        if score < -15:
            complexity = "SIMPLE"
        elif score > 25:
            complexity = "COMPLEX"
        else:
            complexity = "MODERATE"
        
        # Calculate importance score (0-1) for sampling priority
        importance_score = max(0.0, min(1.0, (score + 50) / 100))
        
        signals["final_score"] = score
        signals["word_count"] = word_count
        
        return complexity, importance_score, signals
    
    def select_chunks_for_llm(
        self,
        chunks: List[DocumentChunk],
        features_list: List[DeterministicFeatures],
        max_llm_chunks: int = MAX_LLM_CHUNKS
    ) -> Dict[str, Any]:
        """
        Select which chunks should be processed with LLM.
        
        Args:
            chunks: All document chunks
            features_list: Deterministic features for each chunk
            max_llm_chunks: Maximum number of chunks to process with LLM
            
        Returns:
            Dictionary with selection results
        """
        total_chunks = len(chunks)
        classifications = []
        
        # Classify all chunks
        for i, (chunk, features) in enumerate(zip(chunks, features_list)):
            complexity, importance, signals = self.classify_chunk(
                chunk, features, i, total_chunks
            )
            classifications.append({
                "chunk_index": i,
                "chunk_id": chunk.id,
                "complexity": complexity,
                "importance": importance,
                "signals": signals
            })
        
        # Select chunks for LLM processing
        llm_chunk_indices = set()
        
        # 1. Always process COMPLEX chunks
        complex_chunks = [c for c in classifications if c["complexity"] == "COMPLEX"]
        for c in complex_chunks:
            llm_chunk_indices.add(c["chunk_index"])
        
        # 2. Always process strategic positions (first/last).
        #
        # The head and tail counts scale with the budget rather than being a fixed
        # first-5/last-3. The fixed floor selected every chunk of any document with 8 or
        # fewer chunks, which is how a 6-page paper ended up making a call per chunk.
        head = max(1, min(3, max_llm_chunks // 4))
        tail = max(1, min(2, max_llm_chunks // 6))
        for i in range(min(head, total_chunks)):
            llm_chunk_indices.add(i)
        for i in range(max(0, total_chunks - tail), total_chunks):
            llm_chunk_indices.add(i)
        
        # 3. Sample from MODERATE chunks based on importance
        moderate_chunks = [c for c in classifications if c["complexity"] == "MODERATE"]
        moderate_chunks.sort(key=lambda x: x["importance"], reverse=True)
        
        # Calculate how many more we can process
        remaining_budget = max_llm_chunks - len(llm_chunk_indices)
        
        # Sample strategically from moderate chunks
        if remaining_budget > 0 and moderate_chunks:
            # Distribute samples across document sections
            num_sections = 5
            samples_per_section = max(1, remaining_budget // num_sections)
            
            for section in range(num_sections):
                section_start = section * total_chunks // num_sections
                section_end = (section + 1) * total_chunks // num_sections
                
                section_chunks = [
                    c for c in moderate_chunks
                    if section_start <= c["chunk_index"] < section_end
                    and c["chunk_index"] not in llm_chunk_indices
                ]
                
                # Take top N from this section
                for c in section_chunks[:samples_per_section]:
                    llm_chunk_indices.add(c["chunk_index"])
                    if len(llm_chunk_indices) >= max_llm_chunks:
                        break
                
                if len(llm_chunk_indices) >= max_llm_chunks:
                    break
        
        # Build result
        simple_count = sum(1 for c in classifications if c["complexity"] == "SIMPLE")
        moderate_count = sum(1 for c in classifications if c["complexity"] == "MODERATE")
        complex_count = sum(1 for c in classifications if c["complexity"] == "COMPLEX")
        
        result = {
            "total_chunks": total_chunks,
            "llm_chunk_indices": sorted(llm_chunk_indices),
            "llm_chunk_count": len(llm_chunk_indices),
            "skipped_count": total_chunks - len(llm_chunk_indices),
            "complexity_distribution": {
                "SIMPLE": simple_count,
                "MODERATE": moderate_count,
                "COMPLEX": complex_count
            },
            "classifications": classifications
        }
        
        self.logger.info(f"[Stage 3.5] Chunk routing: {len(llm_chunk_indices)} LLM calls, "
                        f"{total_chunks - len(llm_chunk_indices)} skipped "
                        f"(SIMPLE: {simple_count}, MODERATE: {moderate_count}, COMPLEX: {complex_count})")
        
        return result


# =============================================================================
# Stage 4: LLM Metadata Inference
# =============================================================================

METADATA_EXTRACTION_PROMPT = """You are a precise metadata extraction assistant. Extract structured metadata from the provided document chunk.

INPUT:
- Chunk Text: 
\"\"\"
{chunk_text}
\"\"\"

- Deterministic Features (VERIFIED - prefer these over inference):
{deterministic_features_json}

- Document Context:
{context_json}

TASK:
Return ONLY valid JSON matching this exact schema. Use null for unknown fields. Set confidence 0.0-1.0 based on evidence strength. NEVER invent facts - if uncertain, use null and low confidence.

SCHEMA:
{{
  "main_topic": {{"value": string|null, "confidence": float, "source": "llm|deterministic"}},
  "sub_topics": [{{"value": string, "confidence": float}}],
  "summary": {{"value": string|null, "confidence": float}},
  "entities": [{{"text": string, "type": string, "normalized": string, "confidence": float}}],
  "document_type": {{"value": "report|paper|manual|invoice|policy|book|guide|specification|reference|contract|presentation|other", "confidence": float}},
  "tone": {{"value": "analytical|persuasive|instructional|informal|neutral|technical|formal", "confidence": float}},
  "intent": {{"value": "inform|instruct|request|announce|argue|describe|explain", "confidence": float}},
  "dates": [{{"raw": string, "iso": string, "confidence": float}}],
  "domain": {{"value": "healthcare|finance|legal|technology|education|science|business|engineering|networking|music|arts|literature|other", "confidence": float}},
  "key_points": [string],
  "technical_level": {{"value": "beginner|intermediate|advanced|expert", "confidence": float}}
}}

RULES:
1. If deterministic_features contains dates/entities, PREFER those (set source="deterministic", confidence=0.9)
2. For inferred fields, set source="llm" and confidence based on text clarity
3. Keep summary to 1-2 sentences (15-30 words)
4. Sub_topics: max 5 items, each 2-5 words
5. Key_points: max 5 bullet points from chunk
6. If chunk is a table, extract its key-value pairs in key_points
7. Never fabricate DOIs, citations, or specific dates not in text
8. Be conservative with confidence - if uncertain, use values 0.3-0.5

Return ONLY the JSON, no explanation or markdown formatting."""


# One prompt serves both synthesis paths. In the single-call path {key_chunks_summary}
# holds a deterministic section digest (headings plus their opening sentences); in the
# map-reduce path it holds per-chunk LLM summaries. The model does not need to know
# which, so there is only one prompt and one parser to keep correct.
#
# sub_topics is requested here rather than aggregated from chunk results, because the
# chunk-level values were collected into a set() and truncated arbitrarily. Asking the
# synthesis call for them makes the field ordered, deduplicated and document-scoped.
DOCUMENT_SYNTHESIS_PROMPT = """You are synthesizing document-level metadata from a document.

DOCUMENT INFORMATION:
- Title: {doc_title}
- Author: {doc_author}
- Pages: {page_count}

OUTLINE / SECTION HEADINGS:
{toc_summary}

DOCUMENT CONTENT:
{key_chunks_summary}

EXTRACTED KEYWORDS (statistical, verified):
{keyword_sample}

EXTRACTED ENTITIES (NER, verified):
{entity_sample}

EXTRACTED DATES (verified):
{date_sample}

TASK:
Based on the above information, provide comprehensive document-level metadata. Return ONLY valid JSON with high confidence scores (0.8-1.0) for fields you're certain about.

SCHEMA:
{{
  "main_topic": {{"value": string, "confidence": float, "source": "document_synthesis"}},
  "sub_topics": [string] (5-8 specific sub-topics covered, each 2-6 words),
  "document_type": {{"value": "report|paper|manual|invoice|policy|book|guide|specification|reference|contract|presentation|other", "confidence": float}},
  "domain": {{"value": "healthcare|finance|legal|technology|education|science|business|engineering|networking|music|arts|literature|other", "confidence": float}},
  "technical_level": {{"value": "beginner|intermediate|advanced|expert", "confidence": float}},
  "tone": {{"value": "analytical|persuasive|instructional|informal|neutral|technical|formal", "confidence": float}},
  "intent": {{"value": "inform|instruct|request|announce|argue|describe|explain", "confidence": float}},
  "overall_summary": {{"value": string (2-3 sentences, 30-60 words), "confidence": float}},
  "key_themes": [string] (top 5-7 themes from document),
  "target_audience": {{"value": string, "confidence": float}}
}}

RULES:
1. Use the outline and content to infer main topic, sub-topics and themes
2. Provide a specific main_topic naming the actual subject, not a generic category
   (e.g. "BGP routing configuration on 8000 series routers", not "networking")
3. sub_topics must be distinct from each other and from main_topic
4. overall_summary should capture the document's purpose and scope
5. For a research paper, main_topic is the contribution, not the field
6. Never invent findings, numbers or names that are not in the content above

Return ONLY the JSON, no explanation."""


class LLMMetadataInferencer:
    """Use LLM to infer metadata with anti-hallucination safeguards."""
    
    def __init__(self, logger: logging.Logger, use_llm: bool = True):
        self.logger = logger
        self.use_llm = use_llm
        self.llm = None
        
        if use_llm and LLM_AVAILABLE:
            try:
                self.logger.info("[Stage 4] Initializing LLM for metadata extraction...")
                self.llm = get_llm()
                if self.llm:
                    self.logger.info(f"[Stage 4] LLM initialized successfully: {type(self.llm).__name__}")
                else:
                    self.logger.error("[Stage 4] LLM returned None - check llm-service logs for details")
                    self.logger.warning("[Stage 4] Falling back to deterministic-only mode")
                    self.use_llm = False
            except Exception as e:
                self.logger.error(f"[Stage 4] LLM initialization failed with exception: {e}")
                self.logger.exception("Full traceback:")
                self.logger.warning("[Stage 4] Falling back to deterministic-only mode")
                self.use_llm = False
        elif use_llm and not LLM_AVAILABLE:
            self.logger.error("[Stage 4] LLM_AVAILABLE is False - llm-service not properly imported")
            self.logger.warning("[Stage 4] Using deterministic-only mode")
            self.use_llm = False
    
    async def infer_metadata(
        self,
        chunk: DocumentChunk,
        features: DeterministicFeatures,
        context: Dict[str, Any]
    ) -> Tuple[ChunkMetadata, Provenance]:
        """
        Infer metadata using LLM or fall back to deterministic.
        
        Args:
            chunk: Document chunk
            features: Deterministic features
            context: Document context
            
        Returns:
            Tuple of (ChunkMetadata, Provenance)
        """
        start_time = time.time()
        
        # If LLM unavailable, return deterministic-only metadata
        if not self.llm or not self.use_llm:
            metadata = self._create_deterministic_metadata(chunk, features)
            provenance = Provenance(
                deterministic_flags=self._get_deterministic_flags(features),
                extraction_method="deterministic_only",
                processing_time=time.time() - start_time
            )
            return metadata, provenance
        
        # Build prompt
        prompt = self._build_prompt(chunk, features, context)
        prompt_hash = hashlib.sha256(prompt.encode()).hexdigest()[:16]
        
        # Call LLM with retry logic
        llm_response = None
        for attempt in range(3):
            try:
                self.logger.debug(f"[Stage 4] LLM call attempt {attempt + 1}/3 for chunk {chunk.id}")
                response = await asyncio.wait_for(
                    self._call_llm(prompt),
                    timeout=CHUNK_LLM_TIMEOUT_SECONDS
                )
                llm_response = self._parse_llm_response(response)
                break
            except asyncio.TimeoutError:
                self.logger.warning(f"[Stage 4] LLM timeout on attempt {attempt + 1}")
                if attempt == 2:
                    self.logger.warning(f"[Stage 4] LLM failed after 3 attempts, falling back to deterministic")
            except Exception as e:
                self.logger.warning(f"[Stage 4] LLM error on attempt {attempt + 1}: {e}")
                if attempt == 2:
                    self.logger.warning(f"[Stage 4] Falling back to deterministic metadata")
        
        # If LLM failed, use deterministic only
        if not llm_response:
            metadata = self._create_deterministic_metadata(chunk, features)
            provenance = Provenance(
                deterministic_flags=self._get_deterministic_flags(features),
                extraction_method="deterministic_only (llm_failed)",
                processing_time=time.time() - start_time
            )
            return metadata, provenance
        
        # Merge LLM response with deterministic features
        metadata = self._merge_llm_and_deterministic(chunk, llm_response, features)
        
        provenance = Provenance(
            deterministic_flags=self._get_deterministic_flags(features),
            llm_prompt_hash=prompt_hash,
            extraction_method="llm+deterministic",
            processing_time=time.time() - start_time,
            llm_tokens_used=None  # Could be extracted if LLM provides it
        )
        
        return metadata, provenance
    
    async def _call_llm(self, prompt: str) -> str:
        """Call LLM with the prompt."""
        try:
            # Use langchain's invoke method
            response = await asyncio.to_thread(self.llm.invoke, prompt)
            return response.content if hasattr(response, 'content') else str(response)
        except Exception as e:
            self.logger.error(f"LLM call failed: {e}")
            raise
    
    def _build_prompt(
        self,
        chunk: DocumentChunk,
        features: DeterministicFeatures,
        context: Dict[str, Any]
    ) -> str:
        """Build the LLM prompt."""
        # Truncate chunk text if too long
        chunk_text = chunk.text
        if len(chunk_text) > 3000:
            chunk_text = chunk_text[:3000] + "\n... [truncated]"
        
        # Serialize features and context
        features_json = json.dumps({
            "entities": features.entities[:10],
            "dates": features.dates,
            "keywords": features.keywords,
            "language": features.language,
            "structural_type": features.structural_type
        }, indent=2)
        
        context_json = json.dumps(chunk.context, indent=2)
        
        return METADATA_EXTRACTION_PROMPT.format(
            chunk_text=chunk_text,
            deterministic_features_json=features_json,
            context_json=context_json
        )
    
    def _parse_llm_response(self, response: str) -> Dict[str, Any]:
        """Parse LLM JSON response."""
        # Remove markdown code blocks if present
        response = response.strip()
        if response.startswith("```json"):
            response = response[7:]
        if response.startswith("```"):
            response = response[3:]
        if response.endswith("```"):
            response = response[:-3]
        response = response.strip()
        
        try:
            return json.loads(response)
        except json.JSONDecodeError as e:
            self.logger.error(f"Failed to parse LLM JSON: {e}")
            self.logger.error(f"Response: {response[:500]}")
            raise
    
    def _create_deterministic_metadata(
        self,
        chunk: DocumentChunk,
        features: DeterministicFeatures
    ) -> ChunkMetadata:
        """Create metadata from deterministic features only."""
        metadata = ChunkMetadata(chunk_id=chunk.id)
        
        # Use entities
        metadata.entities = features.entities
        
        # Use dates
        metadata.dates = features.dates
        
        # Infer basic topic from keywords
        if features.keywords:
            metadata.main_topic = {
                "value": ", ".join(features.keywords[:3]),
                "confidence": 0.5,
                "source": "deterministic"
            }
        
        # Set domain based on keywords (very basic)
        if features.keywords:
            tech_keywords = {"network", "router", "software", "api", "code", "protocol"}
            if any(kw.lower() in tech_keywords for kw in features.keywords):
                metadata.domain = {"value": "technology", "confidence": 0.6}
        
        # Confidence overall
        metadata.confidence_overall = 0.5
        
        return metadata
    
    def _merge_llm_and_deterministic(
        self,
        chunk: DocumentChunk,
        llm_response: Dict[str, Any],
        features: DeterministicFeatures
    ) -> ChunkMetadata:
        """Merge LLM response with deterministic features, preferring deterministic."""
        metadata = ChunkMetadata(chunk_id=chunk.id)
        
        # Copy LLM fields
        metadata.main_topic = llm_response.get("main_topic")
        metadata.sub_topics = llm_response.get("sub_topics", [])
        metadata.summary = llm_response.get("summary")
        metadata.document_type = llm_response.get("document_type")
        metadata.tone = llm_response.get("tone")
        metadata.intent = llm_response.get("intent")
        metadata.domain = llm_response.get("domain")
        metadata.key_points = llm_response.get("key_points", [])
        metadata.technical_level = llm_response.get("technical_level")
        
        # PREFER deterministic dates over LLM dates
        if features.dates:
            metadata.dates = features.dates
        else:
            metadata.dates = llm_response.get("dates", [])
        
        # MERGE entities: deterministic + LLM
        entity_texts = {e["text"] for e in features.entities}
        llm_entities = llm_response.get("entities", [])
        
        # Add deterministic entities
        metadata.entities = features.entities.copy()
        
        # Add LLM entities that aren't duplicates
        for llm_ent in llm_entities:
            if llm_ent.get("text") not in entity_texts:
                metadata.entities.append(llm_ent)
        
        # Calculate overall confidence
        confidences = []
        for field in [metadata.main_topic, metadata.document_type, metadata.domain]:
            if field and isinstance(field, dict):
                confidences.append(field.get("confidence", 0.5))
        
        metadata.confidence_overall = sum(confidences) / len(confidences) if confidences else 0.5
        
        return metadata
    
    def _get_deterministic_flags(self, features: DeterministicFeatures) -> List[str]:
        """Get list of deterministic flags for provenance."""
        flags = []
        if features.entities:
            flags.append("has_ner")
        if features.dates:
            flags.append("has_dates")
        if features.keywords:
            flags.append("has_keywords")
        if features.citations:
            flags.append("has_citations")
        if features.has_table:
            flags.append("has_table")
        return flags
    
    async def infer_document_metadata(
        self,
        layout_doc: LayoutDocument,
        chunks: List[DocumentChunk],
        all_features: List[DeterministicFeatures],
        chunk_samples: Optional[List[Tuple[DocumentChunk, ChunkMetadata]]] = None
    ) -> Dict[str, Any]:
        """
        Synthesize document-level metadata in a single LLM call.

        Args:
            layout_doc: Full layout document with TOC and metadata
            chunks: All document chunks, used for the content digest
            all_features: Deterministic features per chunk, used for the verified anchors
            chunk_samples: Per-chunk LLM results, when the map-reduce path ran. When
                omitted the content digest is built deterministically from `chunks`,
                which is what makes the single-call path possible.

        Returns:
            Document-level metadata dictionary
        """
        if not self.llm or not self.use_llm:
            return {}
        
        self.logger.info("[Stage 4+] Generating document-level metadata synthesis...")
        
        # Build condensed document representation
        doc_repr = self._build_document_representation(
            layout_doc, chunks, all_features, chunk_samples
        )
        
        # Build prompt for document-level synthesis
        prompt = DOCUMENT_SYNTHESIS_PROMPT.format(
            doc_title=layout_doc.metadata.get("title") or "Untitled",
            doc_author=layout_doc.metadata.get("author") or "Unknown",
            page_count=layout_doc.page_count,
            toc_summary=doc_repr["toc_summary"],
            key_chunks_summary=doc_repr["chunks_summary"],
            keyword_sample=doc_repr["keyword_sample"],
            entity_sample=doc_repr["entity_sample"],
            date_sample=doc_repr["date_sample"]
        )
        
        # Call LLM for document-level synthesis
        try:
            response = await asyncio.wait_for(
                self._call_llm(prompt),
                timeout=DOC_SYNTHESIS_TIMEOUT_SECONDS
            )
            doc_metadata = self._parse_llm_response(response)
            self.logger.info("[Stage 4+] Document-level synthesis complete")
            return doc_metadata
        except Exception as e:
            self.logger.warning(f"[Stage 4+] Document synthesis failed: {e}")
            return {}
    
    def _build_document_representation(
        self,
        layout_doc: LayoutDocument,
        chunks: List[DocumentChunk],
        all_features: List[DeterministicFeatures],
        chunk_samples: Optional[List[Tuple[DocumentChunk, ChunkMetadata]]] = None
    ) -> Dict[str, str]:
        """Build condensed representation for document-level synthesis."""
        
        # Outline: real TOC if the PDF has one, otherwise the detected headings. Papers
        # and scanned documents almost never carry a TOC, so falling back to headings is
        # what gives the model an outline at all for those.
        toc_summary = "No outline available"
        if layout_doc.toc:
            toc_summary = "\n".join(
                f"- {item['title']} (page {item['page']})" for item in layout_doc.toc[:MAX_OUTLINE_ITEMS]
            )
        else:
            headings = [
                b.text.strip().replace("\n", " ")
                for b in layout_doc.blocks
                if b.block_type == "heading" and b.text.strip()
            ]
            if headings:
                toc_summary = "\n".join(f"- {h}" for h in headings[:MAX_OUTLINE_ITEMS])
        
        if chunk_samples is not None:
            chunks_summary = self._summaries_digest(chunk_samples)
        else:
            chunks_summary = self._content_digest(chunks)
        
        # Verified anchors come from the deterministic features of every chunk, not just
        # the LLM-processed ones, so they are identical on both paths.
        keyword_counter: Counter = Counter()
        entity_counter: Counter = Counter()
        all_dates: List[str] = []
        for features in all_features:
            keyword_counter.update(kw for kw in features.keywords if kw)
            entity_counter.update(e.get("text", "") for e in features.entities if e.get("text"))
            all_dates.extend(d.get("raw", "") for d in features.dates if d.get("raw"))
        
        keyword_sample = ", ".join(kw for kw, _ in keyword_counter.most_common(15)) or "No keywords"
        entity_sample = ", ".join(e for e, _ in entity_counter.most_common(15)) or "No entities"
        date_sample = ", ".join(dict.fromkeys(all_dates))[:500] or "No dates"
        
        return {
            "toc_summary": toc_summary,
            "chunks_summary": chunks_summary,
            "keyword_sample": keyword_sample,
            "entity_sample": entity_sample,
            "date_sample": date_sample
        }
    
    def _summaries_digest(
        self,
        chunk_samples: List[Tuple[DocumentChunk, ChunkMetadata]]
    ) -> str:
        """Digest built from per-chunk LLM summaries (map-reduce path)."""
        lines = []
        for chunk, metadata in chunk_samples[:MAX_DIGEST_SECTIONS]:
            summary = metadata.summary
            if isinstance(summary, dict) and summary.get("value"):
                lines.append(f"- Page {chunk.page_num}: {summary['value']}")
            elif isinstance(metadata.main_topic, dict) and metadata.main_topic.get("value"):
                lines.append(f"- Page {chunk.page_num}: Topic - {metadata.main_topic['value']}")
        return "\n".join(lines) if lines else "No summaries available"
    
    def _content_digest(self, chunks: List[DocumentChunk]) -> str:
        """
        Digest built from the document text itself (single-call path).

        The opening of each chunk carries the section's thesis, so a fixed prefix per
        chunk buys most of the signal a per-chunk LLM summary would have produced — at no
        additional call. The prefix budget shrinks as the chunk count grows so that the
        digest stays inside the same token envelope for a 6-page paper and a 300-page
        manual, which is what lets one prompt serve both.
        """
        if not chunks:
            return "No content available"
        
        per_chunk_chars = max(
            MIN_DIGEST_CHARS_PER_CHUNK,
            DIGEST_CHAR_BUDGET // max(len(chunks), 1)
        )
        
        lines = []
        for chunk in chunks[:MAX_DIGEST_SECTIONS]:
            text = " ".join(chunk.text.split())
            if not text:
                continue
            excerpt = text[:per_chunk_chars]
            if len(text) > per_chunk_chars:
                excerpt += "..."
            heading = chunk.context.get("prev_heading", "") or ""
            heading = " ".join(heading.split())[:80]
            label = f"Page {chunk.page_num}" + (f" / {heading}" if heading else "")
            lines.append(f"[{label}] {excerpt}")
        
        return "\n\n".join(lines) if lines else "No content available"


# =============================================================================
# Stage 5: Validation & Normalization
# =============================================================================

# JSON Schema for metadata validation
METADATA_SCHEMA = {
    "type": "object",
    "properties": {
        "main_topic": {
            "type": ["object", "null"],
            "properties": {
                "value": {"type": ["string", "null"]},
                "confidence": {"type": "number", "minimum": 0, "maximum": 1},
                "source": {"type": "string"}
            }
        },
        "document_type": {
            "type": ["object", "null"],
            "properties": {
                "value": {"type": ["string", "null"]},
                "confidence": {"type": "number", "minimum": 0, "maximum": 1}
            }
        },
        "domain": {
            "type": ["object", "null"],
            "properties": {
                "value": {"type": ["string", "null"]},
                "confidence": {"type": "number", "minimum": 0, "maximum": 1}
            }
        }
    }
}


class MetadataValidator:
    """Ensure output quality and consistency."""
    
    def __init__(self, logger: logging.Logger):
        self.logger = logger
    
    def validate(
        self,
        metadata: ChunkMetadata,
        features: DeterministicFeatures,
        provenance: Provenance
    ) -> Tuple[ChunkMetadata, Provenance]:
        """
        Validate and normalize metadata.
        
        Args:
            metadata: Chunk metadata to validate
            features: Deterministic features for comparison
            provenance: Provenance information
            
        Returns:
            Tuple of (validated metadata, updated provenance)
        """
        # JSON schema validation
        if JSONSCHEMA_AVAILABLE:
            try:
                jsonschema.validate(metadata.to_dict(), METADATA_SCHEMA)
            except jsonschema.ValidationError as e:
                self.logger.warning(f"[Stage 5] Schema validation failed: {e}")
                provenance.confidence_adjustments.append({
                    "reason": "schema_validation_failed",
                    "delta": -0.1
                })
        
        # Date conflict detection
        if features.dates and metadata.dates:
            conflicts = self._detect_date_conflicts(features.dates, metadata.dates)
            if conflicts:
                self.logger.warning(f"[Stage 5] Date conflicts detected: {conflicts}")
                provenance.confidence_adjustments.append({
                    "reason": "date_conflict",
                    "delta": -0.2
                })
                # Prefer deterministic dates
                metadata.dates = features.dates
        
        # Entity deduplication
        metadata.entities = self._deduplicate_entities(metadata.entities)
        
        # Normalize confidence
        metadata = self._normalize_confidence(metadata, provenance)
        
        return metadata, provenance
    
    def _detect_date_conflicts(
        self,
        deterministic_dates: List[Dict],
        llm_dates: List[Dict]
    ) -> List[str]:
        """Detect conflicts between deterministic and LLM dates."""
        conflicts = []
        
        det_isos = {d.get("iso") for d in deterministic_dates if d.get("iso")}
        llm_isos = {d.get("iso") for d in llm_dates if d.get("iso")}
        
        # Check if LLM has dates not in deterministic
        extra_dates = llm_isos - det_isos
        if extra_dates:
            conflicts.append(f"LLM added dates not found by deterministic: {extra_dates}")
        
        return conflicts
    
    def _deduplicate_entities(self, entities: List[Dict]) -> List[Dict]:
        """Deduplicate entities by text and limit to top 20."""
        seen = set()
        unique = []
        for ent in entities:
            text_lower = ent.get("text", "").lower()
            if text_lower and text_lower not in seen:
                seen.add(text_lower)
                unique.append(ent)
                if len(unique) >= 20:
                    break
        return unique
    
    def _normalize_confidence(
        self,
        metadata: ChunkMetadata,
        provenance: Provenance
    ) -> ChunkMetadata:
        """Apply confidence adjustments."""
        # Apply adjustments to overall confidence
        total_delta = sum(adj["delta"] for adj in provenance.confidence_adjustments)
        metadata.confidence_overall = max(0.0, min(1.0, metadata.confidence_overall + total_delta))
        
        return metadata


# =============================================================================
# Stage 7: Document-Level Aggregation
# =============================================================================

class DocumentAggregator:
    """Consolidate chunk-level metadata into document metadata."""
    
    def __init__(self, logger: logging.Logger):
        self.logger = logger
    
    def aggregate(
        self,
        chunk_metadatas: List[Tuple[ChunkMetadata, Provenance]],
        layout_doc: LayoutDocument,
        features_list: List[DeterministicFeatures],
        chunks: List[DocumentChunk],
        doc_synthesis: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        Aggregate chunk metadata into document-level metadata.
        
        Args:
            chunk_metadatas: List of (ChunkMetadata, Provenance) tuples
            layout_doc: Original layout document
            features_list: Deterministic features per chunk, for language and citations
            chunks: Chunks, for the true word count
            doc_synthesis: Optional document-level LLM synthesis results
            
        Returns:
            Document-level metadata dictionary
        """
        self.logger.info(f"[Stage 7] Aggregating {len(chunk_metadatas)} chunks")
        start_time = time.time()
        
        metadatas = [m for m, p in chunk_metadatas]
        provenances = [p for m, p in chunk_metadatas]
        
        # Separate LLM-processed vs deterministic-only chunks
        llm_metadatas = []
        deterministic_metadatas = []
        
        for m, p in chunk_metadatas:
            if p.extraction_method and "llm" in p.extraction_method:
                llm_metadatas.append(m)
            else:
                deterministic_metadatas.append(m)
        
        self.logger.info(f"[Stage 7] Processing {len(llm_metadatas)} LLM chunks, "
                        f"{len(deterministic_metadatas)} deterministic-only chunks")
        
        primary = self._select_primary_fields(
            metadatas, llm_metadatas, deterministic_metadatas, doc_synthesis
        )
        main_topics = primary["main_topics"]
        document_type = primary["document_type"]
        domain = primary["domain"]
        summary = primary["summary"]
        sub_topics = primary["sub_topics"]
        
        # Aggregate entities (use all chunks - deterministic features are reliable)
        key_entities = self._aggregate_entities(metadatas)
        
        # Aggregate dates (use all chunks)
        date_range = self._aggregate_dates(metadatas)
        
        # Calculate overall confidence (weight LLM chunks higher)
        if llm_metadatas:
            llm_conf = sum(m.confidence_overall for m in llm_metadatas) / len(llm_metadatas)
            if deterministic_metadatas:
                det_conf = sum(m.confidence_overall for m in deterministic_metadatas) / len(deterministic_metadatas)
                # 70% weight to LLM, 30% to deterministic
                confidence_overall = 0.7 * llm_conf + 0.3 * det_conf
            else:
                confidence_overall = llm_conf
        else:
            confidence_overall = sum(m.confidence_overall for m in metadatas) / len(metadatas) if metadatas else 0.5
        
        # Real word count from the chunks. This was previously
        # sum(confidence_overall * 500), i.e. a confidence score scaled by 500 rather than
        # a count of words, so the reported figure was unrelated to document length.
        word_count = sum(chunk.word_count for chunk in chunks)
        
        document_metadata = {
            "main_topics": main_topics,
            "sub_topics": sub_topics,
            "key_themes": self._normalize_string_list(
                doc_synthesis.get("key_themes") if doc_synthesis else None
            ),
            "document_type": document_type,
            "domain": domain,
            "technical_level": doc_synthesis.get("technical_level") if doc_synthesis else None,
            "target_audience": doc_synthesis.get("target_audience") if doc_synthesis else None,
            "language": self._get_primary_language(features_list),
            "page_count": layout_doc.page_count,
            "word_count": word_count,
            "date_range": date_range,
            "key_entities": key_entities,
            "identifiers": self._aggregate_identifiers(features_list, layout_doc),
            "summary": summary,
            "confidence_overall": round(confidence_overall, 3)
        }
        
        self.logger.info(f"[Stage 7] Aggregation completed in {time.time() - start_time:.2f}s")
        
        return document_metadata
    
    def _select_primary_fields(
        self,
        metadatas: List[ChunkMetadata],
        llm_metadatas: List[ChunkMetadata],
        deterministic_metadatas: List[ChunkMetadata],
        doc_synthesis: Optional[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """
        Choose the high-level fields, preferring document synthesis over chunk voting.

        Synthesis sees the whole document at once, so its answers are coherent; the chunk
        aggregation below is a genuine fallback for when the synthesis call failed or LLM
        inference is disabled entirely.
        """
        if not doc_synthesis:
            return {
                "main_topics": self._aggregate_topics_weighted(llm_metadatas, deterministic_metadatas),
                "document_type": self._aggregate_document_type_weighted(llm_metadatas, deterministic_metadatas),
                "domain": self._aggregate_domain_weighted(llm_metadatas, deterministic_metadatas),
                "summary": self._create_summary(metadatas),
                "sub_topics": self._extract_subtopics(metadatas),
            }
        
        self.logger.info("[Stage 7] Using document-level synthesis for primary metadata")
        main_topics = doc_synthesis.get("main_topic")
        
        # Boost confidence for synthesis results
        if isinstance(main_topics, dict):
            main_topics["confidence"] = min(1.0, main_topics.get("confidence", 0.8) + 0.1)
        
        # Sub-topics come from synthesis, which sees the whole document. The chunk-level
        # fallback collected them into a set(), so ordering was arbitrary and the
        # truncation to 8 dropped items unpredictably.
        sub_topics = self._normalize_string_list(doc_synthesis.get("sub_topics"))
        
        return {
            "main_topics": main_topics,
            "document_type": doc_synthesis.get("document_type"),
            "domain": doc_synthesis.get("domain"),
            "summary": doc_synthesis.get("overall_summary"),
            "sub_topics": sub_topics or self._extract_subtopics(metadatas),
        }
    
    def _aggregate_entities(self, metadatas: List[ChunkMetadata]) -> List[Dict[str, Any]]:
        """Aggregate entities across chunks."""
        entity_counter = Counter()
        entity_types = {}
        entity_confidences = defaultdict(list)
        
        for meta in metadatas:
            for ent in meta.entities:
                text = ent.get("text", "")
                if text:
                    entity_counter[text] += 1
                    entity_types[text] = ent.get("type", "UNKNOWN")
                    entity_confidences[text].append(ent.get("confidence", 0.5))
        
        # Keep entities mentioned 2+ times
        key_entities = []
        for text, count in entity_counter.most_common(20):
            if count >= 2:
                avg_confidence = sum(entity_confidences[text]) / len(entity_confidences[text])
                key_entities.append({
                    "text": text,
                    "type": entity_types[text],
                    "mentions": count,
                    "confidence": round(avg_confidence, 3)
                })
        
        return key_entities
    
    def _aggregate_dates(self, metadatas: List[ChunkMetadata]) -> Dict[str, Any]:
        """Find date range from all dates."""
        all_dates = []
        
        for meta in metadatas:
            for date_dict in meta.dates:
                iso_date = date_dict.get("iso")
                if iso_date:
                    all_dates.append(iso_date)
        
        if all_dates:
            return {
                "earliest": min(all_dates),
                "latest": max(all_dates)
            }
        
        return {}
    
    def _create_summary(self, metadatas: List[ChunkMetadata]) -> str:
        """Create document summary from chunk summaries."""
        summaries = []
        
        # Get summaries from first, middle, and last chunks
        indices = [0, len(metadatas) // 2, len(metadatas) - 1] if len(metadatas) > 2 else list(range(len(metadatas)))
        
        for i in indices:
            if i < len(metadatas) and metadatas[i].summary and metadatas[i].summary.get("value"):
                summaries.append(metadatas[i].summary["value"])
        
        if summaries:
            return " ".join(summaries[:3])
        
        return "Document metadata extracted."
    
    def _extract_subtopics(self, metadatas: List[ChunkMetadata]) -> List[str]:
        """Extract unique subtopics from all chunks, limited to 10."""
        subtopics = set()
        for meta in metadatas:
            for subtopic in meta.sub_topics:
                if isinstance(subtopic, dict) and subtopic.get("value"):
                    subtopics.add(subtopic["value"])
                    if len(subtopics) >= 10:
                        return list(subtopics)
        return list(subtopics)
    
    def _get_primary_language(self, features_list: List[DeterministicFeatures]) -> Dict[str, Any]:
        """
        Get primary language by majority vote over per-chunk detection.

        This used to return a hardcoded {"en", 0.9} while langdetect ran on every chunk
        and its result was discarded, so any non-English document was mislabelled.
        """
        votes: Counter = Counter()
        confidences = defaultdict(list)
        
        for features in features_list:
            code = (features.language or {}).get("code")
            if code:
                votes[code] += 1
                confidences[code].append((features.language or {}).get("confidence", 0.5))
        
        if not votes:
            return {"value": "unknown", "confidence": 0.0}
        
        code, count = votes.most_common(1)[0]
        # Confidence combines the detector's own certainty with how consistently the
        # document voted for this language.
        detector_confidence = sum(confidences[code]) / len(confidences[code])
        agreement = count / sum(votes.values())
        return {
            "value": code,
            "confidence": round(detector_confidence * agreement, 3)
        }
    
    def _aggregate_identifiers(
        self,
        features_list: List[DeterministicFeatures],
        layout_doc: LayoutDocument
    ) -> Dict[str, Any]:
        """
        Collect document identifiers: DOIs, arXiv IDs, embedded title and author.

        DeterministicExtractor already extracted citations per chunk, but nothing ever
        read them: they were not in `essential_fields`, so DOIs on an academic paper were
        parsed and then dropped. They are strong retrieval keys, so they are surfaced here.
        """
        dois, arxiv_ids = [], []
        for features in features_list:
            for citation in features.citations:
                if citation.startswith("10."):
                    dois.append(citation.rstrip(".,;"))
                elif citation.lower().startswith("arxiv:"):
                    arxiv_ids.append(citation)
        
        identifiers: Dict[str, Any] = {}
        if dois:
            identifiers["doi"] = list(dict.fromkeys(dois))[:5]
        if arxiv_ids:
            identifiers["arxiv"] = list(dict.fromkeys(arxiv_ids))[:5]
        
        embedded_title = (layout_doc.metadata.get("title") or "").strip()
        embedded_author = (layout_doc.metadata.get("author") or "").strip()
        if embedded_title:
            identifiers["embedded_title"] = embedded_title
        if embedded_author:
            identifiers["embedded_author"] = embedded_author
        
        return identifiers
    
    @staticmethod
    def _normalize_string_list(value: Any, limit: int = 8) -> List[str]:
        """
        Coerce an LLM list field to clean, deduplicated strings.

        The model returns either plain strings or {"value": ...} objects depending on the
        field, so both shapes are accepted rather than trusting one.
        """
        if not isinstance(value, list):
            return []
        
        seen = set()
        result = []
        for item in value:
            if isinstance(item, dict):
                text = item.get("value") or item.get("text") or ""
            else:
                text = item
            if not isinstance(text, str):
                continue
            text = " ".join(text.split())
            key = text.lower()
            if text and key not in seen:
                seen.add(key)
                result.append(text)
                if len(result) >= limit:
                    break
        return result
    
    def _aggregate_topics_weighted(
        self,
        llm_metadatas: List[ChunkMetadata],
        deterministic_metadatas: List[ChunkMetadata]
    ) -> List[Dict[str, Any]]:
        """Aggregate topics with weighting preference for LLM results (3x weight)."""
        topic_scores = defaultdict(float)
        topic_confidences = defaultdict(list)
        
        # Process both metadata types with different weights
        for meta, weight in [(llm_metadatas, 3.0), (deterministic_metadatas, 1.0)]:
            for m in meta:
                if m.main_topic and m.main_topic.get("value"):
                    topic = m.main_topic["value"]
                    confidence = m.main_topic.get("confidence", 0.5)
                    topic_scores[topic] += weight * confidence
                    topic_confidences[topic].append(confidence)
        
        # Get top 3 topics
        return [
            {
                "value": topic,
                "confidence": round(min(sum(topic_confidences[topic]) / len(topic_confidences[topic]) * 1.1, 1.0), 3),
                "score": round(score, 2)
            }
            for topic, score in sorted(topic_scores.items(), key=lambda x: x[1], reverse=True)[:3]
        ]
    
    def _aggregate_weighted_field(
        self,
        llm_metadatas: List[ChunkMetadata],
        deterministic_metadatas: List[ChunkMetadata],
        field_name: str,
        default_value: str = "other"
    ) -> Dict[str, Any]:
        """Generic weighted aggregation for document_type and domain fields."""
        scores = defaultdict(float)
        
        # Process both metadata types with different weights
        for meta, weight in [(llm_metadatas, 3.0), (deterministic_metadatas, 1.0)]:
            for m in meta:
                field_value = getattr(m, field_name, None)
                if field_value and field_value.get("value"):
                    value = field_value["value"]
                    confidence = field_value.get("confidence", 0.5)
                    scores[value] += weight * confidence
        
        if scores:
            top_value = max(scores, key=scores.get)
            total_score = sum(scores.values())
            confidence = scores[top_value] / total_score if total_score > 0 else 0.5
            return {"value": top_value, "confidence": round(min(confidence, 1.0), 3)}
        
        return {"value": default_value, "confidence": 0.3}
    
    def _aggregate_document_type_weighted(
        self,
        llm_metadatas: List[ChunkMetadata],
        deterministic_metadatas: List[ChunkMetadata]
    ) -> Dict[str, Any]:
        """Aggregate document type with weighting preference for LLM results."""
        return self._aggregate_weighted_field(llm_metadatas, deterministic_metadatas, "document_type", "other")
    
    def _aggregate_domain_weighted(
        self,
        llm_metadatas: List[ChunkMetadata],
        deterministic_metadatas: List[ChunkMetadata]
    ) -> Dict[str, Any]:
        """Aggregate domain with weighting preference for LLM results."""
        return self._aggregate_weighted_field(llm_metadatas, deterministic_metadatas, "domain", "other")


# =============================================================================
# Main Orchestrator: Metadata Extractor
# =============================================================================

class MetadataExtractor:
    """
    Main orchestrator that coordinates all 8 stages of metadata extraction.
    Integrated into upload service pipeline.
    """
    
    def __init__(
        self,
        metrics: Optional[PrometheusMetrics] = None,
        use_llm: bool = True,
        verbose: bool = False
    ):
        """
        Initialize the metadata extractor.
        
        Args:
            metrics: Optional Prometheus metrics
            use_llm: Enable LLM inference (if False, deterministic-only)
            verbose: Enable verbose logging
        """
        # Set up logging
        log_level = logging.DEBUG if verbose else logging.INFO
        self.logger = logging.getLogger(__name__)
        self.logger.setLevel(log_level)
        
        self.use_llm = use_llm
        self.metrics = metrics
        
        # Initialize stage components
        self.layout_parser = LayoutParser(self.logger)
        self.chunker = HybridChunker(self.logger)
        self.deterministic_extractor = DeterministicExtractor(self.logger)
        self.complexity_classifier = ChunkComplexityClassifier(self.logger)
        self.llm_inferencer = LLMMetadataInferencer(self.logger, use_llm=use_llm)
        self.validator = MetadataValidator(self.logger)
        self.aggregator = DocumentAggregator(self.logger)
        
        self.logger.info(f"MetadataExtractor initialized (use_llm={use_llm})")
    
    async def extract_metadata(
        self,
        filename: str,
        content: bytes,
        provided_metadata: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        Extract metadata from PDF using 8-stage pipeline.
        
        Args:
            filename: PDF filename
            content: PDF file content as bytes
            provided_metadata: Optional user-provided metadata to merge
            
        Returns:
            Complete metadata dictionary optimized for retrieval
        """
        self.logger.info("=" * 80)
        self.logger.info(f"Starting metadata extraction for: {filename}")
        self.logger.info("=" * 80)
        
        overall_start_time = time.time()
        
        try:
            # Stage 1: Layout-Aware PDF Parsing
            layout_doc = self.layout_parser.parse_pdf(content, filename)
            
            # Stage 2: Hybrid Semantic-Structural Chunking
            chunks = self.chunker.chunk_document(layout_doc)
            
            # Stage 3: Extract deterministic features for ALL chunks
            self.logger.info(f"[Stage 3] Extracting deterministic features from {len(chunks)} chunks...")
            features_list = []
            for chunk in chunks:
                features = self.deterministic_extractor.extract_features(chunk)
                features_list.append(features)
            
            # Stage 3.5: Decide the synthesis strategy.
            #
            # Small documents take the single-call path: no per-chunk LLM calls at all,
            # because document synthesis is what actually populates the output and it can
            # read a deterministic digest of the text directly.
            strategy, routing_decision, llm_chunk_indices = self._choose_strategy(
                chunks, features_list
            )
            
            # Stages 4-6: Process chunks (LLM or deterministic-only based on routing)
            chunk_results = await self._process_chunks(
                chunks, features_list, llm_chunk_indices, layout_doc, filename
            )
            llm_call_count = len(llm_chunk_indices)
            
            self.logger.info(f"[Stage 4] Completed chunk processing: {llm_call_count} chunk LLM calls, "
                           f"{len(chunks) - llm_call_count} deterministic-only")
            
            # Stage 4+: Document-level LLM synthesis. On the single-call path this is the
            # only LLM call the pipeline makes.
            doc_synthesis = None
            if self.use_llm:
                chunk_samples = None
                if llm_chunk_indices:
                    chunk_samples = [(chunks[i], chunk_results[i][0])
                                     for i in sorted(llm_chunk_indices)]
                
                doc_synthesis = await self.llm_inferencer.infer_document_metadata(
                    layout_doc, chunks, features_list, chunk_samples=chunk_samples
                )
                llm_call_count += 1  # Count document synthesis call
            
            # Stage 7: Document-Level Aggregation
            document_metadata = self.aggregator.aggregate(
                chunk_results, layout_doc, features_list, chunks, doc_synthesis=doc_synthesis
            )
            
            # Add routing statistics to metadata
            document_metadata["routing_stats"] = {
                "total_chunks": len(chunks),
                "strategy": strategy,
                "llm_processed_chunks": len(llm_chunk_indices),
                "deterministic_only_chunks": len(chunks) - len(llm_chunk_indices),
                "total_llm_calls": llm_call_count,
                "complexity_distribution": (
                    routing_decision["complexity_distribution"] if routing_decision else {}
                )
            }
            
            # Stage 8: Optimize for retrieval
            optimized_metadata = self._optimize_metadata_for_retrieval(document_metadata)
            
            # Merge with provided metadata (user-provided takes priority)
            if provided_metadata:
                optimized_metadata.update({k: v for k, v in provided_metadata.items() if v is not None})
            
            # Add final metadata
            final_output = {
                **optimized_metadata,
                "extracted_at": datetime.utcnow().isoformat(),
                "file_size": len(content),
                "original_filename": filename,
                "extraction_method": "llm_enhanced" if llm_call_count > 0 else "deterministic_only"
            }
            
            # Record metrics
            if self.metrics:
                duration = time.time() - overall_start_time
                self.metrics.record_business_operation("metadata_extraction", duration, True)
            
            self.logger.info("=" * 80)
            self.logger.info(f"Extraction completed in {time.time() - overall_start_time:.2f}s")
            self.logger.info(f"Overall confidence: {optimized_metadata.get('confidence_overall', 0):.3f}")
            if "routing_stats" in document_metadata:
                stats = document_metadata["routing_stats"]
                self.logger.info(f"LLM usage ({stats['strategy']}): {stats['total_llm_calls']} call(s) "
                               f"for {stats['total_chunks']} chunks")
            self.logger.info("=" * 80)
            
            return final_output
            
        except Exception as e:
            self.logger.error(f"Metadata extraction failed: {e}")
            if self.metrics:
                self.metrics.record_error(type(e).__name__, "metadata_extraction")
            raise
    
    def _choose_strategy(
        self,
        chunks: List[DocumentChunk],
        features_list: List[DeterministicFeatures]
    ) -> Tuple[str, Optional[Dict[str, Any]], set]:
        """
        Decide how many LLM calls this document warrants.

        Returns the strategy name, the routing decision when one was computed, and the set
        of chunk indices to infer individually. The single-call strategy returns an empty
        set: document synthesis alone produces the output for documents that fit.
        """
        if not self.use_llm:
            return "deterministic_only", None, set()
        
        total_words = sum(chunk.word_count for chunk in chunks)
        if total_words <= SINGLE_CALL_WORD_LIMIT:
            self.logger.info(
                f"[Stage 3.5] Single-call path: {total_words} words "
                f"<= {SINGLE_CALL_WORD_LIMIT} limit, skipping per-chunk LLM calls"
            )
            return "single_call", None, set()
        
        routing_decision = self.complexity_classifier.select_chunks_for_llm(
            chunks, features_list, max_llm_chunks=MAX_LLM_CHUNKS
        )
        return "map_reduce", routing_decision, set(routing_decision["llm_chunk_indices"])
    
    async def _process_chunks(
        self,
        chunks: List[DocumentChunk],
        features_list: List[DeterministicFeatures],
        llm_chunk_indices: set,
        layout_doc: LayoutDocument,
        filename: str
    ) -> List[Tuple[ChunkMetadata, Provenance]]:
        """
        Run stages 4-6 for every chunk, LLM-inferring only the selected ones.

        The selected chunks are inferred concurrently under a semaphore. They were
        previously awaited one at a time inside the chunk loop, which serialised every
        call: with a 30s timeout and three retries a document could spend minutes waiting
        on work that has no ordering dependency at all.
        """
        results: List[Optional[Tuple[ChunkMetadata, Provenance]]] = [None] * len(chunks)
        semaphore = asyncio.Semaphore(LLM_CHUNK_CONCURRENCY)
        doc_title = layout_doc.metadata.get("title") or filename
        
        async def infer(index: int) -> None:
            context = {
                "chunk_index": index,
                "total_chunks": len(chunks),
                "document_title": doc_title
            }
            async with semaphore:
                results[index] = await self.llm_inferencer.infer_metadata(
                    chunks[index], features_list[index], context
                )
        
        if llm_chunk_indices:
            await asyncio.gather(*(infer(i) for i in sorted(llm_chunk_indices)))
        
        # Everything not sent to the LLM gets deterministic-only metadata.
        for i, (chunk, features) in enumerate(zip(chunks, features_list)):
            if results[i] is None:
                chunk_start = time.time()
                results[i] = (
                    self.llm_inferencer._create_deterministic_metadata(chunk, features),
                    Provenance(
                        deterministic_flags=self.llm_inferencer._get_deterministic_flags(features),
                        extraction_method="deterministic_only (routing)",
                        processing_time=time.time() - chunk_start
                    )
                )
        
        # Stage 5: Validation & Normalization
        validated = []
        for i, features in enumerate(features_list):
            chunk_metadata, provenance = results[i]
            validated.append(self.validator.validate(chunk_metadata, features, provenance))
        
        return validated
    
    def _optimize_metadata_for_retrieval(self, document_metadata: Dict[str, Any]) -> Dict[str, Any]:
        """
        Optimize document metadata for retrieval by removing noise and keeping only relevant fields.
        
        Args:
            document_metadata: Raw document metadata
            
        Returns:
            Optimized metadata suitable for retrieval
        """
        optimized = {}
        
        # Keep essential fields for retrieval.
        #
        # identifiers (DOI/arXiv/embedded title) and key_themes are included because they
        # were being computed and then discarded here; a DOI in particular is the single
        # most precise retrieval key an academic PDF carries.
        essential_fields = [
            "main_topics", "sub_topics", "key_themes", "document_type", "domain",
            "technical_level", "target_audience", "summary", "language",
            "page_count", "word_count", "date_range", "key_entities",
            "identifiers", "confidence_overall"
        ]
        
        for field in essential_fields:
            value = document_metadata.get(field)
            # Drop empty containers so consumers do not have to distinguish "absent" from
            # "present but empty", but keep falsy scalars like a 0 word count.
            if value or isinstance(value, (int, float)):
                optimized[field] = value
        
        # Filter sub_topics - deduplicate and limit to 8
        if "sub_topics" in optimized and isinstance(optimized["sub_topics"], list):
            seen = set()
            optimized["sub_topics"] = [
                topic for topic in optimized["sub_topics"]
                if (topic_norm := (topic.lower().strip() if isinstance(topic, str) else str(topic).lower().strip()))
                and topic_norm not in seen and not seen.add(topic_norm)
            ][:8]
        
        # Filter key_entities - remove noise and keep top 12
        if "key_entities" in optimized:
            chunk_count = document_metadata.get("routing_stats", {}).get("total_chunks", 0)
            optimized["key_entities"] = self._filter_entities_for_retrieval(
                optimized["key_entities"], chunk_count
            )
        
        return optimized
    
    # Entity types worth surfacing for retrieval, weighted by how well they identify a
    # document. Naming the subject (a person, organisation, product, law or place) is a
    # much stronger retrieval signal than a date or a percentage, which tend to be
    # incidental to the text.
    ENTITY_TYPE_WEIGHTS = {
        "PRODUCT": 2.0,
        "ORG": 1.8,
        "LAW": 1.8,
        "PERSON": 1.5,
        "GPE": 1.2,
        "DATE": 0.6,
        "MONEY": 0.6,
        "PERCENT": 0.4,
    }
    
    def _filter_entities_for_retrieval(
        self,
        entities: List[Dict[str, Any]],
        chunk_count: int = 0
    ) -> List[Dict[str, Any]]:
        """
        Filter entities to keep only high-value ones for retrieval.

        Selection is domain-agnostic and relative to document length. The previous version
        scored entities against a hardcoded list of Cisco networking terms
        (BGP/OSPF/MPLS/"Router X"), so on any other kind of document nothing qualified as
        high-value and every entity had to clear a flat 3-mention bar. A short paper rarely
        mentions anything three times, which is why academic uploads came back with an
        almost empty key_entities. The bar now scales with the number of chunks and the
        ranking uses entity type instead of subject-matter keywords.
        
        Args:
            entities: List of entity dictionaries
            chunk_count: Number of chunks in the document, used to scale the threshold
            
        Returns:
            Filtered list of entities
        """
        filtered = []
        
        # Noise patterns to exclude - all structural or lexical, not domain-specific
        noise_patterns = [
            r'^[a-z]\s*-\s*[A-Z]+$',  # "e - EGP", "i - ISIS" legend rows
            r'^(Description|Command|Table|Figure|Page|Note|Example|Step|Section|Appendix)\b',  # Table/doc headers
            r'^\w{1,2}$',  # Single/double letter abbreviations
            r'[\n\r\t]',  # Contains formatting characters
            r'^(the|and|for|with|from|that|this|these|those)\s+',  # Common words
            r'(\\n|\\r|\\t)',  # Escaped formatting characters
            r'^\d+$',  # Pure numbers
            r'^[\W_]+$',  # Punctuation-only OCR artifacts
        ]
        
        # A document mentioning something twice is meaningful; a 300-chunk manual needs a
        # higher bar or the list fills with incidental names.
        threshold = max(2, round(chunk_count * 0.05))
        
        for entity in entities:
            text = entity.get("text", "").strip()
            mentions = entity.get("mentions", 0)
            entity_type = entity.get("type", "UNKNOWN")
            
            # Skip if too short or too long
            if len(text) < 2 or len(text) > 100:
                continue
            
            # Skip if matches noise patterns
            if any(re.search(pattern, text, re.IGNORECASE) for pattern in noise_patterns):
                continue
            
            type_weight = self.ENTITY_TYPE_WEIGHTS.get(entity_type, 1.0)
            
            # Well-identified types clear a lower bar, weak ones a higher one.
            if mentions < max(2, round(threshold / type_weight)):
                continue
            
            filtered.append({
                "text": text,
                "type": entity_type,
                "mentions": mentions,
                "quality_score": mentions * type_weight
            })
        
        # Sort by quality score
        filtered.sort(key=lambda x: x["quality_score"], reverse=True)
        
        # Remove quality_score from output and keep top 12
        result = []
        for entity in filtered[:12]:
            result.append({
                "text": entity["text"],
                "type": entity["type"],
                "mentions": entity["mentions"]
            })
        
        return result

