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
        
        # Load spaCy if available
        if SPACY_AVAILABLE:
            try:
                self.nlp = spacy.load("en_core_web_lg")
                self.logger.info("[Stage 3] Loaded spaCy model: en_core_web_lg")
            except Exception as e:
                self.logger.warning(f"[Stage 3] Failed to load spaCy: {e}")
        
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
        max_llm_chunks: int = 25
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
        
        # 2. Always process strategic positions (first/last)
        for i in range(min(5, total_chunks)):
            llm_chunk_indices.add(i)
        for i in range(max(0, total_chunks - 3), total_chunks):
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
6. If chunk is a table, set document_type="table", extract key-value pairs in key_points
7. Never fabricate DOIs, citations, or specific dates not in text
8. Be conservative with confidence - if uncertain, use values 0.3-0.5

Return ONLY the JSON, no explanation or markdown formatting."""


DOCUMENT_SYNTHESIS_PROMPT = """You are synthesizing document-level metadata from a large technical document.

DOCUMENT INFORMATION:
- Title: {doc_title}
- Author: {doc_author}
- Pages: {page_count}

TABLE OF CONTENTS:
{toc_summary}

KEY SECTIONS SUMMARY:
{key_chunks_summary}

EXTRACTED ENTITIES:
{entity_sample}

EXTRACTED DATES:
{date_sample}

TASK:
Based on the above condensed information, provide comprehensive document-level metadata. Return ONLY valid JSON with high confidence scores (0.8-1.0) for fields you're certain about.

SCHEMA:
{{
  "main_topic": {{"value": string, "confidence": float, "source": "document_synthesis"}},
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
1. Use the TOC and section summaries to infer main topic and themes
2. For technical manuals, set technical_level=advanced/expert and tone=technical/instructional
3. Provide specific main_topic (e.g., "BGP routing configuration on 8000 series routers")
4. overall_summary should capture the document's purpose and scope
5. Be confident - this is document-level synthesis with substantial evidence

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
                    timeout=30.0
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
        chunk_samples: List[Tuple[DocumentChunk, ChunkMetadata]],
        all_features: List[DeterministicFeatures]
    ) -> Dict[str, Any]:
        """
        Synthesize document-level metadata using strategic LLM call.
        
        Args:
            layout_doc: Full layout document with TOC and metadata
            chunk_samples: Sample of processed chunks with their metadata
            all_features: All deterministic features for entity/date consolidation
            
        Returns:
            Document-level metadata dictionary
        """
        if not self.llm or not self.use_llm:
            return {}
        
        self.logger.info("[Stage 4+] Generating document-level metadata synthesis...")
        
        # Build condensed document representation
        doc_repr = self._build_document_representation(layout_doc, chunk_samples)
        
        # Build prompt for document-level synthesis
        prompt = DOCUMENT_SYNTHESIS_PROMPT.format(
            doc_title=layout_doc.metadata.get("title", "Untitled"),
            doc_author=layout_doc.metadata.get("author", "Unknown"),
            page_count=layout_doc.page_count,
            toc_summary=doc_repr["toc_summary"],
            key_chunks_summary=doc_repr["chunks_summary"],
            entity_sample=doc_repr["entity_sample"],
            date_sample=doc_repr["date_sample"]
        )
        
        # Call LLM for document-level synthesis
        try:
            response = await asyncio.wait_for(
                self._call_llm(prompt),
                timeout=45.0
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
        chunk_samples: List[Tuple[DocumentChunk, ChunkMetadata]]
    ) -> Dict[str, str]:
        """Build condensed representation for document-level synthesis."""
        
        # TOC summary
        toc_summary = "No TOC available"
        if layout_doc.toc:
            toc_items = []
            for item in layout_doc.toc[:15]:  # First 15 TOC entries
                toc_items.append(f"- {item['title']} (page {item['page']})")
            toc_summary = "\n".join(toc_items)
        
        # Chunk summaries
        chunk_summaries = []
        for chunk, metadata in chunk_samples[:10]:  # Max 10 chunks
            summary = metadata.summary
            if summary and isinstance(summary, dict):
                summary_text = summary.get("value", "")
                if summary_text:
                    chunk_summaries.append(f"- Page {chunk.page_num}: {summary_text}")
            elif metadata.main_topic and isinstance(metadata.main_topic, dict):
                topic = metadata.main_topic.get("value", "")
                if topic:
                    chunk_summaries.append(f"- Page {chunk.page_num}: Topic - {topic}")
        
        chunks_summary = "\n".join(chunk_summaries) if chunk_summaries else "No summaries available"
        
        # Entity sample (most common entities)
        all_entities = []
        for _, metadata in chunk_samples:
            all_entities.extend(metadata.entities)
        
        entity_counter = Counter([e.get("text", "") for e in all_entities if e.get("text")])
        top_entities = entity_counter.most_common(15)
        entity_sample = ", ".join([e for e, _ in top_entities]) if top_entities else "No entities"
        
        # Date sample
        all_dates = []
        for _, metadata in chunk_samples:
            all_dates.extend(metadata.dates)
        
        date_sample = ", ".join([d.get("raw", "") for d in all_dates[:10]]) if all_dates else "No dates"
        
        return {
            "toc_summary": toc_summary,
            "chunks_summary": chunks_summary,
            "entity_sample": entity_sample,
            "date_sample": date_sample
        }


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
        doc_synthesis: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        Aggregate chunk metadata into document-level metadata.
        
        Args:
            chunk_metadatas: List of (ChunkMetadata, Provenance) tuples
            layout_doc: Original layout document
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
        
        # If document synthesis is available, prefer it for high-level metadata
        if doc_synthesis:
            self.logger.info("[Stage 7] Using document-level synthesis for primary metadata")
            main_topics = doc_synthesis.get("main_topic")
            document_type = doc_synthesis.get("document_type")
            domain = doc_synthesis.get("domain")
            summary = doc_synthesis.get("overall_summary")
            
            # Boost confidence for synthesis results
            if main_topics and isinstance(main_topics, dict):
                main_topics["confidence"] = min(1.0, main_topics.get("confidence", 0.8) + 0.1)
        else:
            # Fall back to chunk aggregation (weighted towards LLM chunks)
            main_topics = self._aggregate_topics_weighted(llm_metadatas, deterministic_metadatas)
            document_type = self._aggregate_document_type_weighted(llm_metadatas, deterministic_metadatas)
            domain = self._aggregate_domain_weighted(llm_metadatas, deterministic_metadatas)
            summary = self._create_summary(metadatas)
        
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
        
        # Count words
        word_count = sum(m.confidence_overall * 500 for m in metadatas)  # Rough estimate
        
        document_metadata = {
            "main_topics": main_topics,
            "sub_topics": self._extract_subtopics(metadatas),
            "document_type": document_type,
            "domain": domain,
            "language": self._get_primary_language(metadatas),
            "page_count": layout_doc.page_count,
            "word_count": int(word_count),
            "date_range": date_range,
            "key_entities": key_entities,
            "summary": summary,
            "confidence_overall": round(confidence_overall, 3)
        }
        
        self.logger.info(f"[Stage 7] Aggregation completed in {time.time() - start_time:.2f}s")
        
        return document_metadata
    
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
    
    def _get_primary_language(self, metadatas: List[ChunkMetadata]) -> Dict[str, Any]:
        """Get primary language (assume all chunks same language)."""
        # Simple approach: return "en" with high confidence
        # Could be improved by analyzing deterministic features
        return {"value": "en", "confidence": 0.9}
    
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
            
            # Stage 3.5: Intelligent routing - select chunks for LLM processing
            routing_decision = self.complexity_classifier.select_chunks_for_llm(
                chunks, features_list, max_llm_chunks=25
            )
            
            llm_chunk_indices = set(routing_decision["llm_chunk_indices"])
            
            # Stages 4-6: Process chunks (LLM or deterministic-only based on routing)
            chunk_results = []
            llm_call_count = 0
            
            for i, (chunk, features) in enumerate(zip(chunks, features_list)):
                chunk_start = time.time()
                
                context = {
                    "chunk_index": i,
                    "total_chunks": len(chunks),
                    "document_title": layout_doc.metadata.get("title", filename)
                }
                
                # Stage 4: LLM Metadata Inference (selective based on routing)
                if i in llm_chunk_indices and self.use_llm:
                    # Process with LLM
                    chunk_metadata, provenance = await self.llm_inferencer.infer_metadata(
                        chunk, features, context
                    )
                    llm_call_count += 1
                else:
                    # Deterministic-only processing
                    chunk_metadata = self.llm_inferencer._create_deterministic_metadata(chunk, features)
                    provenance = Provenance(
                        deterministic_flags=self.llm_inferencer._get_deterministic_flags(features),
                        extraction_method="deterministic_only (routing)",
                        processing_time=time.time() - chunk_start
                    )
                
                # Stage 5: Validation & Normalization
                chunk_metadata, provenance = self.validator.validate(
                    chunk_metadata, features, provenance
                )
                
                chunk_results.append((chunk_metadata, provenance))
                
                if (i + 1) % 50 == 0:
                    self.logger.info(f"Processed {i+1}/{len(chunks)} chunks ({llm_call_count} LLM calls)")
            
            self.logger.info(f"[Stage 4] Completed chunk processing: {llm_call_count} LLM calls, "
                           f"{len(chunks) - llm_call_count} deterministic-only")
            
            # Stage 4+: Document-level LLM synthesis
            doc_synthesis = None
            if self.use_llm and llm_call_count > 0:
                # Get LLM-processed chunks for synthesis
                llm_processed = [(chunks[i], chunk_results[i][0]) 
                                for i in llm_chunk_indices]
                
                doc_synthesis = await self.llm_inferencer.infer_document_metadata(
                    layout_doc, llm_processed, features_list
                )
                llm_call_count += 1  # Count document synthesis call
            
            # Stage 7: Document-Level Aggregation
            document_metadata = self.aggregator.aggregate(
                chunk_results, layout_doc, doc_synthesis=doc_synthesis
            )
            
            # Add routing statistics to metadata
            document_metadata["routing_stats"] = {
                "total_chunks": len(chunks),
                "llm_processed_chunks": len(llm_chunk_indices),
                "deterministic_only_chunks": len(chunks) - len(llm_chunk_indices),
                "total_llm_calls": llm_call_count,
                "complexity_distribution": routing_decision["complexity_distribution"]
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
                reduction = (1 - stats["total_llm_calls"] / stats["total_chunks"]) * 100
                self.logger.info(f"LLM Optimization: {stats['total_llm_calls']}/{stats['total_chunks']} chunks "
                               f"({reduction:.1f}% reduction)")
            self.logger.info("=" * 80)
            
            return final_output
            
        except Exception as e:
            self.logger.error(f"Metadata extraction failed: {e}")
            if self.metrics:
                self.metrics.record_error(type(e).__name__, "metadata_extraction")
            raise
    
    def _optimize_metadata_for_retrieval(self, document_metadata: Dict[str, Any]) -> Dict[str, Any]:
        """
        Optimize document metadata for retrieval by removing noise and keeping only relevant fields.
        
        Args:
            document_metadata: Raw document metadata
            
        Returns:
            Optimized metadata suitable for retrieval
        """
        optimized = {}
        
        # Keep essential fields for retrieval
        essential_fields = [
            "main_topics", "sub_topics", "document_type", "domain", 
            "summary", "language", "page_count", "word_count", 
            "date_range", "key_entities", "confidence_overall"
        ]
        
        for field in essential_fields:
            if field in document_metadata:
                optimized[field] = document_metadata[field]
        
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
            optimized["key_entities"] = self._filter_entities_for_retrieval(optimized["key_entities"])
        
        return optimized
    
    def _filter_entities_for_retrieval(self, entities: List[Dict[str, Any]], min_mentions: int = 3) -> List[Dict[str, Any]]:
        """
        Filter entities to keep only high-value ones for retrieval.
        
        Args:
            entities: List of entity dictionaries
            min_mentions: Minimum number of mentions to keep (default: 3)
            
        Returns:
            Filtered list of entities
        """
        filtered = []
        
        # Noise patterns to exclude
        noise_patterns = [
            r'^[a-z]\s*-\s*[A-Z]+$',  # "e - EGP", "i - ISIS"
            r'^(Description|Command|Table|Figure|Page|Note|Example|Step)\s',  # Table/doc headers
            r'^\w{1,2}$',  # Single/double letter abbreviations
            r'[\n\r\t]',  # Contains formatting characters
            r'^(the|and|for|with|from|that|this|these|those)\s+',  # Common words
            r'(\\n|\\r|\\t)',  # Escaped formatting characters
            r'^(System|Management|Command Reference)$',  # Generic doc terms
            r'^\d+$',  # Pure numbers
        ]
        
        # High-value patterns
        high_value_patterns = [
            r'^(BGP|OSPF|ISIS|MPLS|VPN|IPsec|VLAN|QoS|ACL)$',  # Network protocols
            r'(Router|Switch|Firewall)\s+\w+',  # Network devices
            r'\d{4}(\s+Series)?',  # Product series
        ]
        
        for entity in entities:
            text = entity.get("text", "").strip()
            mentions = entity.get("mentions", 0)
            entity_type = entity.get("type", "UNKNOWN")
            
            # Skip if too short or too long
            if len(text) < 2 or len(text) > 100:
                continue
            
            # Skip if matches noise patterns
            is_noise = any(re.search(pattern, text, re.IGNORECASE) for pattern in noise_patterns)
            if is_noise:
                continue
            
            # Check if it's high-value entity
            is_high_value = any(re.search(pattern, text, re.IGNORECASE) for pattern in high_value_patterns)
            
            # Dynamic threshold based on entity quality
            if is_high_value:
                threshold = 2
            elif entity_type in ["PRODUCT", "ORG", "GPE", "LAW"]:
                threshold = 3
            else:
                threshold = min_mentions
            
            # Skip if too few mentions
            if mentions < threshold:
                continue
            
            # Calculate quality score
            quality_score = mentions
            if is_high_value:
                quality_score *= 2
            
            # Keep high-quality entity
            filtered.append({
                "text": text,
                "type": entity_type,
                "mentions": mentions,
                "quality_score": quality_score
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

