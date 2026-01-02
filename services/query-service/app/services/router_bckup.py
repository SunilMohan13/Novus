"""
Query routing service for the Novus platform.

This module provides intelligent query routing capabilities that determine
the appropriate data collections and processing strategies for user queries.
"""

import logging
import re
import time
from typing import Dict, Any, List, Optional

import httpx

from ..config import Settings

# Import shared utilities
from ..utils.shared_imports import BaseServiceException, ExternalServiceException, PrometheusMetrics

logger = logging.getLogger(__name__)


class QueryRouter:
    """
    Intelligent query routing service.
    
    Routes queries to appropriate data collections based on content analysis,
    filters, and collection registry resolution.
    """
    def __init__(self, settings: Settings, metrics: Optional[PrometheusMetrics] = None):
        """
        Initialize the query router.
        
        Args:
            settings: Service configuration settings
            metrics: Optional Prometheus metrics instance
        """
        self.settings = settings
        self.metrics = metrics
        self.http = None
        
        # Add caching for collection resolutions
        self._collection_cache = {}
        self._cache_ttl = 300  # 5 minutes
        self._last_cache_cleanup = time.time()
        
        # Query analysis patterns
        self.vendor_patterns = {
            "juniper": r"\bjuniper\b",
            "nokia": r"\bnokia\b",
            "arista": r"\barista\b",
            "huawei": r"\bhuawei\b"
        }
        
        self.protocol_patterns = {
            "bgp": r"\bbgp\b",
            "ospf": r"\bospf\b",
            "isis": r"\bisis\b",
            "mpls": r"\bmpls\b",
            "vxlan": r"\bvxlan\b",
            "evpn": r"\bevpn\b"
        }

    async def initialize(self):
        """
        Initialize HTTP client and other resources.
        
        Raises:
            ExternalServiceException: If initialization fails
        """
        try:
            timeout = httpx.Timeout(
                connect=5.0,  # Faster connection timeout
                read=self.settings.request_timeout,
                write=10.0,
                pool=10.0
            )
            # Optimized HTTP client with connection pooling
            self.http = httpx.AsyncClient(
                timeout=timeout,
                limits=httpx.Limits(max_keepalive_connections=20, max_connections=100)
            )
            logger.info("Query router initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize query router: {e}")
            if self.metrics:
                self.metrics.record_error(type(e).__name__, "router_initialization")
            raise ExternalServiceException(
                message="Failed to initialize query router",
                service_name="query-router",
                cause=e
            )

    async def route(self, req) -> Dict[str, Any]:
        # Build candidate logical names from filters or inference
        candidates = self._build_candidate_logicals(req)
        resolution = await self._resolve_first(candidates)
        plan = {
            "query": req.query,
            "tenant_id": req.tenant_id,
            "filters": req.filters or {},
            "top_k": req.top_k,
            "resolution": resolution,
        }
        return plan

    def _build_logical_name(self, req) -> str:
        f = req.filters or {}
        parts = [f.get("topic", "Device"), f.get("device", "Generic"), f.get("version", "v1")]
        return "_".join(str(p) for p in parts)

    def _build_candidate_logicals(self, req) -> List[str]:
        # If filters provided, use that first
        logical_from_filters = self._build_logical_name(req)
        candidates: List[str] = [logical_from_filters]
        # Infer from query text
        inferred = self._infer_from_text(req.query)
        topic = inferred.get("topic", "Device")
        device = inferred.get("device", "Generic")
        version = inferred.get("version", "v1")
        # Primary inferred candidate
        candidates.append(f"{topic}_{device}_{version}")
        # Secondary: without version
        candidates.append(f"{topic}_{device}_v1")
        # Fallback generic
        candidates.append("Device_Generic_v1")
        # Deduplicate preserving order
        seen = set()
        unique = []
        for c in candidates:
            if c not in seen:
                unique.append(c)
                seen.add(c)
        return unique

    def _infer_from_text(self, text: str) -> Dict[str, str]:
        normalized = (text or "").lower()
        # Minor typo normalization
        normalized = normalized.replace(" bpg ", " bgp ")
        # Known vendors
        vendors = ["juniper", "nokia", "arista", "huawei"]
        device: Optional[str] = None
        for v in vendors:
            if v in normalized:
                device = v.capitalize()
                break
        # Model/version: pick first 3-5 digit block, e.g., 8000
        m = re.search(r"\b(\d{3,5})\b", normalized)
        version = m.group(1) if m else "v1"
        # Topic heuristic: look for protocol keywords, otherwise Device
        protocols = ["bgp", "ospf", "isis", "mpls", "vxlan", "evpn"]
        topic = "Device"
        if any(p in normalized for p in protocols):
            topic = "Device"  # keep Device topic; protocols are within docs
        return {"topic": topic, "device": device or "Generic", "version": version}

    async def _resolve_collection(self, logical: str) -> Optional[Dict[str, Any]]:
        # Check cache first
        current_time = time.time()
        if logical in self._collection_cache:
            cached_result, cache_time = self._collection_cache[logical]
            if current_time - cache_time < self._cache_ttl:
                return cached_result
        
        # Cleanup old cache entries periodically
        if current_time - self._last_cache_cleanup > 600:  # 10 minutes
            self._cleanup_cache(current_time)
            self._last_cache_cleanup = current_time
        
        url = f"{self.settings.collection_registry_url}/resolve/{logical}"
        try:
            # Use timeout and proper connection management
            response = await self.http.get(url, timeout=5.0)
            result = None
            
            if response.status_code == 200:
                result = response.json()
                # Cache successful results
                self._collection_cache[logical] = (result, current_time)
                logging.debug(f"Cached collection resolution for {logical}")
            else:
                logging.info("Collection resolution non-200 (%s) for %s", response.status_code, logical)
                # Cache negative results for shorter time
                self._collection_cache[logical] = (None, current_time - self._cache_ttl + 60)
            
            # Ensure response is properly closed
            if hasattr(response, 'aclose'):
                await response.aclose()
            return result
            
        except asyncio.TimeoutError:
            logging.warning(f"Collection resolution timeout for {logical}")
        except Exception as e:
            logging.info("Collection resolution failed for %s: %s", logical, str(e))
        return None
    
    def _cleanup_cache(self, current_time: float):
        """Remove expired cache entries."""
        expired_keys = [
            key for key, (_, cache_time) in self._collection_cache.items()
            if current_time - cache_time > self._cache_ttl
        ]
        for key in expired_keys:
            del self._collection_cache[key]
        if expired_keys:
            logging.debug(f"Cleaned up {len(expired_keys)} expired cache entries")

    async def _resolve_first(self, candidates: List[str]) -> Dict[str, Any]:
        for logical in candidates:
            res = await self._resolve_collection(logical)
            if res:
                return res
        
        # Enhanced fallback with better defaults
        fallback = candidates[0] if candidates else "DocChunk_Generic_v1"
        logging.info(f"Using fallback collection: {fallback} -> DocChunk")
        
        return {
            "logical_name": fallback,
            "physical_collection": "DocChunk",
            "routing_info": {
                "use_dynamic_class": False,
                "default_class": "DocChunk",
                "filters": {"tenant_id": "NOVUS_RAG"}
            },
            "status": "fallback",
            "version": "v1"
        }

    async def cleanup(self):
        """
        Clean up HTTP client and other resources.
        """
        try:
            if self.http:
                await self.http.aclose()
                self.http = None
                logger.info("Query router HTTP client closed successfully")
        except Exception as e:
            logger.warning(f"Error closing query router HTTP client: {e}")

