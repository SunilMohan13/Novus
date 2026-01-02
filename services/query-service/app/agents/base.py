"""
Base agent classes and interfaces for the Novus query processing system.

This module provides the foundational abstractions for all query processing agents,
including synchronous and asynchronous execution patterns, retrieval interfaces,
and result structures with comprehensive type safety and documentation.
"""

from __future__ import annotations
from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional, Protocol, Iterable
import logging

# Import shared utilities
from ..utils.shared_imports import PrometheusMetrics

logger = logging.getLogger(__name__)


class Agent(ABC):
    """
    Base abstract agent with a simple synchronous execute interface.

    All agents receive a context dict and may mutate or extend it. They return the updated context.
    This keeps orchestration flexible and allows insertion/removal of agents without changing the pipeline contract.
    
    Attributes:
        name: Unique identifier for the agent
        metrics: Optional Prometheus metrics instance for instrumentation
    """

    name: str = "agent"

    def __init__(self, metrics: Optional[PrometheusMetrics] = None):
        """
        Initialize the agent with optional metrics.
        
        Args:
            metrics: Optional Prometheus metrics instance for performance tracking
        """
        self.metrics = metrics

    @abstractmethod
    def run(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute the agent with the given context.
        
        Args:
            context: Processing context dictionary that may be mutated
            
        Returns:
            Dict[str, Any]: Updated context dictionary
            
        Raises:
            NotImplementedError: Must be implemented by subclasses
        """
        raise NotImplementedError


class AsyncAgent(ABC):
    """
    Base abstract agent with asynchronous execution interface.
    
    Similar to Agent but supports async operations for I/O-bound tasks
    like database queries, API calls, and external service interactions.
    
    Attributes:
        name: Unique identifier for the async agent
        metrics: Optional Prometheus metrics instance for instrumentation
    """
    
    name: str = "async_agent"

    def __init__(self, metrics: Optional[PrometheusMetrics] = None):
        """
        Initialize the async agent with optional metrics.
        
        Args:
            metrics: Optional Prometheus metrics instance for performance tracking
        """
        self.metrics = metrics

    @abstractmethod
    async def run(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute the async agent with the given context.
        
        Args:
            context: Processing context dictionary that may be mutated
            
        Returns:
            Dict[str, Any]: Updated context dictionary
            
        Raises:
            NotImplementedError: Must be implemented by subclasses
        """
        raise NotImplementedError


class RetrievalResult(Dict[str, Any]):
    """Dict subtype for clarity; each retrieval result should contain at minimum:
    {
        'text': str,                # canonical text content
        'score': float | None,      # raw score from underlying system
        'features': { ... },        # optional feature map
        'provenance': { ... }       # ids, source system, collection, etc.
    }
    """
    pass


class RetrievalAgent(AsyncAgent):
    kind: str = "retrieval"

    @abstractmethod
    async def retrieve(self, context: Dict[str, Any]) -> List[RetrievalResult]:  # pragma: no cover - interface
        raise NotImplementedError

    async def run(self, context: Dict[str, Any]) -> Dict[str, Any]:
        results = await self.retrieve(context)
        bucket = context.setdefault("retrieval_results", [])
        bucket.extend(results)
        return context


class FeatureComputer(Protocol):
    def __call__(self, result: RetrievalResult, context: Dict[str, Any]) -> None: ...  # pragma: no cover


def ensure_list(val: Any) -> List[Any]:
    if val is None:
        return []
    if isinstance(val, list):
        return val
    return [val]
