"""
Agent Pipeline Manager for Enhanced Performance.

This module provides intelligent agent execution management including:
- Conditional agent execution based on query characteristics
- Parallel agent processing where possible
- Smart pipeline routing and caching
- Performance monitoring and adaptive execution
"""

import asyncio
import logging
import time
from datetime import datetime
from typing import Dict, Any, List, Optional, Set, Tuple
from dataclasses import dataclass
from enum import Enum
import hashlib

logger = logging.getLogger(__name__)


class QueryComplexity(Enum):
    """Query complexity levels for pipeline optimization."""
    SIMPLE = "simple"
    STANDARD = "standard"
    COMPLEX = "complex"


class AgentPriority(Enum):
    """Agent execution priority levels."""
    CRITICAL = "critical"      # Must always run
    HIGH = "high"             # Run for standard+ queries
    MEDIUM = "medium"         # Run for complex queries
    LOW = "low"              # Optional, run only if time permits


@dataclass
class AgentMetadata:
    """Metadata for agent execution optimization."""
    name: str
    priority: AgentPriority
    avg_execution_time: float
    dependencies: List[str]
    can_run_parallel: bool
    cache_results: bool
    complexity_threshold: QueryComplexity


@dataclass
class PipelineExecution:
    """Pipeline execution plan and results."""
    query_complexity: QueryComplexity
    selected_agents: List[str]
    execution_order: List[List[str]]  # Groups of agents that can run in parallel
    estimated_time: float
    cache_hits: int
    parallel_groups: int


class AgentPipelineManager:
    """
    Optimized agent pipeline for enhanced performance.
    
    Key optimizations:
    1. Conditional agent execution based on query complexity
    2. Parallel execution of independent agents
    3. Result caching and reuse
    4. Adaptive execution based on performance history
    5. Smart pipeline routing
    """
    
    def __init__(self, orchestrator, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the optimized agent pipeline.
        
        Args:
            orchestrator: Query orchestrator instance
            config: Configuration dictionary
        """
        self.orchestrator = orchestrator
        self.config = config or self._get_default_config()
        
        # Agent metadata for optimization
        self.agent_metadata = self._initialize_agent_metadata()
        
        # Performance tracking
        self.performance_history = {}
        self.cache = {}
        self.cache_ttl = self.config.get("cache_ttl", 300)  # 5 minutes
        
        # Execution statistics
        self.stats = {
            "total_executions": 0,
            "cache_hits": 0,
            "parallel_executions": 0,
            "time_saved": 0.0,
            "agents_skipped": 0
        }
        
        logger.info("Optimized Agent Pipeline initialized")
    
    def _get_default_config(self) -> Dict[str, Any]:
        """Get default configuration for pipeline optimization."""
        return {
            "enable_caching": True,
            "enable_parallel_execution": True,
            "enable_conditional_execution": True,
            "cache_ttl": 300,
            "max_parallel_agents": 3,
            "time_budget_seconds": 10.0,
            "complexity_thresholds": {
                "simple": {"max_words": 5, "max_entities": 1},
                "standard": {"max_words": 15, "max_entities": 3},
                "complex": {"max_words": 50, "max_entities": 10}
            }
        }
    
    def _initialize_agent_metadata(self) -> Dict[str, AgentMetadata]:
        """Initialize metadata for all agents."""
        return {
            "QueryUnderstandingAgent": AgentMetadata(
                name="QueryUnderstandingAgent",
                priority=AgentPriority.CRITICAL,
                avg_execution_time=0.2,
                dependencies=[],
                can_run_parallel=False,  # Must run first
                cache_results=True,
                complexity_threshold=QueryComplexity.SIMPLE
            ),
            "MetadataAwareQueryRouter": AgentMetadata(
                name="MetadataAwareQueryRouter",
                priority=AgentPriority.HIGH,
                avg_execution_time=0.3,
                dependencies=["QueryUnderstandingAgent"],
                can_run_parallel=False,  # Should run after understanding
                cache_results=True,
                complexity_threshold=QueryComplexity.SIMPLE  # Run for all queries
            ),
            "ContentTypeRouter": AgentMetadata(
                name="ContentTypeRouter",
                priority=AgentPriority.HIGH,
                avg_execution_time=0.1,
                dependencies=["QueryUnderstandingAgent"],
                can_run_parallel=True,
                cache_results=True,
                complexity_threshold=QueryComplexity.SIMPLE
            ),
            "GraphAugmentedRetrieval": AgentMetadata(
                name="GraphAugmentedRetrieval",
                priority=AgentPriority.HIGH,
                avg_execution_time=1.5,
                dependencies=["MetadataAwareQueryRouter", "ContentTypeRouter"],
                can_run_parallel=True,
                cache_results=True,
                complexity_threshold=QueryComplexity.SIMPLE
            ),
            "MultimodalRetrieval": AgentMetadata(
                name="MultimodalRetrieval",
                priority=AgentPriority.HIGH,  # Changed from MEDIUM to HIGH
                avg_execution_time=0.8,
                dependencies=["MetadataAwareQueryRouter", "ContentTypeRouter"],
                can_run_parallel=True,
                cache_results=True,
                complexity_threshold=QueryComplexity.SIMPLE  # Changed from COMPLEX to SIMPLE
            ),
            "SemanticReranker": AgentMetadata(
                name="SemanticReranker",
                priority=AgentPriority.HIGH,
                avg_execution_time=0.3,
                dependencies=["GraphAugmentedRetrieval", "MultimodalRetrieval"],
                can_run_parallel=False,  # Needs results from retrieval agents
                cache_results=False,  # Results depend on specific retrieval results
                complexity_threshold=QueryComplexity.SIMPLE
            ),
            "ContextAssembler": AgentMetadata(
                name="ContextAssembler",
                priority=AgentPriority.CRITICAL,
                avg_execution_time=0.2,
                dependencies=["SemanticReranker"],
                can_run_parallel=False,  # Must run last
                cache_results=False,  # Always needs fresh assembly
                complexity_threshold=QueryComplexity.SIMPLE
            )
        }
    
    async def execute_optimized_pipeline(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute optimized agent pipeline.
        
        Args:
            context: Query processing context
            
        Returns:
            Enhanced context with pipeline results
        """
        start_time = time.time()
        query = context.get("query", "")
        
        # Analyze query complexity
        complexity = self._analyze_query_complexity(query, context)
        logger.info(f"Query complexity determined: {complexity.value}")
        
        # Create execution plan
        execution_plan = self._create_execution_plan(complexity, context)
        logger.info(f"Execution plan: {len(execution_plan.selected_agents)} agents, "
                   f"{execution_plan.parallel_groups} parallel groups, "
                   f"estimated time: {execution_plan.estimated_time:.2f}s")
        
        # Execute pipeline with optimizations
        context = await self._execute_pipeline_plan(execution_plan, context)
        
        # Update statistics
        execution_time = time.time() - start_time
        self._update_performance_stats(execution_plan, execution_time)
        
        # Add optimization metadata to context
        context["pipeline_optimization"] = {
            "complexity": complexity.value,
            "agents_executed": len(execution_plan.selected_agents),
            "parallel_groups": execution_plan.parallel_groups,
            "cache_hits": execution_plan.cache_hits,
            "execution_time": execution_time,
            "estimated_time": execution_plan.estimated_time,
            "time_saved": max(0, execution_plan.estimated_time - execution_time)
        }
        
        logger.info(f"Optimized pipeline completed in {execution_time:.3f}s "
                   f"(estimated: {execution_plan.estimated_time:.3f}s)")
        
        return context
    
    def _analyze_query_complexity(self, query: str, context: Dict[str, Any]) -> QueryComplexity:
        """
        Analyze query complexity to determine appropriate pipeline.
        
        Args:
            query: User query string
            context: Query processing context
            
        Returns:
            QueryComplexity level
        """
        # Basic metrics
        word_count = len(query.split())
        char_count = len(query)
        
        # Check for complex patterns
        complex_patterns = [
            r'\b(how|why|what|when|where|explain|describe|compare|analyze)\b',
            r'\b(configure|setup|troubleshoot|debug|implement)\b',
            r'\b(and|or|but|however|therefore|because)\b',
            r'\b(step|process|procedure|method|approach)\b'
        ]
        
        import re
        complex_indicators = sum(1 for pattern in complex_patterns 
                               if re.search(pattern, query, re.IGNORECASE))
        
        # Check parsed entities (if available)
        parsed = context.get("parsed", {})
        entity_count = sum(1 for key in ["device", "topic", "error_code", "version"] 
                          if parsed.get(key))
        
        # Determine complexity
        thresholds = self.config["complexity_thresholds"]
        
        if (word_count <= thresholds["simple"]["max_words"] and 
            entity_count <= thresholds["simple"]["max_entities"] and 
            complex_indicators == 0):
            return QueryComplexity.SIMPLE
        
        elif (word_count <= thresholds["standard"]["max_words"] and 
              entity_count <= thresholds["standard"]["max_entities"] and 
              complex_indicators <= 2):
            return QueryComplexity.STANDARD
        
        else:
            return QueryComplexity.COMPLEX
    
    def _create_execution_plan(self, complexity: QueryComplexity, context: Dict[str, Any]) -> PipelineExecution:
        """
        Create optimized execution plan based on query complexity.
        
        Args:
            complexity: Query complexity level
            context: Query processing context
            
        Returns:
            PipelineExecution plan
        """
        # Select agents based on complexity and priority
        selected_agents = []
        
        # Define complexity ordering
        complexity_order = {
            QueryComplexity.SIMPLE: 0,
            QueryComplexity.STANDARD: 1,
            QueryComplexity.COMPLEX: 2
        }
        
        for agent_name, metadata in self.agent_metadata.items():
            # Check priority-based inclusion
            should_include = (
                metadata.priority == AgentPriority.CRITICAL or
                (metadata.priority == AgentPriority.HIGH) or  # Always include HIGH priority
                (metadata.priority == AgentPriority.MEDIUM and complexity == QueryComplexity.COMPLEX) or
                (metadata.priority == AgentPriority.LOW and complexity == QueryComplexity.COMPLEX and 
                 self.config.get("include_optional_agents", False))
            )
            
            # Check if query complexity meets agent's threshold
            meets_threshold = complexity_order[complexity] >= complexity_order[metadata.complexity_threshold]
            
            if should_include and meets_threshold:
                selected_agents.append(agent_name)
        
        # Create execution groups for parallel processing
        execution_order = self._create_execution_groups(selected_agents)
        
        # Estimate execution time
        estimated_time = self._estimate_execution_time(selected_agents)
        
        # Check for cache hits
        cache_hits = self._count_potential_cache_hits(context, selected_agents)
        
        return PipelineExecution(
            query_complexity=complexity,
            selected_agents=selected_agents,
            execution_order=execution_order,
            estimated_time=estimated_time,
            cache_hits=cache_hits,
            parallel_groups=len(execution_order)
        )
    
    def _create_execution_groups(self, selected_agents: List[str]) -> List[List[str]]:
        """
        Create groups of agents that can execute in parallel.
        
        Args:
            selected_agents: List of selected agent names
            
        Returns:
            List of execution groups (parallel groups)
        """
        if not self.config.get("enable_parallel_execution", True):
            return [[agent] for agent in selected_agents]
        
        execution_groups = []
        remaining_agents = set(selected_agents)
        completed_agents = set()
        
        while remaining_agents:
            # Find agents that can run in parallel (no dependencies or dependencies met)
            current_group = []
            
            for agent_name in list(remaining_agents):
                metadata = self.agent_metadata[agent_name]
                
                # Check if dependencies are met
                dependencies_met = all(dep in completed_agents for dep in metadata.dependencies)
                
                # Check if agent can run in parallel
                if dependencies_met and (metadata.can_run_parallel or len(current_group) == 0):
                    current_group.append(agent_name)
                    remaining_agents.remove(agent_name)
                    
                    # Limit parallel group size
                    if len(current_group) >= self.config.get("max_parallel_agents", 3):
                        break
            
            if current_group:
                execution_groups.append(current_group)
                completed_agents.update(current_group)
            else:
                # Fallback: add first remaining agent to avoid infinite loop
                if remaining_agents:
                    agent = remaining_agents.pop()
                    execution_groups.append([agent])
                    completed_agents.add(agent)
        
        return execution_groups
    
    def _estimate_execution_time(self, selected_agents: List[str]) -> float:
        """
        Estimate total execution time for selected agents.
        
        Args:
            selected_agents: List of selected agent names
            
        Returns:
            Estimated execution time in seconds
        """
        total_time = 0.0
        
        # Use execution groups to account for parallelization
        execution_groups = self._create_execution_groups(selected_agents)
        
        for group in execution_groups:
            # For parallel group, use the maximum time (bottleneck)
            group_time = max(
                self.agent_metadata[agent_name].avg_execution_time 
                for agent_name in group
            )
            total_time += group_time
        
        return total_time
    
    def _count_potential_cache_hits(self, context: Dict[str, Any], selected_agents: List[str]) -> int:
        """
        Count potential cache hits for the execution plan.
        
        Args:
            context: Query processing context
            selected_agents: List of selected agent names
            
        Returns:
            Number of potential cache hits
        """
        if not self.config.get("enable_caching", True):
            return 0
        
        cache_hits = 0
        query = context.get("query", "")
        
        for agent_name in selected_agents:
            metadata = self.agent_metadata[agent_name]
            if metadata.cache_results:
                cache_key = self._generate_cache_key(agent_name, query, context)
                if cache_key in self.cache:
                    cache_entry = self.cache[cache_key]
                    if time.time() - cache_entry["timestamp"] < self.cache_ttl:
                        cache_hits += 1
        
        return cache_hits
    
    async def _execute_pipeline_plan(self, plan: PipelineExecution, context: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute the optimized pipeline plan.
        
        Args:
            plan: Pipeline execution plan
            context: Query processing context
            
        Returns:
            Enhanced context with results
        """
        # Import all required agents
        from .query_analyzer import QueryUnderstandingAgent
        from .metadata_aware_router import MetadataAwareQueryRouter
        from .retrieval_agents import GraphAugmentedRetrieval, ContentTypeRouter, SemanticReranker, ContextAssembler, MultimodalRetrieval
        
        # Create agents map with proper registration
        agents_map = {
            "QueryUnderstandingAgent": QueryUnderstandingAgent(),
            "MetadataAwareQueryRouter": MetadataAwareQueryRouter(self.orchestrator),
            "ContentTypeRouter": ContentTypeRouter(self.orchestrator),
            "GraphAugmentedRetrieval": GraphAugmentedRetrieval(self.orchestrator),
            "MultimodalRetrieval": MultimodalRetrieval(self.orchestrator),
            "SemanticReranker": SemanticReranker(self.orchestrator),
            "ContextAssembler": ContextAssembler(self.orchestrator)
        }
        
        # Add any existing pipeline agents
        for agent in getattr(self.orchestrator, '_enhanced_pipeline', []):
            agent_name = agent.name if hasattr(agent, 'name') else agent.__class__.__name__
            if agent_name not in agents_map:
                agents_map[agent_name] = agent
        
        total_cache_hits = 0
        
        # Execute agents in groups
        for group_idx, agent_group in enumerate(plan.execution_order):
            group_start_time = time.time()
            logger.debug(f"Executing agent group {group_idx + 1}: {agent_group}")
            
            if len(agent_group) == 1:
                # Single agent execution
                agent_name = agent_group[0]
                context = await self._execute_single_agent(agent_name, context, agents_map)
            else:
                # Parallel agent execution
                context = await self._execute_parallel_agents(agent_group, context, agents_map)
            
            group_time = time.time() - group_start_time
            logger.debug(f"Agent group {group_idx + 1} completed in {group_time:.3f}s")
        
        return context
    
    async def _execute_single_agent(self, agent_name: str, context: Dict[str, Any], agents_map: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute a single agent with caching support.
        
        Args:
            agent_name: Name of the agent to execute
            context: Query processing context
            agents_map: Mapping of agent names to agent instances
            
        Returns:
            Enhanced context with agent results
        """
        metadata = self.agent_metadata[agent_name]
        
        # Check cache first (temporarily disabled for debugging)
        if metadata.cache_results and self.config.get("enable_caching", True):
            cache_key = self._generate_cache_key(agent_name, context.get("query", ""), context)
            
            if cache_key in self.cache:
                cache_entry = self.cache[cache_key]
                if time.time() - cache_entry["timestamp"] < self.cache_ttl:
                    logger.debug(f"Cache hit for agent: {agent_name}")
                    self.stats["cache_hits"] += 1
                    
                    # Merge cached results into context
                    cached_context = cache_entry["context"]
                    for key, value in cached_context.items():
                        if key not in ["query", "plan"]:  # Don't override core context
                            context[key] = value
                    
                    return context
        
        # Execute agent
        if agent_name in agents_map:
            agent = agents_map[agent_name]
            start_time = time.time()
            
            try:
                context = await agent.run(context)
                execution_time = time.time() - start_time
                
                # Update performance history
                self._update_agent_performance(agent_name, execution_time)
                
                # Cache results if enabled
                if metadata.cache_results and self.config.get("enable_caching", True):
                    cache_key = self._generate_cache_key(agent_name, context.get("query", ""), context)
                    self.cache[cache_key] = {
                        "context": dict(context),
                        "timestamp": time.time()
                    }
                
                logger.debug(f"Agent {agent_name} executed in {execution_time:.3f}s")
                
            except Exception as e:
                logger.error(f"Agent {agent_name} failed: {e}")
                # Continue pipeline execution despite agent failure
        else:
            logger.warning(f"Agent {agent_name} not found in agents map")
        
        return context
    
    async def _execute_parallel_agents(self, agent_group: List[str], context: Dict[str, Any], agents_map: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute multiple agents in parallel.
        
        Args:
            agent_group: List of agent names to execute in parallel
            context: Query processing context
            agents_map: Mapping of agent names to agent instances
            
        Returns:
            Enhanced context with all agent results
        """
        logger.debug(f"Executing {len(agent_group)} agents in parallel")
        
        # Create tasks for parallel execution
        tasks = []
        for agent_name in agent_group:
            task = self._execute_single_agent(agent_name, dict(context), agents_map)
            tasks.append(task)
        
        # Execute in parallel
        try:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # Merge results
            for i, result in enumerate(results):
                if isinstance(result, Exception):
                    logger.error(f"Parallel agent {agent_group[i]} failed: {result}")
                    continue
                
                # Merge successful results into main context
                if isinstance(result, dict):
                    for key, value in result.items():
                        if key == "retrieval_results":
                            # Extend retrieval results
                            context.setdefault("retrieval_results", []).extend(value or [])
                        elif key not in ["query", "plan"]:
                            # Update other context values
                            context[key] = value
            
            self.stats["parallel_executions"] += 1
            
        except Exception as e:
            logger.error(f"Parallel execution failed: {e}")
            # Fallback to sequential execution
            for agent_name in agent_group:
                context = await self._execute_single_agent(agent_name, context, agents_map)
        
        return context
    
    def _generate_cache_key(self, agent_name: str, query: str, context: Dict[str, Any]) -> str:
        """
        Generate cache key for agent results.
        
        Args:
            agent_name: Name of the agent
            query: User query
            context: Query processing context
            
        Returns:
            Cache key string
        """
        # Include relevant context for cache key
        cache_data = {
            "agent": agent_name,
            "query": query.lower().strip(),
            "tenant_id": context.get("plan", {}).get("tenant_id", ""),
            "parsed": context.get("parsed", {})
        }
        
        cache_string = str(sorted(cache_data.items()))
        return hashlib.md5(cache_string.encode()).hexdigest()
    
    def _update_agent_performance(self, agent_name: str, execution_time: float):
        """
        Update agent performance history.
        
        Args:
            agent_name: Name of the agent
            execution_time: Actual execution time
        """
        if agent_name not in self.performance_history:
            self.performance_history[agent_name] = []
        
        self.performance_history[agent_name].append(execution_time)
        
        # Keep only recent history (last 100 executions)
        if len(self.performance_history[agent_name]) > 100:
            self.performance_history[agent_name] = self.performance_history[agent_name][-100:]
        
        # Update average execution time in metadata
        avg_time = sum(self.performance_history[agent_name]) / len(self.performance_history[agent_name])
        self.agent_metadata[agent_name].avg_execution_time = avg_time
    
    def _update_performance_stats(self, plan: PipelineExecution, actual_time: float):
        """
        Update overall performance statistics.
        
        Args:
            plan: Executed pipeline plan
            actual_time: Actual execution time
        """
        self.stats["total_executions"] += 1
        self.stats["time_saved"] += max(0, plan.estimated_time - actual_time)
        
        # Count agents that would have been executed in full pipeline
        total_agents = len(self.agent_metadata)
        executed_agents = len(plan.selected_agents)
        self.stats["agents_skipped"] += total_agents - executed_agents
    
    def get_performance_stats(self) -> Dict[str, Any]:
        """
        Get performance statistics for the optimized pipeline.
        
        Returns:
            Dictionary of performance statistics
        """
        total_executions = max(1, self.stats["total_executions"])
        
        return {
            "total_executions": self.stats["total_executions"],
            "cache_hits": self.stats["cache_hits"],
            "cache_hit_rate": self.stats["cache_hits"] / total_executions,
            "parallel_executions": self.stats["parallel_executions"],
            "parallel_execution_rate": self.stats["parallel_executions"] / total_executions,
            "average_time_saved": self.stats["time_saved"] / total_executions,
            "total_agents_skipped": self.stats["agents_skipped"],
            "average_agents_skipped": self.stats["agents_skipped"] / total_executions,
            "cache_size": len(self.cache),
            "agent_performance": {
                name: {
                    "avg_execution_time": metadata.avg_execution_time,
                    "total_executions": len(self.performance_history.get(name, []))
                }
                for name, metadata in self.agent_metadata.items()
            }
        }
    
    def clear_cache(self):
        """Clear the agent result cache."""
        self.cache.clear()
        logger.info("Agent pipeline cache cleared")
    
    def reset_stats(self):
        """Reset performance statistics."""
        self.stats = {
            "total_executions": 0,
            "cache_hits": 0,
            "parallel_executions": 0,
            "time_saved": 0.0,
            "agents_skipped": 0
        }
        self.performance_history.clear()
        logger.info("Agent pipeline statistics reset")
