"""
RAG (Red/Amber/Green) Status Monitoring System for Query Service.

This module implements comprehensive status monitoring for query processing
performance, database health, and overall system reliability.
"""

import time
import logging
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional, Tuple
from enum import Enum
from dataclasses import dataclass, field
from collections import defaultdict, deque
import statistics

logger = logging.getLogger(__name__)


class RAGStatus(Enum):
    """RAG status levels."""
    GREEN = "green"
    AMBER = "amber"
    RED = "red"


@dataclass
class PerformanceMetric:
    """Performance metric data structure."""
    name: str
    value: float
    timestamp: datetime
    status: RAGStatus
    threshold_green: float
    threshold_amber: float
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class SystemHealth:
    """System health status."""
    overall_status: RAGStatus
    component_statuses: Dict[str, RAGStatus]
    metrics: Dict[str, PerformanceMetric]
    alerts: List[str]
    timestamp: datetime
    uptime_percentage: float


class RAGStatusMonitor:
    """
    Comprehensive RAG (Red/Amber/Green) status monitoring system.
    
    Monitors:
    - Query processing performance
    - Database health and connectivity
    - Agent performance
    - LLM response quality
    - System resource utilization
    """
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the RAG status monitor.
        
        Args:
            config: Configuration dictionary with thresholds and settings
        """
        self.config = config or self._get_default_config()
        
        # Performance tracking
        self.metrics_history = defaultdict(lambda: deque(maxlen=100))
        self.component_health = {}
        self.alert_history = deque(maxlen=50)
        
        # Status thresholds
        self.thresholds = self.config.get("thresholds", {})
        
        # Monitoring state
        self.monitoring_start_time = datetime.now()
        self.last_health_check = None
        self.consecutive_failures = defaultdict(int)
        
        logger.info("RAG Status Monitor initialized")
    
    def _get_default_config(self) -> Dict[str, Any]:
        """Get default monitoring configuration."""
        return {
            "thresholds": {
                "query_response_time": {"green": 2.0, "amber": 5.0},  # seconds
                "database_response_time": {"green": 1.0, "amber": 3.0},  # seconds
                "llm_response_time": {"green": 3.0, "amber": 8.0},  # seconds
                "success_rate": {"green": 0.95, "amber": 0.85},  # percentage
                "memory_usage": {"green": 0.7, "amber": 0.85},  # percentage
                "cpu_usage": {"green": 0.6, "amber": 0.8},  # percentage
                "error_rate": {"green": 0.05, "amber": 0.15},  # percentage
                "cache_hit_rate": {"green": 0.8, "amber": 0.6},  # percentage
            },
            "alert_settings": {
                "consecutive_failures_threshold": 3,
                "alert_cooldown_minutes": 5,
                "critical_components": ["weaviate", "arango", "llm_provider"]
            },
            "health_check_interval": 60,  # seconds
        }
    
    def record_query_metrics(self, 
                           query_id: str,
                           processing_time: float,
                           success: bool,
                           result_count: int,
                           metadata: Optional[Dict[str, Any]] = None) -> RAGStatus:
        """
        Record query processing metrics and determine status.
        
        Args:
            query_id: Unique query identifier
            processing_time: Total processing time in seconds
            success: Whether query was successful
            result_count: Number of results returned
            metadata: Additional metadata
            
        Returns:
            RAG status for this query
        """
        timestamp = datetime.now()
        metadata = metadata or {}
        
        # Record response time metric
        response_time_status = self._evaluate_metric(
            "query_response_time", processing_time, timestamp
        )
        
        # Record success/failure
        success_metric = PerformanceMetric(
            name="query_success",
            value=1.0 if success else 0.0,
            timestamp=timestamp,
            status=RAGStatus.GREEN if success else RAGStatus.RED,
            threshold_green=1.0,
            threshold_amber=1.0,
            metadata={"query_id": query_id, "result_count": result_count}
        )
        
        self.metrics_history["query_success"].append(success_metric)
        
        # Calculate overall query status
        query_status = self._determine_worst_status([
            response_time_status.status,
            success_metric.status
        ])
        
        # Update consecutive failures
        if not success:
            self.consecutive_failures["query_processing"] += 1
        else:
            self.consecutive_failures["query_processing"] = 0
        
        # Check for alerts
        self._check_query_alerts(query_id, processing_time, success, query_status)
        
        logger.debug(f"Query {query_id} status: {query_status.value}, time: {processing_time:.3f}s")
        return query_status
    
    def record_database_metrics(self, 
                              database: str,
                              operation: str,
                              response_time: float,
                              success: bool,
                              metadata: Optional[Dict[str, Any]] = None) -> RAGStatus:
        """
        Record database operation metrics.
        
        Args:
            database: Database name (weaviate, arango, opensearch)
            operation: Operation type (query, insert, update)
            response_time: Operation response time in seconds
            success: Whether operation was successful
            metadata: Additional metadata
            
        Returns:
            RAG status for this database operation
        """
        timestamp = datetime.now()
        metadata = metadata or {}
        
        # Record database response time
        response_time_status = self._evaluate_metric(
            "database_response_time", response_time, timestamp,
            metadata={"database": database, "operation": operation}
        )
        
        # Record success/failure
        success_metric = PerformanceMetric(
            name=f"{database}_success",
            value=1.0 if success else 0.0,
            timestamp=timestamp,
            status=RAGStatus.GREEN if success else RAGStatus.RED,
            threshold_green=1.0,
            threshold_amber=1.0,
            metadata={"database": database, "operation": operation}
        )
        
        self.metrics_history[f"{database}_success"].append(success_metric)
        
        # Update component health
        db_status = self._determine_worst_status([
            response_time_status.status,
            success_metric.status
        ])
        
        self.component_health[database] = db_status
        
        # Update consecutive failures
        failure_key = f"{database}_operations"
        if not success:
            self.consecutive_failures[failure_key] += 1
        else:
            self.consecutive_failures[failure_key] = 0
        
        # Check for critical component alerts
        if database in self.config["alert_settings"]["critical_components"]:
            self._check_critical_component_alert(database, db_status)
        
        return db_status
    
    def get_system_health(self) -> SystemHealth:
        """
        Get comprehensive system health status.
        
        Returns:
            SystemHealth object with overall status and component details
        """
        current_time = datetime.now()
        
        # Calculate success rates for key metrics
        success_rates = self._calculate_success_rates()
        
        # Get current component statuses
        component_statuses = dict(self.component_health)
        
        # Add calculated statuses for key metrics
        for metric_name, rate in success_rates.items():
            if rate is not None:
                status = self._get_status_from_rate(metric_name, rate)
                component_statuses[f"{metric_name}_rate"] = status
        
        # Determine overall system status
        all_statuses = list(component_statuses.values())
        overall_status = self._determine_worst_status(all_statuses) if all_statuses else RAGStatus.GREEN
        
        # Calculate uptime
        uptime_percentage = self._calculate_uptime_percentage()
        
        # Get current metrics
        current_metrics = self._get_current_metrics()
        
        # Get active alerts
        active_alerts = self._get_active_alerts()
        
        health = SystemHealth(
            overall_status=overall_status,
            component_statuses=component_statuses,
            metrics=current_metrics,
            alerts=active_alerts,
            timestamp=current_time,
            uptime_percentage=uptime_percentage
        )
        
        self.last_health_check = current_time
        return health
    
    def _evaluate_metric(self, 
                        metric_type: str,
                        value: float,
                        timestamp: datetime,
                        metadata: Optional[Dict[str, Any]] = None) -> PerformanceMetric:
        """Evaluate a metric against thresholds."""
        thresholds = self.thresholds.get(metric_type, {"green": 1.0, "amber": 2.0})
        
        # Determine status based on thresholds
        if metric_type in ["success_rate", "cache_hit_rate"]:
            # Higher is better
            if value >= thresholds["green"]:
                status = RAGStatus.GREEN
            elif value >= thresholds["amber"]:
                status = RAGStatus.AMBER
            else:
                status = RAGStatus.RED
        else:
            # Lower is better (response times, error rates, etc.)
            if value <= thresholds["green"]:
                status = RAGStatus.GREEN
            elif value <= thresholds["amber"]:
                status = RAGStatus.AMBER
            else:
                status = RAGStatus.RED
        
        metric = PerformanceMetric(
            name=metric_type,
            value=value,
            timestamp=timestamp,
            status=status,
            threshold_green=thresholds["green"],
            threshold_amber=thresholds["amber"],
            metadata=metadata or {}
        )
        
        # Store in history
        self.metrics_history[metric_type].append(metric)
        
        return metric
    
    def _determine_worst_status(self, statuses: List[RAGStatus]) -> RAGStatus:
        """Determine the worst status from a list."""
        if not statuses:
            return RAGStatus.GREEN
        
        if RAGStatus.RED in statuses:
            return RAGStatus.RED
        elif RAGStatus.AMBER in statuses:
            return RAGStatus.AMBER
        else:
            return RAGStatus.GREEN
    
    def _calculate_success_rates(self) -> Dict[str, Optional[float]]:
        """Calculate success rates for key metrics."""
        success_rates = {}
        
        for metric_name, history in self.metrics_history.items():
            if "_success" in metric_name and history:
                # Calculate success rate over last 10 minutes
                cutoff_time = datetime.now() - timedelta(minutes=10)
                recent_metrics = [m for m in history if m.timestamp >= cutoff_time]
                
                if recent_metrics:
                    success_count = sum(1 for m in recent_metrics if m.value == 1.0)
                    success_rate = success_count / len(recent_metrics)
                    success_rates[metric_name.replace("_success", "")] = success_rate
        
        return success_rates
    
    def _get_status_from_rate(self, metric_name: str, rate: float) -> RAGStatus:
        """Get RAG status from success rate."""
        thresholds = self.thresholds.get("success_rate", {"green": 0.95, "amber": 0.85})
        
        if rate >= thresholds["green"]:
            return RAGStatus.GREEN
        elif rate >= thresholds["amber"]:
            return RAGStatus.AMBER
        else:
            return RAGStatus.RED
    
    def _calculate_uptime_percentage(self) -> float:
        """Calculate system uptime percentage."""
        if not self.metrics_history.get("query_success"):
            return 100.0
        
        # Calculate uptime based on query success rate over last hour
        cutoff_time = datetime.now() - timedelta(hours=1)
        recent_queries = [
            m for m in self.metrics_history["query_success"] 
            if m.timestamp >= cutoff_time
        ]
        
        if not recent_queries:
            return 100.0
        
        successful_queries = sum(1 for m in recent_queries if m.value == 1.0)
        return (successful_queries / len(recent_queries)) * 100.0
    
    def _get_current_metrics(self) -> Dict[str, PerformanceMetric]:
        """Get current metrics for each type."""
        current_metrics = {}
        
        for metric_type, history in self.metrics_history.items():
            if history:
                # Get most recent metric
                current_metrics[metric_type] = history[-1]
        
        return current_metrics
    
    def _get_active_alerts(self) -> List[str]:
        """Get list of active alerts."""
        alerts = []
        
        # Check consecutive failures
        failure_threshold = self.config["alert_settings"]["consecutive_failures_threshold"]
        for component, failures in self.consecutive_failures.items():
            if failures >= failure_threshold:
                alerts.append(f"High failure rate detected for {component}: {failures} consecutive failures")
        
        # Check component health
        for component, status in self.component_health.items():
            if status == RAGStatus.RED:
                alerts.append(f"Critical: {component} is in RED status")
            elif status == RAGStatus.AMBER:
                alerts.append(f"Warning: {component} is in AMBER status")
        
        return alerts
    
    def _check_query_alerts(self, query_id: str, processing_time: float, success: bool, status: RAGStatus):
        """Check for query-specific alerts."""
        if not success:
            alert = f"Query {query_id} failed"
            self.alert_history.append((datetime.now(), alert))
            logger.warning(alert)
        
        if processing_time > self.thresholds["query_response_time"]["amber"]:
            alert = f"Slow query detected: {query_id} took {processing_time:.3f}s"
            self.alert_history.append((datetime.now(), alert))
            logger.warning(alert)
    
    def _check_critical_component_alert(self, component: str, status: RAGStatus):
        """Check for critical component alerts."""
        if status == RAGStatus.RED:
            alert = f"CRITICAL: {component} is down or experiencing severe issues"
            self.alert_history.append((datetime.now(), alert))
            logger.error(alert)
        elif status == RAGStatus.AMBER:
            alert = f"WARNING: {component} is experiencing performance issues"
            self.alert_history.append((datetime.now(), alert))
            logger.warning(alert)
    
    def get_performance_summary(self) -> Dict[str, Any]:
        """Get performance summary statistics."""
        summary = {
            "monitoring_duration": (datetime.now() - self.monitoring_start_time).total_seconds(),
            "total_queries": len(self.metrics_history.get("query_success", [])),
            "component_count": len(self.component_health),
            "alert_count": len(self.alert_history),
            "uptime_percentage": self._calculate_uptime_percentage()
        }
        
        # Add average response times
        for metric_type in ["query_response_time", "database_response_time", "llm_response_time"]:
            if metric_type in self.metrics_history and self.metrics_history[metric_type]:
                values = [m.value for m in self.metrics_history[metric_type]]
                summary[f"avg_{metric_type}"] = statistics.mean(values)
                if len(values) > 10:
                    summary[f"p95_{metric_type}"] = statistics.quantiles(values, n=20)[18]
                else:
                    summary[f"p95_{metric_type}"] = 0
        
        return summary
