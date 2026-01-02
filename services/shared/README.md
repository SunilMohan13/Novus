# Novus Shared Utilities

This package contains common utilities and configurations used across all Novus microservices.

## Features

- **Logging Configuration**: Standardized logging setup with structured logging support
- **Prometheus Metrics**: Common metrics collection and instrumentation
- **Base Configuration**: Shared configuration classes and validation
- **Exception Handling**: Standardized exception hierarchy and error handling
- **Type Safety**: Comprehensive type hints and validation

## Installation

### For Development
```bash
pip install -e /path/to/shared
```

### In Docker Containers
```dockerfile
COPY shared/ /app/shared/
RUN pip install -e /app/shared/
```

## Usage

### Logging
```python
from novus_shared import setup_logging, get_logger

setup_logging("my-service", "1.0.0")
logger = get_logger(__name__)
logger.info("Service started")
```

### Metrics
```python
from novus_shared import PrometheusMetrics, timed_operation

metrics = PrometheusMetrics("my-service", "1.0.0")

@timed_operation(metrics, "my_operation")
async def my_function():
    pass
```

### Configuration
```python
from novus_shared import BaseServiceSettings

class MyServiceSettings(BaseServiceSettings):
    my_setting: str = Field(..., description="My custom setting")
```

### Exception Handling
```python
from novus_shared import ValidationException, handle_exception

try:
    # Some operation
    pass
except Exception as e:
    handle_exception(e, logger, metrics)
```

## Architecture

The shared package is designed to be:
- **Lightweight**: Minimal dependencies and overhead
- **Modular**: Import only what you need
- **Type-Safe**: Full type hint coverage
- **Observable**: Built-in metrics and logging
- **Configurable**: Flexible configuration options
