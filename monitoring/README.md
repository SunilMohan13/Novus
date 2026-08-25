# Novus Monitoring Stack

This directory contains the configuration for the complete monitoring and observability stack for Novus.

## Directory Structure

```
monitoring/
├── README.md                           # This file
├── prometheus.yml                      # Prometheus metrics collection configuration
├── loki-config.yml                    # Loki logs aggregation configuration  
├── promtail.yml                       # Promtail log shipping configuration
├── grafana/
│   ├── datasources/                   # Grafana datasource configurations
│   │   ├── prometheus.yaml            # Prometheus datasource config
│   │   └── loki.yaml                  # Loki datasource config
│   └── dashboards/                    # Grafana dashboard definitions
│       ├── provider.yaml              # Dashboard provisioning config
│       ├── logs-overview.json         # Logs monitoring dashboard
│       ├── metrics-overview.json      # Metrics monitoring dashboard
│       ├── llm-cost-usage.json        # LLM cost, tokens, latency, cache
│       ├── novus-essential-dashboard.json      # Essential Novus metrics
│       └── novus-comprehensive-dashboard.json  # Comprehensive Novus metrics
└── dashboard-import.json.backup       # Backup of legacy dashboard export
```

## Services

- **Prometheus** (port 9090): Metrics collection and storage
- **Grafana** (port 3000): Visualization and dashboarding (admin/admin)
- **Loki** (port 3100): Log aggregation and storage  
- **Promtail**: Log collection and forwarding to Loki
- **Jaeger** (port 16686): Distributed tracing

## Auto-loaded Dashboards

All dashboards in `grafana/dashboards/` are automatically loaded when Grafana starts:

1. **Novus Essential Dashboard** - Key metrics and health indicators
2. **Novus Comprehensive Dashboard** - Detailed system monitoring  
3. **Logs Overview** - Centralized log analysis
4. **Metrics Overview** - System-wide metrics monitoring
5. **Novus LLM Cost & Usage** (`llm-cost-usage.json`, uid `novus-llm-cost`) - Spend and burn rate per model, input/output/total tokens, request volume and error rate per model, p50/p95/p99 LLM latency, and cache hit rate

## LLM Cost & Usage Dashboard

Cost and token panels read the LiteLLM proxy exporter (`litellm_spend_metric_total`,
`litellm_input_tokens_metric_total`, `litellm_output_tokens_metric_total`,
`litellm_total_tokens_metric_total`, `litellm_proxy_total_requests_metric_total`,
`litellm_proxy_failed_requests_metric_total`, `litellm_llm_api_latency_metric_bucket`,
`litellm_input_cached_tokens_metric_total`). Request, latency and cache panels also read the
query-service metrics (`llm_requests_total`, `llm_request_duration_seconds`,
`llm_token_usage_count`, `cache_operations_total`, `cache_hit_ratio`).

Two prerequisites for the LiteLLM half of the dashboard:

1. Prometheus scrapes `litellm:4000/metrics` via the `litellm` job in `prometheus.yml`.
2. LiteLLM must be started with a config that enables the Prometheus callback, otherwise
   `/metrics` is not served:

   ```yaml
   litellm_settings:
     callbacks: ["prometheus"]
   ```

The Novus panels work without LiteLLM; only the cost and token panels stay empty.

The dashboard is provisioned automatically like every other file in this directory. To load it
into a Grafana instance that is not using file provisioning, use **Dashboards → New → Import →
Upload JSON file** and select `grafana/dashboards/llm-cost-usage.json`, then pick the
`Prometheus` datasource.

## Usage

The monitoring stack is automatically started with:
```bash
docker compose up -d
```

Access Grafana at http://localhost:3000 with admin/admin credentials.

## Configuration Updates

- Modify `prometheus.yml` to add new metrics targets
- Update `loki-config.yml` for log retention and storage settings
- Add new dashboards to `grafana/dashboards/` directory
- Datasource configs are in `grafana/datasources/`