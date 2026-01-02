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