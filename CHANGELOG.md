# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Added
- **Unified CLI (`scale_kg.cli` / `scale-kg` script):** Added `generate`, `benchmark`, `adr`, `ingest-bulk`, `demo`, and `serve` subcommands for local synthetic dataset export (JSON/Parquet), Gate 2 benchmarking, ADR synthesis, and TLS-enabled serving (`SEN-79`).
- **Hybrid Bulk & Idempotent Kafka Streaming Ingestion (`scale_kg.ingestion`):** Added partition-aware `BulkLoader` (`domain`/`bucket_16` batching targeting >=50K edges/sec with strict/quarantine validation) and `IdempotentKafkaIngestor` (`InMemoryKafkaConsumer` + optional `AIOKafkaConsumerAdapter`, replay deduplication, `lakehouse_ref` and lineage preservation, dead-letter queue, and live degree-threshold supernode bucket promotion) (`SEN-80`).
- **Observability & Security Hardening (`scale_kg.observability`, `scale_kg.security`):** Added `ScaleKGTelemetry` (OpenTelemetry span bridge, Prometheus `GET /metrics` counters/histograms, slow-query logging, and Langfuse retrieval trace export), plus `AuthConfig`/`Authenticator` (OIDC JWT validation, per-endpoint RBAC on REST & gRPC, and TLS 1.2+/mTLS Uvicorn configuration) (`SEN-81`).
- **Docker Profiles & Multi-AZ Kubernetes Deployment (`docker-compose.yml`, `deploy/`):** Added isolated Docker Compose profiles (`core`, `neo4j`, `hugegraph`, `puppygraph`, `janusgraph`, `nebula`), Helm chart (`deploy/helm/scale-kg/`), standalone multi-AZ K8s manifest (`deploy/k8s/multi-az-production.yaml`) with 3x Raft replication and scheduled snapshot `CronJob`, and Grafana/Prometheus SLO alert definitions (`SEN-81`).
