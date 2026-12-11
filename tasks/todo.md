# Epic E1 (`SEN-61`): Core Domain Model, Lean Graph Guardrails & Supernode Mitigation

- [x] Project scaffolding (`pyproject.toml`, `scale_kg` package, `config.py`)
- [x] `[E1.1]` `SEN-66`: Domain ontology (`Domain`, `EntityNode`, `RelationshipEdge`) & Lean Graph write discipline (`validate_node_write`, `validate_edge_write`)
- [x] `[E1.2]` `SEN-67`: Pre-flight & runtime query guardrail enforcer (`max_depth=3`, `max_results=5000`, `max_execution_seconds=2.0`, `max_expanded_nodes=50000`), `LatencyBudgetConfig`, structured violation metadata
- [x] `[E1.3]` `SEN-68`: Deterministic supernode bucketing (`compute_bucket_id(node_id, 16)`), `SupernodeRegistry` (seeded hubs + auto-promotion), `SupernodeBucketer` (split, runtime promotion, hop collapse & path unwrapping)
- [x] Verify all E1 unit tests pass via `pytest -v` (29/29 passed)

# Epic E2 (`SEN-62`): Pluggable GraphStore Abstraction & Multi-Engine Adapters

- [x] `[E2.1]` `SEN-69`: Async `GraphStore` ABC (`base.py`), shared guarded BFS & supernode bucket collapse (`_traversal.py`), `InMemoryGraphStore` with fault injection (`in_memory.py`)
- [x] `[E2.2]` `SEN-70`: `IcebergPuppyGraphStore` (`iceberg_puppygraph.py`) with `domain`/`bucket_16` Parquet partitions, Iceberg metadata, `puppygraph_schema.json`, partition-pruned PyArrow scans (`>=50%` I/O reduction), and remote Cypher/Gremlin execution
- [x] `[E2.3]` `SEN-71`: `HugeGraphStore` (`hugegraph_adapter.py`) async REST/Gremlin/OpenCypher client with PD + HStore `domain`/`tenant` placement hints
- [x] `[E2.4]` `SEN-72`: `Neo4jGraphStore` (`neo4j_adapter.py`) async Cypher Composite adapter with cross-shard proxy nodes + `JanusGraphStore` & `NebulaGraphStore` contract stubs (`stubs.py`)
- [x] Verify all E1 + E2 tests pass via `.venv/bin/pytest -v` (103/103 passed, incl. `test_e2_validation.py`)

# Epic E3 (`SEN-63`): Semantic Domain Routing, Federation & Hybrid GraphRAG Pipeline

- [x] `[E3.1]` `SEN-73`: Canonical `<domain>:<entity_type>:<slug>` O(1) Hop-0 parser, `EntityDirectory` (legacy/opaque IDs, alias canonicalization, lookup telemetry), and cross-domain ghost/proxy vertices (`is_proxy=True`, `target_domain`)
- [x] `[E3.2]` `SEN-74`: Federated `QueryCoordinator` across domain shards emitting `cross_domain_hops` & `single_domain_locality_ratio`, on-the-fly derived rules (`SIMILAR_TO`, `INDIRECTLY_USES`), and automatic `materialized_hot_path=True` promotion
- [x] `[E3.3]` `SEN-75`: Parquet/Iceberg `LakehouseContentStore` (authoritative document payloads & historical graph slices) + 5-stage `HybridGraphRAGRouter` (Vector top-K seeds → guarded 1–3 hop expansion → RRF fusion → selective top-N hydration → grounded citations)
- [x] Verify full suite, linter, typechecker, and build pass (`make check`)

# Epic E4 (`SEN-64`): Scale Benchmark Harness, Golden Regression Suite & Gate 2 ADR

- [x] `[E4.1]` `SEN-76`: `PowerLawGraphGenerator` (`micro`, `local`, `cluster` presets scaling toward 100M/1B/10B edges), deliberate supernodes (`technology:lang:python`, `customer:region:india`), tunable `cross_domain_edge_share` (`0.05`, `0.15`, `0.30`), and unmaterialized derived-edge rejection payloads
- [x] `[E4.2]` `SEN-77`: Frozen `GoldenQuerySuite` (`FROZEN_GOLDEN_QUERIES`) asserting 100% deterministic parity, unwrapped paths, and guardrail compliance across `GraphStore` adapters
- [x] `[E4.3]` `SEN-78`: 7-workload `BenchmarkSuite` (1/2/3-hop P50/P95/P99 latency, supernode traversal, concurrent ramp, bulk/streaming ingestion, cross-partition cost ratio, HA failure recovery, cost/1B extrapolation) & weighted Gate 2 `generate_gate2_adr` generator
- [x] Verify full suite, linter, typechecker, and build pass (`ruff`, `mypy`, `pytest`: 95/95 passed)

# Epic E5 (`SEN-65`): Semantic Graph API, Streaming Ingestion & Production Kubernetes Platform

- [x] `[E5.1]` `SEN-79`: FastAPI `/v1/*` REST & gRPC service (`scale_kg.api`) + unified `scale-kg` CLI (`generate`, `benchmark`, `adr`, `ingest-bulk`, `demo`, `serve`)
- [x] `[E5.2]` `SEN-80`: Partition-aware `BulkLoader` (`domain`/`bucket_16`, >=50K edges/sec) + `IdempotentKafkaIngestor` (idempotent global-ID upserts, `lakehouse_ref` & lineage preservation, DLQ, live supernode degree promotion)
- [x] `[E5.3]` `SEN-81`: 6 isolated Docker Compose profiles (`core`, `neo4j`, `hugegraph`, `puppygraph`, `janusgraph`, `nebula`), multi-AZ Kubernetes StatefulSets/Helm charts (3x Raft + scheduled snapshots), OpenTelemetry/Prometheus/Langfuse observability, and OIDC/RBAC/TLS hardening
- [x] Verify full suite, linter, typechecker, and build pass (`make check`)
