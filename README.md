# Agent Nexus KG (`scale-kg`)

> Engine-agnostic semantic knowledge graph SDK and Gate 2 benchmark harness (100M–10B+ edge target trajectory) with pluggable `GraphStore` adapters for multi-hop Kinetic-V GraphRAG.

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11+-3776AB.svg)](https://www.python.org/)
![Architecture: 4-Layer Lean GraphRAG](https://img.shields.io/badge/Architecture-4--Layer_Lean_GraphRAG-10B981.svg)

**Agent Nexus KG (`scale-kg`)** implements the Phase 0 SDK foundations and Phase 1 benchmark harness for scaling Kinetic-V structural memory without vendor lock-in. It separates lightweight topological graph navigation from heavy document payloads, enforces query/write guardrails, partitions high-degree supernodes, and abstracts storage backends behind an async `GraphStore` interface.

---

## Capability Status

Following repository guidelines, capabilities are separated by verified implementation status:

### Implemented & Verified Locally (`pytest` / `ruff` / `mypy`)
* **Lean Semantic Graph & Guardrails (`scale_kg.core`):** Rejects heavy payload keys (`content`, `raw_text`, `embedding`, `history_blob`), enforces `lakehouse_ref` pointers on content-bearing entity types, rejects unmaterialized derived edges at write time, and bounds every traversal (`max_depth <= 3`, `max_results <= 5000`, `max_execution_seconds <= 2.0`, `max_expanded_nodes <= 50000`).
* **Deterministic 16-Way Supernode Bucketing (`SupernodeBucketer`):** Splits seeded (`technology:lang:python`, `customer:region:india`, `Language`, `Country`) and runtime-promoted hubs into `<hub_id>::bucket::0..15` via CRC32 hashing, executing 0-1 BFS (`BUCKET_LINK` at zero hop cost) and unwrapping bucket hops before returning logical paths.
* **Semantic Domain Federation (`QueryCoordinator` & `EntityDirectory`):** Partitions entities across `customer`, `knowledge`, `technology`, `product`, and `context` shards with O(1) Hop-0 `<domain>:<entity_type>:<slug>` parsing, alias canonicalization, in-shard ghost/proxy nodes, on-the-fly derived edge rules (`SIMILAR_TO`, `INDIRECTLY_USES`, `PRECEDENT_FOR`), and automatic hot-path promotion (`hot_path_threshold=3`).
* **Context Graph Decision Traces & Precedent Retrieval (`scale_kg.core`, `scale_kg.ingestion.decision_trace`, `scale_kg.routing.precedent`):** Evolves `scale_kg` via proposed [ADR-002](docs/ADR-002-context-graph.md) with `Domain.CONTEXT`, `DecisionTraceEventV1` / `DecisionTraceDecomposer` / `DecisionTraceKafkaBridge` feeding `IdempotentKafkaIngestor` and `LakehouseContentStore`, `context:policy:*` / `context:actor:*` supernode hubs, and 3-stage `PrecedentRetriever` (`GetPrecedents` / `ExplainDecision` over REST & gRPC) with `SUPERSEDES` filtering, tenant isolation, and OTel/Langfuse trace correlation.
* **Hybrid Vector + KG + Lakehouse Retrieval (`HybridGraphRAGRouter` & `LakehouseContentStore`):** 5-stage Seed-Then-Expand pipeline combining `InMemoryVectorIndex` cosine search, guarded KG expansion, Reciprocal Rank Fusion (`rrf_k=60`), selective top-$N$ PyArrow/Parquet hydration, and grounded `SourceCitation` assembly.
* **Reference & Zero-ETL Parquet Adapters:** `InMemoryGraphStore` (partitioned reference baseline with `FaultState` injection) and `IcebergPuppyGraphStore` local PyArrow mode (`domain=<d>/bucket_16=<b>` Parquet partitions, Iceberg v2 metadata, `puppygraph_schema.json`, partition-pruned scans).
* **Gate 2 Benchmark Harness (`scale_kg.benchmark`):** `PowerLawGraphGenerator` (`micro`, `local`, `cluster` presets), frozen `GoldenQuerySuite` (`GQ-01`..`GQ-08` cross-adapter parity including Context Graph `GQ-08`), 7 PoC workloads + Context Graph precedent workload (`BenchmarkSuite`, `run_context_graph_workload`), and automated weighted ADR generation (`generate_gate2_adr`).
* **FastAPI REST, gRPC & Unified CLI (`scale_kg.api`, `scale_kg.cli`):** FastAPI `/v1/*` REST API (`create_app()`), `/metrics` Prometheus exposition, typed `ScaleKGGrpcServicer` & `scale_kg.proto` contract (`scale_kg.v1.ScaleKGService`), HTTP JSON-gRPC bridge, structured `GuardrailViolation` `422` errors, and `scale-kg` CLI (`generate`, `benchmark`, `adr`, `ingest-bulk`, `demo`, `serve`).
* **Hybrid Bulk & Idempotent Kafka Streaming Ingestion (`scale_kg.ingestion`):** Partition-aware `BulkLoader` (`domain`/`bucket_16` batching targeting >=50K edges/sec, quarantine/strict modes) and `IdempotentKafkaIngestor` (idempotent replay suppression, `lakehouse_ref` + source lineage preservation, dead-letter queue, live degree-threshold supernode promotion).
* **Observability & Security Hardening (`scale_kg.observability`, `scale_kg.security`):** OpenTelemetry span bridging, Prometheus counters & latency histograms (`GET /metrics`), structured slow-query logs, Langfuse retrieval traces, OIDC JWT verification, RBAC permission matrix on REST & gRPC, and TLS 1.2+/mTLS server configuration.
* **Deployment Profiles & Multi-AZ Kubernetes (`docker-compose.yml`, `deploy/`):** Isolated Docker Compose profiles (`core`, `neo4j`, `hugegraph`, `puppygraph`, `janusgraph`, `nebula`), Helm chart (`deploy/helm/scale-kg/`) & standalone K8s manifests (`deploy/k8s/multi-az-production.yaml`) for multi-AZ HugeGraph PD + HStore StatefulSets with 3x Raft replication and scheduled snapshots, plus Grafana dashboard & Prometheus SLO alert rules.

### Implemented & Verified Against Mock Transports / Drivers (Live Cluster Integration Pending)
* **`HugeGraphStore`:** Async `httpx` REST/Gremlin/OpenCypher client with PD partition headers and deterministic placement hints.
* **`Neo4jGraphStore`:** Async `AsyncCypherDriver` Composite shard adapter (`kg_<domain>`) with cross-shard proxy creation and continuation queues (optional `scale-kg[neo4j]` extra).
* **`IcebergPuppyGraphStore` (Remote Mode):** HTTP `/cypher` and `/gremlin` execution against a live PuppyGraph endpoint.
* **`AIOKafkaConsumerAdapter` & Remote Langfuse Ingestion:** Optional live Kafka (`aiokafka`) and Langfuse HTTP flush verified via in-memory/mock transports; live cluster end-to-end validation pending.

### Contract Stubs & Planned Infrastructure
* **Tier-2 Contract Stubs (`scale_kg.adapters.stubs`):** `JanusGraphStore` (ScyllaDB + OpenSearch Gremlin builder) and `NebulaGraphStore` (nGQL builder) extend `_ContractStubBase(InMemoryGraphStore)` for contract parity and Gate 2 modeling.
* **Live Cluster Execution Pending:** Multi-AZ Kubernetes cluster rollout and live 100M–10B cluster benchmark runs against dedicated cloud clusters (see [System Design Specification](docs/DESIGN.md)).

---

## Architecture Overview

```mermaid
flowchart TD
    L1["Layer 1: HybridGraphRAGRouter + InMemoryVectorIndex"]
    L2["Layer 2: QueryCoordinator + EntityDirectory + GuardrailEnforcer + SupernodeBucketer"]
    L3["Layer 3: GraphStore Adapters (InMemory, Iceberg/PuppyGraph, HugeGraph, Neo4j, Stubs)"]
    L4["Layer 4: LakehouseContentStore (Parquet Documents & Historical Slices)"]

    L1 -->|"TraversalRequest / RRF"| L2
    L1 -->|"Selective top-N hydrate_batch"| L4
    L2 -->|"Async GraphStore ABC"| L3
    L3 -.->|"lakehouse_ref URI pointers"| L4
```

* **Architecture Document:** [docs/architecture.md](docs/architecture.md)
* **Low-Level Design & Diagrams:** [docs/low-level-design.md](docs/low-level-design.md)
* **Original System Design & Roadmap:** [docs/DESIGN.md](docs/DESIGN.md)

---

## Repository Structure

```text
scale-kg/
├── Makefile                    # setup, demo, dev, showcase, showcase-build, and check targets
├── netlify.toml                # Netlify publish dir, CSP/security headers, and cache rules
├── CHANGELOG.md                # Release and unreleased change notes
├── portfolio.yaml              # Portfolio product manifest
├── pyproject.toml              # Package metadata, dependencies, ruff & mypy config
├── .github/workflows/          # CI checks and automated Netlify showcase deployment
├── docs/
│   ├── architecture.md         # 4-layer architecture, adapters, SLAs, status matrix
│   ├── low-level-design.md     # Class, sequence, state, ER, and flow diagrams
│   ├── DESIGN.md               # Initial system design spec & 24-week roadmap
│   ├── proposal/               # Project proposal documents
│   └── superpowers/            # Design specs and implementation plans
├── src/scale_kg/
│   ├── config.py               # GuardrailConfig, LatencyBudgetConfig, ScaleKGConfig
│   ├── demo.py                 # Deterministic offline in-memory traversal demo
│   ├── api/                    # FastAPI REST endpoints, gRPC servicer, proto contract
│   ├── core/                   # Domain models, GuardrailEnforcer, SupernodeBucketer
│   ├── routing/                # EntityDirectory, QueryCoordinator, HybridGraphRAGRouter
│   ├── adapters/               # GraphStore ABC, 0-1 BFS, InMemory, Iceberg, HugeGraph, Neo4j, stubs
│   ├── lakehouse/              # Parquet-backed LakehouseContentStore
│   ├── benchmark/              # PowerLawGraphGenerator, GoldenQuerySuite, 7 workloads, Gate 2 ADR
│   └── showcase/               # Interactive dashboard router, snapshot builder, static UI assets
└── tests/                      # Unit, adapter contract, E2–E4 validation, and benchmark suites
```

---

## Quickstart

Requires **Python 3.11+** and [`uv`](https://docs.astral.sh/uv/).

```bash
# 1. Install locked dependencies
make setup

# 2. Run the deterministic offline demo (no external DB or API keys required)
make demo

# 3. Run formatter, linter, typechecker, pytest suite, and wheel/sdist build
make check

# 4. Build static showcase bundle and launch local interactive dashboard at /showcase
make showcase
```

---

## Interactive Showcase Dashboard & Netlify Deployment

* **Local Live Server (`make showcase`):** Runs `make showcase-build` (`python -m scale_kg.showcase.build --presets micro,local --out dist/showcase`) and starts `scale_kg.api.app` on `127.0.0.1:8000` with `SCALE_KG_SHOWCASE_SNAPSHOT=dist/showcase/snapshot.json`. Visit `http://127.0.0.1:8000/showcase` for the interactive dashboard and `/showcase/api/snapshot` for the JSON snapshot payload.
* **Static Bundle (`make showcase-build`):** Generates `dist/showcase/{index.html,snapshot.json,history.json,assets/*}` ready for static hosting via [netlify.toml](netlify.toml) (strict CSP/security headers and `Cache-Control` rules for `/snapshot.json`, `/history.json`, and `/assets/*`).
* **Automated CI/CD (`.github/workflows/showcase.yml`):**
  * Custom domain: `https://scale-kg.labbys-aoai.in` (configured via a Hostinger DNS `CNAME` record pointing to the Netlify site).
  * Pull requests deploy a Netlify preview (`pr-<number>`) and post a benchmark delta summary to `$GITHUB_STEP_SUMMARY`; pushes to `main` (and `workflow_dispatch`) deploy to production.
  * Repository secrets required in GitHub Actions: `NETLIFY_AUTH_TOKEN` and `NETLIFY_SITE_ID` (deploys are skipped cleanly when unset).

### Minimal Python SDK Example

```python
import asyncio
from scale_kg.adapters import InMemoryGraphStore
from scale_kg.core import Domain, EntityNode, RelationshipEdge, TraversalRequest
from scale_kg.routing import QueryCoordinator


async def main() -> None:
    coordinator = QueryCoordinator(InMemoryGraphStore())
    await coordinator.upsert_nodes(
        [
            EntityNode(
                id="customer:org:acme",
                domain=Domain.CUSTOMER,
                entity_type="Organization",
            ),
            EntityNode(
                id="technology:lang:python",
                domain=Domain.TECHNOLOGY,
                entity_type="Language",
            ),
            EntityNode(
                id="product:sdk:scale-kg", domain=Domain.PRODUCT, entity_type="Product"
            ),
        ]
    )
    await coordinator.upsert_edges(
        [
            RelationshipEdge(
                source_id="customer:org:acme",
                target_id="technology:lang:python",
                edge_type="USES",
                domain=Domain.CUSTOMER,
                target_domain=Domain.TECHNOLOGY,
            ),
            RelationshipEdge(
                source_id="technology:lang:python",
                target_id="product:sdk:scale-kg",
                edge_type="POWERS",
                domain=Domain.TECHNOLOGY,
                target_domain=Domain.PRODUCT,
            ),
        ]
    )
    result = await coordinator.traverse(
        TraversalRequest(seed_ids=["customer:org:acme"], max_depth=2)
    )
    print(result.paths)


asyncio.run(main())
```

---

## Gate 2 Latency Budgets (`LatencyBudgetConfig`)

| Metric | Target Budget | Enforced Guardrail (`GuardrailConfig`) |
| :--- | :--- | :--- |
| **1-Hop P95 Latency** | <= 25 ms | `max_depth <= 3` |
| **2-Hop P95 Latency** | <= 100 ms | `max_results <= 5,000` |
| **3-Hop P95 Latency** | <= 300 ms | `max_expanded_nodes <= 50,000` |
| **Hard Timeout** | <= 2,000 ms | `max_execution_seconds <= 2.0` |

---

## License

Licensed under the [Apache License 2.0](LICENSE).
