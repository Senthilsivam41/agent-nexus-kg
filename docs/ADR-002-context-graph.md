# ADR-002: Context Graph Evolution — Decision Traces & Precedent Retrieval

**Status:** Proposed  
**Date:** 2026-12-25  
**Target Platform:** Agent Nexus KG (`scale_kg`) for Kinetic-V GraphRAG  
**Related Specifications:** [System Design Specification (`docs/DESIGN.md`)](./DESIGN.md)

---

## 1. Context & Problem Statement

Agent Nexus KG currently operates as a **Lean Semantic Knowledge Graph** (targeting 100M $\rightarrow$ 10B+ edges) that links domain entities (`Customer`, `Product`, `Knowledge`, `Technology`) to authoritative lakehouse and object-store payloads via `lakehouse_ref`.

As Kinetic-V agents move from read-only GraphRAG synthesis into autonomous and human-in-the-loop (HITL) operational workflows (policy exception approvals, FinOps/CAB escalations, incident remediation), a static entity graph leaves a critical gap:

1. **Vanishing Reasoning Memory:** Once an agent run finishes, the rationale, consulted evidence, policy versions applied, and human approval/override reasons disappear or remain trapped in observability logs (OpenTelemetry / Langfuse) that agents do not query at runtime.
2. **Tribal Precedent Drift:** Real-world enterprise exceptions live across Slack threads, tickets, and emails rather than static policy documents, causing inconsistent agent decisions over time.
3. **Audit & Lineage Gaps:** Explaining *why* an agent took an action—and which downstream decisions are invalidated when a policy or incident status changes—requires a first-class causal subgraph rather than flat log search.

---

## 2. Architectural Decision

We will evolve `scale_kg` into a **Context Graph** through a **zero-rewrite extension** that introduces Decision Traces as a dedicated **5th shard domain (`Domain.CONTEXT`)**, reusing every existing `scale_kg` safety, ingestion, and routing primitive:

* **Lean Graph Discipline (`core/guardrails.py`):** Graph nodes store only traversal-critical metadata and immutable `lakehouse_ref` pointers; full chain-of-thought transcripts, prompts, and raw tool I/O are offloaded to `LakehouseStore`.
* **Unified Ingestion (`ingestion/kafka_stream.py`):** A `DecisionTraceDecomposer` translates Kafka trace envelopes into atomic `GraphChangeEvent` batches fed directly into `IdempotentKafkaIngestor`, inheriting deterministic idempotency, monotonic `event_version` checks, `DeadLetterRecord` routing, and live `SupernodeBucketer` promotion.
* **Guardrailed Hybrid Retrieval (`routing/` & `api/`):** A `PrecedentRetriever` combines semantic vector seeding with `QueryCoordinator.traverse_k_hop()` under `RuntimeGuardrailTracker` budgets, exposed over the existing REST (`api/app.py`) and gRPC (`api/scale_kg.proto`, `api/grpc_service.py`) surfaces.

```mermaid
flowchart LR
    API["api/ (REST + gRPC)"] --> ROUTING["routing/ (PrecedentRetriever + QueryCoordinator)"]
    ROUTING --> LAKEHOUSE["lakehouse/ (LakehouseStore Payloads)"]
    ROUTING --> CORE["core/ (Domain.CONTEXT + GuardrailEnforcer)"]
    INGEST["ingestion/ (Kafka + DecisionTraceDecomposer)"] --> CORE
    CORE --> ADAPTERS["adapters/ (HugeGraph / JanusGraph / Neo4j)"]
```

---

## 3. Labeled Property Graph (LPG) Schema & Multi-Backend Indexing

### 3.1 Canonical Global IDs & Domain Placement

All Context Graph vertices belong to `Domain.CONTEXT` (`"context"`) and follow `scale_kg`'s canonical `<domain>:<type>:<slug>` convention so `canonical_domain_from_id()` and `QueryCoordinator` shard placement work without special-casing:

* `context:decision:<uuidv7>`
* `context:trigger:<source>:<id>`
* `context:tool_call:<decision_id>:<seq_no>`
* `context:policy:<policy_id>:<version>`
* `context:actor:<actor_type>:<actor_id>`

### 3.2 Vertex Labels & Lean Storage Split

| Vertex Label | Canonical ID Pattern | Graph-Resident `routing_props` | Offloaded via `lakehouse_ref` |
| :--- | :--- | :--- | :--- |
| `decision` | `context:decision:<uuidv7>` | `tenant_id`, `domain_scope`, `action_type`, `status` (`PROPOSED \| APPROVED \| OVERRIDDEN \| REJECTED \| SUPERSEDED`), `confidence`, `ts_epoch`, `summary_text` (<=256 chars), `otel_trace_id`, `langfuse_trace_id` | Full reasoning steps, assembled prompt context, state diff |
| `trigger` | `context:trigger:<src>:<id>` | `tenant_id`, `source_system` (`slack \| jira \| zendesk \| api \| agent`), `session_id`, `ts_epoch` | Raw event/webhook body |
| `tool_call` | `context:tool_call:<dec>:<seq>` | `tenant_id`, `tool_name`, `args_hash` (SHA-256), `result_status` (`OK \| ERR \| TIMEOUT`), `latency_ms`, `seq_no` | Full tool JSON arguments and outputs |
| `policy` | `context:policy:<id>:<ver>` | `tenant_id`, `policy_id`, `version`, `effective_from`, `effective_to`, `owner_team`, `enforcement` (`HARD \| SOFT`) | Full policy markdown / runbook document |
| `actor` | `context:actor:<type>:<id>` | `tenant_id`, `actor_type` (`AGENT \| HUMAN`), `role`, `model_version` (optional) | User/agent profile metadata |

### 3.3 Directed Edges & Locality

* **Intra-Domain (`Domain.CONTEXT` $\rightarrow$ `Domain.CONTEXT`):**
  * `(:trigger)-[:INITIATED {ts_epoch}]->(:decision)`
  * `(:decision)-[:GOVERNED_BY {policy_version, compliance_state, ts_epoch}]->(:policy)` where `compliance_state` $\in$ `{COMPLIANT, EXCEPTION_GRANTED, VIOLATION}`
  * `(:decision)-[:EXECUTED {seq_no}]->(:tool_call)`
  * `(:decision)-[:DECIDED_BY | :APPROVED_BY | :OVERRIDDEN_BY {ts_epoch, rationale_short}]->(:actor)`
  * `(:decision)-[:DEPENDS_ON | :SUPERSEDES {ts_epoch, reason}]->(:decision)`
* **Cross-Domain (`Domain.CONTEXT` $\rightarrow$ `Domain.CUSTOMER | PRODUCT | KNOWLEDGE | TECHNOLOGY`):**
  * `(:decision)-[:CONSULTED {role, relevance_score, data_freshness_ts}]->(:Entity)` — sets `target_domain` on `RelationshipEdge` so `QueryCoordinator` routes across domain shards using existing proxy/directory semantics.

### 3.4 Multi-Backend Indexing & Supernode Mitigation (100M–10B+ Edges)

* **Apache HugeGraph (Primary 10B+):** Define `decision` primary keys on `(tenant_id, id)` and declare `sortKeys("ts_epoch")` on `GOVERNED_BY` and `CONSULTED` edge labels so recent precedent scans avoid full-degree traversal on popular policies or entities.
* **JanusGraph + ScyllaDB + OpenSearch (Secondary 10B+):** Use composite index on `(tenant_id, id)`, vertex-centric indexes ordered by `ts_epoch DESC` on `GOVERNED_BY`/`CONSULTED`, and an OpenSearch k-NN mixed index on `(tenant_id, domain_scope, summary_embedding)` for Stage 1 seeding.
* **Neo4j (Baseline Small/Medium):** Node key constraint on `(:decision {tenant_id, id})`, range index on `(:decision {tenant_id, domain_scope, ts_epoch})`, and native vector index on `summary_embedding`.
* **Live Supernode Bucketing (`core/supernode.py`):** High-degree `context:policy:*` and `context:actor:*` hubs automatically promote through `SupernodeBucketer`, with transparent bucket-hop unwrapping during `QueryCoordinator` traversals.
* **Hot/Cold TTL Tiering:** Retain `tool_call` and `REJECTED` traces in the active graph for 90–180 days before compacting to cold lakehouse storage; retain `APPROVED_BY` and `EXCEPTION_GRANTED` precedent vertices long-term.

---

## 4. Core & Guardrail Extensions (`src/scale_kg/core/`)

1. **`src/scale_kg/core/models.py`:**
   * Extend `Domain` enum with `CONTEXT = "context"`.
   * Add `DecisionTraceEventV1`, `PrecedentRequest`, `PrecedentRecord`, `PrecedentResponse`, and `DecisionExplanation` Pydantic models.
2. **`src/scale_kg/core/guardrails.py`:**
   * Add `"decision"` and `"tool_call"` to `CONTENT_BEARING_ENTITY_TYPES` so `GuardrailEnforcer.validate_node_write()` strictly enforces non-empty `lakehouse_ref` and blocks forbidden payload keys (`content`, `raw_text`, `embedding`, `history_blob`) inside `routing_props`.
   * Add `"PRECEDENT_FOR"` to `DERIVED_EDGE_TYPES` so similarity edges are computed on-the-fly unless explicitly promoted with `materialized_hot_path=True`.

---

## 5. Kafka Event Contract & Streaming Ingestion (`src/scale_kg/ingestion/`)

### 5.1 Topic & Partitioning Strategy

* **Primary Topic:** `agent_nexus.decision_traces.v1` (`zstd` compression, 14-day retention, RF=3)
* **Dead-Letter Topic:** `agent_nexus.decision_traces.dlq`
* **Partition Key:** `{tenant_id}:{primary_entity_id}` — guarantees causal ordering for decisions touching the same entity while distributing write load across partitions.

### 5.2 Canonical Event Payload (`DecisionTraceEventV1`)

```json
{
  "schema_version": "1.0",
  "event_id": "019b31a4-7c20-7e81-9f3a-2b4c5d6e7f80",
  "tenant_id": "acme-finops",
  "decision": {
    "decision_id": "019b31a4-7a10-7b12-8a4e-91c2d3e4f501",
    "domain_scope": "refund_exception",
    "action_type": "APPROVE_OUT_OF_WINDOW_REFUND",
    "status": "APPROVED",
    "confidence": 0.87,
    "ts_epoch": 1797558000,
    "summary_text": "Approved 45-day refund exception for Enterprise tier customer due to documented P1 outage.",
    "lakehouse_ref": "s3://agent-nexus-traces/acme-finops/2026/12/25/019b31a4.json.zst"
  },
  "observability": {
    "otel_trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
    "otel_span_id": "00f067aa0ba902b7",
    "langfuse_trace_id": "lf_tr_9928371a"
  },
  "trigger": {
    "trigger_id": "zendesk_tkt_88412",
    "source_system": "zendesk",
    "session_id": "sess_kv_4410"
  },
  "consulted_entities": [
    { "entity_id": "customer:account:9021", "domain": "customer", "role": "subject", "relevance_score": 0.96, "data_freshness_ts": 1797557900 },
    { "entity_id": "technology:incident:p1-2026-11", "domain": "technology", "role": "evidence", "relevance_score": 0.91, "data_freshness_ts": 1797500000 }
  ],
  "policies": [
    { "policy_id": "pol_refund_30d", "version": "v2.4", "compliance_state": "EXCEPTION_GRANTED" }
  ],
  "tool_calls": [
    { "call_id": "tc_1", "tool_name": "billing.get_invoice", "args_hash": "sha256:9a1f...", "result_status": "OK", "latency_ms": 142, "seq_no": 1, "lakehouse_ref": "s3://agent-nexus-traces/acme-finops/2026/12/25/019b31a4-tc1.json.zst" }
  ],
  "actors": [
    { "actor_id": "agent_kinetic_refund_v3", "actor_type": "AGENT", "edge_type": "DECIDED_BY", "model_version": "claude-4-sonnet", "ts_epoch": 1797557950 },
    { "actor_id": "usr_vp_support_42", "actor_type": "HUMAN", "edge_type": "APPROVED_BY", "rationale_short": "Verified P1 SLA breach; waive 30-day cap.", "ts_epoch": 1797558000 }
  ],
  "lineage": {
    "depends_on": [],
    "supersedes": []
  }
}
```

### 5.3 `DecisionTraceDecomposer` Integration (`src/scale_kg/ingestion/decision_trace.py`)

1. **Payload Offload:** Persists raw reasoning/tool payloads into `LakehouseStore` if inline payloads are passed by upstream emitters, attaching the resulting `lakehouse_ref`.
2. **Atomic Fan-Out:** Emits `GraphChangeEvent` (`upsert_node` and `upsert_edge`) records carrying identical Kafka `SourceLineage` (`topic`, `partition`, `offset`, `event_version`) into `IdempotentKafkaIngestor`.
3. **Delayed HITL Updates:** When a human approves or overrides a `PROPOSED` decision later, a follow-up event with incremented `event_version` and matching `decision_id` updates `Decision.routing_props["status"]` and appends the `APPROVED_BY` or `OVERRIDDEN_BY` edge idempotently.
4. **Vector Index Sync:** After graph upsert succeeds, indexes `(decision_id, tenant_id, domain_scope, summary_embedding)` in the vector/mixed index before committing Kafka offsets.

---

## 6. Query Service, Precedent Retrieval & API Extensions

### 6.1 Three-Stage `PrecedentRetriever` (`src/scale_kg/routing/precedent.py`)

1. **Stage 1 — Hybrid Candidate Seeding:** Run k-NN semantic search over `summary_text` embeddings filtered by `(tenant_id, domain_scope, ts_epoch >= since_epoch)` in parallel with direct `CONSULTED` edge lookups from the request's `entity_ids`.
2. **Stage 2 — Guardrailed Subgraph Expansion:** Execute bounded 1-to-2 hop traversal via `QueryCoordinator.traverse_k_hop()` under `RuntimeGuardrailTracker` budgets (`max_depth <= 3`, `max_expanded_nodes`, `max_execution_seconds`). Exclude any `decision` vertex with an incoming `SUPERSEDES` edge unless explicitly requested for audit.
3. **Stage 3 — Composite Ranking & Lazy Hydration:** Rank candidates and hydrate full `LakehouseStore` payloads only for the returned `top_k`:

$$\text{Score}(d) = 0.45 \cdot S_{\text{vec}}(d) + 0.25 \cdot S_{\text{graph}}(d) + 0.15 \cdot e^{-\lambda \Delta t} + 0.15 \cdot T_{\text{trust}}(d)$$

* $S_{\text{vec}}(d)$: Cosine similarity between `intent_text` and `summary_text`.
* $S_{\text{graph}}(d)$: Jaccard overlap across consulted `entity_ids` and `policy_ids`.
* $e^{-\lambda \Delta t}$: Exponential recency decay (default half-life: 90 days).
* $T_{\text{trust}}(d)$: `1.0` for `APPROVED_BY` (`HUMAN`), `0.8` for `OVERRIDDEN_BY` (returned with `was_overridden=True` warning), `0.5` for unreviewed autonomous `AGENT` decisions.

### 6.2 Backend Traversal Reference

**OpenCypher (Neo4j adapter):**
```cypher
MATCH (d:decision {tenant_id: $tenant_id})
WHERE d.id IN $seed_ids
  AND d.ts_epoch >= $since_epoch
  AND NOT (:decision)-[:SUPERSEDES]->(d)
OPTIONAL MATCH (d)-[c:CONSULTED]->(e) WHERE e.id IN $entity_ids
OPTIONAL MATCH (d)-[g:GOVERNED_BY]->(p:policy)
OPTIONAL MATCH (d)-[a:APPROVED_BY|OVERRIDDEN_BY]->(actor:actor)
RETURN d, collect(DISTINCT e.id) AS matched_entities,
       collect(DISTINCT {policy: p.policy_id, version: g.policy_version, state: g.compliance_state}) AS policies,
       collect(DISTINCT {actor: actor.id, type: type(a), rationale: a.rationale_short}) AS approvals
LIMIT $max_fanout
```

**Gremlin (HugeGraph / JanusGraph adapter):**
```groovy
g.V().has('decision', 'tenant_id', tenantId)
  .has('id', within(seedIds))
  .has('ts_epoch', gte(sinceEpoch))
  .not(__.in('SUPERSEDES'))
  .limit(maxFanout)
  .project('decision', 'entities', 'policies', 'approvals')
    .by(valueMap('id', 'action_type', 'status', 'summary_text', 'ts_epoch', 'lakehouse_ref'))
    .by(out('CONSULTED').has('id', within(entityIds)).values('id').fold())
    .by(outE('GOVERNED_BY').project('state', 'policy_id').by('compliance_state').by(inV().values('policy_id')).fold())
    .by(outE('APPROVED_BY', 'OVERRIDDEN_BY').project('type', 'rationale', 'actor').by(label()).by('rationale_short').by(inV().values('id')).fold())
```

### 6.3 gRPC & REST API Extensions (`src/scale_kg/api/`)

Add the following RPCs to `src/scale_kg/api/scale_kg.proto` (implemented in `api/grpc_service.py` and mirrored as `POST /v1/context/precedents` and `GET /v1/context/decisions/{decision_id}/explain` in `api/app.py`):

```protobuf
service ContextGraphQueryService {
  rpc GetPrecedents (GetPrecedentsRequest) returns (GetPrecedentsResponse);
  rpc ExplainDecision (ExplainDecisionRequest) returns (ExplainDecisionResponse);
}

message GetPrecedentsRequest {
  string tenant_id = 1;
  string domain_scope = 2;
  string intent_text = 3;
  repeated float intent_embedding = 4;
  repeated string entity_ids = 5;
  repeated string policy_ids = 6;
  int32 time_window_days = 7;          // Default: 180
  int32 max_hops = 8;                  // Clamped <= 3
  int32 max_fanout = 9;                // Clamped <= 200
  int32 top_k = 10;                    // Default: 5
  bool include_overridden = 11;
}

message PrecedentRecord {
  string decision_id = 1;
  string action_type = 2;
  string status = 3;
  string summary_text = 4;
  double composite_score = 5;
  int64 ts_epoch = 6;
  string lakehouse_ref = 7;
  repeated string matched_entity_ids = 8;
  repeated string policy_states = 9;
  repeated string hitl_rationales = 10;
  bool was_overridden = 11;
}

message GetPrecedentsResponse {
  repeated PrecedentRecord precedents = 1;
  int32 candidates_scanned = 2;
  int32 query_latency_ms = 3;
}

message ExplainDecisionRequest {
  string tenant_id = 1;
  string decision_id = 2;
  int32 lineage_depth = 3;             // Default: 2, clamped <= 4
}
```

---

## 7. Security, Observability & SLO Alignment

* **Tenant Isolation & RBAC (`security/auth.py`):** Every `GetPrecedents` and `ExplainDecision` call validates `tenant_id` against the caller's OIDC/RBAC scope before seeding or graph traversal.
* **Trace Correlation (`observability/telemetry.py`):** Attach `otel_trace_id` and `langfuse_trace_id` to emitted Prometheus/OTel spans so live agent retrievals link directly to historical decision traces.
* **Benchmark Gate (`benchmark/workloads.py`, `benchmark/golden_queries.py`):** Add a precedent retrieval golden query (targeting the existing 2-hop P95 < 100 ms SLO) and a policy-supernode write-amplification workload at 100M+ edges.

---

## 8. Phased Implementation Plan & Trade-Offs

### Rollout Phases
1. **Phase 1 — Core Ontology & Guardrails:** Add `Domain.CONTEXT`, Pydantic models (`core/models.py`), and Lean Graph write checks (`core/guardrails.py`).
2. **Phase 2 — Kafka Trace Ingestion:** Implement `DecisionTraceDecomposer` (`ingestion/decision_trace.py`) with `InMemoryKafkaConsumer` replay, idempotency, and delayed HITL update tests.
3. **Phase 3 — Hybrid Precedent Retriever:** Implement `PrecedentRetriever` (`routing/precedent.py`) with `SUPERSEDES` exclusion, composite scoring, and `RuntimeGuardrailTracker` budget enforcement.
4. **Phase 4 — Dual API Surface:** Extend `api/scale_kg.proto`, `api/grpc_service.py`, and `api/app.py` with `security/auth.py` and `observability/telemetry.py` hooks.
5. **Phase 5 — Scale Benchmarks:** Add Decision Trace ingestion and precedent query scenarios to `benchmark/`.

### Key Trade-Offs & Mitigations
* **Trace Granularity vs. Graph Bloat:** Logging every intermediate LLM token degrades traversal precision and inflates edge counts. Mitigated by enforcing `CONTENT_BEARING_ENTITY_TYPES` + `lakehouse_ref` offloading so only decision-critical state lives in the graph.
* **Dual-Write Consistency (Graph vs. Vector Index):** Writing to `GraphStore` before vector indexing with Kafka offset commit held until both succeed ensures at-least-once convergence without partial phantom vectors.
* **Cross-Domain Hop Ratio:** `CONSULTED` edges cross from `Domain.CONTEXT` into business domains; keeping lineage (`DEPENDS_ON`, `SUPERSEDES`) and governance (`GOVERNED_BY`, `APPROVED_BY`) intra-domain preserves high single-domain locality.
