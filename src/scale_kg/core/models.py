"""Core ontology and traversal models for Scale-KG."""

from __future__ import annotations

from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, Field

RoutingPropValue = str | int | float | bool

DecisionStatus = Literal[
    "PROPOSED",
    "APPROVED",
    "OVERRIDDEN",
    "REJECTED",
    "SUPERSEDED",
]
ComplianceState = Literal["COMPLIANT", "EXCEPTION_GRANTED", "VIOLATION"]
ActorType = Literal["AGENT", "HUMAN"]
ActorEdgeType = Literal["DECIDED_BY", "APPROVED_BY", "OVERRIDDEN_BY"]
ToolResultStatus = Literal["OK", "ERR", "TIMEOUT"]


class Domain(str, Enum):
    """Canonical semantic domains used for shard placement and routing."""

    CUSTOMER = "customer"
    KNOWLEDGE = "knowledge"
    TECHNOLOGY = "technology"
    PRODUCT = "product"
    CONTEXT = "context"


class EntityNode(BaseModel):
    """Lean graph entity storing only routing metadata and optional Lakehouse reference."""

    id: str = Field(min_length=1)
    domain: Domain
    entity_type: str = Field(min_length=1)
    routing_props: dict[str, RoutingPropValue] = Field(default_factory=dict)
    lakehouse_ref: str | None = None
    is_proxy: bool = False
    target_domain: Domain | None = None
    is_bucket: bool = False


class RelationshipEdge(BaseModel):
    """Directed typed relationship between entities with hot-path materialization flags."""

    source_id: str = Field(min_length=1)
    target_id: str = Field(min_length=1)
    edge_type: str = Field(min_length=1)
    domain: Domain
    target_domain: Domain | None = None
    is_derived: bool = False
    materialized_hot_path: bool = False
    routing_props: dict[str, RoutingPropValue] = Field(default_factory=dict)


class GuardrailViolationCode(str, Enum):
    """Machine-readable guardrail violation identifiers."""

    EMPTY_SEED_IDS = "empty_seed_ids"
    INVALID_DEPTH = "invalid_depth"
    MAX_DEPTH_EXCEEDED = "max_depth_exceeded"
    MAX_RESULTS_EXCEEDED = "max_results_exceeded"
    MAX_EXECUTION_TIME_EXCEEDED = "max_execution_time_exceeded"
    MAX_EXPANDED_NODES_EXCEEDED = "max_expanded_nodes_exceeded"
    LEAN_GRAPH_FORBIDDEN_PAYLOAD = "lean_graph_forbidden_payload"
    LEAN_GRAPH_MISSING_LAKEHOUSE_REF = "lean_graph_missing_lakehouse_ref"
    UNMATERIALIZED_DERIVED_EDGE = "unmaterialized_derived_edge"


class GuardrailViolation(BaseModel):
    """Structured metadata emitted when a write or query violates a guardrail."""

    code: GuardrailViolationCode
    message: str
    limit: int | float | str | None = None
    observed: int | float | str | None = None
    phase: Literal["preflight", "runtime", "write"]
    entity_id: str | None = None


class TraversalRequest(BaseModel):
    """Parameters governing a bounded 1-to-3 hop graph traversal."""

    seed_ids: list[str]
    max_depth: int = 2
    edge_types: list[str] | None = None
    domains: list[Domain] | None = None
    max_results: int = 5000
    max_execution_seconds: float = 2.0
    max_expanded_nodes: int = 50000
    include_derived: bool = False


class TraversalMetrics(BaseModel):
    """Execution telemetry and guardrail status returned with a traversal."""

    depth_reached: int = 0
    nodes_expanded: int = 0
    results_returned: int = 0
    execution_time_ms: float = 0.0
    cross_domain_hops: int = 0
    single_domain_locality_ratio: float = 1.0
    bucket_hops_unwrapped: int = 0
    aborted: bool = False
    violation: GuardrailViolation | None = None


class TraversalResult(BaseModel):
    """Result subgraph, logical paths, and metrics for a traversal request."""

    seed_ids: list[str]
    nodes: list[EntityNode] = Field(default_factory=list)
    edges: list[RelationshipEdge] = Field(default_factory=list)
    paths: list[list[str]] = Field(default_factory=list)
    metrics: TraversalMetrics = Field(default_factory=TraversalMetrics)


class DecisionCoreSpec(BaseModel):
    """Core decision vertex payload inside a DecisionTraceEventV1 envelope."""

    decision_id: str = Field(min_length=1)
    domain_scope: str = Field(min_length=1)
    action_type: str = Field(min_length=1)
    status: DecisionStatus = "PROPOSED"
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
    ts_epoch: int = Field(ge=0)
    summary_text: str = Field(default="", max_length=256)
    lakehouse_ref: str | None = None
    reasoning_payload: str | dict[str, Any] | None = None
    summary_embedding: list[float] | None = None


class DecisionObservabilitySpec(BaseModel):
    """Correlation identifiers linking a decision trace to OTel and Langfuse."""

    otel_trace_id: str = ""
    otel_span_id: str = ""
    langfuse_trace_id: str = ""


class DecisionTriggerSpec(BaseModel):
    """Trigger event metadata that initiated a decision trace."""

    trigger_id: str = Field(min_length=1)
    source_system: str = Field(min_length=1)
    session_id: str = ""
    ts_epoch: int | None = None
    raw_payload: str | dict[str, Any] | None = None


class ConsultedEntitySpec(BaseModel):
    """Cross-domain entity consulted while reaching a decision."""

    entity_id: str = Field(min_length=1)
    domain: Domain | None = None
    role: str = "evidence"
    relevance_score: float = Field(default=1.0, ge=0.0, le=1.0)
    data_freshness_ts: int = Field(default=0, ge=0)


class PolicyAttachmentSpec(BaseModel):
    """Governance policy version evaluated during a decision."""

    policy_id: str = Field(min_length=1)
    version: str = Field(default="v1", min_length=1)
    compliance_state: ComplianceState = "COMPLIANT"
    effective_from: int | None = None
    effective_to: int | None = None
    owner_team: str = ""
    enforcement: Literal["HARD", "SOFT"] = "HARD"
    lakehouse_ref: str | None = None


class ToolCallSpec(BaseModel):
    """Tool invocation metadata executed as part of a decision trace."""

    call_id: str = Field(min_length=1)
    tool_name: str = Field(min_length=1)
    args_hash: str = Field(min_length=1)
    result_status: ToolResultStatus = "OK"
    latency_ms: int = Field(default=0, ge=0)
    seq_no: int = Field(default=1, ge=1)
    lakehouse_ref: str | None = None
    io_payload: str | dict[str, Any] | None = None


class ActorParticipationSpec(BaseModel):
    """Agent or human actor participating in deciding, approving, or overriding."""

    actor_id: str = Field(min_length=1)
    actor_type: ActorType
    edge_type: ActorEdgeType
    role: str = ""
    model_version: str = ""
    rationale_short: str = Field(default="", max_length=256)
    ts_epoch: int | None = None


class DecisionLineageEdgeSpec(BaseModel):
    """Structured causal edge linking a decision to another decision."""

    decision_id: str = Field(min_length=1)
    reason: str = ""


class DecisionLineageSpec(BaseModel):
    """Causal lineage relationships (DEPENDS_ON, SUPERSEDES) for a decision."""

    depends_on: list[str | DecisionLineageEdgeSpec] = Field(default_factory=list)
    supersedes: list[str | DecisionLineageEdgeSpec] = Field(default_factory=list)


class DecisionTraceEventV1(BaseModel):
    """Canonical Kafka event envelope representing an agent or HITL decision trace."""

    schema_version: Literal["1.0"] = "1.0"
    event_id: str = Field(min_length=1)
    event_version: int = Field(default=1, ge=1)
    tenant_id: str = Field(min_length=1)
    decision: DecisionCoreSpec
    observability: DecisionObservabilitySpec = Field(
        default_factory=DecisionObservabilitySpec
    )
    trigger: DecisionTriggerSpec | None = None
    consulted_entities: list[ConsultedEntitySpec] = Field(default_factory=list)
    policies: list[PolicyAttachmentSpec] = Field(default_factory=list)
    tool_calls: list[ToolCallSpec] = Field(default_factory=list)
    actors: list[ActorParticipationSpec] = Field(default_factory=list)
    lineage: DecisionLineageSpec = Field(default_factory=DecisionLineageSpec)


class PrecedentRequest(BaseModel):
    """Query parameters for hybrid semantic + graph precedent retrieval."""

    tenant_id: str = Field(min_length=1)
    domain_scope: str | None = None
    intent_text: str | None = None
    intent_embedding: list[float] | None = None
    entity_ids: list[str] = Field(default_factory=list)
    policy_ids: list[str] = Field(default_factory=list)
    time_window_days: int = Field(default=180, ge=1)
    reference_ts_epoch: int | None = None
    max_hops: int = 2
    max_fanout: int = 200
    top_k: int = Field(default=5, ge=1)
    include_overridden: bool = False
    include_superseded: bool = False
    hydrate_payloads: bool = True
    max_execution_seconds: float = Field(default=2.0, gt=0.0, le=2.0)
    max_expanded_nodes: int = Field(default=50000, ge=1, le=50000)


class PrecedentRecord(BaseModel):
    """Ranked historical decision precedent returned by PrecedentRetriever."""

    decision_id: str
    action_type: str
    status: str
    summary_text: str
    composite_score: float
    vector_score: float = 0.0
    graph_overlap_score: float = 0.0
    recency_score: float = 0.0
    trust_score: float = 0.5
    ts_epoch: int
    lakehouse_ref: str
    matched_entity_ids: list[str] = Field(default_factory=list)
    policy_states: list[str] = Field(default_factory=list)
    hitl_rationales: list[str] = Field(default_factory=list)
    was_overridden: bool = False
    otel_trace_id: str = ""
    langfuse_trace_id: str = ""
    hydrated_payload: str | None = None


class PrecedentResponse(BaseModel):
    """Response payload for GetPrecedents REST and gRPC endpoints."""

    precedents: list[PrecedentRecord] = Field(default_factory=list)
    candidates_scanned: int = 0
    query_latency_ms: int = 0
    aborted: bool = False
    violation: GuardrailViolation | None = None
    stage_timings_ms: dict[str, float] = Field(default_factory=dict)


class ExplainDecisionRequest(BaseModel):
    """Request parameters for explaining a decision's causal subgraph and lineage."""

    tenant_id: str = Field(min_length=1)
    decision_id: str = Field(min_length=1)
    lineage_depth: int = Field(default=2, ge=1, le=4)


class DecisionExplanation(BaseModel):
    """Causal subgraph, HITL rationales, and hydrated trace payload for a decision."""

    decision_id: str
    tenant_id: str
    decision: EntityNode
    trigger: EntityNode | None = None
    policies: list[EntityNode] = Field(default_factory=list)
    actors: list[EntityNode] = Field(default_factory=list)
    tool_calls: list[EntityNode] = Field(default_factory=list)
    consulted_entities: list[EntityNode] = Field(default_factory=list)
    upstream_decisions: list[EntityNode] = Field(default_factory=list)
    superseded_by: list[EntityNode] = Field(default_factory=list)
    edges: list[RelationshipEdge] = Field(default_factory=list)
    hitl_rationales: list[str] = Field(default_factory=list)
    hydrated_payload: str | None = None
    otel_trace_id: str = ""
    langfuse_trace_id: str = ""
    query_latency_ms: int = 0


DecisionTracePayload = DecisionTraceEventV1
PrecedentQuery = PrecedentRequest
PrecedentMatch = PrecedentRecord
