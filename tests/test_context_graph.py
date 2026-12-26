"""End-to-end tests for Context Graph (ADR-002): Domain.CONTEXT, traces, precedents, API."""

from __future__ import annotations

import time
from pathlib import Path

import httpx
import pytest
from test_adapters_and_golden_queries import _HugeGraphMockTransport, _Neo4jMockDriver

from scale_kg.adapters import (
    GraphStore,
    HugeGraphStore,
    IcebergPuppyGraphStore,
    InMemoryGraphStore,
    Neo4jGraphStore,
)
from scale_kg.api import (
    CONTEXT_GRAPH_GRPC_SERVICE_NAME,
    GRPC_SERVICE_NAME,
    GrpcRpcError,
    GrpcStatusCode,
    ScaleKGGrpcClient,
    create_app,
)
from scale_kg.benchmark import (
    FROZEN_GOLDEN_QUERIES,
    GoldenQuerySuite,
    run_context_graph_workload,
)
from scale_kg.core import (
    CONTENT_BEARING_ENTITY_TYPES,
    DERIVED_EDGE_TYPES,
    ActorParticipationSpec,
    ConsultedEntitySpec,
    DecisionCoreSpec,
    DecisionLineageSpec,
    DecisionObservabilitySpec,
    DecisionTraceEventV1,
    DecisionTriggerSpec,
    Domain,
    EntityNode,
    ExplainDecisionRequest,
    GuardrailEnforcer,
    GuardrailViolationCode,
    GuardrailViolationError,
    PolicyAttachmentSpec,
    PrecedentRequest,
    RelationshipEdge,
    SupernodeBucketer,
    SupernodeRegistry,
    ToolCallSpec,
    TraversalRequest,
)
from scale_kg.ingestion import (
    DECISION_TRACE_TOPIC,
    DecisionTraceKafkaBridge,
    InMemoryKafkaConsumer,
    canonical_actor_id,
    canonical_decision_id,
    canonical_policy_id,
    canonical_tool_call_id,
    canonical_trigger_id,
    decision_trace_partition_key,
)
from scale_kg.lakehouse import LakehouseContentStore
from scale_kg.observability import ScaleKGTelemetry, TelemetryConfig
from scale_kg.routing import (
    InMemoryVectorIndex,
    PrecedentRetriever,
    QueryCoordinator,
    parse_canonical_id,
)
from scale_kg.security import AuthConfig, OIDCConfig, create_hs256_jwt

_JWT_SECRET = "context-graph-test-secret"
_BASE_TS = 1_797_558_000


def _client_for(app: object) -> httpx.AsyncClient:
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    return httpx.AsyncClient(transport=transport, base_url="http://testserver")


def _make_jwt(*, tenant: str, roles: list[str], sub: str = "agent-svc") -> str:
    now = int(time.time())
    return create_hs256_jwt(
        {
            "sub": sub,
            "iss": "https://idp.example.com",
            "aud": "api://scale-kg",
            "iat": now,
            "nbf": now - 5,
            "exp": now + 300,
            "roles": roles,
            "tenant": tenant,
        },
        _JWT_SECRET,
    )


def _build_trace(
    *,
    event_id: str,
    decision_id: str,
    tenant_id: str = "acme-finops",
    event_version: int = 1,
    status: str = "APPROVED",
    ts_epoch: int = _BASE_TS,
    summary_text: str = "Approved 45-day refund exception due to P1 outage.",
    lakehouse_ref: str | None = None,
    reasoning_payload: str | dict[str, object] | None = None,
    summary_embedding: list[float] | None = None,
    entity_ids: list[str] | None = None,
    policy_id: str = "pol_refund_30d",
    policy_version: str = "v2.4",
    actor_edge: str = "APPROVED_BY",
    rationale: str = "Verified P1 SLA breach.",
    include_agent_only: bool = False,
    supersedes: list[str] | None = None,
    depends_on: list[str] | None = None,
    otel_trace_id: str = "4bf92f3577b34da6a3ce929d0e0e4736",
    langfuse_trace_id: str = "lf_tr_9928371a",
) -> DecisionTraceEventV1:
    actors = [
        ActorParticipationSpec(
            actor_id="agent_kinetic_refund_v3",
            actor_type="AGENT",
            edge_type="DECIDED_BY",
            model_version="claude-4-sonnet",
            ts_epoch=ts_epoch - 50,
        )
    ]
    if not include_agent_only:
        actors.append(
            ActorParticipationSpec(
                actor_id="usr_vp_support_42",
                actor_type="HUMAN",
                edge_type=actor_edge,  # type: ignore[arg-type]
                rationale_short=rationale,
                ts_epoch=ts_epoch,
            )
        )
    consulted = [
        ConsultedEntitySpec(
            entity_id=eid,
            role="subject" if idx == 0 else "evidence",
            relevance_score=0.95,
            data_freshness_ts=ts_epoch - 10,
        )
        for idx, eid in enumerate(
            entity_ids or ["customer:account:9021", "technology:incident:p1-2026-11"]
        )
    ]
    return DecisionTraceEventV1(
        event_id=event_id,
        event_version=event_version,
        tenant_id=tenant_id,
        decision=DecisionCoreSpec(
            decision_id=decision_id,
            domain_scope="refund_exception",
            action_type="APPROVE_OUT_OF_WINDOW_REFUND",
            status=status,  # type: ignore[arg-type]
            confidence=0.87,
            ts_epoch=ts_epoch,
            summary_text=summary_text,
            lakehouse_ref=lakehouse_ref,
            reasoning_payload=reasoning_payload,
            summary_embedding=summary_embedding,
        ),
        observability=DecisionObservabilitySpec(
            otel_trace_id=otel_trace_id,
            otel_span_id="00f067aa0ba902b7",
            langfuse_trace_id=langfuse_trace_id,
        ),
        trigger=DecisionTriggerSpec(
            trigger_id=f"tkt_{decision_id}",
            source_system="zendesk",
            session_id=f"sess_{decision_id}",
        ),
        consulted_entities=consulted,
        policies=[
            PolicyAttachmentSpec(
                policy_id=policy_id,
                version=policy_version,
                compliance_state="EXCEPTION_GRANTED",
            )
        ],
        tool_calls=[
            ToolCallSpec(
                call_id="tc_1",
                tool_name="billing.get_invoice",
                args_hash="sha256:9a1f",
                result_status="OK",
                latency_ms=142,
                seq_no=1,
                lakehouse_ref=f"s3://traces/{tenant_id}/{decision_id}-tc1.json.zst",
            )
        ],
        actors=actors,
        lineage=DecisionLineageSpec(
            depends_on=list(depends_on or []),
            supersedes=list(supersedes or []),
        ),
    )


class TestContextOntologyGuardrailsAndSupernodes:
    def test_canonical_ids_guardrails_and_supernode_hubs(self) -> None:
        assert "decision" in CONTENT_BEARING_ENTITY_TYPES
        assert "tool_call" in CONTENT_BEARING_ENTITY_TYPES
        assert "PRECEDENT_FOR" in DERIVED_EDGE_TYPES

        for cid in (
            canonical_decision_id("019b31a4-7a10"),
            canonical_trigger_id("zendesk", "tkt-88"),
            canonical_policy_id("pol_refund_30d", "v2.4"),
            canonical_tool_call_id("019b31a4-7a10", 1),
            canonical_actor_id("HUMAN", "vp_42"),
        ):
            parsed = parse_canonical_id(cid)
            assert parsed is not None
            assert parsed.domain == Domain.CONTEXT

        registry = SupernodeRegistry(degree_threshold=100)
        assert registry.is_supernode("context:policy:pol_refund_30d:v2.4") is True
        assert registry.is_supernode("context:actor:HUMAN:vp_42") is True
        assert registry.is_supernode("context:decision:019b31a4-7a10") is False

        pol_node = EntityNode(
            id="context:policy:pol_refund_30d:v2.4",
            domain=Domain.CONTEXT,
            entity_type="policy",
        )
        dec_node = EntityNode(
            id="context:decision:dec-1",
            domain=Domain.CONTEXT,
            entity_type="decision",
            lakehouse_ref="s3://traces/dec-1.json.zst",
        )
        edge = RelationshipEdge(
            source_id=dec_node.id,
            target_id=pol_node.id,
            edge_type="GOVERNED_BY",
            domain=Domain.CONTEXT,
            target_domain=Domain.CONTEXT,
        )
        bucketer = SupernodeBucketer(degree_threshold=100, num_buckets=16)
        b_nodes, b_edges, hubs = bucketer.transform_dataset(
            [pol_node, dec_node], [edge]
        )
        assert pol_node.id in hubs
        assert len([n for n in b_nodes if n.is_bucket]) == 16
        assert any(
            bucketer.is_bucket_node_id(e.target_id) and e.edge_type == "GOVERNED_BY"
            for e in b_edges
        )

        # Forbidden payload keys rejected on decision node
        enforcer = GuardrailEnforcer()
        bad_dec = EntityNode(
            id="context:decision:bad",
            domain=Domain.CONTEXT,
            entity_type="decision",
            lakehouse_ref="s3://traces/bad.json",
            routing_props={"content": "raw chain of thought"},
        )
        with pytest.raises(GuardrailViolationError) as exc_info:
            enforcer.validate_node_write(bad_dec)
        assert (
            exc_info.value.violation.code
            == GuardrailViolationCode.LEAN_GRAPH_FORBIDDEN_PAYLOAD
        )

    @pytest.mark.asyncio
    async def test_precedent_for_derived_on_the_fly_and_promoted(self) -> None:
        store = InMemoryGraphStore()
        coord = QueryCoordinator(store, hot_path_threshold=2)
        await coord.upsert_nodes(
            [
                EntityNode(
                    id="context:decision:d1",
                    domain=Domain.CONTEXT,
                    entity_type="decision",
                    lakehouse_ref="s3://traces/d1.json",
                ),
                EntityNode(
                    id="context:decision:d2",
                    domain=Domain.CONTEXT,
                    entity_type="decision",
                    lakehouse_ref="s3://traces/d2.json",
                ),
                EntityNode(
                    id="customer:account:9021",
                    domain=Domain.CUSTOMER,
                    entity_type="Account",
                ),
            ]
        )
        await coord.upsert_edges(
            [
                RelationshipEdge(
                    source_id="context:decision:d1",
                    target_id="customer:account:9021",
                    edge_type="CONSULTED",
                    domain=Domain.CONTEXT,
                    target_domain=Domain.CUSTOMER,
                ),
                RelationshipEdge(
                    source_id="context:decision:d2",
                    target_id="customer:account:9021",
                    edge_type="CONSULTED",
                    domain=Domain.CONTEXT,
                    target_domain=Domain.CUSTOMER,
                ),
            ]
        )

        r1 = await coord.traverse(
            TraversalRequest(
                seed_ids=["context:decision:d1"], max_depth=2, include_derived=True
            )
        )
        assert any(
            e.edge_type == "PRECEDENT_FOR"
            and e.source_id == "context:decision:d1"
            and e.target_id == "context:decision:d2"
            for e in r1.edges
        )
        r2 = await coord.traverse(
            TraversalRequest(
                seed_ids=["context:decision:d1"], max_depth=2, include_derived=True
            )
        )
        assert any(
            e.edge_type == "PRECEDENT_FOR" and e.materialized_hot_path for e in r2.edges
        )


@pytest.mark.asyncio
class TestDecisionTraceIngestion:
    async def test_offloads_to_lakehouse_replays_idempotently_and_handles_hitl_update(
        self, tmp_path: Path
    ) -> None:
        shards = {d: InMemoryGraphStore() for d in Domain}
        coord = QueryCoordinator(shards)
        lakehouse = LakehouseContentStore(tmp_path / "lh")
        vector_index = InMemoryVectorIndex()
        consumer = InMemoryKafkaConsumer(topic=DECISION_TRACE_TOPIC)

        v1 = _build_trace(
            event_id="evt-dec-1-v1",
            decision_id="dec-1",
            event_version=1,
            status="PROPOSED",
            include_agent_only=True,
            reasoning_payload={"steps": ["Check SLA", "Draft exception"]},
            summary_embedding=[0.9, 0.1, 0.0],
        )
        # Partition key uses tenant + primary subject entity
        assert decision_trace_partition_key(v1) == "acme-finops:customer:account:9021"

        # Delayed HITL approval omitting lakehouse_ref preserves v1 ref
        v2 = _build_trace(
            event_id="evt-dec-1-v2",
            decision_id="dec-1",
            event_version=2,
            status="APPROVED",
            actor_edge="APPROVED_BY",
            rationale="Confirmed P1 outage breach.",
            lakehouse_ref=None,
            summary_embedding=[0.9, 0.1, 0.0],
        )
        # Stale out-of-order version must be skipped
        stale = _build_trace(
            event_id="evt-dec-1-stale",
            decision_id="dec-1",
            event_version=1,
            status="REJECTED",
            include_agent_only=True,
        )

        consumer.publish([v1, v2, stale, b"{not valid json"])
        bridge = DecisionTraceKafkaBridge(
            coord,
            consumer,
            lakehouse=lakehouse,
            vector_index=vector_index,
        )
        m1 = await bridge.drain(batch_size=10)
        assert m1.dead_lettered == 1
        assert m1.duplicates_skipped >= 1

        dec_node = await coord.get_node("context:decision:dec-1")
        assert dec_node is not None
        assert dec_node.routing_props["status"] == "APPROVED"
        assert dec_node.lakehouse_ref is not None
        assert lakehouse.get_document(dec_node.lakehouse_ref) is not None

        # Policy hub automatically received 16 buckets on upsert
        ctx_stats = await shards[Domain.CONTEXT].count_stats()
        assert ctx_stats.bucket_node_count >= 32  # policy + 2 actors

        # Replay from offset 0 -> duplicates skipped cleanly
        consumer.rewind(0)
        m2 = await bridge.drain(batch_size=10)
        assert m2.duplicates_skipped > m1.duplicates_skipped
        assert m2.nodes_upserted == m1.nodes_upserted


@pytest.mark.asyncio
class TestPrecedentRetrieverAndExplanation:
    async def test_hybrid_seeding_supersedes_filter_ranking_and_lazy_hydration(
        self, tmp_path: Path
    ) -> None:
        shards = {d: InMemoryGraphStore() for d in Domain}
        coord = QueryCoordinator(shards)
        lakehouse = LakehouseContentStore(tmp_path / "lh")
        vector_index = InMemoryVectorIndex()
        consumer = InMemoryKafkaConsumer(topic=DECISION_TRACE_TOPIC)

        # Ensure cross-domain targets exist so ghost/proxy hops resolve cleanly.
        await coord.upsert_nodes(
            [
                EntityNode(
                    id="customer:account:9021",
                    domain=Domain.CUSTOMER,
                    entity_type="Account",
                ),
                EntityNode(
                    id="technology:incident:p1-2026-11",
                    domain=Domain.TECHNOLOGY,
                    entity_type="Incident",
                ),
            ]
        )

        traces = [
            # Approved recent human decision (should rank #1)
            _build_trace(
                event_id="evt-a",
                decision_id="dec-approved",
                status="APPROVED",
                ts_epoch=_BASE_TS,
                reasoning_payload={"rationale": "Approved payload"},
                summary_embedding=[0.95, 0.05, 0.0],
                actor_edge="APPROVED_BY",
                rationale="Approved P1 exception.",
            ),
            # Overridden decision (excluded unless include_overridden=True)
            _build_trace(
                event_id="evt-b",
                decision_id="dec-overridden",
                status="OVERRIDDEN",
                ts_epoch=_BASE_TS - 3600,
                reasoning_payload={"rationale": "Overridden payload"},
                summary_embedding=[0.94, 0.06, 0.0],
                actor_edge="OVERRIDDEN_BY",
                rationale="Override: manual escalation.",
            ),
            # Agent-only older decision (lower trust & recency)
            _build_trace(
                event_id="evt-c",
                decision_id="dec-agent",
                status="PROPOSED",
                ts_epoch=_BASE_TS - 90 * 86400,
                include_agent_only=True,
                reasoning_payload={"rationale": "Agent payload"},
                summary_embedding=[0.90, 0.10, 0.0],
            ),
            # Superseded decision (excluded by incoming SUPERSEDES edge)
            _build_trace(
                event_id="evt-d",
                decision_id="dec-old",
                status="APPROVED",
                ts_epoch=_BASE_TS - 10,
                reasoning_payload={"rationale": "Old payload"},
                summary_embedding=[0.99, 0.01, 0.0],
            ),
            # Superseder that invalidates dec-old
            _build_trace(
                event_id="evt-e",
                decision_id="dec-new",
                status="APPROVED",
                ts_epoch=_BASE_TS - 5,
                reasoning_payload={"rationale": "New payload"},
                summary_embedding=[0.85, 0.15, 0.0],
                supersedes=["dec-old"],
                depends_on=["dec-approved"],
            ),
            # Different tenant decision (must NEVER leak)
            _build_trace(
                event_id="evt-f",
                decision_id="dec-other-tenant",
                tenant_id="other-corp",
                status="APPROVED",
                ts_epoch=_BASE_TS,
                reasoning_payload={"rationale": "Secret tenant payload"},
                summary_embedding=[1.0, 0.0, 0.0],
            ),
        ]
        consumer.publish(traces)
        bridge = DecisionTraceKafkaBridge(
            coord,
            consumer,
            lakehouse=lakehouse,
            vector_index=vector_index,
        )
        await bridge.drain(batch_size=20)

        retriever = PrecedentRetriever(
            coordinator=coord,
            vector_index=vector_index,
            lakehouse=lakehouse,
            clock=lambda: float(_BASE_TS + 60),
        )

        res = await retriever.get_precedents(
            PrecedentRequest(
                tenant_id="acme-finops",
                domain_scope="refund_exception",
                intent_embedding=[0.95, 0.05, 0.0],
                entity_ids=["customer:account:9021"],
                policy_ids=["pol_refund_30d"],
                top_k=2,
                include_overridden=False,
                include_superseded=False,
                hydrate_payloads=True,
            )
        )
        assert res.aborted is False
        returned_ids = [p.decision_id for p in res.precedents]
        assert "context:decision:dec-other-tenant" not in returned_ids
        assert "context:decision:dec-old" not in returned_ids
        assert "context:decision:dec-overridden" not in returned_ids
        assert returned_ids[0] == "context:decision:dec-approved"
        assert len(res.precedents) == 2
        # Lazy hydration only hydrated the top_k=2 records
        assert lakehouse.stats().hydrated_doc_count == 2
        assert res.precedents[0].hydrated_payload is not None
        assert "Approved P1 exception." in res.precedents[0].hitl_rationales

        # Overridden decisions surface with was_overridden=True when requested
        res_ovr = await retriever.get_precedents(
            PrecedentRequest(
                tenant_id="acme-finops",
                intent_embedding=[0.95, 0.05, 0.0],
                entity_ids=["customer:account:9021"],
                top_k=10,
                include_overridden=True,
            )
        )
        ovr_match = [
            p
            for p in res_ovr.precedents
            if p.decision_id == "context:decision:dec-overridden"
        ]
        assert len(ovr_match) == 1
        assert ovr_match[0].was_overridden is True
        assert ovr_match[0].trust_score == 0.8

        # ExplainDecision assembles causal subgraph and superseded_by lineage
        explanation = await retriever.explain_decision(
            ExplainDecisionRequest(tenant_id="acme-finops", decision_id="dec-old")
        )
        assert explanation.decision_id == "context:decision:dec-old"
        assert explanation.trigger is not None
        assert len(explanation.policies) == 1
        assert len(explanation.tool_calls) == 1
        assert [n.id for n in explanation.superseded_by] == ["context:decision:dec-new"]
        assert explanation.hydrated_payload is not None


@pytest.mark.asyncio
class TestContextGraphApiGrpcAndTelemetry:
    async def test_rest_and_grpc_tenant_isolation_and_trace_correlation(
        self, tmp_path: Path
    ) -> None:
        telemetry = ScaleKGTelemetry(
            TelemetryConfig(
                service_name="scale-kg-ctx-test",
                slow_query_threshold_ms=500.0,
            )
        )
        auth_cfg = AuthConfig(
            oidc=OIDCConfig(
                issuer="https://idp.example.com",
                audience="api://scale-kg",
                hs256_secret=_JWT_SECRET,
            ),
            rbac_enabled=True,
        )
        app = create_app(
            backend="in_memory",
            warehouse_dir=tmp_path / "api_ctx",
            auth_config=auth_cfg,
            telemetry=telemetry,
        )
        acme_writer = {
            "Authorization": f"Bearer {_make_jwt(tenant='acme-finops', roles=['ingestor'])}"
        }
        acme_reader = {
            "Authorization": f"Bearer {_make_jwt(tenant='acme-finops', roles=['viewer'])}"
        }
        other_reader = {
            "Authorization": f"Bearer {_make_jwt(tenant='other-corp', roles=['viewer'])}"
        }

        trace = _build_trace(
            event_id="api-evt-1",
            decision_id="api-dec-1",
            tenant_id="acme-finops",
            ts_epoch=int(time.time()),
            reasoning_payload={"steps": ["checked invoice"]},
            summary_embedding=[0.8, 0.2, 0.0],
            otel_trace_id="otel-abc-123",
            langfuse_trace_id="lf-xyz-789",
        )

        async with _client_for(app) as client:
            # Viewer cannot write traces -> 403
            r_forbid = await client.post(
                "/v1/context/traces",
                json=trace.model_dump(mode="json"),
                headers=acme_reader,
            )
            assert r_forbid.status_code == 403

            # Cross-tenant write rejected -> 403
            r_xtenant = await client.post(
                "/v1/context/traces",
                json=trace.model_dump(mode="json"),
                headers={
                    "Authorization": f"Bearer {_make_jwt(tenant='other-corp', roles=['ingestor'])}"
                },
            )
            assert r_xtenant.status_code == 403

            # Authorized ingest succeeds
            r_ingest = await client.post(
                "/v1/context/traces",
                json=trace.model_dump(mode="json"),
                headers=acme_writer,
            )
            assert r_ingest.status_code == 200
            assert r_ingest.json()["decision_id"] == "context:decision:api-dec-1"
            assert r_ingest.json()["embeddings_indexed"] == 1

            # REST precedent query returns correlated trace IDs
            r_prec = await client.post(
                "/v1/context/precedents",
                json={
                    "tenant_id": "acme-finops",
                    "intent_embedding": [0.8, 0.2, 0.0],
                    "entity_ids": ["customer:account:9021"],
                    "top_k": 3,
                },
                headers=acme_reader,
            )
            assert r_prec.status_code == 200
            prec_body = r_prec.json()
            assert len(prec_body["precedents"]) == 1
            assert prec_body["precedents"][0]["otel_trace_id"] == "otel-abc-123"
            assert prec_body["precedents"][0]["langfuse_trace_id"] == "lf-xyz-789"

            # Cross-tenant precedent & explain requests denied -> 403
            assert (
                await client.post(
                    "/v1/context/precedents",
                    json={"tenant_id": "acme-finops", "top_k": 3},
                    headers=other_reader,
                )
            ).status_code == 403
            assert (
                await client.get(
                    "/v1/context/decisions/api-dec-1/explain",
                    params={"tenant_id": "other-corp"},
                    headers=other_reader,
                )
            ).status_code == 403

            # REST explain succeeds for owning tenant
            r_exp = await client.get(
                "/v1/context/decisions/context:decision:api-dec-1/explain",
                params={"tenant_id": "acme-finops", "lineage_depth": 2},
                headers=acme_reader,
            )
            assert r_exp.status_code == 200
            assert r_exp.json()["otel_trace_id"] == "otel-abc-123"

            # gRPC bridge works on both ScaleKGService and ContextGraphQueryService
            grpc_client = ScaleKGGrpcClient(
                http_client=client,
                metadata={"authorization": acme_reader["Authorization"]},
            )
            g_prec = await grpc_client.get_precedents(
                {
                    "tenant_id": "acme-finops",
                    "intent_embedding": [0.8, 0.2, 0.0],
                    "top_k": 3,
                }
            )
            assert len(g_prec.precedents) == 1

            g_ctx_resp = await client.post(
                f"/{CONTEXT_GRAPH_GRPC_SERVICE_NAME}/ExplainDecision",
                json={"tenant_id": "acme-finops", "decision_id": "api-dec-1"},
                headers=acme_reader,
            )
            assert g_ctx_resp.status_code == 200
            assert g_ctx_resp.json()["decision_id"] == "context:decision:api-dec-1"

            # Cross-tenant gRPC request raises PERMISSION_DENIED
            other_grpc = ScaleKGGrpcClient(
                http_client=client,
                metadata={"authorization": other_reader["Authorization"]},
            )
            with pytest.raises(GrpcRpcError) as exc_info:
                await other_grpc.get_precedents({"tenant_id": "acme-finops"})
            assert exc_info.value.code == GrpcStatusCode.PERMISSION_DENIED

            # Unknown RPC on ScaleKGService still returns NOT_FOUND
            assert (
                await client.post(f"/{GRPC_SERVICE_NAME}/NoSuchRpc", json={})
            ).status_code == 404

            # Prometheus metrics include context graph counters & histogram
            metrics_text = (await client.get("/metrics", headers=acme_reader)).text
            assert "scale_kg_context_traces_ingested_total" in metrics_text
            assert "scale_kg_context_precedent_queries_total" in metrics_text
            assert "scale_kg_context_explain_queries_total" in metrics_text
            assert "scale_kg_context_precedent_duration_seconds_bucket" in metrics_text

        # OTel & Langfuse spans carry correlated trace IDs
        prec_spans = [
            s for s in telemetry.spans if s.name == "scale_kg.context.get_precedents"
        ]
        assert prec_spans
        assert prec_spans[0].attributes["otel_trace_id"] == "otel-abc-123"
        assert prec_spans[0].attributes["langfuse_trace_id"] == "lf-xyz-789"
        ctx_lf = [
            t
            for t in telemetry.langfuse_traces
            if t.name == "scale_kg.context.precedents"
        ]
        assert len(ctx_lf) == 2
        assert "otel-abc-123" in str(ctx_lf[0].metadata["correlated_otel_trace_ids"])
        assert "otel-abc-123" in str(ctx_lf[1].metadata["correlated_otel_trace_ids"])


@pytest.mark.asyncio
class TestContextGraphBenchmarksAndParity:
    async def test_gq08_parity_and_context_graph_workload_slo(
        self, tmp_path: Path
    ) -> None:
        assert any(q.query_id == "GQ-08" for q in FROZEN_GOLDEN_QUERIES)
        stores: dict[str, GraphStore] = {
            "in_memory": InMemoryGraphStore(),
            "iceberg_puppygraph": IcebergPuppyGraphStore(tmp_path / "gq08_wh"),
            "hugegraph": HugeGraphStore(
                "http://hugegraph.mock", transport=_HugeGraphMockTransport()
            ),
            "neo4j": Neo4jGraphStore(driver=_Neo4jMockDriver()),
        }
        report = await GoldenQuerySuite(bucket_supernodes=True).run_parity(stores)
        report.assert_parity()
        assert report.queries_run == 8

        workload = await run_context_graph_workload(
            InMemoryGraphStore(),
            trace_count=12,
            samples=10,
        )
        assert workload.traces_ingested == 12
        assert workload.policy_hub_bucketed is True
        assert workload.superseded_excluded is True
        assert workload.edge_write_amplification >= 5.0
        assert workload.precedent_p95_ms <= workload.budget_p95_ms
        assert workload.within_budget is True
