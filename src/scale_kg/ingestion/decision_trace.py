"""Decision Trace decomposer and Kafka bridge feeding IdempotentKafkaIngestor."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from pydantic import ValidationError

from scale_kg.adapters.base import GraphStore
from scale_kg.core.guardrails import GuardrailEnforcer
from scale_kg.core.models import (
    DecisionLineageEdgeSpec,
    DecisionTraceEventV1,
    Domain,
    EntityNode,
    RelationshipEdge,
    RoutingPropValue,
)
from scale_kg.ingestion.kafka_stream import (
    DeadLetterRecord,
    GraphChangeEvent,
    IdempotentKafkaIngestor,
    InMemoryKafkaConsumer,
    KafkaConsumerProtocol,
    SourceLineage,
    StreamIngestMetrics,
)
from scale_kg.lakehouse.store import LakehouseContentStore, LakehouseDocument
from scale_kg.routing.coordinator import QueryCoordinator
from scale_kg.routing.directory import parse_canonical_id
from scale_kg.routing.hybrid_rag import InMemoryVectorIndex

DECISION_TRACE_TOPIC = "agent_nexus.decision_traces.v1"
DECISION_TRACE_DLQ_TOPIC = "agent_nexus.decision_traces.dlq"

__all__ = [
    "DECISION_TRACE_DLQ_TOPIC",
    "DECISION_TRACE_TOPIC",
    "DecisionTraceDecomposer",
    "DecisionTraceKafkaBridge",
    "canonical_actor_id",
    "canonical_decision_id",
    "canonical_policy_id",
    "canonical_tool_call_id",
    "canonical_trigger_id",
    "decision_trace_partition_key",
]


def _extract_slug(raw: str, prefix: str) -> str:
    cleaned = raw.strip()
    if cleaned.startswith(prefix):
        return cleaned[len(prefix) :]
    return cleaned


def canonical_decision_id(decision_id: str) -> str:
    """Return canonical ``context:decision:<slug>`` identifier."""
    cleaned = decision_id.strip()
    if not cleaned:
        raise ValueError("decision_id must be non-empty.")
    if cleaned.startswith("context:decision:"):
        return cleaned
    return f"context:decision:{cleaned}"


def canonical_trigger_id(source_system: str, trigger_id: str) -> str:
    """Return canonical ``context:trigger:<source_system>:<slug>`` identifier."""
    cleaned = trigger_id.strip()
    src = source_system.strip().lower()
    if not cleaned or not src:
        raise ValueError("source_system and trigger_id must be non-empty.")
    if cleaned.startswith("context:trigger:"):
        return cleaned
    return f"context:trigger:{src}:{cleaned}"


def canonical_policy_id(policy_id: str, version: str = "v1") -> str:
    """Return canonical ``context:policy:<policy_id>:<version>`` identifier."""
    cleaned = policy_id.strip()
    ver = version.strip()
    if not cleaned or not ver:
        raise ValueError("policy_id and version must be non-empty.")
    if cleaned.startswith("context:policy:"):
        return cleaned
    return f"context:policy:{cleaned}:{ver}"


def canonical_tool_call_id(decision_id: str, seq_no: int) -> str:
    """Return canonical ``context:tool_call:<decision_slug>:<seq_no>`` identifier."""
    dec_slug = _extract_slug(decision_id, "context:decision:")
    if not dec_slug or seq_no < 1:
        raise ValueError("decision_id must be non-empty and seq_no >= 1.")
    return f"context:tool_call:{dec_slug}:{seq_no}"


def canonical_actor_id(actor_type: str, actor_id: str) -> str:
    """Return canonical ``context:actor:<actor_type>:<actor_id>`` identifier."""
    cleaned = actor_id.strip()
    atype = actor_type.strip().upper()
    if not cleaned or not atype:
        raise ValueError("actor_type and actor_id must be non-empty.")
    if cleaned.startswith("context:actor:"):
        return cleaned
    return f"context:actor:{atype}:{cleaned}"


def decision_trace_partition_key(event: DecisionTraceEventV1) -> str:
    """Compute Kafka partition key ``{tenant_id}:{primary_entity_id}``."""
    primary_entity: str | None = None
    for ce in event.consulted_entities:
        if ce.role.lower() == "subject":
            primary_entity = ce.entity_id
            break
    if primary_entity is None and event.consulted_entities:
        primary_entity = event.consulted_entities[0].entity_id
    if primary_entity is None:
        primary_entity = canonical_decision_id(event.decision.decision_id)
    return f"{event.tenant_id}:{primary_entity}"


def _serialize_payload(payload: str | dict[str, Any]) -> str:
    if isinstance(payload, str):
        return payload
    return json.dumps(payload, sort_keys=True)


def _lineage_ref(item: str | DecisionLineageEdgeSpec) -> tuple[str, str]:
    if isinstance(item, DecisionLineageEdgeSpec):
        return canonical_decision_id(item.decision_id), item.reason
    return canonical_decision_id(item), ""


class DecisionTraceDecomposer:
    """Offloads heavy trace payloads to Lakehouse and emits GraphChangeEvent batches."""

    def __init__(
        self,
        *,
        lakehouse: LakehouseContentStore | None = None,
        default_topic: str = DECISION_TRACE_TOPIC,
    ) -> None:
        self.lakehouse = lakehouse
        self.default_topic = default_topic

    def _offload_document(
        self,
        *,
        lakehouse_ref: str,
        entity_id: str,
        title: str,
        payload: str | dict[str, Any],
        metadata: dict[str, RoutingPropValue],
    ) -> None:
        if self.lakehouse is None:
            return
        doc = LakehouseDocument(
            lakehouse_ref=lakehouse_ref,
            entity_id=entity_id,
            domain=Domain.CONTEXT,
            title=title,
            content=_serialize_payload(payload),
            source_uri=lakehouse_ref,
            metadata=metadata,
        )
        self.lakehouse.put_documents([doc])

    def decompose(
        self,
        event: DecisionTraceEventV1,
        *,
        topic: str | None = None,
        partition: int = 0,
        offset: int = 0,
    ) -> list[GraphChangeEvent]:
        """Decompose a DecisionTraceEventV1 envelope into atomic GraphChangeEvent records."""
        resolved_topic = topic or self.default_topic
        source_system = (
            event.trigger.source_system.strip()
            if event.trigger is not None
            else "agent_nexus"
        )
        lineage = SourceLineage(
            source_system=source_system,
            topic=resolved_topic,
            partition=partition,
            offset=offset,
            event_version=event.event_version,
        )

        dec_id = canonical_decision_id(event.decision.decision_id)
        dec_slug = _extract_slug(dec_id, "context:decision:")
        dec_ts = event.decision.ts_epoch

        # 1. Offload heavy payloads to Lakehouse first (before emitting graph writes).
        dec_ref = event.decision.lakehouse_ref
        if event.decision.reasoning_payload is not None and self.lakehouse is not None:
            dec_ref = (
                dec_ref
                or f"lh://context/decisions/{event.tenant_id}/{dec_slug}/v{event.event_version}.json"
            )
            self._offload_document(
                lakehouse_ref=dec_ref,
                entity_id=dec_id,
                title=event.decision.action_type,
                payload=event.decision.reasoning_payload,
                metadata={
                    "tenant_id": event.tenant_id,
                    "domain_scope": event.decision.domain_scope,
                    "event_version": event.event_version,
                },
            )

        nodes: list[EntityNode] = []
        edges: list[RelationshipEdge] = []

        # Decision vertex
        decision_props: dict[str, RoutingPropValue] = {
            "tenant_id": event.tenant_id,
            "domain_scope": event.decision.domain_scope,
            "action_type": event.decision.action_type,
            "status": event.decision.status,
            "confidence": event.decision.confidence,
            "ts_epoch": dec_ts,
            "summary_text": event.decision.summary_text,
            "otel_trace_id": event.observability.otel_trace_id,
            "otel_span_id": event.observability.otel_span_id,
            "langfuse_trace_id": event.observability.langfuse_trace_id,
        }
        nodes.append(
            EntityNode(
                id=dec_id,
                domain=Domain.CONTEXT,
                entity_type="decision",
                routing_props=decision_props,
                lakehouse_ref=dec_ref,
            )
        )

        # Trigger vertex + INITIATED edge
        if event.trigger is not None:
            trig_id = canonical_trigger_id(
                event.trigger.source_system, event.trigger.trigger_id
            )
            trig_ts = (
                event.trigger.ts_epoch if event.trigger.ts_epoch is not None else dec_ts
            )
            trig_ref: str | None = None
            if event.trigger.raw_payload is not None and self.lakehouse is not None:
                trig_slug = _extract_slug(trig_id, "context:trigger:").replace(":", "_")
                trig_ref = f"lh://context/triggers/{event.tenant_id}/{trig_slug}/v{event.event_version}.json"
                self._offload_document(
                    lakehouse_ref=trig_ref,
                    entity_id=trig_id,
                    title=f"trigger:{event.trigger.source_system}",
                    payload=event.trigger.raw_payload,
                    metadata={
                        "tenant_id": event.tenant_id,
                        "source_system": event.trigger.source_system,
                        "event_version": event.event_version,
                    },
                )
            nodes.append(
                EntityNode(
                    id=trig_id,
                    domain=Domain.CONTEXT,
                    entity_type="trigger",
                    routing_props={
                        "tenant_id": event.tenant_id,
                        "source_system": event.trigger.source_system,
                        "session_id": event.trigger.session_id,
                        "ts_epoch": trig_ts,
                    },
                    lakehouse_ref=trig_ref,
                )
            )
            edges.append(
                RelationshipEdge(
                    source_id=trig_id,
                    target_id=dec_id,
                    edge_type="INITIATED",
                    domain=Domain.CONTEXT,
                    target_domain=Domain.CONTEXT,
                    routing_props={"ts_epoch": trig_ts},
                )
            )

        # Policy vertices + GOVERNED_BY edges
        for pol in event.policies:
            pol_id = canonical_policy_id(pol.policy_id, pol.version)
            pol_props: dict[str, RoutingPropValue] = {
                "tenant_id": event.tenant_id,
                "policy_id": pol.policy_id,
                "version": pol.version,
                "owner_team": pol.owner_team,
                "enforcement": pol.enforcement,
            }
            if pol.effective_from is not None:
                pol_props["effective_from"] = pol.effective_from
            if pol.effective_to is not None:
                pol_props["effective_to"] = pol.effective_to
            nodes.append(
                EntityNode(
                    id=pol_id,
                    domain=Domain.CONTEXT,
                    entity_type="policy",
                    routing_props=pol_props,
                    lakehouse_ref=pol.lakehouse_ref,
                )
            )
            edges.append(
                RelationshipEdge(
                    source_id=dec_id,
                    target_id=pol_id,
                    edge_type="GOVERNED_BY",
                    domain=Domain.CONTEXT,
                    target_domain=Domain.CONTEXT,
                    routing_props={
                        "policy_version": pol.version,
                        "compliance_state": pol.compliance_state,
                        "ts_epoch": dec_ts,
                    },
                )
            )

        # ToolCall vertices + EXECUTED edges
        for tc in event.tool_calls:
            tc_id = canonical_tool_call_id(dec_id, tc.seq_no)
            tc_ref = tc.lakehouse_ref
            if tc.io_payload is not None and self.lakehouse is not None:
                tc_ref = (
                    tc_ref
                    or f"lh://context/tool_calls/{event.tenant_id}/{dec_slug}/seq_{tc.seq_no}_v{event.event_version}.json"
                )
                self._offload_document(
                    lakehouse_ref=tc_ref,
                    entity_id=tc_id,
                    title=tc.tool_name,
                    payload=tc.io_payload,
                    metadata={
                        "tenant_id": event.tenant_id,
                        "tool_name": tc.tool_name,
                        "seq_no": tc.seq_no,
                        "event_version": event.event_version,
                    },
                )
            nodes.append(
                EntityNode(
                    id=tc_id,
                    domain=Domain.CONTEXT,
                    entity_type="tool_call",
                    routing_props={
                        "tenant_id": event.tenant_id,
                        "tool_name": tc.tool_name,
                        "args_hash": tc.args_hash,
                        "result_status": tc.result_status,
                        "latency_ms": tc.latency_ms,
                        "seq_no": tc.seq_no,
                    },
                    lakehouse_ref=tc_ref,
                )
            )
            edges.append(
                RelationshipEdge(
                    source_id=dec_id,
                    target_id=tc_id,
                    edge_type="EXECUTED",
                    domain=Domain.CONTEXT,
                    target_domain=Domain.CONTEXT,
                    routing_props={"seq_no": tc.seq_no},
                )
            )

        # Actor vertices + DECIDED_BY / APPROVED_BY / OVERRIDDEN_BY edges
        for actor in event.actors:
            act_id = canonical_actor_id(actor.actor_type, actor.actor_id)
            act_props: dict[str, RoutingPropValue] = {
                "tenant_id": event.tenant_id,
                "actor_type": actor.actor_type,
                "role": actor.role,
            }
            if actor.model_version:
                act_props["model_version"] = actor.model_version
            nodes.append(
                EntityNode(
                    id=act_id,
                    domain=Domain.CONTEXT,
                    entity_type="actor",
                    routing_props=act_props,
                )
            )
            act_ts = actor.ts_epoch if actor.ts_epoch is not None else dec_ts
            edges.append(
                RelationshipEdge(
                    source_id=dec_id,
                    target_id=act_id,
                    edge_type=actor.edge_type,
                    domain=Domain.CONTEXT,
                    target_domain=Domain.CONTEXT,
                    routing_props={
                        "ts_epoch": act_ts,
                        "rationale_short": actor.rationale_short,
                    },
                )
            )

        # Intra-domain decision lineage edges
        for dep in event.lineage.depends_on:
            dep_id, reason = _lineage_ref(dep)
            edges.append(
                RelationshipEdge(
                    source_id=dec_id,
                    target_id=dep_id,
                    edge_type="DEPENDS_ON",
                    domain=Domain.CONTEXT,
                    target_domain=Domain.CONTEXT,
                    routing_props={"ts_epoch": dec_ts, "reason": reason},
                )
            )
        for sup in event.lineage.supersedes:
            sup_id, reason = _lineage_ref(sup)
            edges.append(
                RelationshipEdge(
                    source_id=dec_id,
                    target_id=sup_id,
                    edge_type="SUPERSEDES",
                    domain=Domain.CONTEXT,
                    target_domain=Domain.CONTEXT,
                    routing_props={"ts_epoch": dec_ts, "reason": reason},
                )
            )

        # Cross-domain CONSULTED edges
        for ce in event.consulted_entities:
            target_domain = ce.domain
            if target_domain is None:
                parsed = parse_canonical_id(ce.entity_id)
                if parsed is None:
                    raise ValueError(
                        f"Cannot resolve target domain for consulted entity '{ce.entity_id}'."
                    )
                target_domain = parsed.domain
            edges.append(
                RelationshipEdge(
                    source_id=dec_id,
                    target_id=ce.entity_id,
                    edge_type="CONSULTED",
                    domain=Domain.CONTEXT,
                    target_domain=target_domain,
                    routing_props={
                        "role": ce.role,
                        "relevance_score": ce.relevance_score,
                        "data_freshness_ts": ce.data_freshness_ts,
                    },
                )
            )

        # Emit all nodes first, then all edges so supernode bucket creation precedes edge rewrite.
        events: list[GraphChangeEvent] = []
        for node in nodes:
            events.append(
                GraphChangeEvent(
                    event_id=f"{event.event_id}:node:{node.id}",
                    operation="upsert_node",
                    node=node,
                    lakehouse_ref=node.lakehouse_ref,
                    lineage=lineage,
                )
            )
        for edge in edges:
            events.append(
                GraphChangeEvent(
                    event_id=f"{event.event_id}:edge:{edge.source_id}|{edge.edge_type}|{edge.target_id}",
                    operation="upsert_edge",
                    edge=edge,
                    lineage=lineage,
                )
            )
        return events


class DecisionTraceKafkaBridge:
    """Consumes DecisionTraceEventV1 records, decomposes, ingests, and syncs vector index."""

    def __init__(
        self,
        target: QueryCoordinator | GraphStore,
        trace_consumer: KafkaConsumerProtocol,
        *,
        ingestor: IdempotentKafkaIngestor | None = None,
        decomposer: DecisionTraceDecomposer | None = None,
        lakehouse: LakehouseContentStore | None = None,
        vector_index: InMemoryVectorIndex | None = None,
        embedder: Callable[[str], list[float]] | None = None,
        enforcer: GuardrailEnforcer | None = None,
        supernode_degree_threshold: int = 1_000,
        num_buckets: int = 16,
        topic: str = DECISION_TRACE_TOPIC,
    ) -> None:
        self._target = target
        self._trace_consumer = trace_consumer
        self.topic = topic
        self.lakehouse = lakehouse
        self.decomposer = decomposer or DecisionTraceDecomposer(
            lakehouse=lakehouse, default_topic=topic
        )
        self.vector_index = vector_index
        self.embedder = embedder

        if ingestor is not None:
            self.ingestor = ingestor
            staging = getattr(ingestor, "_consumer", None)
            if isinstance(staging, InMemoryKafkaConsumer):
                self._staging_consumer = staging
            else:
                self._staging_consumer = InMemoryKafkaConsumer(topic=topic)
                self.ingestor._consumer = self._staging_consumer
        else:
            self._staging_consumer = InMemoryKafkaConsumer(topic=topic)
            self.ingestor = IdempotentKafkaIngestor(
                target,
                self._staging_consumer,
                enforcer=enforcer,
                supernode_degree_threshold=supernode_degree_threshold,
                num_buckets=num_buckets,
            )

        self._traces_processed = 0
        self._embeddings_indexed = 0
        self._offset_seq = 0

    def _decode_trace(
        self,
        raw: DecisionTraceEventV1 | dict[str, Any] | bytes | str,
        *,
        offset: int,
    ) -> tuple[DecisionTraceEventV1 | None, DeadLetterRecord | None]:
        if isinstance(raw, DecisionTraceEventV1):
            return raw, None
        payload: dict[str, Any]
        try:
            if isinstance(raw, bytes):
                parsed = json.loads(raw.decode("utf-8"))
            elif isinstance(raw, str):
                parsed = json.loads(raw)
            else:
                parsed = raw
            if not isinstance(parsed, dict):
                raise TypeError("Decision trace payload must decode to a JSON object.")
            payload = parsed
        except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as exc:
            return None, DeadLetterRecord(
                topic=self.topic,
                partition=0,
                offset=offset,
                event_id="malformed",
                error_code="INVALID_TRACE_JSON",
                detail=str(exc),
                raw_payload={},
            )
        try:
            return DecisionTraceEventV1.model_validate(payload), None
        except ValidationError as exc:
            return None, DeadLetterRecord(
                topic=self.topic,
                partition=0,
                offset=offset,
                event_id=str(payload.get("event_id") or "invalid"),
                error_code="INVALID_TRACE_SCHEMA",
                detail=str(exc),
                raw_payload=payload,
            )

    def _index_decision_embedding(self, event: DecisionTraceEventV1) -> bool:
        if self.vector_index is None:
            return False
        emb = event.decision.summary_embedding
        if emb is None and event.decision.summary_text and self.embedder is not None:
            emb = self.embedder(event.decision.summary_text)
        if not emb:
            return False
        dec_id = canonical_decision_id(event.decision.decision_id)
        self.vector_index.upsert(dec_id, emb, domain=Domain.CONTEXT)
        self._embeddings_indexed += 1
        return True

    async def _handle_raw_batch(self, raw_batch: list[Any]) -> int:
        pending_events: list[GraphChangeEvent] = []
        valid_traces: list[DecisionTraceEventV1] = []
        dlq_before = len(self.ingestor.dead_letters)

        for raw in raw_batch:
            offset = self._offset_seq
            self._offset_seq += 1
            trace, dlq = self._decode_trace(raw, offset=offset)
            if dlq is not None or trace is None:
                if dlq is not None:
                    self.ingestor.dead_letters.append(dlq)
                continue
            try:
                decomposed = self.decomposer.decompose(
                    trace, topic=self.topic, partition=0, offset=offset
                )
            except ValueError as exc:
                self.ingestor.dead_letters.append(
                    DeadLetterRecord(
                        topic=self.topic,
                        partition=0,
                        offset=offset,
                        event_id=trace.event_id,
                        error_code="TRACE_DECOMPOSITION_ERROR",
                        detail=str(exc),
                        raw_payload=trace.model_dump(mode="json"),
                    )
                )
                continue
            pending_events.extend(decomposed)
            valid_traces.append(trace)

        if pending_events:
            self._staging_consumer.publish(pending_events)
            await self.ingestor.drain(batch_size=max(500, len(pending_events)))

        # Only sync vectors for decisions whose graph upsert did not dead-letter.
        new_dlqs = self.ingestor.dead_letters[dlq_before:]
        failed_node_event_ids = {rec.event_id for rec in new_dlqs}
        for trace in valid_traces:
            dec_id = canonical_decision_id(trace.decision.decision_id)
            dec_event_id = f"{trace.event_id}:node:{dec_id}"
            if dec_event_id in failed_node_event_ids:
                continue
            self._index_decision_embedding(trace)
            self._traces_processed += 1

        await self._trace_consumer.commit({(self.topic, 0): self._offset_seq})
        return len(valid_traces)

    async def process_batch(
        self, *, max_records: int = 100, timeout_ms: int = 100
    ) -> int:
        """Poll one trace batch, decompose, ingest idempotently, sync vectors, and commit."""
        raw_batch = await self._trace_consumer.poll_batch(
            max_records=max_records, timeout_ms=timeout_ms
        )
        if not raw_batch:
            return 0
        return await self._handle_raw_batch(raw_batch)

    async def drain(
        self, *, max_batches: int = 100, batch_size: int = 100
    ) -> StreamIngestMetrics:
        """Drain all available DecisionTraceEventV1 batches and return ingest metrics."""
        for _ in range(max(1, max_batches)):
            raw_batch = await self._trace_consumer.poll_batch(max_records=batch_size)
            if not raw_batch:
                break
            await self._handle_raw_batch(raw_batch)
        return self.ingestor.metrics()
