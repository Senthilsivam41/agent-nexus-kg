"""Idempotent Kafka streaming ingestion with lineage preservation and supernode promotion."""

from __future__ import annotations

import hashlib
import json
from collections import Counter, OrderedDict, defaultdict
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, Literal, Protocol

from pydantic import BaseModel, Field, ValidationError, model_validator

from scale_kg.adapters.base import GraphStore
from scale_kg.core.guardrails import GuardrailEnforcer, GuardrailViolationError
from scale_kg.core.models import Domain, EntityNode, RelationshipEdge
from scale_kg.core.supernode import (
    BUCKET_EDGE_TYPE,
    SupernodeBucketer,
    SupernodeRegistry,
)
from scale_kg.routing.coordinator import QueryCoordinator
from scale_kg.routing.directory import parse_canonical_id

__all__ = [
    "AIOKafkaConsumerAdapter",
    "DeadLetterRecord",
    "GraphChangeEvent",
    "IdempotentKafkaIngestor",
    "InMemoryKafkaConsumer",
    "KafkaConsumerProtocol",
    "SourceLineage",
    "StreamIngestMetrics",
]


class SourceLineage(BaseModel):
    """Provenance metadata preserved on every streaming graph upsert."""

    source_system: str = Field(min_length=1)
    topic: str = Field(min_length=1)
    partition: int = Field(default=0, ge=0)
    offset: int = Field(default=0, ge=0)
    event_version: int = Field(default=1, ge=1)
    ingested_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class GraphChangeEvent(BaseModel):
    """Canonical Kafka message schema for idempotent node and edge upserts."""

    event_id: str | None = None
    operation: Literal["upsert_node", "upsert_edge"]
    node: EntityNode | None = None
    edge: RelationshipEdge | None = None
    lakehouse_ref: str | None = None
    aliases: list[str] = Field(default_factory=list)
    lineage: SourceLineage

    @model_validator(mode="after")
    def _validate_operation_payload(self) -> GraphChangeEvent:
        if self.operation == "upsert_node" and (
            self.node is None or self.edge is not None
        ):
            raise ValueError(
                "operation='upsert_node' requires 'node' and forbids 'edge'."
            )
        if self.operation == "upsert_edge" and (
            self.edge is None or self.node is not None
        ):
            raise ValueError(
                "operation='upsert_edge' requires 'edge' and forbids 'node'."
            )
        return self

    def idempotency_key(self) -> str:
        """Return a deterministic idempotency key for duplicate-delivery suppression."""
        if self.event_id and self.event_id.strip():
            return self.event_id.strip()
        if self.node is not None:
            target = f"node:{self.node.id}"
        elif self.edge is not None:
            target = f"edge:{self.edge.source_id}|{self.edge.edge_type}|{self.edge.target_id}"
        else:
            target = "unknown"
        raw = (
            f"{self.lineage.topic}:{self.lineage.partition}:{self.lineage.offset}:"
            f"{self.operation}:{target}:v{self.lineage.event_version}"
        )
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


class DeadLetterRecord(BaseModel):
    """Failed or guardrail-rejected streaming event routed to the dead-letter sink."""

    topic: str
    partition: int
    offset: int
    event_id: str
    error_code: str
    detail: str
    raw_payload: dict[str, Any] = Field(default_factory=dict)


class StreamIngestMetrics(BaseModel):
    """Cumulative telemetry for ``IdempotentKafkaIngestor``."""

    batches_processed: int = 0
    events_received: int = 0
    nodes_upserted: int = 0
    edges_upserted: int = 0
    duplicates_skipped: int = 0
    dead_lettered: int = 0
    promoted_supernodes: list[str] = Field(default_factory=list)
    committed_offsets: dict[str, int] = Field(default_factory=dict)


class KafkaConsumerProtocol(Protocol):
    """Minimal async consumer contract decoupled from vendor Kafka SDKs."""

    async def poll_batch(
        self, max_records: int = 500, timeout_ms: int = 100
    ) -> list[dict[str, Any] | bytes | str]: ...

    async def commit(
        self, offsets: Mapping[tuple[str, int], int] | None = None
    ) -> None: ...

    async def close(self) -> None: ...


class InMemoryKafkaConsumer:
    """Deterministic in-memory Kafka broker/consumer supporting replay testing."""

    def __init__(self, topic: str = "scale-kg.graph-events") -> None:
        self.topic = topic
        self._records: list[dict[str, Any] | bytes | str] = []
        self._cursor: int = 0
        self.committed_offsets: dict[tuple[str, int], int] = {}
        self.closed: bool = False

    def publish(
        self,
        events: Sequence[BaseModel | dict[str, Any] | bytes | str],
    ) -> None:
        """Append events to the in-memory partition log."""
        for item in events:
            if isinstance(item, BaseModel):
                self._records.append(item.model_dump(mode="json"))
            else:
                self._records.append(item)

    def rewind(self, cursor: int = 0) -> None:
        """Reset read cursor to simulate Kafka consumer-group rebalance / replay."""
        self._cursor = max(0, min(cursor, len(self._records)))

    async def poll_batch(
        self, max_records: int = 500, timeout_ms: int = 100
    ) -> list[dict[str, Any] | bytes | str]:
        _ = timeout_ms
        if self._cursor >= len(self._records):
            return []
        end = min(len(self._records), self._cursor + max(1, max_records))
        batch = self._records[self._cursor : end]
        self._cursor = end
        return list(batch)

    async def commit(
        self, offsets: Mapping[tuple[str, int], int] | None = None
    ) -> None:
        if offsets:
            for tp, off in offsets.items():
                prev = self.committed_offsets.get(tp, -1)
                self.committed_offsets[tp] = max(prev, off)

    async def close(self) -> None:
        self.closed = True


class AIOKafkaConsumerAdapter:
    """Optional wrapper around ``aiokafka.AIOKafkaConsumer`` for live Kafka clusters."""

    def __init__(
        self,
        *,
        topics: Sequence[str],
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "scale-kg-ingestor",
    ) -> None:
        try:
            from aiokafka import AIOKafkaConsumer  # type: ignore[import-not-found]
        except ImportError as exc:
            raise ImportError(
                "aiokafka is not installed. Install optional Kafka dependencies "
                "or inject a custom KafkaConsumerProtocol implementation."
            ) from exc
        self._consumer: Any = AIOKafkaConsumer(
            *topics,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            enable_auto_commit=False,
        )
        self._started = False

    async def _ensure_started(self) -> None:
        if not self._started:
            await self._consumer.start()
            self._started = True

    async def poll_batch(
        self, max_records: int = 500, timeout_ms: int = 100
    ) -> list[dict[str, Any] | bytes | str]:
        await self._ensure_started()
        records_map = await self._consumer.getmany(
            timeout_ms=timeout_ms, max_records=max_records
        )
        out: list[dict[str, Any] | bytes | str] = []
        for msgs in records_map.values():
            for msg in msgs:
                if msg.value is not None:
                    out.append(msg.value)
        return out

    async def commit(
        self, offsets: Mapping[tuple[str, int], int] | None = None
    ) -> None:
        _ = offsets
        if self._started:
            await self._consumer.commit()

    async def close(self) -> None:
        if self._started:
            await self._consumer.stop()
            self._started = False


class IdempotentKafkaIngestor:
    """Consumes Kafka change events with idempotency, lineage, and live supernode promotion."""

    def __init__(
        self,
        target: QueryCoordinator | GraphStore,
        consumer: KafkaConsumerProtocol,
        *,
        enforcer: GuardrailEnforcer | None = None,
        supernode_degree_threshold: int = 1_000,
        num_buckets: int = 16,
        max_seen_keys: int = 100_000,
        require_canonical_id: bool = False,
        on_supernode_promoted: Callable[[str], None] | None = None,
    ) -> None:
        self._target = target
        self._consumer = consumer
        self._enforcer = enforcer or GuardrailEnforcer()
        self.bucketer = SupernodeBucketer(
            degree_threshold=supernode_degree_threshold,
            num_buckets=num_buckets,
            registry=SupernodeRegistry(degree_threshold=supernode_degree_threshold),
        )
        self._max_seen_keys = max(1, max_seen_keys)
        self._require_canonical_id = require_canonical_id
        self._on_supernode_promoted = on_supernode_promoted

        self._seen_keys: OrderedDict[str, None] = OrderedDict()
        self._entity_versions: dict[str, int] = {}
        self._known_nodes: dict[str, EntityNode] = {}
        self._bucketed_hubs: set[str] = set(self.bucketer.registry.seeded_ids)
        self._degrees: Counter[str] = Counter()
        self._incident_edges: dict[str, list[RelationshipEdge]] = defaultdict(list)
        self._seen_edge_keys: set[tuple[str, str, str]] = set()
        self.dead_letters: list[DeadLetterRecord] = []

        self._batches_processed = 0
        self._events_received = 0
        self._nodes_upserted = 0
        self._edges_upserted = 0
        self._duplicates_skipped = 0
        self._promoted_supernodes: list[str] = []
        self._committed_offsets: dict[tuple[str, int], int] = {}

    def _remember_key(self, key: str) -> bool:
        """Return True if ``key`` is new, False if already processed."""
        if key in self._seen_keys:
            self._seen_keys.move_to_end(key)
            return False
        self._seen_keys[key] = None
        if len(self._seen_keys) > self._max_seen_keys:
            self._seen_keys.popitem(last=False)
        return True

    def _canonicalize_id(self, entity_id: str) -> str:
        if isinstance(self._target, QueryCoordinator):
            return self._target.directory.canonicalize(entity_id)
        return entity_id

    def _decode_event(
        self, raw: dict[str, Any] | bytes | str
    ) -> tuple[GraphChangeEvent | None, DeadLetterRecord | None]:
        payload: dict[str, Any]
        try:
            if isinstance(raw, bytes):
                parsed = json.loads(raw.decode("utf-8"))
            elif isinstance(raw, str):
                parsed = json.loads(raw)
            else:
                parsed = raw
            if not isinstance(parsed, dict):
                raise TypeError("Kafka event payload must decode to a JSON object.")
            payload = parsed
        except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as exc:
            return None, DeadLetterRecord(
                topic="unknown",
                partition=0,
                offset=0,
                event_id="malformed",
                error_code="INVALID_EVENT_JSON",
                detail=str(exc),
                raw_payload={},
            )

        try:
            return GraphChangeEvent.model_validate(payload), None
        except ValidationError as exc:
            lineage_raw = payload.get("lineage")
            topic = (
                str(lineage_raw.get("topic", "unknown"))
                if isinstance(lineage_raw, dict)
                else "unknown"
            )
            partition = (
                int(lineage_raw.get("partition", 0))
                if isinstance(lineage_raw, dict)
                and isinstance(lineage_raw.get("partition"), int)
                else 0
            )
            offset = (
                int(lineage_raw.get("offset", 0))
                if isinstance(lineage_raw, dict)
                and isinstance(lineage_raw.get("offset"), int)
                else 0
            )
            return None, DeadLetterRecord(
                topic=topic,
                partition=partition,
                offset=offset,
                event_id=str(payload.get("event_id") or "invalid"),
                error_code="INVALID_EVENT_SCHEMA",
                detail=str(exc),
                raw_payload=payload,
            )

    def _enrich_node_with_lineage(self, event: GraphChangeEvent) -> EntityNode:
        assert event.node is not None
        canonical_id = self._canonicalize_id(event.node.id)
        if self._require_canonical_id and parse_canonical_id(canonical_id) is None:
            raise ValueError(
                f"Entity ID '{canonical_id}' is not a canonical <domain>:<type>:<slug> ID."
            )
        existing = self._known_nodes.get(canonical_id)
        preserved_ref = (
            event.lakehouse_ref
            or event.node.lakehouse_ref
            or (existing.lakehouse_ref if existing is not None else None)
        )
        merged_props: dict[str, Any] = {}
        if existing is not None:
            merged_props.update(existing.routing_props)
        merged_props.update(event.node.routing_props)
        merged_props.update(
            {
                "source_system": event.lineage.source_system,
                "source_topic": event.lineage.topic,
                "source_partition": event.lineage.partition,
                "source_offset": event.lineage.offset,
                "event_version": event.lineage.event_version,
            }
        )
        return event.node.model_copy(
            update={
                "id": canonical_id,
                "lakehouse_ref": preserved_ref,
                "routing_props": merged_props,
            }
        )

    def _enrich_edge_with_lineage(self, event: GraphChangeEvent) -> RelationshipEdge:
        assert event.edge is not None
        src_id = self._canonicalize_id(event.edge.source_id)
        dst_id = self._canonicalize_id(event.edge.target_id)
        if self._require_canonical_id and (
            parse_canonical_id(src_id) is None or parse_canonical_id(dst_id) is None
        ):
            raise ValueError(
                f"Edge endpoints '{src_id}' -> '{dst_id}' must use canonical global IDs."
            )
        merged_props = dict(event.edge.routing_props)
        merged_props.update(
            {
                "source_system": event.lineage.source_system,
                "source_topic": event.lineage.topic,
                "source_partition": event.lineage.partition,
                "source_offset": event.lineage.offset,
                "event_version": event.lineage.event_version,
            }
        )
        return event.edge.model_copy(
            update={
                "source_id": src_id,
                "target_id": dst_id,
                "routing_props": merged_props,
            }
        )

    def _rewrite_for_active_supernodes(
        self, edge: RelationshipEdge
    ) -> RelationshipEdge:
        active_hubs = self._bucketed_hubs | set(self.bucketer.registry.promoted_ids)
        if not active_hubs:
            return edge
        return self.bucketer._rewrite_edge(edge, active_hubs)

    async def _maybe_promote_supernode(
        self,
        node_id: str,
        fallback_domain: Domain,
    ) -> tuple[list[EntityNode], list[RelationshipEdge]]:
        logical_id = SupernodeBucketer.unwrap_bucket_id(node_id)
        if not self.bucketer.registry.promote_if_needed(
            logical_id, self._degrees[logical_id]
        ):
            return [], []

        hub = self._known_nodes.get(logical_id)
        if hub is None:
            if isinstance(self._target, QueryCoordinator):
                hub = await self._target.get_node(logical_id)
            else:
                hub = await self._target.get_node(logical_id)
        if hub is None:
            parsed = parse_canonical_id(logical_id)
            hub = EntityNode(
                id=logical_id,
                domain=parsed.domain if parsed is not None else fallback_domain,
                entity_type=parsed.entity_type if parsed is not None else "Supernode",
            )

        bucket_nodes, rewritten_edges, _ = self.bucketer.promote_node(
            hub, list(self._incident_edges.get(logical_id, []))
        )
        self._bucketed_hubs.add(logical_id)
        self._promoted_supernodes.append(logical_id)
        if self._on_supernode_promoted is not None:
            self._on_supernode_promoted(logical_id)
        return bucket_nodes, rewritten_edges

    async def process_batch(
        self, *, max_records: int = 500, timeout_ms: int = 100
    ) -> int:
        """Poll one Kafka batch, apply idempotent upserts, promote supernodes, and commit."""
        _, processed_count = await self._process_batch_with_counts(
            max_records=max_records, timeout_ms=timeout_ms
        )
        return processed_count

    async def _process_batch_with_counts(
        self, *, max_records: int = 500, timeout_ms: int = 100
    ) -> tuple[int, int]:
        """Poll one Kafka batch and return ``(polled_count, processed_count)``."""
        raw_batch = await self._consumer.poll_batch(
            max_records=max_records, timeout_ms=timeout_ms
        )
        if not raw_batch:
            return 0, 0

        self._batches_processed += 1
        self._events_received += len(raw_batch)

        nodes_to_write: list[EntityNode] = []
        edges_to_write: list[RelationshipEdge] = []
        aliases_map: dict[str, list[str]] = defaultdict(list)
        batch_offsets: dict[tuple[str, int], int] = {}
        processed_count = 0

        for raw in raw_batch:
            event, dlq = self._decode_event(raw)
            if dlq is not None or event is None:
                if dlq is not None:
                    self.dead_letters.append(dlq)
                continue

            tp = (event.lineage.topic, event.lineage.partition)
            batch_offsets[tp] = max(batch_offsets.get(tp, -1), event.lineage.offset + 1)

            idem_key = event.idempotency_key()
            if not self._remember_key(idem_key):
                self._duplicates_skipped += 1
                continue

            try:
                if event.operation == "upsert_node":
                    node = self._enrich_node_with_lineage(event)
                    version_key = f"node:{node.id}"
                    prev_ver = self._entity_versions.get(version_key, 0)
                    if event.lineage.event_version < prev_ver:
                        self._duplicates_skipped += 1
                        continue
                    self._enforcer.validate_node_write(node)
                    self._entity_versions[version_key] = event.lineage.event_version
                    self._known_nodes[node.id] = node
                    nodes_to_write.append(node)
                    if event.aliases:
                        aliases_map[node.id].extend(event.aliases)
                    if self.bucketer.registry.is_supernode(node):
                        self._bucketed_hubs.add(node.id)
                        b_nodes, b_edges = self.bucketer._build_buckets_for_hub(node)
                        nodes_to_write.extend(b_nodes)
                        edges_to_write.extend(b_edges)
                    processed_count += 1
                else:
                    edge = self._enrich_edge_with_lineage(event)
                    version_key = (
                        f"edge:{edge.source_id}|{edge.edge_type}|{edge.target_id}"
                    )
                    prev_ver = self._entity_versions.get(version_key, 0)
                    if event.lineage.event_version < prev_ver:
                        self._duplicates_skipped += 1
                        continue
                    self._enforcer.validate_edge_write(edge)
                    self._entity_versions[version_key] = event.lineage.event_version

                    edge_sig = (edge.source_id, edge.edge_type, edge.target_id)
                    if (
                        edge.edge_type != BUCKET_EDGE_TYPE
                        and edge_sig not in self._seen_edge_keys
                    ):
                        self._seen_edge_keys.add(edge_sig)
                        self._degrees[edge.source_id] += 1
                        self._degrees[edge.target_id] += 1
                        self._incident_edges[edge.source_id].append(edge)
                        self._incident_edges[edge.target_id].append(edge)

                    promoted_any = False
                    for endpoint_id, dom in (
                        (edge.source_id, edge.domain),
                        (edge.target_id, edge.target_domain or edge.domain),
                    ):
                        b_nodes, p_edges = await self._maybe_promote_supernode(
                            endpoint_id, dom
                        )
                        if b_nodes or p_edges:
                            promoted_any = True
                            nodes_to_write.extend(b_nodes)
                            edges_to_write.extend(
                                self._rewrite_for_active_supernodes(pe)
                                for pe in p_edges
                            )

                    if not promoted_any:
                        edges_to_write.append(self._rewrite_for_active_supernodes(edge))
                    processed_count += 1
            except (GuardrailViolationError, ValueError) as exc:
                err_code = (
                    exc.violation.code.value
                    if isinstance(exc, GuardrailViolationError)
                    else "VALIDATION_ERROR"
                )
                self.dead_letters.append(
                    DeadLetterRecord(
                        topic=event.lineage.topic,
                        partition=event.lineage.partition,
                        offset=event.lineage.offset,
                        event_id=idem_key,
                        error_code=err_code,
                        detail=str(exc),
                        raw_payload=event.model_dump(mode="json"),
                    )
                )

        if nodes_to_write:
            if isinstance(self._target, QueryCoordinator):
                self._nodes_upserted += await self._target.upsert_nodes(
                    nodes_to_write,
                    aliases=dict(aliases_map) if aliases_map else None,
                )
            else:
                self._nodes_upserted += await self._target.upsert_nodes(nodes_to_write)

        if edges_to_write:
            self._edges_upserted += await self._target.upsert_edges(edges_to_write)

        if batch_offsets:
            await self._consumer.commit(batch_offsets)
            for tp, off in batch_offsets.items():
                self._committed_offsets[tp] = max(
                    self._committed_offsets.get(tp, -1), off
                )

        return len(raw_batch), processed_count

    async def drain(
        self, *, max_batches: int = 100, batch_size: int = 500
    ) -> StreamIngestMetrics:
        """Drain available batches from the consumer up to ``max_batches``."""
        for _ in range(max(1, max_batches)):
            polled, _ = await self._process_batch_with_counts(max_records=batch_size)
            if polled == 0:
                break
        return self.metrics()

    def metrics(self) -> StreamIngestMetrics:
        """Return cumulative streaming ingestion metrics."""
        return StreamIngestMetrics(
            batches_processed=self._batches_processed,
            events_received=self._events_received,
            nodes_upserted=self._nodes_upserted,
            edges_upserted=self._edges_upserted,
            duplicates_skipped=self._duplicates_skipped,
            dead_lettered=len(self.dead_letters),
            promoted_supernodes=list(self._promoted_supernodes),
            committed_offsets={
                f"{topic}:{part}": off
                for (topic, part), off in sorted(self._committed_offsets.items())
            },
        )
