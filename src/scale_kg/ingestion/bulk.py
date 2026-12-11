"""Partition-aware high-throughput bulk loader targeting >=50K edges/sec."""

from __future__ import annotations

import asyncio
import time
from collections import Counter, defaultdict
from collections.abc import Sequence
from typing import Literal

from pydantic import BaseModel, Field

from scale_kg.adapters.base import GraphStore
from scale_kg.core.guardrails import GuardrailEnforcer, GuardrailViolationError
from scale_kg.core.models import Domain, EntityNode, RelationshipEdge
from scale_kg.core.supernode import (
    BUCKET_EDGE_TYPE,
    SupernodeBucketer,
    SupernodeRegistry,
    compute_bucket_id,
)
from scale_kg.routing.coordinator import QueryCoordinator

__all__ = [
    "BulkLoadConfig",
    "BulkLoadReport",
    "BulkLoader",
    "PartitionBatch",
    "PartitionKey",
    "QuarantinedRecord",
]


class PartitionKey(BaseModel):
    """Deterministic storage partition key ``(domain, bucket_16)``."""

    domain: Domain
    bucket_16: int = Field(ge=0)

    def label(self) -> str:
        """Render canonical Hive-style partition label."""
        return f"domain={self.domain.value}/bucket_16={self.bucket_16}"


class PartitionBatch(BaseModel):
    """Bounded batch of nodes and edges belonging to a single partition."""

    partition: PartitionKey
    nodes: list[EntityNode] = Field(default_factory=list)
    edges: list[RelationshipEdge] = Field(default_factory=list)


class QuarantinedRecord(BaseModel):
    """Record rejected by Lean Graph write discipline during quarantine-mode load."""

    record_type: Literal["node", "edge"]
    record_id: str
    violation_code: str
    reason: str


class BulkLoadConfig(BaseModel):
    """Configuration for partition-aware bulk graph loading."""

    batch_size: int = Field(default=5_000, ge=1)
    max_concurrency: int = Field(default=8, ge=1)
    num_buckets: int = Field(default=16, ge=2)
    supernode_degree_threshold: int = Field(default=1_000, ge=1)
    target_edges_per_sec: float = Field(default=50_000.0, gt=0.0)
    enable_bucketing: bool = True
    on_violation: Literal["raise", "quarantine"] = "raise"


class BulkLoadReport(BaseModel):
    """Telemetry and throughput report emitted by ``BulkLoader.load()``."""

    nodes_loaded: int
    edges_loaded: int
    logical_edges_input: int
    partitions_written: int
    partition_counts: dict[str, int] = Field(default_factory=dict)
    bucket_vertices_created: int = 0
    promoted_supernodes: list[str] = Field(default_factory=list)
    quarantined: list[QuarantinedRecord] = Field(default_factory=list)
    elapsed_seconds: float
    edges_per_sec: float
    meets_throughput_target: bool


class BulkLoader:
    """Batches and partitions nodes/edges by ``(domain, bucket_16)`` for fast ingestion."""

    def __init__(
        self,
        target: QueryCoordinator | GraphStore,
        *,
        config: BulkLoadConfig | None = None,
        enforcer: GuardrailEnforcer | None = None,
        bucketer: SupernodeBucketer | None = None,
    ) -> None:
        self._target = target
        self.config = config or BulkLoadConfig()
        self._enforcer = enforcer or GuardrailEnforcer()
        self.bucketer = bucketer or SupernodeBucketer(
            degree_threshold=self.config.supernode_degree_threshold,
            num_buckets=self.config.num_buckets,
            registry=SupernodeRegistry(
                degree_threshold=self.config.supernode_degree_threshold
            ),
        )
        self._degrees: Counter[str] = Counter()

    def partition_key_for_node(self, node: EntityNode) -> PartitionKey:
        """Compute the ``(domain, bucket_16)`` partition for a vertex."""
        logical_id = SupernodeBucketer.unwrap_bucket_id(node.id)
        return PartitionKey(
            domain=node.domain,
            bucket_16=compute_bucket_id(logical_id, self.config.num_buckets),
        )

    def partition_key_for_edge(self, edge: RelationshipEdge) -> PartitionKey:
        """Compute the ``(domain, bucket_16)`` partition for an edge."""
        logical_src = SupernodeBucketer.unwrap_bucket_id(edge.source_id)
        return PartitionKey(
            domain=edge.domain,
            bucket_16=compute_bucket_id(logical_src, self.config.num_buckets),
        )

    def partition_batches(
        self,
        nodes: Sequence[EntityNode],
        edges: Sequence[RelationshipEdge],
    ) -> tuple[list[PartitionBatch], list[PartitionBatch]]:
        """Group nodes and edges by ``(domain, bucket_16)`` and slice by ``batch_size``."""
        nodes_by_part: dict[tuple[Domain, int], list[EntityNode]] = defaultdict(list)
        for node in nodes:
            key = self.partition_key_for_node(node)
            nodes_by_part[(key.domain, key.bucket_16)].append(node)

        edges_by_part: dict[tuple[Domain, int], list[RelationshipEdge]] = defaultdict(
            list
        )
        for edge in edges:
            key = self.partition_key_for_edge(edge)
            edges_by_part[(key.domain, key.bucket_16)].append(edge)

        batch_size = self.config.batch_size
        node_batches: list[PartitionBatch] = []
        for (domain, bucket_16), node_items in sorted(
            nodes_by_part.items(), key=lambda kv: (kv[0][0].value, kv[0][1])
        ):
            pkey = PartitionKey(domain=domain, bucket_16=bucket_16)
            for idx in range(0, len(node_items), batch_size):
                node_batches.append(
                    PartitionBatch(
                        partition=pkey, nodes=node_items[idx : idx + batch_size]
                    )
                )

        edge_batches: list[PartitionBatch] = []
        for (domain, bucket_16), edge_items in sorted(
            edges_by_part.items(), key=lambda kv: (kv[0][0].value, kv[0][1])
        ):
            pkey = PartitionKey(domain=domain, bucket_16=bucket_16)
            for idx in range(0, len(edge_items), batch_size):
                edge_batches.append(
                    PartitionBatch(
                        partition=pkey, edges=edge_items[idx : idx + batch_size]
                    )
                )

        return node_batches, edge_batches

    def degree_of(self, entity_id: str) -> int:
        """Return cumulative observed logical degree for ``entity_id``."""
        return self._degrees[SupernodeBucketer.unwrap_bucket_id(entity_id)]

    async def load(
        self,
        nodes: Sequence[EntityNode],
        edges: Sequence[RelationshipEdge],
    ) -> BulkLoadReport:
        """Validate, bucket supernodes, partition by ``(domain, bucket_16)``, and load."""
        quarantined: list[QuarantinedRecord] = []
        valid_nodes: list[EntityNode] = []
        valid_edges: list[RelationshipEdge] = []

        for node in nodes:
            try:
                self._enforcer.validate_node_write(node)
            except GuardrailViolationError as exc:
                if self.config.on_violation == "raise":
                    raise
                quarantined.append(
                    QuarantinedRecord(
                        record_type="node",
                        record_id=node.id,
                        violation_code=exc.violation.code.value,
                        reason=exc.violation.message,
                    )
                )
                continue
            valid_nodes.append(node)

        for edge in edges:
            try:
                self._enforcer.validate_edge_write(edge)
            except GuardrailViolationError as exc:
                if self.config.on_violation == "raise":
                    raise
                quarantined.append(
                    QuarantinedRecord(
                        record_type="edge",
                        record_id=f"{edge.source_id}->{edge.target_id}:{edge.edge_type}",
                        violation_code=exc.violation.code.value,
                        reason=exc.violation.message,
                    )
                )
                continue
            valid_edges.append(edge)

        logical_edges_input = len(valid_edges)
        previously_promoted = set(self.bucketer.registry.promoted_ids)

        for edge in valid_edges:
            if edge.edge_type == BUCKET_EDGE_TYPE:
                continue
            src = SupernodeBucketer.unwrap_bucket_id(edge.source_id)
            dst = SupernodeBucketer.unwrap_bucket_id(edge.target_id)
            self._degrees[src] += 1
            self._degrees[dst] += 1
            self.bucketer.registry.promote_if_needed(src, self._degrees[src])
            self.bucketer.registry.promote_if_needed(dst, self._degrees[dst])

        nodes_to_write = valid_nodes
        edges_to_write = valid_edges
        bucket_vertices_created = 0
        if self.config.enable_bucketing and (valid_nodes or valid_edges):
            t_nodes, t_edges, _ = self.bucketer.transform_dataset(
                valid_nodes, valid_edges
            )
            bucket_vertices_created = sum(1 for n in t_nodes if n.is_bucket) - sum(
                1 for n in valid_nodes if n.is_bucket
            )
            nodes_to_write = t_nodes
            edges_to_write = t_edges

        newly_promoted = sorted(
            self.bucketer.registry.promoted_ids - previously_promoted
        )

        node_batches, edge_batches = self.partition_batches(
            nodes_to_write, edges_to_write
        )

        start = time.perf_counter()
        sem = asyncio.Semaphore(self.config.max_concurrency)

        async def _write_nodes(batch: PartitionBatch) -> int:
            async with sem:
                return await self._target.upsert_nodes(batch.nodes)

        async def _write_edges(batch: PartitionBatch) -> int:
            async with sem:
                return await self._target.upsert_edges(batch.edges)

        node_counts = (
            await asyncio.gather(*(_write_nodes(b) for b in node_batches))
            if node_batches
            else []
        )
        edge_counts = (
            await asyncio.gather(*(_write_edges(b) for b in edge_batches))
            if edge_batches
            else []
        )
        elapsed = max(time.perf_counter() - start, 1e-9)

        nodes_loaded = sum(node_counts)
        edges_loaded = sum(edge_counts)
        partition_counts: dict[str, int] = defaultdict(int)
        for batch in node_batches:
            partition_counts[batch.partition.label()] += len(batch.nodes)
        for batch in edge_batches:
            partition_counts[batch.partition.label()] += len(batch.edges)

        edges_per_sec = edges_loaded / elapsed if edges_loaded > 0 else 0.0
        meets_target = (
            edges_per_sec >= self.config.target_edges_per_sec
            if edges_loaded > 0
            else True
        )

        return BulkLoadReport(
            nodes_loaded=nodes_loaded,
            edges_loaded=edges_loaded,
            logical_edges_input=logical_edges_input,
            partitions_written=len(partition_counts),
            partition_counts=dict(sorted(partition_counts.items())),
            bucket_vertices_created=max(0, bucket_vertices_created),
            promoted_supernodes=newly_promoted,
            quarantined=quarantined,
            elapsed_seconds=round(elapsed, 6),
            edges_per_sec=round(edges_per_sec, 2),
            meets_throughput_target=meets_target,
        )
