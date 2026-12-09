"""Tests for E5.2 partition-aware BulkLoader and IdempotentKafkaIngestor."""

from __future__ import annotations

import pytest

from scale_kg.adapters.in_memory import InMemoryGraphStore
from scale_kg.core.guardrails import GuardrailViolationError
from scale_kg.core.models import (
    Domain,
    EntityNode,
    RelationshipEdge,
    TraversalRequest,
)
from scale_kg.core.supernode import SupernodeBucketer
from scale_kg.ingestion import (
    BulkLoadConfig,
    BulkLoader,
    GraphChangeEvent,
    IdempotentKafkaIngestor,
    InMemoryKafkaConsumer,
    SourceLineage,
)
from scale_kg.routing.coordinator import QueryCoordinator


def _build_bulk_dataset(
    num_edges: int = 2_000,
) -> tuple[list[EntityNode], list[RelationshipEdge]]:
    hub = EntityNode(
        id="product:platform:core-hub",
        domain=Domain.PRODUCT,
        entity_type="Platform",
    )
    nodes: list[EntityNode] = [hub]
    edges: list[RelationshipEdge] = []
    for i in range(num_edges):
        dom = Domain.CUSTOMER if i % 2 == 0 else Domain.TECHNOLOGY
        nid = f"{dom.value}:item:n{i}"
        nodes.append(EntityNode(id=nid, domain=dom, entity_type="Item"))
        edges.append(
            RelationshipEdge(
                source_id=nid,
                target_id=hub.id,
                edge_type="USES",
                domain=dom,
                target_domain=Domain.PRODUCT,
            )
        )
    return nodes, edges


@pytest.mark.asyncio
class TestBulkLoader:
    async def test_partitions_by_domain_and_bucket16_and_promotes_supernode(
        self,
    ) -> None:
        store = InMemoryGraphStore()
        loader = BulkLoader(
            store,
            config=BulkLoadConfig(
                batch_size=250,
                max_concurrency=4,
                num_buckets=16,
                supernode_degree_threshold=50,
                target_edges_per_sec=1_000.0,
            ),
        )
        nodes, edges = _build_bulk_dataset(num_edges=200)
        report = await loader.load(nodes, edges)

        assert report.logical_edges_input == 200
        assert report.edges_loaded > 200  # includes 32 BUCKET_LINK structural edges
        assert report.bucket_vertices_created == 16
        assert "product:platform:core-hub" in report.promoted_supernodes
        assert report.partitions_written > 1
        assert all(
            label.startswith("domain=") and "/bucket_16=" in label
            for label in report.partition_counts
        )
        assert report.edges_per_sec > 0.0

        # Verify bucket unwrapping works transparently on the bulk-loaded store
        neighbors = await store.get_neighbors(
            "product:platform:core-hub", direction="in", limit=500
        )
        assert len(neighbors) == 200
        assert all(not SupernodeBucketer.is_bucket_node_id(n.id) for _, n in neighbors)

    async def test_bulk_loader_throughput_exceeds_50k_edges_per_sec(self) -> None:
        store = InMemoryGraphStore()
        loader = BulkLoader(
            store,
            config=BulkLoadConfig(
                batch_size=5_000,
                max_concurrency=8,
                supernode_degree_threshold=50_000,
                enable_bucketing=False,
                target_edges_per_sec=50_000.0,
            ),
        )
        nodes = [
            EntityNode(
                id=f"customer:org:c{i}",
                domain=Domain.CUSTOMER,
                entity_type="Organization",
            )
            for i in range(100)
        ]
        edges = [
            RelationshipEdge(
                source_id=f"customer:org:c{i % 100}",
                target_id=f"customer:org:c{(i + 1) % 100}",
                edge_type=f"REL_{i // 100}",
                domain=Domain.CUSTOMER,
                target_domain=Domain.CUSTOMER,
            )
            for i in range(5_000)
        ]
        report = await loader.load(nodes, edges)
        assert report.edges_loaded == 5_000
        assert report.edges_per_sec >= 50_000.0
        assert report.meets_throughput_target is True

    async def test_bulk_loader_guardrail_raise_and_quarantine(self) -> None:
        bad_node = EntityNode(
            id="knowledge:doc:bad",
            domain=Domain.KNOWLEDGE,
            entity_type="Document",
            routing_props={"content": "forbidden heavy text"},
        )
        bad_edge = RelationshipEdge(
            source_id="customer:org:a",
            target_id="customer:org:b",
            edge_type="SIMILAR_TO",
            domain=Domain.CUSTOMER,
            target_domain=Domain.CUSTOMER,
        )
        good_node = EntityNode(
            id="customer:org:good",
            domain=Domain.CUSTOMER,
            entity_type="Organization",
        )

        strict_loader = BulkLoader(InMemoryGraphStore())
        with pytest.raises(GuardrailViolationError):
            await strict_loader.load([bad_node], [])

        quarantine_loader = BulkLoader(
            InMemoryGraphStore(),
            config=BulkLoadConfig(on_violation="quarantine"),
        )
        report = await quarantine_loader.load([bad_node, good_node], [bad_edge])
        assert report.nodes_loaded == 1
        assert report.edges_loaded == 0
        assert len(report.quarantined) == 2


@pytest.mark.asyncio
class TestIdempotentKafkaIngestor:
    async def test_idempotent_replay_preserves_lineage_and_lakehouse_ref(self) -> None:
        store = InMemoryGraphStore()
        coordinator = QueryCoordinator(store)
        consumer = InMemoryKafkaConsumer(topic="scale-kg.events")

        events = [
            GraphChangeEvent(
                event_id="evt-1",
                operation="upsert_node",
                node=EntityNode(
                    id="knowledge:doc:guide",
                    domain=Domain.KNOWLEDGE,
                    entity_type="Document",
                    lakehouse_ref="s3://lh/knowledge/guide.parquet",
                    routing_props={"status": "draft"},
                ),
                aliases=["legacy-doc-1"],
                lineage=SourceLineage(
                    source_system="confluence",
                    topic="scale-kg.events",
                    partition=0,
                    offset=10,
                    event_version=1,
                ),
            ),
            # Partial update omitting lakehouse_ref must preserve existing ref
            GraphChangeEvent(
                event_id="evt-2",
                operation="upsert_node",
                node=EntityNode(
                    id="knowledge:doc:guide",
                    domain=Domain.KNOWLEDGE,
                    entity_type="Document",
                    routing_props={"status": "published"},
                ),
                lineage=SourceLineage(
                    source_system="confluence",
                    topic="scale-kg.events",
                    partition=0,
                    offset=11,
                    event_version=2,
                ),
            ),
            # Stale out-of-order version must be skipped idempotently
            GraphChangeEvent(
                event_id="evt-stale",
                operation="upsert_node",
                node=EntityNode(
                    id="knowledge:doc:guide",
                    domain=Domain.KNOWLEDGE,
                    entity_type="Document",
                    routing_props={"status": "obsolete"},
                ),
                lineage=SourceLineage(
                    source_system="confluence",
                    topic="scale-kg.events",
                    partition=0,
                    offset=12,
                    event_version=1,
                ),
            ),
        ]
        consumer.publish(events)

        ingestor = IdempotentKafkaIngestor(coordinator, consumer)
        metrics1 = await ingestor.drain(batch_size=10)
        assert metrics1.nodes_upserted == 2
        assert metrics1.duplicates_skipped == 1
        assert metrics1.committed_offsets["scale-kg.events:0"] == 13

        node = await coordinator.get_node("legacy-doc-1")
        assert node is not None
        assert node.id == "knowledge:doc:guide"
        assert node.lakehouse_ref == "s3://lh/knowledge/guide.parquet"
        assert node.routing_props["status"] == "published"
        assert node.routing_props["source_system"] == "confluence"
        assert node.routing_props["source_offset"] == 11

        # Simulate Kafka replay from offset 0 -> all 3 skipped cleanly
        consumer.rewind(0)
        metrics2 = await ingestor.drain(batch_size=10)
        assert metrics2.nodes_upserted == 2
        assert metrics2.duplicates_skipped == 4

    async def test_runtime_degree_threshold_triggers_automatic_supernode_promotion(
        self,
    ) -> None:
        store = InMemoryGraphStore()
        coordinator = QueryCoordinator(store)
        consumer = InMemoryKafkaConsumer(topic="scale-kg.edges")
        promoted_callbacks: list[str] = []

        events: list[GraphChangeEvent] = [
            GraphChangeEvent(
                event_id="hub-init",
                operation="upsert_node",
                node=EntityNode(
                    id="technology:svc:gateway",
                    domain=Domain.TECHNOLOGY,
                    entity_type="Service",
                ),
                lineage=SourceLineage(
                    source_system="cmdb",
                    topic="scale-kg.edges",
                    partition=0,
                    offset=0,
                ),
            )
        ]
        for idx in range(5):
            cid = f"customer:app:client-{idx}"
            events.append(
                GraphChangeEvent(
                    event_id=f"node-{idx}",
                    operation="upsert_node",
                    node=EntityNode(
                        id=cid,
                        domain=Domain.CUSTOMER,
                        entity_type="App",
                    ),
                    lineage=SourceLineage(
                        source_system="cmdb",
                        topic="scale-kg.edges",
                        partition=0,
                        offset=idx * 2 + 1,
                    ),
                )
            )
            events.append(
                GraphChangeEvent(
                    event_id=f"edge-{idx}",
                    operation="upsert_edge",
                    edge=RelationshipEdge(
                        source_id=cid,
                        target_id="technology:svc:gateway",
                        edge_type="CALLS",
                        domain=Domain.CUSTOMER,
                        target_domain=Domain.TECHNOLOGY,
                    ),
                    lineage=SourceLineage(
                        source_system="cmdb",
                        topic="scale-kg.edges",
                        partition=0,
                        offset=idx * 2 + 2,
                    ),
                )
            )

        consumer.publish(events)
        ingestor = IdempotentKafkaIngestor(
            coordinator,
            consumer,
            supernode_degree_threshold=4,
            on_supernode_promoted=promoted_callbacks.append,
        )
        metrics = await ingestor.drain(batch_size=50)

        assert "technology:svc:gateway" in metrics.promoted_supernodes
        assert promoted_callbacks == ["technology:svc:gateway"]

        stats = await store.count_stats()
        assert stats.bucket_node_count == 16

        res = await store.traverse_k_hop(
            TraversalRequest(seed_ids=["customer:app:client-4"], max_depth=1)
        )
        assert "technology:svc:gateway" in {n.id for n in res.nodes}
        assert res.metrics.bucket_hops_unwrapped >= 1

        coord_res = await coordinator.traverse(
            TraversalRequest(seed_ids=["customer:app:client-4"], max_depth=1)
        )
        assert "technology:svc:gateway" in {n.id for n in coord_res.nodes}
        assert all(
            not SupernodeBucketer.is_bucket_node_id(n.id) for n in coord_res.nodes
        )

    async def test_guardrail_violations_and_malformed_json_go_to_dlq(self) -> None:
        store = InMemoryGraphStore()
        consumer = InMemoryKafkaConsumer(topic="scale-kg.dlq-test")
        consumer.publish(
            [
                b"{invalid json",
                GraphChangeEvent(
                    event_id="bad-payload",
                    operation="upsert_node",
                    node=EntityNode(
                        id="knowledge:doc:bad",
                        domain=Domain.KNOWLEDGE,
                        entity_type="Document",
                        lakehouse_ref="s3://lh/bad",
                        routing_props={"content": "forbidden heavy document body"},
                    ),
                    lineage=SourceLineage(
                        source_system="etl",
                        topic="scale-kg.dlq-test",
                        partition=0,
                        offset=1,
                    ),
                ),
                GraphChangeEvent(
                    event_id="good-node",
                    operation="upsert_node",
                    node=EntityNode(
                        id="customer:org:valid",
                        domain=Domain.CUSTOMER,
                        entity_type="Organization",
                    ),
                    lineage=SourceLineage(
                        source_system="etl",
                        topic="scale-kg.dlq-test",
                        partition=0,
                        offset=2,
                    ),
                ),
            ]
        )

        ingestor = IdempotentKafkaIngestor(store, consumer)
        metrics = await ingestor.drain(batch_size=10)
        assert metrics.nodes_upserted == 1
        assert metrics.dead_lettered == 2
        codes = {r.error_code for r in ingestor.dead_letters}
        assert "INVALID_EVENT_JSON" in codes
        assert "lean_graph_forbidden_payload" in codes
