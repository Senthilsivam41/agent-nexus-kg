"""Hybrid bulk loader and idempotent Kafka streaming ingestion pipelines."""

from scale_kg.ingestion.bulk import (
    BulkLoadConfig,
    BulkLoader,
    BulkLoadReport,
    PartitionBatch,
    PartitionKey,
    QuarantinedRecord,
)
from scale_kg.ingestion.decision_trace import (
    DECISION_TRACE_DLQ_TOPIC,
    DECISION_TRACE_TOPIC,
    DecisionTraceDecomposer,
    DecisionTraceKafkaBridge,
    canonical_actor_id,
    canonical_decision_id,
    canonical_policy_id,
    canonical_tool_call_id,
    canonical_trigger_id,
    decision_trace_partition_key,
)
from scale_kg.ingestion.kafka_stream import (
    AIOKafkaConsumerAdapter,
    DeadLetterRecord,
    GraphChangeEvent,
    IdempotentKafkaIngestor,
    InMemoryKafkaConsumer,
    KafkaConsumerProtocol,
    SourceLineage,
    StreamIngestMetrics,
)

__all__ = [
    "DECISION_TRACE_DLQ_TOPIC",
    "DECISION_TRACE_TOPIC",
    "AIOKafkaConsumerAdapter",
    "BulkLoadConfig",
    "BulkLoadReport",
    "BulkLoader",
    "DeadLetterRecord",
    "DecisionTraceDecomposer",
    "DecisionTraceKafkaBridge",
    "GraphChangeEvent",
    "IdempotentKafkaIngestor",
    "InMemoryKafkaConsumer",
    "KafkaConsumerProtocol",
    "PartitionBatch",
    "PartitionKey",
    "QuarantinedRecord",
    "SourceLineage",
    "StreamIngestMetrics",
    "canonical_actor_id",
    "canonical_decision_id",
    "canonical_policy_id",
    "canonical_tool_call_id",
    "canonical_trigger_id",
    "decision_trace_partition_key",
]
