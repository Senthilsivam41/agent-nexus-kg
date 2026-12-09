"""Hybrid bulk loader and idempotent Kafka streaming ingestion pipelines."""

from scale_kg.ingestion.bulk import (
    BulkLoadConfig,
    BulkLoader,
    BulkLoadReport,
    PartitionBatch,
    PartitionKey,
    QuarantinedRecord,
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
    "AIOKafkaConsumerAdapter",
    "BulkLoadConfig",
    "BulkLoadReport",
    "BulkLoader",
    "DeadLetterRecord",
    "GraphChangeEvent",
    "IdempotentKafkaIngestor",
    "InMemoryKafkaConsumer",
    "KafkaConsumerProtocol",
    "PartitionBatch",
    "PartitionKey",
    "QuarantinedRecord",
    "SourceLineage",
    "StreamIngestMetrics",
]
