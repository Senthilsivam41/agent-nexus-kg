"""OpenTelemetry spans, Prometheus metrics, slow-query logging, and Langfuse traces."""

from __future__ import annotations

import base64
import json
import logging
import os
import threading
import time
import uuid
from collections import defaultdict, deque
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import Any, Literal

import httpx
from pydantic import BaseModel, Field

from scale_kg.core.models import PrecedentRequest, PrecedentResponse
from scale_kg.routing.hybrid_rag import HybridRAGResult

__all__ = [
    "DEFAULT_LATENCY_BUCKETS",
    "PROMETHEUS_CONTENT_TYPE",
    "LangfuseRetrievalTrace",
    "MetricsRegistry",
    "ScaleKGTelemetry",
    "SpanRecord",
    "TelemetryConfig",
]

logger = logging.getLogger("scale_kg.observability")

PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"
DEFAULT_LATENCY_BUCKETS: tuple[float, ...] = (
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.3,
    0.5,
    1.0,
    2.0,
)


def _escape_prom_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _format_prom_labels(labels: Mapping[str, str] | None) -> str:
    if not labels:
        return ""
    parts = [f'{k}="{_escape_prom_label(str(v))}"' for k, v in sorted(labels.items())]
    return "{" + ",".join(parts) + "}"


class TelemetryConfig(BaseModel):
    """Runtime observability settings for OpenTelemetry, Prometheus, and Langfuse."""

    service_name: str = "scale-kg"
    otlp_endpoint: str | None = None
    enable_otel: bool = True
    enable_prometheus: bool = True
    langfuse_host: str | None = None
    langfuse_public_key: str | None = None
    langfuse_secret_key: str | None = None
    slow_query_threshold_ms: float = Field(default=100.0, gt=0.0)
    max_retained_records: int = Field(default=500, ge=1)

    @classmethod
    def from_env(cls) -> TelemetryConfig:
        """Load non-secret settings and optional Langfuse config from environment."""
        raw_slow = os.environ.get("SCALE_KG_SLOW_QUERY_MS", "100.0").strip()
        try:
            slow_ms = max(1.0, float(raw_slow))
        except ValueError:
            slow_ms = 100.0
        return cls(
            service_name=os.environ.get("OTEL_SERVICE_NAME", "scale-kg").strip()
            or "scale-kg",
            otlp_endpoint=os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT") or None,
            langfuse_host=os.environ.get("LANGFUSE_HOST") or None,
            langfuse_public_key=os.environ.get("LANGFUSE_PUBLIC_KEY") or None,
            langfuse_secret_key=os.environ.get("LANGFUSE_SECRET_KEY") or None,
            slow_query_threshold_ms=slow_ms,
        )

    def langfuse_configured(self) -> bool:
        """Return True when Langfuse host and credentials are all present."""
        return bool(
            self.langfuse_host and self.langfuse_public_key and self.langfuse_secret_key
        )


class SpanRecord(BaseModel):
    """Structured execution span mirrored alongside OpenTelemetry spans."""

    trace_id: str
    span_id: str
    name: str
    service_name: str
    start_time_unix_ns: int
    duration_ms: float
    status: Literal["ok", "error"] = "ok"
    attributes: dict[str, str | int | float | bool] = Field(default_factory=dict)


class LangfuseRetrievalTrace(BaseModel):
    """Retrieval trace linking GraphRAG paths, Lakehouse citations, and stage latencies."""

    trace_id: str
    name: str = "scale_kg.hybrid_retrieve"
    query_length: int = 0
    seed_ids: list[str] = Field(default_factory=list)
    result_entity_ids: list[str] = Field(default_factory=list)
    citation_refs: list[str] = Field(default_factory=list)
    supporting_paths: list[list[str]] = Field(default_factory=list)
    stage_timings_ms: dict[str, float] = Field(default_factory=dict)
    total_duration_ms: float = 0.0
    metadata: dict[str, str | int | float | bool] = Field(default_factory=dict)


class MetricsRegistry:
    """Thread-safe Prometheus counter and histogram registry with text exposition."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[str, dict[tuple[tuple[str, str], ...], float]] = (
            defaultdict(lambda: defaultdict(float))
        )
        self._counter_help: dict[str, str] = {}
        self._histograms: dict[
            str,
            dict[
                tuple[tuple[str, str], ...],
                dict[str, Any],
            ],
        ] = defaultdict(dict)
        self._histogram_help: dict[str, str] = {}

        self._register_defaults()

    def _register_defaults(self) -> None:
        self._counter_help.update(
            {
                "scale_kg_http_requests_total": "Total HTTP requests handled by the Scale-KG API.",
                "scale_kg_traversal_requests_total": "Total k-hop graph traversal executions.",
                "scale_kg_ingest_nodes_total": "Total entity nodes persisted through ingestion endpoints.",
                "scale_kg_ingest_edges_total": "Total relationship edges persisted through ingestion endpoints.",
                "scale_kg_guardrail_violations_total": "Total Lean Graph and traversal guardrail violations.",
                "scale_kg_supernode_promotions_total": "Total runtime supernode bucket promotions triggered.",
                "scale_kg_kafka_duplicates_skipped_total": "Total duplicate Kafka events suppressed by idempotency.",
                "scale_kg_context_traces_ingested_total": "Total decision trace events ingested into Domain.CONTEXT.",
                "scale_kg_context_precedent_queries_total": "Total precedent retrieval queries executed.",
                "scale_kg_context_explain_queries_total": "Total decision explanation queries executed.",
            }
        )
        self._histogram_help.update(
            {
                "scale_kg_traversal_duration_seconds": "Graph traversal execution latency in seconds.",
                "scale_kg_hybrid_rag_duration_seconds": "Hybrid Vector+KG+Lakehouse retrieval latency in seconds.",
                "scale_kg_context_precedent_duration_seconds": "Context Graph precedent retrieval latency in seconds.",
            }
        )

    def inc_counter(
        self,
        name: str,
        *,
        labels: Mapping[str, str] | None = None,
        amount: float = 1.0,
        help_text: str | None = None,
    ) -> None:
        """Increment a Prometheus counter."""
        label_key = tuple(sorted((str(k), str(v)) for k, v in (labels or {}).items()))
        with self._lock:
            if help_text and name not in self._counter_help:
                self._counter_help[name] = help_text
            self._counters[name][label_key] += amount

    def observe_histogram(
        self,
        name: str,
        value: float,
        *,
        labels: Mapping[str, str] | None = None,
        buckets: tuple[float, ...] = DEFAULT_LATENCY_BUCKETS,
        help_text: str | None = None,
    ) -> None:
        """Record a single sample in a Prometheus histogram."""
        label_key = tuple(sorted((str(k), str(v)) for k, v in (labels or {}).items()))
        with self._lock:
            if help_text and name not in self._histogram_help:
                self._histogram_help[name] = help_text
            series = self._histograms[name].get(label_key)
            if series is None:
                series = {
                    "buckets": sorted(buckets),
                    "counts": [0 for _ in buckets],
                    "count": 0,
                    "sum": 0.0,
                }
                self._histograms[name][label_key] = series
            for idx, bound in enumerate(series["buckets"]):
                if value <= bound:
                    series["counts"][idx] += 1
            series["count"] += 1
            series["sum"] += value

    def render_prometheus(self) -> str:
        """Serialize all registered counters and histograms to Prometheus text format."""
        lines: list[str] = []
        with self._lock:
            for name in sorted(set(self._counter_help) | set(self._counters)):
                help_text = self._counter_help.get(name, f"Counter {name}.")
                lines.append(f"# HELP {name} {help_text}")
                lines.append(f"# TYPE {name} counter")
                series_map = self._counters.get(name, {})
                if not series_map:
                    lines.append(f"{name} 0")
                else:
                    for label_key, val in sorted(series_map.items()):
                        lbl = _format_prom_labels(dict(label_key))
                        lines.append(f"{name}{lbl} {val:g}")

            for name in sorted(set(self._histogram_help) | set(self._histograms)):
                help_text = self._histogram_help.get(name, f"Histogram {name}.")
                lines.append(f"# HELP {name} {help_text}")
                lines.append(f"# TYPE {name} histogram")
                hist_map = self._histograms.get(name, {})
                for label_key, series in sorted(hist_map.items()):
                    base_labels = dict(label_key)
                    for bound, count in zip(
                        series["buckets"], series["counts"], strict=True
                    ):
                        b_labels = {**base_labels, "le": f"{bound:g}"}
                        lines.append(
                            f"{name}_bucket{_format_prom_labels(b_labels)} {count}"
                        )
                    inf_labels = {**base_labels, "le": "+Inf"}
                    lines.append(
                        f"{name}_bucket{_format_prom_labels(inf_labels)} {series['count']}"
                    )
                    lbl = _format_prom_labels(base_labels)
                    lines.append(f"{name}_sum{lbl} {series['sum']:.6f}")
                    lines.append(f"{name}_count{lbl} {series['count']}")

        return "\n".join(lines) + "\n"

    def snapshot(self) -> dict[str, Any]:
        """Return a JSON-serializable snapshot of counter totals."""
        with self._lock:
            return {
                "counters": {
                    name: {
                        ",".join(f"{k}={v}" for k, v in lk) or "_": val
                        for lk, val in smap.items()
                    }
                    for name, smap in self._counters.items()
                },
                "histograms": {
                    name: {
                        ",".join(f"{k}={v}" for k, v in lk) or "_": {
                            "count": ser["count"],
                            "sum": round(ser["sum"], 6),
                        }
                        for lk, ser in hmap.items()
                    }
                    for name, hmap in self._histograms.items()
                },
            }


def _try_get_otel_tracer(service_name: str) -> Any | None:
    """Return an OpenTelemetry tracer when ``opentelemetry.trace`` is installed."""
    try:
        from opentelemetry import trace  # type: ignore[import-not-found]
    except ImportError:
        return None
    return trace.get_tracer(service_name)


class ScaleKGTelemetry:
    """Unified telemetry facade for OpenTelemetry spans, Prometheus metrics, and Langfuse."""

    def __init__(self, config: TelemetryConfig | None = None) -> None:
        self.config = config or TelemetryConfig.from_env()
        self.metrics = MetricsRegistry()
        self._spans: deque[SpanRecord] = deque(maxlen=self.config.max_retained_records)
        self._slow_queries: deque[SpanRecord] = deque(
            maxlen=self.config.max_retained_records
        )
        self._langfuse_traces: deque[LangfuseRetrievalTrace] = deque(
            maxlen=self.config.max_retained_records
        )
        self._pending_langfuse: list[LangfuseRetrievalTrace] = []
        self._otel_tracer = (
            _try_get_otel_tracer(self.config.service_name)
            if self.config.enable_otel
            else None
        )

    @property
    def spans(self) -> list[SpanRecord]:
        return list(self._spans)

    @property
    def slow_queries(self) -> list[SpanRecord]:
        return list(self._slow_queries)

    @property
    def langfuse_traces(self) -> list[LangfuseRetrievalTrace]:
        return list(self._langfuse_traces)

    @contextmanager
    def start_span(
        self,
        name: str,
        *,
        attributes: Mapping[str, str | int | float | bool] | None = None,
        trace_id: str | None = None,
    ) -> Iterator[SpanRecord]:
        """Trace an operation in OpenTelemetry (when installed) and local span buffers."""
        resolved_trace_id = trace_id or uuid.uuid4().hex
        span_id = uuid.uuid4().hex[:16]
        start_ns = time.time_ns()
        start_perf = time.perf_counter()
        record = SpanRecord(
            trace_id=resolved_trace_id,
            span_id=span_id,
            name=name,
            service_name=self.config.service_name,
            start_time_unix_ns=start_ns,
            duration_ms=0.0,
            status="ok",
            attributes=dict(attributes or {}),
        )

        otel_ctx = (
            self._otel_tracer.start_as_current_span(name)
            if self._otel_tracer is not None
            else None
        )
        otel_span = otel_ctx.__enter__() if otel_ctx is not None else None
        if otel_span is not None:
            for k, v in record.attributes.items():
                otel_span.set_attribute(k, v)

        try:
            yield record
        except Exception as exc:
            record.status = "error"
            record.attributes["error.type"] = type(exc).__name__
            if otel_span is not None and hasattr(otel_span, "record_exception"):
                otel_span.record_exception(exc)
            raise
        finally:
            duration_ms = round((time.perf_counter() - start_perf) * 1000.0, 4)
            record.duration_ms = duration_ms
            if otel_ctx is not None:
                otel_ctx.__exit__(None, None, None)
            self._spans.append(record)
            if duration_ms >= self.config.slow_query_threshold_ms:
                self._slow_queries.append(record)
                logger.warning(
                    "slow_query %s",
                    json.dumps(
                        {
                            "span": record.name,
                            "trace_id": record.trace_id,
                            "duration_ms": record.duration_ms,
                            "attributes": record.attributes,
                        },
                        sort_keys=True,
                    ),
                )

    def record_hybrid_rag_trace(
        self,
        result: HybridRAGResult,
        *,
        query_text: str | None = None,
        trace_id: str | None = None,
    ) -> LangfuseRetrievalTrace:
        """Capture a structured Langfuse trace linking GraphRAG paths and citations."""
        supporting_paths: list[list[str]] = []
        for citation in result.citations:
            supporting_paths.extend(citation.supporting_paths)

        total_ms = round(sum(result.stage_timings_ms.values()), 4)
        trace = LangfuseRetrievalTrace(
            trace_id=trace_id or uuid.uuid4().hex,
            query_length=len(query_text) if query_text else 0,
            seed_ids=list(result.seed_ids),
            result_entity_ids=[hit.node.id for hit in result.hits],
            citation_refs=[c.lakehouse_ref for c in result.citations],
            supporting_paths=supporting_paths,
            stage_timings_ms=dict(result.stage_timings_ms),
            total_duration_ms=total_ms,
            metadata={
                "hydrated_count": result.hydrated_count,
                "hit_count": len(result.hits),
                "citation_count": len(result.citations),
                "aborted": (
                    result.traversal.metrics.aborted
                    if result.traversal is not None
                    else False
                ),
            },
        )
        self._langfuse_traces.append(trace)
        self._pending_langfuse.append(trace)
        self.metrics.observe_histogram(
            "scale_kg_hybrid_rag_duration_seconds",
            total_ms / 1000.0,
        )
        return trace

    def correlate_decision_traces(
        self,
        span: SpanRecord,
        *,
        otel_trace_ids: Sequence[str] = (),
        langfuse_trace_ids: Sequence[str] = (),
    ) -> None:
        """Attach historical decision OTel and Langfuse trace IDs onto an active span."""
        otel_clean = list(dict.fromkeys(tid for tid in otel_trace_ids if tid))
        langfuse_clean = list(dict.fromkeys(tid for tid in langfuse_trace_ids if tid))
        if otel_clean:
            span.attributes["otel_trace_id"] = otel_clean[0]
            span.attributes["correlated.otel_trace_ids"] = ",".join(otel_clean)
        if langfuse_clean:
            span.attributes["langfuse_trace_id"] = langfuse_clean[0]
            span.attributes["correlated.langfuse_trace_ids"] = ",".join(langfuse_clean)

    def record_precedent_trace(
        self,
        request: PrecedentRequest,
        response: PrecedentResponse,
        *,
        trace_id: str | None = None,
    ) -> LangfuseRetrievalTrace:
        """Record a Langfuse trace correlating precedent results to historical traces."""
        otel_ids = list(
            dict.fromkeys(
                p.otel_trace_id for p in response.precedents if p.otel_trace_id
            )
        )
        lf_ids = list(
            dict.fromkeys(
                p.langfuse_trace_id for p in response.precedents if p.langfuse_trace_id
            )
        )
        total_ms = float(
            response.stage_timings_ms.get("total", response.query_latency_ms)
        )
        metadata: dict[str, str | int | float | bool] = {
            "tenant_id": request.tenant_id,
            "domain_scope": request.domain_scope or "",
            "candidates_scanned": response.candidates_scanned,
            "aborted": response.aborted,
            "precedent_count": len(response.precedents),
        }
        if otel_ids:
            metadata["correlated_otel_trace_ids"] = ",".join(otel_ids)
        if lf_ids:
            metadata["correlated_langfuse_trace_ids"] = ",".join(lf_ids)
        trace = LangfuseRetrievalTrace(
            trace_id=trace_id or uuid.uuid4().hex,
            name="scale_kg.context.precedents",
            query_length=len(request.intent_text) if request.intent_text else 0,
            seed_ids=list(request.entity_ids),
            result_entity_ids=[p.decision_id for p in response.precedents],
            citation_refs=[
                p.lakehouse_ref for p in response.precedents if p.lakehouse_ref
            ],
            stage_timings_ms=dict(response.stage_timings_ms),
            total_duration_ms=round(total_ms, 4),
            metadata=metadata,
        )
        self._langfuse_traces.append(trace)
        self._pending_langfuse.append(trace)
        self.metrics.observe_histogram(
            "scale_kg_context_precedent_duration_seconds",
            total_ms / 1000.0,
        )
        return trace

    async def flush_langfuse(
        self,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> int:
        """Flush buffered retrieval traces to Langfuse ingestion API when configured."""
        if not self._pending_langfuse or not self.config.langfuse_configured():
            return 0
        assert self.config.langfuse_host is not None
        assert self.config.langfuse_public_key is not None
        assert self.config.langfuse_secret_key is not None

        batch_items = [
            {
                "id": t.trace_id,
                "type": "trace-create",
                "body": t.model_dump(mode="json"),
            }
            for t in self._pending_langfuse
        ]
        token = base64.b64encode(
            f"{self.config.langfuse_public_key}:{self.config.langfuse_secret_key}".encode()
        ).decode("ascii")
        url = f"{self.config.langfuse_host.rstrip('/')}/api/public/ingestion"
        async with httpx.AsyncClient(transport=transport, timeout=5.0) as client:
            resp = await client.post(
                url,
                headers={
                    "Authorization": f"Basic {token}",
                    "Content-Type": "application/json",
                },
                json={"batch": batch_items},
            )
            resp.raise_for_status()
        flushed = len(self._pending_langfuse)
        self._pending_langfuse.clear()
        return flushed
