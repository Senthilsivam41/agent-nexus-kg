"""Unified CLI entrypoints for dataset generation, benchmarking, Gate 2 ADR, and serving."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import tempfile
import uuid
from collections.abc import Callable, Sequence
from pathlib import Path

from scale_kg.adapters.base import GraphStore
from scale_kg.adapters.iceberg_puppygraph import IcebergPuppyGraphStore
from scale_kg.api.state import build_graph_store
from scale_kg.benchmark.generator import PowerLawGraphGenerator, ScalePreset
from scale_kg.benchmark.report import generate_gate2_adr, rank_engines
from scale_kg.benchmark.workloads import BenchmarkSuite, BenchmarkSuiteResult
from scale_kg.config import ScaleKGConfig
from scale_kg.core.guardrails import GuardrailEnforcer
from scale_kg.demo import run_demo
from scale_kg.ingestion.bulk import BulkLoadConfig, BulkLoader, BulkLoadReport

__all__ = [
    "build_parser",
    "main",
    "run_adr_command",
    "run_benchmark_command",
    "run_bulk_ingest_command",
    "run_generate_command",
]

SUPPORTED_CLI_ADAPTERS: tuple[str, ...] = (
    "in_memory",
    "iceberg_puppygraph",
    "hugegraph",
    "neo4j",
    "janusgraph",
    "nebula",
)


def _parse_adapters(raw: str) -> list[str]:
    adapters = [item.strip().lower() for item in raw.split(",") if item.strip()]
    if not adapters:
        raise ValueError("At least one adapter must be specified.")
    invalid = [a for a in adapters if a not in SUPPORTED_CLI_ADAPTERS]
    if invalid:
        raise ValueError(
            f"Unsupported adapter(s): {', '.join(invalid)}. "
            f"Choose from: {', '.join(SUPPORTED_CLI_ADAPTERS)}."
        )
    return list(dict.fromkeys(adapters))


async def run_generate_command(
    *,
    preset: ScalePreset = ScalePreset.MICRO,
    cross_domain_share: float = 0.15,
    seed: int = 42,
    bucket_supernodes: bool = True,
    degree_threshold: int | None = None,
    out_json: Path | None = None,
    parquet_dir: Path | None = None,
) -> dict[str, object]:
    """Generate a synthetic power-law dataset and optionally export JSON/Parquet."""
    generator = PowerLawGraphGenerator(
        preset=preset,
        cross_domain_edge_share=cross_domain_share,
        seed=seed,
    )
    dataset = (
        generator.generate(
            bucket_supernodes=bucket_supernodes,
            degree_threshold=degree_threshold,
        )
        if degree_threshold is not None
        else generator.generate(bucket_supernodes=bucket_supernodes)
    )

    if out_json is not None:
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(
            dataset.model_dump_json(indent=2),
            encoding="utf-8",
        )

    if parquet_dir is not None:
        parquet_dir.mkdir(parents=True, exist_ok=True)
        store = IcebergPuppyGraphStore(parquet_dir)
        await store.upsert_nodes(dataset.nodes)
        await store.upsert_edges(dataset.edges)
        store.write_puppygraph_schema()

    summary: dict[str, object] = {
        "preset": preset.value,
        "seed": seed,
        "cross_domain_edge_share": cross_domain_share,
        "bucket_supernodes": bucket_supernodes,
        "stats": dataset.stats.model_dump(mode="json"),
        "supernode_ids": list(dataset.supernode_ids),
        "seed_ids_count": len(dataset.seed_ids),
        "out_json": str(out_json) if out_json else None,
        "parquet_dir": str(parquet_dir) if parquet_dir else None,
    }
    return summary


async def run_benchmark_command(
    *,
    preset: ScalePreset = ScalePreset.MICRO,
    adapters: Sequence[str] = ("in_memory", "iceberg_puppygraph"),
    cross_domain_share: float = 0.15,
    seed: int = 42,
    run_golden_parity: bool = True,
    warehouse_dir: Path | None = None,
    out_json: Path | None = None,
    out_adr: Path | None = None,
    config: ScaleKGConfig | None = None,
) -> tuple[BenchmarkSuiteResult, str]:
    """Execute the 7-workload Gate 2 benchmark suite and generate its ADR report."""
    cfg = config or ScaleKGConfig()
    normalized = _parse_adapters(",".join(adapters))

    temp_ctx: tempfile.TemporaryDirectory[str] | None = None
    if warehouse_dir is not None:
        root_dir = warehouse_dir
        root_dir.mkdir(parents=True, exist_ok=True)
    else:
        temp_ctx = tempfile.TemporaryDirectory(prefix="scale_kg_cli_bench_")
        root_dir = Path(temp_ctx.name)

    try:

        def _make_factory(adapter_name: str) -> Callable[[], GraphStore]:
            def _factory() -> GraphStore:
                return build_graph_store(
                    adapter_name,
                    warehouse_dir=root_dir / f"{adapter_name}_{uuid.uuid4().hex[:8]}",
                    config=cfg,
                )

            return _factory

        factories: dict[str, Callable[[], GraphStore]] = {
            name: _make_factory(name) for name in normalized
        }
        suite = BenchmarkSuite(
            preset=preset,
            cross_domain_edge_share=cross_domain_share,
            seed=seed,
            budgets=cfg.latency_budgets,
            enforcer=GuardrailEnforcer(cfg.guardrails),
        )
        suite_result = await suite.run(
            factories,
            run_golden_parity=run_golden_parity,
        )
        adr_markdown = generate_gate2_adr(
            suite_result,
            budgets=cfg.latency_budgets,
        )

        if out_json is not None:
            out_json.parent.mkdir(parents=True, exist_ok=True)
            out_json.write_text(
                suite_result.model_dump_json(indent=2),
                encoding="utf-8",
            )
        if out_adr is not None:
            out_adr.parent.mkdir(parents=True, exist_ok=True)
            out_adr.write_text(adr_markdown, encoding="utf-8")

        return suite_result, adr_markdown
    finally:
        if temp_ctx is not None:
            temp_ctx.cleanup()


async def run_adr_command(
    *,
    input_json: Path | None = None,
    preset: ScalePreset = ScalePreset.MICRO,
    adapters: Sequence[str] = ("in_memory", "iceberg_puppygraph"),
    cross_domain_share: float = 0.15,
    seed: int = 42,
    out_adr: Path | None = None,
    config: ScaleKGConfig | None = None,
) -> str:
    """Render a Gate 2 ADR Markdown report from saved benchmark JSON or a live run."""
    cfg = config or ScaleKGConfig()
    if input_json is not None:
        raw = input_json.read_text(encoding="utf-8")
        suite_result = BenchmarkSuiteResult.model_validate_json(raw)
        adr_markdown = generate_gate2_adr(
            suite_result,
            budgets=cfg.latency_budgets,
        )
        if out_adr is not None:
            out_adr.parent.mkdir(parents=True, exist_ok=True)
            out_adr.write_text(adr_markdown, encoding="utf-8")
        return adr_markdown

    _, adr_markdown = await run_benchmark_command(
        preset=preset,
        adapters=adapters,
        cross_domain_share=cross_domain_share,
        seed=seed,
        out_adr=out_adr,
        config=cfg,
    )
    return adr_markdown


async def run_bulk_ingest_command(
    *,
    preset: ScalePreset = ScalePreset.MICRO,
    backend: str = "in_memory",
    batch_size: int = 5_000,
    max_concurrency: int = 8,
    degree_threshold: int = 100,
    seed: int = 42,
    warehouse_dir: Path | None = None,
) -> BulkLoadReport:
    """Generate or load a dataset through the partition-aware BulkLoader."""
    dataset = PowerLawGraphGenerator(preset=preset, seed=seed).generate(
        bucket_supernodes=False
    )
    temp_ctx: tempfile.TemporaryDirectory[str] | None = None
    if warehouse_dir is not None:
        root_dir = warehouse_dir
        root_dir.mkdir(parents=True, exist_ok=True)
    else:
        temp_ctx = tempfile.TemporaryDirectory(prefix="scale_kg_bulk_")
        root_dir = Path(temp_ctx.name)

    try:
        store = build_graph_store(backend, warehouse_dir=root_dir)
        loader = BulkLoader(
            store,
            config=BulkLoadConfig(
                batch_size=batch_size,
                max_concurrency=max_concurrency,
                supernode_degree_threshold=degree_threshold,
            ),
        )
        return await loader.load(dataset.nodes, dataset.edges)
    finally:
        if temp_ctx is not None:
            temp_ctx.cleanup()


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level ``scale-kg`` CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="scale-kg",
        description=(
            "Agent Nexus KG (scale-kg) CLI for dataset generation, Gate 2 "
            "benchmarking, ADR synthesis, bulk loading, and API serving."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)

    gen = sub.add_parser(
        "generate",
        help="Generate a synthetic power-law dataset with supernodes.",
    )
    gen.add_argument(
        "--preset",
        choices=[p.value for p in ScalePreset],
        default=ScalePreset.MICRO.value,
    )
    gen.add_argument("--cross-domain-share", type=float, default=0.15)
    gen.add_argument("--seed", type=int, default=42)
    gen.add_argument(
        "--no-bucket-supernodes",
        action="store_true",
        help="Disable 16-way supernode bucketing on generated output.",
    )
    gen.add_argument("--degree-threshold", type=int, default=None)
    gen.add_argument("--out", type=Path, default=None, help="Output dataset JSON path.")
    gen.add_argument(
        "--parquet-dir",
        type=Path,
        default=None,
        help="Optional Iceberg/Parquet directory to persist partitioned tables.",
    )

    bench = sub.add_parser(
        "benchmark",
        help="Run the 7-workload Gate 2 benchmark suite across adapters.",
    )
    bench.add_argument(
        "--preset",
        choices=[p.value for p in ScalePreset],
        default=ScalePreset.MICRO.value,
    )
    bench.add_argument(
        "--adapters",
        default="in_memory,iceberg_puppygraph",
        help="Comma-separated GraphStore adapter names.",
    )
    bench.add_argument("--cross-domain-share", type=float, default=0.15)
    bench.add_argument("--seed", type=int, default=42)
    bench.add_argument(
        "--no-golden-parity",
        action="store_true",
        help="Skip cross-adapter GoldenQuerySuite parity checks.",
    )
    bench.add_argument("--warehouse-dir", type=Path, default=None)
    bench.add_argument(
        "--out-json",
        type=Path,
        default=None,
        help="Write full BenchmarkSuiteResult JSON to path.",
    )
    bench.add_argument(
        "--out-adr",
        type=Path,
        default=None,
        help="Write Gate 2 ADR Markdown report to path.",
    )

    adr = sub.add_parser(
        "adr",
        help="Generate a Gate 2 ADR report from benchmark JSON or a fresh run.",
    )
    adr.add_argument(
        "--input-json",
        type=Path,
        default=None,
        help="Path to an existing BenchmarkSuiteResult JSON file.",
    )
    adr.add_argument(
        "--preset",
        choices=[p.value for p in ScalePreset],
        default=ScalePreset.MICRO.value,
    )
    adr.add_argument("--adapters", default="in_memory,iceberg_puppygraph")
    adr.add_argument("--cross-domain-share", type=float, default=0.15)
    adr.add_argument("--seed", type=int, default=42)
    adr.add_argument(
        "--out",
        type=Path,
        default=None,
        help="Write ADR Markdown to file (prints to stdout when omitted).",
    )

    sub.add_parser("demo", help="Run the deterministic offline traversal demo.")

    bulk = sub.add_parser(
        "ingest-bulk",
        help="Run the partition-aware BulkLoader (domain + bucket_16) on a dataset.",
    )
    bulk.add_argument(
        "--preset",
        choices=[p.value for p in ScalePreset],
        default=ScalePreset.MICRO.value,
    )
    bulk.add_argument("--backend", default="in_memory")
    bulk.add_argument("--batch-size", type=int, default=5_000)
    bulk.add_argument("--max-concurrency", type=int, default=8)
    bulk.add_argument("--degree-threshold", type=int, default=100)
    bulk.add_argument("--seed", type=int, default=42)
    bulk.add_argument("--warehouse-dir", type=Path, default=None)

    serve = sub.add_parser(
        "serve",
        help="Launch the FastAPI REST & gRPC Semantic Graph API server.",
    )
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)
    serve.add_argument("--backend", default="in_memory")
    serve.add_argument("--warehouse-dir", default=None)
    serve.add_argument("--grpc-port", type=int, default=None)
    serve.add_argument("--tls-cert", default=None)
    serve.add_argument("--tls-key", default=None)
    serve.add_argument("--tls-ca", default=None)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint returning process exit status."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        asyncio.run(run_demo())
        return 0

    if args.command == "ingest-bulk":
        report = asyncio.run(
            run_bulk_ingest_command(
                preset=ScalePreset(args.preset),
                backend=args.backend,
                batch_size=args.batch_size,
                max_concurrency=args.max_concurrency,
                degree_threshold=args.degree_threshold,
                seed=args.seed,
                warehouse_dir=args.warehouse_dir,
            )
        )
        print(report.model_dump_json(indent=2))
        return 0

    if args.command == "generate":
        summary = asyncio.run(
            run_generate_command(
                preset=ScalePreset(args.preset),
                cross_domain_share=args.cross_domain_share,
                seed=args.seed,
                bucket_supernodes=not args.no_bucket_supernodes,
                degree_threshold=args.degree_threshold,
                out_json=args.out,
                parquet_dir=args.parquet_dir,
            )
        )
        print(json.dumps(summary, indent=2))
        return 0

    if args.command == "benchmark":
        adapters = _parse_adapters(args.adapters)
        suite_result, _ = asyncio.run(
            run_benchmark_command(
                preset=ScalePreset(args.preset),
                adapters=adapters,
                cross_domain_share=args.cross_domain_share,
                seed=args.seed,
                run_golden_parity=not args.no_golden_parity,
                warehouse_dir=args.warehouse_dir,
                out_json=args.out_json,
                out_adr=args.out_adr,
            )
        )
        scorecards = rank_engines(suite_result)
        payload = {
            "preset": suite_result.preset.value,
            "adapters": list(suite_result.adapters.keys()),
            "golden_parity_passed": (
                suite_result.golden_parity.passed
                if suite_result.golden_parity is not None
                else None
            ),
            "scorecards": [c.model_dump(mode="json") for c in scorecards],
            "out_json": str(args.out_json) if args.out_json else None,
            "out_adr": str(args.out_adr) if args.out_adr else None,
        }
        print(json.dumps(payload, indent=2))
        return 0

    if args.command == "adr":
        adapters = _parse_adapters(args.adapters)
        adr_md = asyncio.run(
            run_adr_command(
                input_json=args.input_json,
                preset=ScalePreset(args.preset),
                adapters=adapters,
                cross_domain_share=args.cross_domain_share,
                seed=args.seed,
                out_adr=args.out,
            )
        )
        if args.out is None:
            print(adr_md)
        else:
            print(json.dumps({"out_adr": str(args.out), "bytes": len(adr_md)}))
        return 0

    if args.command == "serve":
        from scale_kg.api.app import main as serve_main

        serve_argv = [
            "--host",
            str(args.host),
            "--port",
            str(args.port),
            "--backend",
            str(args.backend),
        ]
        if args.warehouse_dir:
            serve_argv.extend(["--warehouse-dir", str(args.warehouse_dir)])
        if args.grpc_port is not None:
            serve_argv.extend(["--grpc-port", str(args.grpc_port)])
        if args.tls_cert:
            serve_argv.extend(["--tls-cert", str(args.tls_cert)])
        if args.tls_key:
            serve_argv.extend(["--tls-key", str(args.tls_key)])
        if args.tls_ca:
            serve_argv.extend(["--tls-ca", str(args.tls_ca)])
        prev_argv = sys.argv
        try:
            sys.argv = ["scale-kg serve", *serve_argv]
            serve_main()
        finally:
            sys.argv = prev_argv
        return 0

    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
