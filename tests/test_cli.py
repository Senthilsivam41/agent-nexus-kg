"""Tests for E5.1 CLI entrypoints (generate, benchmark, adr, ingest-bulk)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from scale_kg.benchmark.generator import ScalePreset
from scale_kg.cli import (
    main,
    run_adr_command,
    run_benchmark_command,
    run_bulk_ingest_command,
    run_generate_command,
)


class TestScaleKGCLI:
    @pytest.mark.asyncio
    async def test_generate_exports_json_and_parquet(self, tmp_path: Path) -> None:
        out_json = tmp_path / "dataset.json"
        parquet_dir = tmp_path / "parquet"
        summary = await run_generate_command(
            preset=ScalePreset.MICRO,
            seed=7,
            out_json=out_json,
            parquet_dir=parquet_dir,
        )
        assert summary["preset"] == "micro"
        assert out_json.is_file()
        assert (parquet_dir / "puppygraph_schema.json").is_file()
        raw = json.loads(out_json.read_text(encoding="utf-8"))
        assert len(raw["nodes"]) > 0
        assert len(raw["edges"]) > 0

    @pytest.mark.asyncio
    async def test_benchmark_and_adr_roundtrip(self, tmp_path: Path) -> None:
        out_json = tmp_path / "suite.json"
        out_adr = tmp_path / "gate2_adr.md"
        suite_result, adr_md = await run_benchmark_command(
            preset=ScalePreset.MICRO,
            adapters=["in_memory", "iceberg_puppygraph"],
            seed=11,
            out_json=out_json,
            out_adr=out_adr,
        )
        assert suite_result.golden_parity is not None
        assert suite_result.golden_parity.passed is True
        assert out_json.is_file()
        assert out_adr.is_file()
        assert "Gate 2" in adr_md

        # Regenerate ADR directly from saved BenchmarkSuiteResult JSON
        out_adr_2 = tmp_path / "gate2_adr_from_json.md"
        adr_from_json = await run_adr_command(
            input_json=out_json,
            out_adr=out_adr_2,
        )
        assert out_adr_2.is_file()
        assert adr_from_json == adr_md

    @pytest.mark.asyncio
    async def test_bulk_ingest_cli_helper(self) -> None:
        report = await run_bulk_ingest_command(
            preset=ScalePreset.MICRO,
            backend="in_memory",
            batch_size=500,
            degree_threshold=20,
            seed=13,
        )
        assert report.nodes_loaded > 0
        assert report.edges_loaded > 0
        assert report.partitions_written > 0

    def test_main_cli_subcommands(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        out_json = tmp_path / "cli_gen.json"
        rc = main(["generate", "--preset", "micro", "--out", str(out_json)])
        assert rc == 0
        captured = json.loads(capsys.readouterr().out)
        assert captured["preset"] == "micro"
        assert out_json.is_file()

        suite_path = tmp_path / "cli_bench.json"
        adr_path = tmp_path / "cli_adr.md"
        rc_bench = main(
            [
                "benchmark",
                "--preset",
                "micro",
                "--adapters",
                "in_memory,iceberg_puppygraph",
                "--out-json",
                str(suite_path),
                "--out-adr",
                str(adr_path),
            ]
        )
        assert rc_bench == 0
        bench_out = json.loads(capsys.readouterr().out)
        assert bench_out["golden_parity_passed"] is True
        assert suite_path.is_file()
        assert adr_path.is_file()

        rc_adr = main(["adr", "--input-json", str(suite_path)])
        assert rc_adr == 0
        assert "Gate 2" in capsys.readouterr().out

        rc_bulk = main(["ingest-bulk", "--preset", "micro", "--degree-threshold", "20"])
        assert rc_bulk == 0
        bulk_out = json.loads(capsys.readouterr().out)
        assert bulk_out["edges_loaded"] > 0

    def test_invalid_adapter_rejected(self) -> None:
        with pytest.raises(ValueError, match="Unsupported adapter"):
            main(["benchmark", "--adapters", "unknown_db"])
