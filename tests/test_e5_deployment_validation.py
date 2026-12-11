"""Validation tests for E5.3 Docker Compose profiles, K8s/Helm charts, and dashboards."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from scale_kg.adapters import (
    JanusGraphContainerApp,
    NebulaContainerApp,
    create_app,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


def _extract_yaml_sections_by_indent(text: str, indent: int) -> dict[str, str]:
    """Split a YAML mapping block at a fixed indentation into ``key -> block``."""
    prefix = " " * indent
    header_re = re.compile(rf"^{prefix}([A-Za-z0-9_-]+):\s*$")
    sections: dict[str, list[str]] = {}
    current_key: str | None = None
    for line in text.splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            if current_key is not None:
                sections[current_key].append(line)
            continue
        match = header_re.match(line)
        if match:
            current_key = match.group(1)
            sections[current_key] = []
            continue
        leading_spaces = len(line) - len(line.lstrip(" "))
        if leading_spaces <= indent:
            current_key = None
        elif current_key is not None:
            sections[current_key].append(line)
    return {k: "\n".join(v) for k, v in sections.items()}


def _split_yaml_documents(text: str) -> list[str]:
    """Split a multi-document YAML stream on ``---`` separators."""
    docs: list[str] = []
    current: list[str] = []
    for line in text.splitlines():
        if line.strip() == "---":
            joined = "\n".join(current).strip()
            if joined:
                docs.append(joined)
            current = []
        else:
            current.append(line)
    joined = "\n".join(current).strip()
    if joined:
        docs.append(joined)
    return docs


def _match_scalar(block: str, key: str) -> str | None:
    match = re.search(rf"(?m)^\s*{re.escape(key)}:\s*(.+?)\s*$", block)
    if not match:
        return None
    return match.group(1).strip().strip('"').strip("'")


class TestDeploymentArtifacts:
    def test_docker_compose_exposes_all_six_isolated_profiles(self) -> None:
        compose_text = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        assert compose_text.lstrip().startswith("services:")
        services = _extract_yaml_sections_by_indent(compose_text, indent=2)

        expected_profiles = {
            "api": "core",
            "neo4j": "neo4j",
            "hugegraph": "hugegraph",
            "puppygraph": "puppygraph",
            "janusgraph": "janusgraph",
            "nebula": "nebula",
        }
        for svc_name, profile in expected_profiles.items():
            assert svc_name in services
            assert f'profiles: ["{profile}"]' in services[svc_name]

        for dockerfile in (
            "docker/api/Dockerfile",
            "docker/neo4j/Dockerfile",
            "docker/hugegraph/Dockerfile",
            "docker/puppygraph/Dockerfile",
            "docker/janusgraph/Dockerfile",
            "docker/nebula/Dockerfile",
        ):
            assert (REPO_ROOT / dockerfile).is_file()

    def test_helm_chart_and_values_define_multi_az_raft_and_snapshots(self) -> None:
        helm_dir = REPO_ROOT / "deploy" / "helm" / "scale-kg"
        chart_text = (helm_dir / "Chart.yaml").read_text(encoding="utf-8")
        values_text = (helm_dir / "values.yaml").read_text(encoding="utf-8")

        assert _match_scalar(chart_text, "name") == "scale-kg"

        top_sections = _extract_yaml_sections_by_indent(values_text, indent=0)
        hg_sections = _extract_yaml_sections_by_indent(
            top_sections["hugegraph"], indent=2
        )
        assert int(_match_scalar(hg_sections["pd"], "replicas") or "0") >= 3
        assert int(_match_scalar(hg_sections["hstore"], "replicas") or "0") >= 3
        assert (
            int(_match_scalar(hg_sections["hstore"], "raftReplicationFactor") or "0")
            == 3
        )
        assert _match_scalar(top_sections["snapshots"], "enabled") == "true"

        sec_sections = _extract_yaml_sections_by_indent(
            top_sections["security"], indent=2
        )
        assert _match_scalar(sec_sections["tls"], "enabled") == "true"
        assert _match_scalar(sec_sections["oidc"], "enabled") == "true"
        assert _match_scalar(sec_sections["rbac"], "enabled") == "true"

        obs_sections = _extract_yaml_sections_by_indent(
            top_sections["observability"], indent=2
        )
        assert (
            _match_scalar(obs_sections["prometheus"], "serviceMonitorEnabled") == "true"
        )

        for template in (
            "_helpers.tpl",
            "api-deployment.yaml",
            "api-service-hpa.yaml",
            "hugegraph-pd-statefulset.yaml",
            "hugegraph-hstore-statefulset.yaml",
            "snapshot-cronjob.yaml",
            "ingestor-deployment.yaml",
            "observability-and-security.yaml",
        ):
            assert (helm_dir / "templates" / template).is_file()

    def test_standalone_k8s_manifest_multi_az_statefulsets_and_cronjob(self) -> None:
        manifest_path = REPO_ROOT / "deploy" / "k8s" / "multi-az-production.yaml"
        docs = _split_yaml_documents(manifest_path.read_text(encoding="utf-8"))
        by_kind_name: dict[tuple[str, str], str] = {}
        for doc in docs:
            kind = _match_scalar(doc, "kind")
            meta_match = re.search(
                r"(?m)^metadata:\n(?:\s+.*\n)*?\s+name:\s*(\S+)", doc
            )
            if kind and meta_match:
                by_kind_name[(kind, meta_match.group(1))] = doc

        pd = by_kind_name[("StatefulSet", "scale-kg-hugegraph-pd")]
        hstore = by_kind_name[("StatefulSet", "scale-kg-hugegraph-hstore")]
        assert _match_scalar(pd, "replicas") == "3"
        assert _match_scalar(hstore, "replicas") == "3"
        assert "topologyKey: topology.kubernetes.io/zone" in hstore
        assert "podAntiAffinity:" in hstore
        assert re.search(r'name:\s*RAFT_REPLICATION_FACTOR\s*\n\s*value:\s*"3"', hstore)

        assert ("Deployment", "scale-kg-api") in by_kind_name
        assert ("HorizontalPodAutoscaler", "scale-kg-api") in by_kind_name
        cron = by_kind_name[("CronJob", "scale-kg-snapshot")]
        assert _match_scalar(cron, "schedule") == "0 2 * * *"

    def test_observability_dashboard_and_alert_rules_valid(self) -> None:
        dashboard = json.loads(
            (
                REPO_ROOT / "deploy" / "observability" / "grafana-dashboard.json"
            ).read_text(encoding="utf-8")
        )
        assert len(dashboard["panels"]) >= 4

        alerts_text = (
            REPO_ROOT / "deploy" / "observability" / "prometheus-alerts.yaml"
        ).read_text(encoding="utf-8")
        assert _match_scalar(alerts_text, "kind") == "PrometheusRule"
        rule_names = set(re.findall(r"(?m)^\s*-\s*alert:\s*(\S+)\s*$", alerts_text))
        assert "ScaleKG2HopLatencyBudgetBreach" in rule_names
        assert "ScaleKG3HopLatencyBudgetBreach" in rule_names

    @pytest.mark.asyncio
    async def test_janusgraph_and_nebula_container_apps(self) -> None:
        jg = create_app("janusgraph")
        nb = create_app("nebula")
        assert isinstance(jg, JanusGraphContainerApp)
        assert isinstance(nb, NebulaContainerApp)

        st_jg, body_jg = await jg.handle("GET", "/health", {}, b"")
        assert st_jg == 200 and body_jg["engine"] == "janusgraph"

        st_nb, body_nb = await nb.handle("GET", "/health", {}, b"")
        assert st_nb == 200 and body_nb["engine"] == "nebulagraph"
