"""Validation tests for E5.3 Docker Compose profiles, K8s/Helm charts, and dashboards."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from scale_kg.adapters import (
    JanusGraphContainerApp,
    NebulaContainerApp,
    create_app,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


class TestDeploymentArtifacts:
    def test_docker_compose_exposes_all_six_isolated_profiles(self) -> None:
        compose = yaml.safe_load(
            (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        )
        services: dict[str, Any] = compose["services"]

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
            assert profile in services[svc_name]["profiles"]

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
        chart = yaml.safe_load((helm_dir / "Chart.yaml").read_text(encoding="utf-8"))
        values = yaml.safe_load((helm_dir / "values.yaml").read_text(encoding="utf-8"))

        assert chart["name"] == "scale-kg"
        assert values["hugegraph"]["pd"]["replicas"] >= 3
        assert values["hugegraph"]["hstore"]["replicas"] >= 3
        assert values["hugegraph"]["hstore"]["raftReplicationFactor"] == 3
        assert values["snapshots"]["enabled"] is True
        assert values["security"]["tls"]["enabled"] is True
        assert values["security"]["oidc"]["enabled"] is True
        assert values["security"]["rbac"]["enabled"] is True
        assert values["observability"]["prometheus"]["serviceMonitorEnabled"] is True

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
        docs = [
            doc
            for doc in yaml.safe_load_all(manifest_path.read_text(encoding="utf-8"))
            if doc
        ]
        by_kind_name = {(d["kind"], d["metadata"]["name"]): d for d in docs}

        pd = by_kind_name[("StatefulSet", "scale-kg-hugegraph-pd")]
        hstore = by_kind_name[("StatefulSet", "scale-kg-hugegraph-hstore")]
        assert pd["spec"]["replicas"] == 3
        assert hstore["spec"]["replicas"] == 3
        anti_affinity = hstore["spec"]["template"]["spec"]["affinity"][
            "podAntiAffinity"
        ]
        assert (
            anti_affinity["requiredDuringSchedulingIgnoredDuringExecution"][0][
                "topologyKey"
            ]
            == "topology.kubernetes.io/zone"
        )
        env_map = {
            e["name"]: e["value"]
            for e in hstore["spec"]["template"]["spec"]["containers"][0]["env"]
        }
        assert env_map["RAFT_REPLICATION_FACTOR"] == "3"

        assert ("Deployment", "scale-kg-api") in by_kind_name
        assert ("HorizontalPodAutoscaler", "scale-kg-api") in by_kind_name
        cron = by_kind_name[("CronJob", "scale-kg-snapshot")]
        assert cron["spec"]["schedule"] == "0 2 * * *"

    def test_observability_dashboard_and_alert_rules_valid(self) -> None:
        dashboard = json.loads(
            (
                REPO_ROOT / "deploy" / "observability" / "grafana-dashboard.json"
            ).read_text(encoding="utf-8")
        )
        assert len(dashboard["panels"]) >= 4

        alerts = yaml.safe_load(
            (
                REPO_ROOT / "deploy" / "observability" / "prometheus-alerts.yaml"
            ).read_text(encoding="utf-8")
        )
        assert alerts["kind"] == "PrometheusRule"
        rule_names = {r["alert"] for r in alerts["spec"]["groups"][0]["rules"]}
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
