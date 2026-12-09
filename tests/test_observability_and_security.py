"""Tests for E5.3 observability (OTel/Prometheus/Langfuse) and security (OIDC/RBAC/TLS)."""

from __future__ import annotations

import time
from pathlib import Path

import httpx
import pytest

from scale_kg.api import GRPC_SERVICE_NAME, create_app
from scale_kg.observability import (
    PROMETHEUS_CONTENT_TYPE,
    ScaleKGTelemetry,
    TelemetryConfig,
)
from scale_kg.security import (
    AuthConfig,
    AuthenticationError,
    OIDCConfig,
    Role,
    TLSConfig,
    create_hs256_jwt,
    verify_oidc_jwt,
)

_SECRET = "unit-test-oidc-hs256-secret-key"


def _client_for(app: object) -> httpx.AsyncClient:
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    return httpx.AsyncClient(transport=transport, base_url="http://testserver")


def _make_token(
    *,
    sub: str = "user-123",
    roles: list[str] | None = None,
    iss: str = "https://idp.example.com",
    aud: str = "api://scale-kg",
    exp_offset: int = 300,
) -> str:
    now = int(time.time())
    return create_hs256_jwt(
        {
            "sub": sub,
            "iss": iss,
            "aud": aud,
            "iat": now,
            "nbf": now - 5,
            "exp": now + exp_offset,
            "roles": roles or ["viewer"],
            "tenant": "acme",
        },
        _SECRET,
    )


@pytest.mark.asyncio
class TestObservability:
    async def test_prometheus_metrics_spans_and_langfuse_traces(
        self, tmp_path: Path
    ) -> None:
        flushed_payloads: list[dict[str, object]] = []

        def _langfuse_handler(request: httpx.Request) -> httpx.Response:
            flushed_payloads.append({"url": str(request.url), "body": request.content})
            return httpx.Response(207, json={"successes": [{"id": "ok"}]})

        telemetry = ScaleKGTelemetry(
            TelemetryConfig(
                service_name="scale-kg-test",
                langfuse_host="https://langfuse.internal",
                langfuse_public_key="pk-test",
                langfuse_secret_key="sk-test",
                slow_query_threshold_ms=0.0001,
            )
        )
        app = create_app(
            backend="in_memory",
            warehouse_dir=tmp_path / "wh",
            telemetry=telemetry,
            embedder=lambda _q: [1.0, 0.0],
        )

        async with _client_for(app) as client:
            ingest_resp = await client.post(
                "/v1/ingest",
                json={
                    "nodes": [
                        {
                            "id": "customer:org:acme",
                            "domain": "customer",
                            "entity_type": "Organization",
                        },
                        {
                            "id": "knowledge:doc:runbook",
                            "domain": "knowledge",
                            "entity_type": "Document",
                            "lakehouse_ref": "s3://lh/knowledge/runbook.parquet",
                        },
                    ],
                    "edges": [
                        {
                            "source_id": "customer:org:acme",
                            "target_id": "knowledge:doc:runbook",
                            "edge_type": "AUTHORED",
                            "domain": "customer",
                            "target_domain": "knowledge",
                        }
                    ],
                    "documents": [
                        {
                            "lakehouse_ref": "s3://lh/knowledge/runbook.parquet",
                            "entity_id": "knowledge:doc:runbook",
                            "domain": "knowledge",
                            "title": "HA Runbook",
                            "content": "Multi-AZ Raft recovery runbook.",
                        }
                    ],
                    "embeddings": {"customer:org:acme": [1.0, 0.0]},
                },
            )
            assert ingest_resp.status_code == 200

            trav_resp = await client.post(
                "/v1/traverse",
                json={"seed_ids": ["customer:org:acme"], "max_depth": 1},
            )
            assert trav_resp.status_code == 200

            rag_resp = await client.post(
                "/v1/hybrid-retrieve",
                json={
                    "query_text": "HA runbook",
                    "seed_k": 1,
                    "top_n": 2,
                    "max_depth": 1,
                },
            )
            assert rag_resp.status_code == 200

            # Trigger guardrail violation metric
            bad_resp = await client.post(
                "/v1/ingest",
                json={
                    "nodes": [
                        {
                            "id": "knowledge:doc:bad",
                            "domain": "knowledge",
                            "entity_type": "Document",
                            "routing_props": {"raw_text": "forbidden"},
                        }
                    ]
                },
            )
            assert bad_resp.status_code == 422

            metrics_resp = await client.get("/metrics")
            assert metrics_resp.status_code == 200
            assert (
                PROMETHEUS_CONTENT_TYPE.split(";")[0]
                in metrics_resp.headers["content-type"]
            )
            body = metrics_resp.text
            assert "scale_kg_http_requests_total" in body
            assert "scale_kg_traversal_requests_total" in body
            assert "scale_kg_traversal_duration_seconds_bucket" in body
            assert "scale_kg_hybrid_rag_duration_seconds_bucket" in body
            assert "scale_kg_ingest_nodes_total 2" in body
            assert "scale_kg_ingest_edges_total 1" in body
            assert "scale_kg_guardrail_violations_total" in body

        assert len(telemetry.spans) >= 3
        assert len(telemetry.slow_queries) >= 1
        assert len(telemetry.langfuse_traces) == 1
        trace = telemetry.langfuse_traces[0]
        assert "s3://lh/knowledge/runbook.parquet" in trace.citation_refs

        flushed = await telemetry.flush_langfuse(
            transport=httpx.MockTransport(_langfuse_handler)
        )
        assert flushed == 1
        assert len(flushed_payloads) == 1


class TestOIDCRBACAndTLS:
    def test_oidc_jwt_validation_rules(self) -> None:
        cfg = OIDCConfig(
            issuer="https://idp.example.com",
            audience="api://scale-kg",
            hs256_secret=_SECRET,
        )
        principal = verify_oidc_jwt(_make_token(roles=["ingestor"]), cfg)
        assert principal.subject == "user-123"
        assert Role.INGESTOR in principal.roles
        assert principal.tenant == "acme"

        with pytest.raises(AuthenticationError, match="expired"):
            verify_oidc_jwt(_make_token(exp_offset=-120), cfg)

        with pytest.raises(AuthenticationError, match="issuer"):
            verify_oidc_jwt(_make_token(iss="https://evil.example.com"), cfg)

        with pytest.raises(AuthenticationError, match="audience"):
            verify_oidc_jwt(_make_token(aud="api://other"), cfg)

        with pytest.raises(AuthenticationError, match="signature"):
            verify_oidc_jwt(_make_token() + "tamper", cfg)

    @pytest.mark.asyncio
    async def test_rbac_enforced_on_rest_and_grpc(self, tmp_path: Path) -> None:
        auth_cfg = AuthConfig(
            oidc=OIDCConfig(
                issuer="https://idp.example.com",
                audience="api://scale-kg",
                hs256_secret=_SECRET,
            ),
            rbac_enabled=True,
        )
        app = create_app(
            backend="in_memory",
            warehouse_dir=tmp_path / "rbac",
            auth_config=auth_cfg,
        )

        viewer_hdr = {"Authorization": f"Bearer {_make_token(roles=['viewer'])}"}
        ingestor_hdr = {"Authorization": f"Bearer {_make_token(roles=['ingestor'])}"}
        operator_hdr = {"Authorization": f"Bearer {_make_token(roles=['operator'])}"}

        async with _client_for(app) as client:
            # Missing credentials -> 401
            assert (await client.get("/v1/stats")).status_code == 401
            assert (await client.get("/metrics")).status_code == 401

            # Health remains open for K8s probes
            assert (await client.get("/v1/health")).status_code == 200

            # Viewer can read stats & metrics, but is forbidden (403) from ingesting
            assert (
                await client.get("/v1/stats", headers=viewer_hdr)
            ).status_code == 200
            assert (await client.get("/metrics", headers=viewer_hdr)).status_code == 200
            assert (
                await client.post("/v1/ingest", json={"nodes": []}, headers=viewer_hdr)
            ).status_code == 403

            # gRPC bridge enforces same RBAC -> 403 PERMISSION_DENIED
            grpc_denied = await client.post(
                f"/{GRPC_SERVICE_NAME}/Ingest",
                json={"nodes": []},
                headers=viewer_hdr,
            )
            assert grpc_denied.status_code == 403
            assert grpc_denied.json()["grpc_code"] == "PERMISSION_DENIED"

            # Ingestor can ingest, but cannot run benchmarks (403)
            assert (
                await client.post(
                    "/v1/ingest", json={"nodes": []}, headers=ingestor_hdr
                )
            ).status_code == 200
            assert (
                await client.post(
                    "/v1/benchmark/run",
                    json={"preset": "micro", "adapters": ["in_memory"]},
                    headers=ingestor_hdr,
                )
            ).status_code == 403

            # Operator can run benchmarks
            bench_ok = await client.post(
                "/v1/benchmark/run",
                json={
                    "preset": "micro",
                    "adapters": ["in_memory"],
                    "run_golden_parity": False,
                    "generate_adr": False,
                },
                headers=operator_hdr,
            )
            assert bench_ok.status_code == 200

    def test_tls_config_validation_and_uvicorn_kwargs(self, tmp_path: Path) -> None:
        cert = tmp_path / "tls.crt"
        key = tmp_path / "tls.key"
        ca = tmp_path / "ca.crt"
        cert.write_text("dummy-cert", encoding="utf-8")
        key.write_text("dummy-key", encoding="utf-8")
        ca.write_text("dummy-ca", encoding="utf-8")

        tls = TLSConfig(
            cert_file=cert, key_file=key, ca_file=ca, require_client_cert=True
        )
        kwargs = tls.to_uvicorn_kwargs()
        assert kwargs["ssl_certfile"] == str(cert)
        assert kwargs["ssl_keyfile"] == str(key)
        assert kwargs["ssl_ca_certs"] == str(ca)
        assert "ssl_cert_reqs" in kwargs

        with pytest.raises(ValueError, match="Both tls cert_file and key_file"):
            TLSConfig(cert_file=cert).validate_files()

        with pytest.raises(FileNotFoundError):
            TLSConfig(cert_file=tmp_path / "missing.crt", key_file=key).validate_files()
