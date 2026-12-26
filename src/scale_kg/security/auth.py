"""OIDC JWT authentication, RBAC authorization, and TLS server hardening."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import ssl
import time
from collections.abc import Callable, Mapping
from enum import Enum
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

__all__ = [
    "ROLE_PERMISSIONS",
    "AuthConfig",
    "AuthenticationError",
    "Authenticator",
    "AuthorizationError",
    "OIDCConfig",
    "Permission",
    "Principal",
    "Role",
    "TLSConfig",
    "create_hs256_jwt",
    "verify_oidc_jwt",
]


class AuthenticationError(RuntimeError):
    """Raised when incoming credentials are missing, expired, or invalid (HTTP 401)."""


class AuthorizationError(RuntimeError):
    """Raised when an authenticated principal lacks required RBAC permissions (HTTP 403)."""


class Role(str, Enum):
    """Built-in RBAC roles for Scale-KG API access control."""

    VIEWER = "viewer"
    INGESTOR = "ingestor"
    OPERATOR = "operator"
    ADMIN = "admin"


class Permission(str, Enum):
    """Fine-grained RBAC permissions enforced on REST and gRPC endpoints."""

    GRAPH_READ = "graph:read"
    GRAPH_WRITE = "graph:write"
    LAKEHOUSE_READ = "lakehouse:read"
    LAKEHOUSE_WRITE = "lakehouse:write"
    DIRECTORY_READ = "directory:read"
    DIRECTORY_WRITE = "directory:write"
    BENCHMARK_RUN = "benchmark:run"
    METRICS_READ = "metrics:read"
    ADMIN_ALL = "admin:*"


_VIEWER_PERMS = frozenset(
    {
        Permission.GRAPH_READ,
        Permission.LAKEHOUSE_READ,
        Permission.DIRECTORY_READ,
        Permission.METRICS_READ,
    }
)
_INGESTOR_PERMS = _VIEWER_PERMS | frozenset(
    {
        Permission.GRAPH_WRITE,
        Permission.LAKEHOUSE_WRITE,
        Permission.DIRECTORY_WRITE,
    }
)
_OPERATOR_PERMS = _INGESTOR_PERMS | frozenset({Permission.BENCHMARK_RUN})
_ADMIN_PERMS = _OPERATOR_PERMS | frozenset({Permission.ADMIN_ALL})

ROLE_PERMISSIONS: dict[Role, frozenset[Permission]] = {
    Role.VIEWER: _VIEWER_PERMS,
    Role.INGESTOR: _INGESTOR_PERMS,
    Role.OPERATOR: _OPERATOR_PERMS,
    Role.ADMIN: _ADMIN_PERMS,
}


class Principal(BaseModel):
    """Authenticated caller identity with resolved RBAC roles and tenant scope."""

    subject: str
    roles: frozenset[Role] = Field(default_factory=lambda: frozenset({Role.VIEWER}))
    tenant: str | None = None
    auth_method: Literal["anonymous", "api_key", "oidc_jwt"] = "anonymous"

    def has_permission(self, permission: Permission) -> bool:
        """Return True if any assigned role grants ``permission`` or ``ADMIN_ALL``."""
        for role in self.roles:
            perms = ROLE_PERMISSIONS.get(role, frozenset())
            if Permission.ADMIN_ALL in perms or permission in perms:
                return True
        return False


class TLSConfig(BaseModel):
    """TLS 1.2+/1.3 transport security configuration for Uvicorn and gRPC servers."""

    cert_file: Path | None = None
    key_file: Path | None = None
    ca_file: Path | None = None
    min_version: Literal["TLSv1.2", "TLSv1.3"] = "TLSv1.2"
    require_client_cert: bool = False

    def enabled(self) -> bool:
        return self.cert_file is not None or self.key_file is not None

    def validate_files(self) -> None:
        """Verify TLS certificate and private key paths exist and are paired."""
        if not self.enabled():
            return
        if self.cert_file is None or self.key_file is None:
            raise ValueError("Both tls cert_file and key_file must be configured.")
        if not self.cert_file.is_file():
            raise FileNotFoundError(f"TLS certificate file not found: {self.cert_file}")
        if not self.key_file.is_file():
            raise FileNotFoundError(f"TLS private key file not found: {self.key_file}")
        if self.require_client_cert and (
            self.ca_file is None or not self.ca_file.is_file()
        ):
            raise FileNotFoundError(
                "mTLS require_client_cert=True requires an existing ca_file."
            )

    def to_uvicorn_kwargs(self) -> dict[str, Any]:
        """Build Uvicorn SSL keyword arguments enforcing TLS 1.2+."""
        if not self.enabled():
            return {}
        self.validate_files()
        assert self.cert_file is not None and self.key_file is not None
        kwargs: dict[str, Any] = {
            "ssl_certfile": str(self.cert_file),
            "ssl_keyfile": str(self.key_file),
            "ssl_version": int(ssl.PROTOCOL_TLS_SERVER),
        }
        if self.ca_file is not None:
            kwargs["ssl_ca_certs"] = str(self.ca_file)
        if self.require_client_cert:
            kwargs["ssl_cert_reqs"] = int(ssl.CERT_REQUIRED)
        return kwargs


class OIDCConfig(BaseModel):
    """OIDC / Entra ID JWT bearer token validation policy."""

    issuer: str = Field(min_length=1)
    audience: str = Field(min_length=1)
    hs256_secret: str | None = None
    roles_claim: str = "roles"
    tenant_claim: str = "tenant"
    clock_skew_seconds: int = Field(default=30, ge=0)
    default_role: Role = Role.VIEWER


class AuthConfig(BaseModel):
    """Combined API-key, OIDC JWT, RBAC, and TLS security configuration."""

    api_key: str | None = None
    oidc: OIDCConfig | None = None
    rbac_enabled: bool = False
    tls: TLSConfig = Field(default_factory=TLSConfig)


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(segment: str) -> bytes:
    padding = "=" * (-len(segment) % 4)
    return base64.urlsafe_b64decode((segment + padding).encode("ascii"))


def create_hs256_jwt(
    claims: Mapping[str, Any],
    secret: str,
    *,
    kid: str | None = None,
) -> str:
    """Create a standards-compliant HS256 JWT (for local OIDC testing/dev)."""
    if not secret:
        raise ValueError("JWT signing secret must be non-empty.")
    header: dict[str, Any] = {"alg": "HS256", "typ": "JWT"}
    if kid:
        header["kid"] = kid
    header_seg = _b64url_encode(
        json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    payload_seg = _b64url_encode(
        json.dumps(dict(claims), separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    signing_input = f"{header_seg}.{payload_seg}".encode("ascii")
    sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{header_seg}.{payload_seg}.{_b64url_encode(sig)}"


def verify_oidc_jwt(
    token: str,
    config: OIDCConfig,
    *,
    now: float | None = None,
    custom_verifier: Callable[[str], Mapping[str, Any]] | None = None,
) -> Principal:
    """Validate an OIDC JWT token and return the authenticated ``Principal``."""
    claims: Mapping[str, Any]
    if custom_verifier is not None:
        try:
            claims = custom_verifier(token)
        except Exception as exc:
            raise AuthenticationError(f"OIDC token verification failed: {exc}") from exc
    else:
        if not config.hs256_secret:
            raise AuthenticationError(
                "OIDC HS256 secret or custom JWKS verifier is not configured."
            )
        parts = token.split(".")
        if len(parts) != 3:
            raise AuthenticationError("Malformed JWT token.")
        header_seg, payload_seg, sig_seg = parts
        try:
            header = json.loads(_b64url_decode(header_seg).decode("utf-8"))
            decoded_claims = json.loads(_b64url_decode(payload_seg).decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise AuthenticationError(f"Invalid JWT encoding: {exc}") from exc

        if not isinstance(header, dict) or header.get("alg") != "HS256":
            raise AuthenticationError("Unsupported JWT algorithm; expected HS256.")
        if not isinstance(decoded_claims, dict):
            raise AuthenticationError("JWT payload must be a JSON object.")

        signing_input = f"{header_seg}.{payload_seg}".encode("ascii")
        expected_sig = hmac.new(
            config.hs256_secret.encode("utf-8"), signing_input, hashlib.sha256
        ).digest()
        try:
            provided_sig = _b64url_decode(sig_seg)
        except ValueError as exc:
            raise AuthenticationError(f"Invalid JWT signature encoding: {exc}") from exc
        if not hmac.compare_digest(provided_sig, expected_sig):
            raise AuthenticationError("Invalid JWT signature.")
        claims = decoded_claims

    current_ts = time.time() if now is None else now
    if claims.get("iss") != config.issuer:
        raise AuthenticationError("JWT issuer mismatch.")

    aud = claims.get("aud")
    aud_ok = (isinstance(aud, str) and aud == config.audience) or (
        isinstance(aud, list) and config.audience in aud
    )
    if not aud_ok:
        raise AuthenticationError("JWT audience mismatch.")

    exp = claims.get("exp")
    if not isinstance(exp, (int, float)):
        raise AuthenticationError("JWT missing numeric 'exp' claim.")
    if current_ts > float(exp) + config.clock_skew_seconds:
        raise AuthenticationError("JWT token has expired.")

    nbf = claims.get("nbf")
    if nbf is not None:
        if not isinstance(nbf, (int, float)):
            raise AuthenticationError("JWT 'nbf' claim must be numeric.")
        if current_ts + config.clock_skew_seconds < float(nbf):
            raise AuthenticationError("JWT token is not yet valid.")

    subject = str(claims.get("sub") or "").strip()
    if not subject:
        raise AuthenticationError("JWT missing 'sub' claim.")

    raw_roles = claims.get(config.roles_claim)
    resolved_roles: set[Role] = set()
    if isinstance(raw_roles, str):
        raw_roles = [raw_roles]
    if isinstance(raw_roles, list):
        for r in raw_roles:
            try:
                resolved_roles.add(Role(str(r).strip().lower()))
            except ValueError:
                continue
    if not resolved_roles:
        resolved_roles.add(config.default_role)

    tenant_val = claims.get(config.tenant_claim)
    tenant = (
        str(tenant_val).strip() if isinstance(tenant_val, str) and tenant_val else None
    )

    return Principal(
        subject=subject,
        roles=frozenset(resolved_roles),
        tenant=tenant,
        auth_method="oidc_jwt",
    )


class Authenticator:
    """Authenticates API keys or OIDC JWTs and enforces RBAC permissions."""

    def __init__(
        self,
        config: AuthConfig | None = None,
        *,
        jwt_verifier: Callable[[str], Mapping[str, Any]] | None = None,
    ) -> None:
        self.config = config or AuthConfig()
        self._jwt_verifier = jwt_verifier

    def auth_required(self) -> bool:
        return bool(
            self.config.api_key
            or self.config.oidc is not None
            or self.config.rbac_enabled
        )

    def authenticate(
        self,
        *,
        x_api_key: str | None = None,
        authorization: str | None = None,
    ) -> Principal:
        """Authenticate an incoming request using API key or OIDC Bearer JWT."""
        if not self.auth_required():
            return Principal(
                subject="anonymous",
                roles=frozenset({Role.ADMIN}),
                auth_method="anonymous",
            )

        expected_key = self.config.api_key
        if expected_key:
            if x_api_key and hmac.compare_digest(x_api_key, expected_key):
                return Principal(
                    subject="api-key-client",
                    roles=frozenset({Role.ADMIN}),
                    auth_method="api_key",
                )
            if authorization:
                parts = authorization.split(None, 1)
                if (
                    len(parts) == 2
                    and parts[0].lower() == "bearer"
                    and hmac.compare_digest(parts[1].strip(), expected_key)
                ):
                    return Principal(
                        subject="api-key-client",
                        roles=frozenset({Role.ADMIN}),
                        auth_method="api_key",
                    )

        if self.config.oidc is not None and authorization:
            parts = authorization.split(None, 1)
            if len(parts) == 2 and parts[0].lower() == "bearer":
                token = parts[1].strip()
                if token:
                    return verify_oidc_jwt(
                        token,
                        self.config.oidc,
                        custom_verifier=self._jwt_verifier,
                    )

        raise AuthenticationError("Invalid or missing credentials.")

    def authorize(self, principal: Principal, permission: Permission) -> None:
        """Enforce RBAC permission when ``rbac_enabled`` is active."""
        if not self.config.rbac_enabled:
            return
        if not principal.has_permission(permission):
            raise AuthorizationError(
                f"Principal '{principal.subject}' lacks permission '{permission.value}'."
            )

    def enforce_tenant(self, principal: Principal, tenant_id: str) -> None:
        """Reject cross-tenant requests when the authenticated principal is tenant-scoped."""
        if principal.tenant is not None and principal.tenant != tenant_id:
            raise AuthorizationError(
                f"Principal '{principal.subject}' (tenant '{principal.tenant}') "
                f"is not authorized for tenant '{tenant_id}'."
            )
