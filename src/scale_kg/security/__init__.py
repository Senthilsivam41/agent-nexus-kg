"""Security primitives: OIDC JWT auth, RBAC authorization, and TLS config."""

from scale_kg.security.auth import (
    ROLE_PERMISSIONS,
    AuthConfig,
    AuthenticationError,
    Authenticator,
    AuthorizationError,
    OIDCConfig,
    Permission,
    Principal,
    Role,
    TLSConfig,
    create_hs256_jwt,
    verify_oidc_jwt,
)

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
