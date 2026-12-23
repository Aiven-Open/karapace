"""
Copyright (c) 2026 Aiven Ltd
See LICENSE for details
"""

from collections.abc import Iterator
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
from karapace.api.middlewares import _docs_paths, _initial_load_exempt_paths, setup_middlewares
from karapace.core.auth import AuthenticationError
from karapace.core.config import Config
from prometheus_client import REGISTRY
from types import SimpleNamespace
from unittest.mock import patch

import pytest


@pytest.fixture(autouse=True)
def _clean_prometheus_registry() -> Iterator[None]:
    # Unregister only the collectors this test added. Collectors registered at import time stay
    # available to other tests that run in the same xdist worker.
    collectors_before = set(REGISTRY._collector_to_names)
    yield
    for collector in set(REGISTRY._collector_to_names) - collectors_before:
        REGISTRY.unregister(collector)


def _oidc_config(**overrides) -> Config:
    """Build a Config with the OIDC fields the middleware constructor needs."""
    base: dict = {
        "sasl_oauthbearer_jwks_endpoint_url": "https://oidc.test/realms/r/protocol/openid-connect/certs",
        "sasl_oauthbearer_expected_issuer": "https://oidc.test/realms/r",
        "sasl_oauthbearer_expected_audience": "audience",
        "sasl_oauthbearer_sub_claim_name": "sub",
        "sasl_oauthbearer_roles_claim_path": "realm_access.roles",
    }
    base.update(overrides)
    return Config(**base)


def _build_app(config: Config) -> FastAPI:
    app = FastAPI()

    @app.get("/subjects")
    async def subjects(request: Request) -> dict:
        request.state.schema_response_content_type = "application/vnd.schemaregistry.v1+json"
        return {"ok": True}

    @app.get("/_health")
    async def health() -> dict:
        return {"status": "ok"}

    setup_middlewares(app, config)
    app.state.schema_reader = SimpleNamespace(initial_load_completed=True)
    return app


def _client(config: Config) -> TestClient:
    return TestClient(_build_app(config), raise_server_exceptions=False)


# ---- Skip paths (docs, health/metrics) ----


def test_docs_path_bypasses_auth() -> None:
    config = _oidc_config(sasl_oauthbearer_authentication_enabled=True, sasl_oauthbearer_authorization_enabled=True)

    response = _client(config).get("/docs")

    # FastAPI serves docs HTML; what matters is we didn't get 401 from the middleware.
    assert response.status_code != 401


def test_skip_auth_path_bypasses_bearer_check() -> None:
    config = _oidc_config(
        sasl_oauthbearer_authentication_enabled=True,
        sasl_oauthbearer_authorization_enabled=True,
        sasl_oauthbearer_skip_auth_paths=["/_health", "/metrics"],
    )

    response = _client(config).get("/_health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


# ---- Authorization disabled: middleware shouldn't require token ----


def test_auth_disabled_allows_requests_without_token() -> None:
    config = Config(sasl_oauthbearer_authorization_enabled=False)

    response = _client(config).get("/subjects")

    assert response.status_code == 200


# ---- Authorization enabled: missing / malformed Bearer header ----


def test_missing_authorization_header_returns_401() -> None:
    config = _oidc_config(sasl_oauthbearer_authentication_enabled=True, sasl_oauthbearer_authorization_enabled=True)

    response = _client(config).get("/subjects")

    assert response.status_code == 401
    body = response.json()
    assert body["error"] == "Unauthorized"
    assert "Missing or invalid" in body["reason"]


def test_non_bearer_authorization_returns_401() -> None:
    config = _oidc_config(sasl_oauthbearer_authentication_enabled=True, sasl_oauthbearer_authorization_enabled=True)

    response = _client(config).get("/subjects", headers={"Authorization": "Basic abc"})

    assert response.status_code == 401


# ---- Scheme dispatch: Basic coexists with OIDC when an authfile is configured ----


def test_basic_scheme_deferred_to_basic_auth_when_authfile_set() -> None:
    config = _oidc_config(sasl_oauthbearer_authentication_enabled=True, registry_authfile="authfile.json")

    # A Basic request must not be 401'd by the OIDC middleware; it is deferred to the basic-auth
    # dependency (here the bare stub route just runs).
    response = _client(config).get("/subjects", headers={"Authorization": "Basic abc"})

    assert response.status_code == 200


def test_basic_scheme_rejected_when_no_authfile() -> None:
    config = _oidc_config(sasl_oauthbearer_authentication_enabled=True)

    response = _client(config).get("/subjects", headers={"Authorization": "Basic abc"})

    assert response.status_code == 401


def test_bearer_stamps_oidc_authenticated_state() -> None:
    config = _oidc_config(sasl_oauthbearer_authentication_enabled=True, registry_authfile="authfile.json")
    app = FastAPI()

    @app.get("/whoami")
    async def whoami(request: Request) -> dict:
        return {
            "oidc_authenticated": getattr(request.state, "oidc_authenticated", False),
            "user": getattr(request.state, "user", None),
        }

    setup_middlewares(app, config)
    app.state.schema_reader = SimpleNamespace(initial_load_completed=True)
    client = TestClient(app, raise_server_exceptions=False)

    with patch("karapace.api.middlewares.OIDCTokenValidator.validate_jwt", return_value={"sub": "u1"}):
        response = client.get("/whoami", headers={"Authorization": "Bearer good-token"})

    assert response.status_code == 200
    assert response.json() == {"oidc_authenticated": True, "user": "u1"}


def test_scheme_matching_is_case_insensitive_for_bearer() -> None:
    config = _oidc_config(sasl_oauthbearer_authentication_enabled=True)

    with patch("karapace.api.middlewares.OIDCTokenValidator.validate_jwt", return_value={"sub": "u1"}):
        response = _client(config).get("/subjects", headers={"Authorization": "bearer good-token"})

    assert response.status_code == 200


def test_scheme_matching_is_case_insensitive_for_basic() -> None:
    config = _oidc_config(sasl_oauthbearer_authentication_enabled=True, registry_authfile="authfile.json")

    response = _client(config).get("/subjects", headers={"Authorization": "basic abc"})

    assert response.status_code == 200


# ---- Authorization enabled: JWT validation outcomes ----


def test_valid_bearer_token_passes_and_sets_content_type() -> None:
    config = _oidc_config(sasl_oauthbearer_authentication_enabled=True, sasl_oauthbearer_authorization_enabled=True)

    with (
        patch("karapace.api.middlewares.OIDCTokenValidator.validate_jwt", return_value={"sub": "u1"}),
        patch("karapace.api.middlewares.OIDCTokenValidator.authorize_request", return_value=True),
    ):
        response = _client(config).get("/subjects", headers={"Authorization": "Bearer good-token"})

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/vnd.schemaregistry.v1+json")


def test_invalid_jwt_returns_401() -> None:
    config = _oidc_config(sasl_oauthbearer_authentication_enabled=True, sasl_oauthbearer_authorization_enabled=True)

    with patch(
        "karapace.api.middlewares.OIDCTokenValidator.validate_jwt",
        side_effect=AuthenticationError("bad token"),
    ):
        response = _client(config).get("/subjects", headers={"Authorization": "Bearer bad-token"})

    assert response.status_code == 401
    assert response.json()["reason"] == "Invalid token/payload"


def test_authorization_failure_returns_role_error() -> None:
    config = _oidc_config(sasl_oauthbearer_authentication_enabled=True, sasl_oauthbearer_authorization_enabled=True)

    with (
        patch("karapace.api.middlewares.OIDCTokenValidator.validate_jwt", return_value={"sub": "u1"}),
        patch(
            "karapace.api.middlewares.OIDCTokenValidator.authorize_request",
            side_effect=HTTPException(status_code=403, detail="Insufficient roles"),
        ),
    ):
        response = _client(config).get("/subjects", headers={"Authorization": "Bearer good-token"})

    assert response.status_code == 403
    body = response.json()
    assert body["error"] == "Authorization error"
    assert body["reason"] == "Insufficient roles"


# ---- Content-Type override when no request.state attr is set ----


def test_content_type_override_not_set_when_absent() -> None:
    config = Config()
    app = FastAPI()

    @app.get("/no-override")
    async def no_override() -> dict:
        return {"hello": "world"}

    setup_middlewares(app, config)
    app.state.schema_reader = SimpleNamespace(initial_load_completed=True)
    client = TestClient(app, raise_server_exceptions=False)

    response = client.get("/no-override")

    assert response.status_code == 200
    # Default JSON content type, not forced to schema-registry type
    assert "vnd.schemaregistry" not in response.headers["content-type"]


# ---- Karapace counter ----


def test_karapace_requests_counter_increments() -> None:
    config = Config()
    client = _client(config)

    client.get("/subjects")
    client.get("/subjects")

    response = client.get("/metrics")

    assert response.status_code == 200
    assert 'karapace_http_requests_total{method="GET",path="/subjects",status="200"}' in response.text


# ---- Initial load gate ----


def _build_loading_app(config: Config, schema_reader: SimpleNamespace | None) -> FastAPI:
    app = FastAPI()

    @app.get("/")
    async def root() -> dict:
        return {}

    @app.get("/_health")
    async def health() -> dict:
        return {"status": "ok"}

    @app.get("/master_available")
    async def master_available() -> dict:
        return {"master_available": False}

    @app.get("/subjects/{subject}/versions/latest")
    async def latest(subject: str) -> dict:
        return {"subject": subject, "version": 1}

    @app.post("/subjects/{subject}")
    async def lookup(subject: str) -> dict:
        return {"subject": subject}

    setup_middlewares(app, config)
    if schema_reader is not None:
        app.state.schema_reader = schema_reader
    return app


@pytest.mark.parametrize(
    "method,path",
    [
        ("get", "/subjects/orders-value/versions/latest"),
        ("post", "/subjects/orders-value"),
    ],
)
def test_initial_load_gate_rejects_schema_requests_while_loading(method: str, path: str) -> None:
    app = _build_loading_app(Config(), SimpleNamespace(initial_load_completed=False))
    client = TestClient(app, raise_server_exceptions=False)

    response = client.request(method, path)

    assert response.status_code == 503
    assert response.headers["Retry-After"] == "1"
    assert response.json() == {"error_code": 50301, "message": "Schema Registry is loading schemas, retry later."}


def test_initial_load_gate_rejects_requests_before_lifespan_sets_reader() -> None:
    app = _build_loading_app(Config(), schema_reader=None)
    client = TestClient(app, raise_server_exceptions=False)

    response = client.get("/subjects/orders-value/versions/latest")

    assert response.status_code == 503


@pytest.mark.parametrize(
    "path", ["/", "/_health", "/_health/", "/master_available", "/master_available/", "/metrics", "/openapi.json"]
)
def test_initial_load_gate_serves_exempt_paths_while_loading(path: str) -> None:
    app = _build_loading_app(Config(), SimpleNamespace(initial_load_completed=False))
    client = TestClient(app, raise_server_exceptions=False)

    response = client.get(path)

    assert response.status_code == 200


def test_initial_load_gate_rejects_schema_request_with_trailing_slash_while_loading() -> None:
    app = _build_loading_app(Config(), SimpleNamespace(initial_load_completed=False))
    client = TestClient(app, raise_server_exceptions=False)

    response = client.get("/subjects/orders-value/versions/latest/", follow_redirects=False)

    assert response.status_code == 503


def test_initial_load_exempt_paths_for_default_app() -> None:
    # Every route of the exempt routers answers while the schemas are loading. Update this set
    # only after checking that a new route there does not read the in-memory schema database.
    assert _initial_load_exempt_paths(_docs_paths(FastAPI())) == {
        "/",
        "/_health",
        "/master_available",
        "/metrics",
        "/docs",
        "/docs/oauth2-redirect",
        "/redoc",
        "/openapi.json",
    }


def test_docs_paths_skip_pages_the_app_does_not_serve() -> None:
    assert _docs_paths(FastAPI(docs_url=None)) == {"/openapi.json", "/redoc"}
    assert _docs_paths(FastAPI(openapi_url=None)) == set()


def test_initial_load_gate_exempts_docs_urls_set_on_the_app() -> None:
    app = FastAPI(docs_url="/swagger")
    setup_middlewares(app, Config())
    app.state.schema_reader = SimpleNamespace(initial_load_completed=False)
    client = TestClient(app, raise_server_exceptions=False)

    assert client.get("/swagger").status_code == 200
    assert client.get("/docs").status_code == 503


def test_initial_load_gate_serves_requests_after_load() -> None:
    schema_reader = SimpleNamespace(initial_load_completed=False)
    app = _build_loading_app(Config(), schema_reader)
    client = TestClient(app, raise_server_exceptions=False)
    assert client.get("/subjects/orders-value/versions/latest").status_code == 503

    schema_reader.initial_load_completed = True
    response = client.get("/subjects/orders-value/versions/latest")

    assert response.status_code == 200
    assert response.json() == {"subject": "orders-value", "version": 1}


def test_initial_load_gate_runs_after_authentication() -> None:
    config = _oidc_config(sasl_oauthbearer_authentication_enabled=True)
    app = _build_loading_app(config, SimpleNamespace(initial_load_completed=False))
    client = TestClient(app, raise_server_exceptions=False)

    response = client.get("/subjects/orders-value/versions/latest")

    assert response.status_code == 401


def test_initial_load_gate_rejections_are_counted() -> None:
    app = _build_loading_app(Config(), SimpleNamespace(initial_load_completed=False))
    client = TestClient(app, raise_server_exceptions=False)

    client.get("/subjects/orders-value/versions/latest")
    response = client.get("/metrics")

    assert any(
        line.startswith("karapace_http_requests_total{") and 'status="503"' in line for line in response.text.splitlines()
    )
