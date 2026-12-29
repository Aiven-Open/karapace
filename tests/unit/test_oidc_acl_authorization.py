"""
OIDC authentication with authfile ACL authorization (sasl_oauthbearer_authorization_source=acl).

Copyright (c) 2026 Aiven Ltd
See LICENSE for details
"""

from __future__ import annotations

import logging
import re
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
from pydantic import ValidationError

from karapace.api import middlewares as middlewares_mod
from karapace.api.oidc.validator import OIDCTokenValidator
from karapace.api.user import get_current_user
from karapace.core.auth import ACLAuthorizer, ACLEntry, Operation, User
from karapace.core.config import Config, OIDCAuthorizationSource

_JWKS_URL = "https://oidcprovider/realms/testrealm/protocol/openid-connect/certs"


def _config(**overrides) -> Config:
    base: dict = {
        "sasl_oauthbearer_jwks_endpoint_url": _JWKS_URL,
        "sasl_oauthbearer_authentication_enabled": True,
        "sasl_oauthbearer_authorization_enabled": True,
        "sasl_oauthbearer_authorization_source": "acl",
        "registry_authfile": "/nonexistent/authfile.json",
    }
    base.update(overrides)
    return Config(**base)


@pytest.fixture(autouse=True)
def _clean_prometheus_registry():
    from prometheus_client import REGISTRY

    yield
    for collector in list(REGISTRY._names_to_collectors.values()):
        try:
            REGISTRY.unregister(collector)
        except Exception:
            pass


@pytest.fixture
def _no_jwks(monkeypatch):
    monkeypatch.setattr("karapace.api.oidc.validator.PyJWKClient", lambda *a, **kw: MagicMock())


# --- Config -------------------------------------------------------------------


def test_default_source_is_token_roles():
    assert Config().sasl_oauthbearer_authorization_source == OIDCAuthorizationSource.TOKEN_ROLES


def test_acl_source_accepted_when_fully_configured():
    assert _config().sasl_oauthbearer_authorization_source == OIDCAuthorizationSource.ACL


@pytest.mark.parametrize("value", ["ACL", " Acl ", OIDCAuthorizationSource.ACL])
def test_acl_source_is_case_insensitive(value):
    assert _config(sasl_oauthbearer_authorization_source=value).sasl_oauthbearer_authorization_source == (
        OIDCAuthorizationSource.ACL
    )


def test_unknown_source_rejected():
    with pytest.raises(ValidationError):
        _config(sasl_oauthbearer_authorization_source="roles")


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param(
            {"sasl_oauthbearer_authorization_enabled": False, "sasl_oauthbearer_authentication_enabled": True},
            id="authz-disabled",
        ),
        pytest.param({"registry_authfile": None}, id="no-authfile"),
        pytest.param({"sasl_oauthbearer_sub_claim_name": None}, id="no-sub-claim"),
        pytest.param({"sasl_oauthbearer_sub_claim_name": ""}, id="empty-sub-claim"),
    ],
)
def test_acl_source_fails_closed_when_misconfigured(overrides):
    with pytest.raises(ValidationError, match="sasl_oauthbearer_authorization_source=acl"):
        _config(**overrides)


def test_token_roles_source_does_not_require_authfile():
    config = _config(
        sasl_oauthbearer_authorization_source="token_roles",
        registry_authfile=None,
        sasl_oauthbearer_roles_claim_path="realm_access.roles",
    )
    assert config.sasl_oauthbearer_authorization_source == OIDCAuthorizationSource.TOKEN_ROLES


# --- Validator ----------------------------------------------------------------


def test_validator_acl_mode_does_not_require_roles_config(_no_jwks):
    validator = OIDCTokenValidator(app=MagicMock(), config=_config(sasl_oauthbearer_method_roles={}))
    assert validator.uses_acl_authorization is True


def test_validator_acl_mode_ignores_token_roles(_no_jwks):
    validator = OIDCTokenValidator(app=MagicMock(), config=_config())
    # No roles at all in the payload: the token-role check must not deny.
    assert validator.authorize_request({"sub": "svc"}, "DELETE") is True


def test_validator_token_roles_mode_unchanged(_no_jwks):
    config = _config(sasl_oauthbearer_authorization_source="token_roles", sasl_oauthbearer_roles_claim_path="roles")
    validator = OIDCTokenValidator(app=MagicMock(), config=config)
    assert validator.uses_acl_authorization is False
    with pytest.raises(HTTPException) as exc:
        validator.authorize_request({"sub": "svc", "roles": []}, "GET")
    assert exc.value.status_code == 403


# --- Middleware + get_current_user + ACL --------------------------------------

_ACL = ACLAuthorizer(
    permissions=[
        ACLEntry("orders-service", Operation.Write, re.compile("Subject:orders-.*")),
        ACLEntry("reader", Operation.Read, re.compile("Subject:.*")),
    ]
)


def _client(monkeypatch, config: Config, payload: dict) -> TestClient:
    monkeypatch.setattr("karapace.api.oidc.validator.PyJWKClient", lambda *a, **kw: MagicMock())
    monkeypatch.setattr(OIDCTokenValidator, "validate_jwt", lambda self, token: payload)

    app = FastAPI()

    async def _check(request: Request, operation: Operation, subject: str) -> dict:
        user = await get_current_user(request, None, authorizer=_ACL)
        if not _ACL.check_authorization(user, operation, f"Subject:{subject}"):
            raise HTTPException(status_code=403, detail="Forbidden")
        return {"user": user.username if user else None}

    @app.get("/subjects/{subject}")
    async def read(request: Request, subject: str):
        return await _check(request, Operation.Read, subject)

    @app.post("/subjects/{subject}")
    async def write(request: Request, subject: str):
        return await _check(request, Operation.Write, subject)

    middlewares_mod.setup_middlewares(app=app, config=config)
    app.state.schema_reader = SimpleNamespace(initial_load_completed=True)
    return TestClient(app, raise_server_exceptions=False)


_BEARER = {"Authorization": "Bearer good.token"}


@pytest.mark.parametrize(
    "method,subject,expected",
    [
        ("get", "orders-v1", 200),
        ("post", "orders-v1", 200),
        ("get", "payments", 403),
        ("post", "payments", 403),
    ],
)
def test_acl_mode_enforces_authfile_permissions(monkeypatch, method, subject, expected):
    client = _client(monkeypatch, _config(), {"sub": "orders-service"})
    r = getattr(client, method)(f"/subjects/{subject}", headers=_BEARER)
    assert r.status_code == expected
    if expected == 200:
        assert r.json() == {"user": "orders-service"}


def test_acl_mode_read_only_identity_cannot_write(monkeypatch):
    client = _client(monkeypatch, _config(), {"sub": "reader"})
    assert client.get("/subjects/anything", headers=_BEARER).status_code == 200
    assert client.post("/subjects/anything", headers=_BEARER).status_code == 403


def test_acl_mode_identity_without_acl_is_denied(monkeypatch):
    client = _client(monkeypatch, _config(), {"sub": "unknown-service"})
    assert client.get("/subjects/orders-v1", headers=_BEARER).status_code == 403


def test_acl_mode_ignores_token_roles(monkeypatch):
    payload = {"sub": "unknown-service", "realm_access": {"roles": ["karapace.schema:read", "karapace.schema:write"]}}
    client = _client(monkeypatch, _config(sasl_oauthbearer_roles_claim_path="realm_access.roles"), payload)
    assert client.get("/subjects/orders-v1", headers=_BEARER).status_code == 403


def test_acl_mode_uses_configured_sub_claim(monkeypatch):
    payload = {"sub": "5f1c-uuid", "azp": "orders-service"}
    client = _client(monkeypatch, _config(sasl_oauthbearer_sub_claim_name="azp"), payload)
    r = client.get("/subjects/orders-v1", headers=_BEARER)
    assert r.status_code == 200
    assert r.json() == {"user": "orders-service"}


@pytest.mark.parametrize("principal", [None, "", 123, ["orders-service"]])
def test_acl_mode_non_string_or_missing_principal_is_denied(monkeypatch, principal):
    client = _client(monkeypatch, _config(), {"sub": principal})
    assert client.get("/subjects/orders-v1", headers=_BEARER).status_code == 403


def test_token_roles_mode_still_bypasses_acl(monkeypatch):
    """Default mode: OIDC users are authorized by token roles, never the authfile."""
    config = _config(sasl_oauthbearer_authorization_source="token_roles", sasl_oauthbearer_roles_claim_path="roles")
    client = _client(monkeypatch, config, {"sub": "unknown-service", "roles": ["karapace.schema:read"]})
    assert client.get("/subjects/payments", headers=_BEARER).status_code == 200


async def test_get_current_user_acl_mode_returns_plain_user():
    request = MagicMock()
    request.state.oidc_authenticated = True
    request.state.oidc_acl_authorization = True
    request.state.user = "orders-service"
    user = await get_current_user(request, None, authorizer=_ACL)
    assert user == User(username="orders-service")
    assert user.authenticated_externally is False


def test_acl_mode_logs_principal_without_permissions(monkeypatch, caplog):
    client = _client(monkeypatch, _config(), {"sub": "5f1c-uuid"})
    with caplog.at_level(logging.WARNING, logger="karapace.api.user"):
        assert client.get("/subjects/orders-v1", headers=_BEARER).status_code == 403
    assert "'5f1c-uuid' has no authfile permissions" in caplog.text


def test_acl_mode_logs_missing_identity_claim(monkeypatch, caplog):
    client = _client(monkeypatch, _config(), {"sub": None})
    with caplog.at_level(logging.WARNING, logger="karapace.api.user"):
        assert client.get("/subjects/orders-v1", headers=_BEARER).status_code == 403
    assert "no usable identity claim" in caplog.text


def test_acl_mode_known_principal_does_not_warn(monkeypatch, caplog):
    client = _client(monkeypatch, _config(), {"sub": "orders-service"})
    with caplog.at_level(logging.WARNING, logger="karapace.api.user"):
        assert client.get("/subjects/orders-v1", headers=_BEARER).status_code == 200
    assert [r for r in caplog.records if r.name == "karapace.api.user"] == []
