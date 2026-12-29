# `src/karapace/api/` — Agent notes

This directory hosts the FastAPI-based Schema Registry. The notes below cover behaviors that aren't obvious from the code — anchors are file + symbol names, not line numbers.

The REST Proxy lives in `../kafka_rest_apis/`; shared logic (basic auth, the schema-client + token-forwarding contextvar) is in `../core/`. See `../core/AGENTS.md`.

## OIDC validation gate — `api/oidc/validator.py` + `api/middlewares/__init__.py`

OIDC runs as a **Starlette HTTP middleware**, before any FastAPI route handler. Setup is in `setup_middlewares()`.

### `OIDCTokenValidator.validate_jwt`

1. `PyJWKClient.get_signing_key_from_jwt(token)` — JWKS is cached: `PyJWKClient(self.jwks_url, cache_keys=True, lifespan=300, max_cached_keys=16)`. `lifespan=300` caps how long a key stays cached after IdP rotation/revocation.
2. `jwt.decode()` with:
   - `algorithms=["RS256","RS384","RS512"]` (hardcoded, RSA only).
   - `audience` — comma-separated `sasl_oauthbearer_expected_audience` split into a set, or `None` when unset.
   - `issuer` — `sasl_oauthbearer_expected_issuer`, or `None` when unset.
   - `options={"require": [...]}` — PyJWT does **not** require claims by default; we require `exp` + the configured sub claim always, and add `iss`/`aud` only when that expected value is configured.
   - Both expected values are **optional** (Kafka parity). Unset means that claim is not verified — and the skip must be expressed as `verify_aud=False` / `verify_iss=False`, because `audience=None` alone makes PyJWT *reject* any token carrying `aud`. See `_expected_audiences` / `_decode_and_verify`.
3. `ExpiredSignatureError` → custom `TokenExpiredError` (subclass of `AuthenticationError`) so the 401 reason can distinguish "Token expired" from "Invalid token/payload".

### HTTPS enforcement — `OIDCTokenValidator.__init__`
JWKS over plain HTTP is rejected unless `sasl_oauthbearer_allow_insecure_jwks=true`. Reason: an in-path attacker could swap signing keys and forge valid tokens. The override is dev-only and logs a loud warning.

### Subject exposure — `_authenticate_and_authorize`
After validation, **only the configured subject claim** (`claim_name`, default `"sub"`) is set on `request.state.user`. The full payload is intentionally *not* exposed to handlers — prevents downstream code from picking up attacker-controlled claims (e.g. `roles`) and using them for authz decisions.

### Skip paths — `setup_middlewares`
- Always skipped: `/docs`, `/docs/oauth2-redirect`, `/redoc`, `/openapi.json`.
- Configurable: `sasl_oauthbearer_skip_auth_paths` (default `["/_health", "/metrics"]`).

## Initial load gate — `initial_load_gate` in `api/middlewares/__init__.py`

A starting instance rebuilds its in-memory schema database from the schemas topic. Until
`KafkaSchemaReader.initial_load_completed` is true, the gate answers every request with `503`,
error code `SchemaErrorCodes.SCHEMAS_LOADING` (`50301`) and `Retry-After`. Answering earlier
returns `404` for existing subjects and stale `latest` versions.

- The lifespan sets `app.state.schema_reader`. A missing reader counts as not loaded.
- Exempt paths: the paths of the root, health and master-availability routers (`/`, `/_health`,
  `/master_available`), `/metrics` and the docs paths. `/_health` must keep answering so
  supervisors do not restart an instance that is only loading. A unit test pins the default set,
  so a route added to one of those routers fails it until the test is updated.
- With OIDC enabled it runs after the OIDC gate, so unauthenticated requests still get `401`. Basic
  auth (authfile) is checked by the route handlers, which run after the gate: with it, every request
  that is not exempt gets `503` while loading, whatever its credentials.
- Do not base it on `KafkaSchemaReader.ready()`: rebalances and master transitions reset that
  flag, which would make every instance reject requests at the same time.

## Authorization (RBAC) — `OIDCTokenValidator.authorize_request`

- Off when `sasl_oauthbearer_authorization_enabled=false` — returns `True` immediately.
- Allowed roles per HTTP method come from `sasl_oauthbearer_method_roles`, e.g. `{"GET": ["reader","admin"], "POST": ["admin"], ...}`.
- Roles are extracted via `sasl_oauthbearer_roles_claim_path` (dot-path, e.g. `realm_access.roles`, or a literal Keycloak path `resource_access.<client>.roles`).
- Mismatch **or any misconfig** ⇒ **403 with the same body** as a real role mismatch. This is intentional — an attacker with a valid token must not be able to distinguish "bad config" from "missing role" by the response.
- Required config when authz is on: `sasl_oauthbearer_roles_claim_path`. Missing it ⇒ `ValueError` at startup (fail-closed).

## Authorization (ACL) — `sasl_oauthbearer_authorization_source=acl`

- Token roles are ignored; `authorize_request` returns `True`. The middleware sets `request.state.oidc_acl_authorization`.
- `get_current_user` returns a plain `User(username=<sub claim>)` (not `externally_authenticated`), so the per-route `check_authorization` calls evaluate the authfile `permissions`. Missing/non-string claim ⇒ `None` ⇒ denied.
- Config fails closed unless authz is enabled, `registry_authfile` is set and `sasl_oauthbearer_sub_claim_name` is non-empty.
- OIDC and basic-auth names share one namespace (same as Kafka OAUTHBEARER); documented, not enforced. The claim must not be user-chosen.

## Error response shape

Match the existing patterns:
- 401 (authn): `{"error": "Unauthorized", "reason": "..."}`
- 403 (authz): `{"error": "Authorization error", "reason": "Forbidden"}`

Keep the 403 body identical to the misconfig branch (see `authorize_request`) — distinguishing them in the response would leak information.

## Layout reminders

- `api/routers/` — FastAPI route handlers (subjects, schemas, config, compatibility, health, mode, metrics).
- `api/controller.py` → `KarapaceSchemaRegistryController`: bridges routes to `KarapaceSchemaRegistry` (in `../core/`).
- `api/forward_client.py` → `ForwardClient`: forwards SR cluster requests to the master node. Includes the `Authorization` header among forwardable headers (`_HEADERS_TO_FORWARD`) — bearer tokens travel cluster-to-cluster transparently.
- `api/container.py` → `SchemaRegistryContainer` (DI; wired in `../__main__.py`).
- `api/telemetry/` — OpenTelemetry middleware + container.

## Tests

- `tests/unit/test_oidc.py` — `OIDCTokenValidator` unit tests (config validation, `validate_jwt`, role extraction, `authorize_request`).
- `tests/e2e/schema_registry/test_oidc.py` — SR e2e (valid/invalid/expired tokens, missing headers, skip paths).
- `tests/e2e/kafka_rest_apis/test_oidc_forwarding.py` — RP→SR e2e (AVRO/JSON publish + consumer fetch with bearer, invalid bearer, no-auth fallthrough).

## Checklist when extending

- **New SR route?** It's automatically gated by `setup_middlewares`, by both the OIDC gate and the initial load gate. If it must answer while schemas are loading, add its router to `_INITIAL_LOAD_EXEMPT_ROUTERS`. If it should be public, add it to `sasl_oauthbearer_skip_auth_paths`. **Do not read claims other than the configured subject** off `request.state` — only `request.state.user` is exposed deliberately.
- **New authz rule?** Prefer extending `sasl_oauthbearer_method_roles` over inventing a parallel system. If you must inspect the JWT payload, do it inside `OIDCTokenValidator` — don't leak the payload to handlers.
- **Touching the forwarding contextvar?** That logic lives in `../core/serialization.py`; see `../core/AGENTS.md`.
