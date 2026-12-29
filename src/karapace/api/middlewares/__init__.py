"""
Copyright (c) 2024 Aiven Ltd
See LICENSE for details
"""

from collections.abc import Awaitable, Callable
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from karapace.api.telemetry.middleware import setup_telemetry_middleware
from karapace.core.instrumentation.path_normalization import normalize_path
from prometheus_client import Counter
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_fastapi_instrumentator.metrics import Info, request_size, requests, response_size

from karapace.api.oidc.validator import OIDCTokenValidator, TokenExpiredError
from karapace.api.routers.errors import SchemaErrorCodes
from karapace.api.routers.health import health_router
from karapace.api.routers.master_availability import master_availability_router
from karapace.api.routers.root import root_router
from karapace.core.auth import AuthenticationError
from karapace.core.config import Config
import logging

log = logging.getLogger(__name__)


def _authenticate_and_authorize(request: Request, config: Config, oidc_validator: OIDCTokenValidator) -> JSONResponse | None:
    """Dispatch on the Authorization scheme: Bearer -> OIDC check, Basic -> defer to basic auth.

    Return a JSONResponse on failure, or None to continue (route runs; Basic is handled by the
    basic-auth dependency). Bearer takes priority; there is no fallback between schemes.
    """
    auth_header = request.headers.get("Authorization")
    # Auth schemes are case-insensitive; split "<scheme> <credentials>" and match on the lowered scheme.
    scheme, _, credentials = (auth_header or "").partition(" ")
    scheme = scheme.lower()

    if scheme == "bearer":
        token = credentials.strip()
        if not token:
            return JSONResponse(
                status_code=401,
                content={"error": "Unauthorized", "reason": "Missing or invalid Authorization header"},
            )

        try:
            payload = oidc_validator.validate_jwt(token)
        except TokenExpiredError:
            return JSONResponse(
                status_code=401,
                content={"error": "Unauthorized", "reason": "Token expired"},
            )
        except AuthenticationError:
            return JSONResponse(
                status_code=401,
                content={"error": "Unauthorized", "reason": "Invalid token/payload"},
            )

        # Expose only the configured subject claim to handlers, never the full payload.
        # Prevents downstream code from picking up attacker-controlled claims (e.g. "roles")
        # and using them for authz decisions.
        request.state.user = payload.get(oidc_validator.claim_name) if oidc_validator.claim_name else None
        # Marks the request as OIDC-authenticated so the basic-auth dependency is skipped.
        request.state.oidc_authenticated = True
        # ACL mode: routes check request.state.user against the authfile permissions.
        request.state.oidc_acl_authorization = oidc_validator.uses_acl_authorization
        log.debug("Authenticated")

        if config.sasl_oauthbearer_authorization_enabled:
            try:
                oidc_validator.authorize_request(payload, request.method)
            except HTTPException as e:
                return JSONResponse(
                    {"error": "Authorization error", "reason": e.detail},
                    status_code=e.status_code,
                )
        return None

    # Basic requests are handled by the basic-auth dependency, but only when an authfile is configured.
    if scheme == "basic" and config.registry_authfile:
        return None

    return JSONResponse(
        status_code=401,
        content={"error": "Unauthorized", "reason": "Missing or invalid Authorization header"},
    )


# Mounted by the instrumentator in `setup_middlewares`, not by a router.
METRICS_PATH = "/metrics"

# Routers whose routes never read the in-memory schema database. They keep answering while the
# schemas are still loading. `/_health` in particular must keep answering, otherwise a supervisor
# polling it could restart an instance that is only loading.
_INITIAL_LOAD_EXEMPT_ROUTERS = (root_router, health_router, master_availability_router)

SCHEMAS_LOADING_RETRY_AFTER_SECONDS = 1


def _docs_paths(app: FastAPI) -> frozenset[str]:
    # API docs endpoints are always public. FastAPI serves them at the URLs set on the app, and
    # serves the docs pages and the OAuth2 redirect page only when the OpenAPI schema is served.
    if not app.openapi_url:
        return frozenset()
    urls = [app.openapi_url, app.redoc_url]
    if app.docs_url:
        urls += [app.docs_url, app.swagger_ui_oauth2_redirect_url]
    return frozenset(url for url in urls if url)


def _initial_load_exempt_paths(docs_paths: frozenset[str]) -> frozenset[str]:
    router_paths = {
        route.path for router in _INITIAL_LOAD_EXEMPT_ROUTERS for route in router.routes if isinstance(route, APIRoute)
    }
    return frozenset(router_paths | {METRICS_PATH}) | docs_paths


def _is_initial_load_exempt(path: str, exempt_paths: frozenset[str]) -> bool:
    # RawPathRoute drops one trailing slash before matching, so `/_health/` reaches the
    # health handler. Apply the same normalization so such paths stay exempt too.
    if len(path) > 1 and path.endswith("/"):
        path = path[:-1]
    return path in exempt_paths


def _initial_load_completed(request: Request) -> bool:
    # Set by the application lifespan once the schema registry has started. A missing
    # reader means startup has not finished, which counts as not loaded.
    schema_reader = getattr(request.app.state, "schema_reader", None)
    return schema_reader is not None and schema_reader.initial_load_completed


def _schemas_loading_response() -> JSONResponse:
    return JSONResponse(
        status_code=503,
        headers={"Retry-After": str(SCHEMAS_LOADING_RETRY_AFTER_SECONDS)},
        content={
            "error_code": SchemaErrorCodes.SCHEMAS_LOADING,
            "message": "Schema Registry is loading schemas, retry later.",
        },
    )


def setup_middlewares(app: FastAPI, config: Config) -> None:
    oidc_validator = OIDCTokenValidator(app=app, config=config)
    docs_paths = _docs_paths(app)
    initial_load_exempt_paths = _initial_load_exempt_paths(docs_paths)

    # Registered first, so it is the innermost middleware: it sees the response after the
    # auth gate has passed the request through to the handler.
    @app.middleware("http")
    async def set_content_types(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        response = await call_next(request)

        content_type = getattr(request.state, "schema_response_content_type", None)
        if content_type:
            response.headers["Content-Type"] = content_type

        return response

    # Registered between the content type and auth middlewares: requests that read or change schemas
    # are rejected until the in-memory database holds the complete schemas topic. Answering earlier
    # returns false 404s and stale versions. With OIDC enabled the auth middleware runs first, so
    # unauthenticated requests still get 401. Basic auth is checked by the route handlers, after
    # this gate, so such requests get 503 regardless of their credentials.
    @app.middleware("http")
    async def initial_load_gate(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        exempt = _is_initial_load_exempt(request.url.path, initial_load_exempt_paths)
        if not exempt and not _initial_load_completed(request):
            log.debug("Rejecting %s %s, schemas are still loading", request.method, request.url.path)
            return _schemas_loading_response()
        return await call_next(request)

    # Registered last, so it is the outermost middleware: unauthenticated requests are
    # rejected before reaching the handler or any inner middleware.
    @app.middleware("http")
    async def oidc_auth_gate(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        # Docs (Swagger UI, ReDoc, OpenAPI JSON) are always public.
        if request.url.path in docs_paths:
            return await call_next(request)

        # Configurable bypass paths like /_health and /metrics.
        if request.url.path in config.sasl_oauthbearer_skip_auth_paths:
            return await call_next(request)

        if config.sasl_oauthbearer_authentication_enabled:
            failure = _authenticate_and_authorize(request, config, oidc_validator)
            if failure is not None:
                return failure

        return await call_next(request)

    setup_telemetry_middleware(app=app)

    # Metrics via prometheus-fastapi-instrumentator.
    # .add() before .instrument(): Starlette defers middleware construction, so if the
    # instrumentations list is non-empty the middleware skips its built-in defaults.
    # Latency histograms are intentionally omitted to limit Prometheus series cardinality.
    instrumentator = Instrumentator(
        should_group_status_codes=False,
        should_instrument_requests_inprogress=True,
        excluded_handlers=[METRICS_PATH],
        inprogress_labels=True,
    )
    instrumentator.add(
        requests(),
        request_size(),
        response_size(),
        _karapace_requests_total(),
    )
    instrumentator.instrument(app).expose(app, include_in_schema=False)


def _karapace_requests_total() -> Callable[[Info], None]:
    """Deprecated: use http_requests_total instead. Subject to removal."""
    counter = Counter(
        "karapace_http_requests_total",
        "Deprecated: use http_requests_total. Total Request Count for HTTP/TCP Protocol",
        labelnames=("method", "path", "status"),
    )

    def instrumentation(info: Info) -> None:
        path = normalize_path(info.request.url.path)
        counter.labels(info.request.method, path, info.modified_status).inc()

    return instrumentation
