"""
Copyright (c) 2024 Aiven Ltd
See LICENSE for details
"""

from collections.abc import Awaitable, Callable
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from karapace.api.middlewares.contexts import ContextPathMiddleware
from karapace.api.telemetry.middleware import setup_telemetry_middleware
from karapace.core.instrumentation.path_normalization import normalize_path
from prometheus_client import Counter
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_fastapi_instrumentator.metrics import Info, request_size, requests, response_size

from karapace.api.oidc.validator import OIDCTokenValidator, TokenExpiredError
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


# Paths that bypass the OIDC auth gate: API docs endpoints are always public.
_DOCS_PATHS = frozenset({"/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json"})


def setup_middlewares(app: FastAPI, config: Config) -> None:
    oidc_validator = OIDCTokenValidator(app=app, config=config)

    # Registered first, so it is the innermost middleware: it sees the response after the
    # auth gate has passed the request through to the handler.
    @app.middleware("http")
    async def set_content_types(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        response = await call_next(request)

        content_type = getattr(request.state, "schema_response_content_type", None)
        if content_type:
            response.headers["Content-Type"] = content_type

        return response

    # Registered last, so it is the outermost middleware: unauthenticated requests are
    # rejected before reaching the handler or any inner middleware.
    @app.middleware("http")
    async def oidc_auth_gate(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        # Docs (Swagger UI, ReDoc, OpenAPI JSON) are always public.
        if request.url.path in _DOCS_PATHS:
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
        excluded_handlers=["/metrics"],
        inprogress_labels=True,
    )
    instrumentator.add(
        requests(),
        request_size(),
        response_size(),
        _karapace_requests_total(),
    )
    instrumentator.instrument(app).expose(app, include_in_schema=False)

    # Added last, so it is the outermost middleware: /contexts/{ctx}/... paths are rewritten
    # before authentication, metrics and routing see them.
    app.add_middleware(ContextPathMiddleware)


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
