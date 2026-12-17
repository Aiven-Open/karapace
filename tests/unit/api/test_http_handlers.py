"""
Copyright (c) 2026 Aiven Ltd
See LICENSE for details
"""

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from karapace.api.http_handlers import setup_exception_handlers


def _app_raising(exc: HTTPException) -> FastAPI:
    app = FastAPI()
    setup_exception_handlers(app=app)

    @app.get("/raise")
    async def raise_exception() -> None:
        raise exc

    return app


def test_http_exception_keeps_headers() -> None:
    """A follower re-raises the master's 503 with Retry-After; the response must keep it."""
    exc = HTTPException(
        status_code=503,
        detail={"error_code": 50301, "message": "Schema Registry is loading schemas, retry later."},
        headers={"Retry-After": "1"},
    )

    response = TestClient(_app_raising(exc)).get("/raise")

    assert response.status_code == 503
    assert response.headers["Retry-After"] == "1"
    assert response.json() == {"error_code": 50301, "message": "Schema Registry is loading schemas, retry later."}


def test_http_exception_without_headers() -> None:
    exc = HTTPException(status_code=404, detail={"error_code": 40401, "message": "Subject not found."})

    response = TestClient(_app_raising(exc)).get("/raise")

    assert response.status_code == 404
    assert "Retry-After" not in response.headers
    assert response.json() == {"error_code": 40401, "message": "Subject not found."}
