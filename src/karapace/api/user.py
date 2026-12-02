"""
Copyright (c) 2024 Aiven Ltd
See LICENSE for details
"""

from dependency_injector.wiring import inject, Provide
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from karapace.core.auth import ACLAuthorizer, AuthenticationError, AuthenticatorAndAuthorizer, User
from typing import Annotated

from karapace.core.auth_container import AuthContainer
import logging

log = logging.getLogger(__name__)


@inject
async def get_current_user(
    request: Request,
    credentials: Annotated[HTTPBasicCredentials, Depends(HTTPBasic(auto_error=False))],
    authorizer: AuthenticatorAndAuthorizer = Depends(Provide[AuthContainer.authorizer]),
) -> User | None:
    # The OIDC middleware already authenticated a Bearer request; skip basic auth.
    if getattr(request.state, "oidc_authenticated", False):
        principal = getattr(request.state, "user", None)
        if getattr(request.state, "oidc_acl_authorization", False):
            # ACL mode: the token identity is checked against authfile permissions; None denies everything.
            if not isinstance(principal, str) or not principal:
                log.warning("OIDC ACL authorization: token has no usable identity claim; request denied.")
                return None
            if isinstance(authorizer, ACLAuthorizer) and not any(e.username == principal for e in authorizer.permissions):
                log.warning("OIDC ACL authorization: principal %r has no authfile permissions.", principal)
            else:
                log.debug("OIDC ACL authorization: principal %r", principal)
            return User(username=principal)
        return User.externally_authenticated(principal or "")
    if authorizer.MUST_AUTHENTICATE and not credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Unauthorized"},
            headers={"WWW-Authenticate": 'Basic realm="Karapace Schema Registry"'},
        )
    username: str = credentials.username if credentials else ""
    password: str = credentials.password if credentials else ""
    try:
        return authorizer.authenticate(username=username, password=password)
    except AuthenticationError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"message": "Unauthorized"},
            headers={"WWW-Authenticate": 'Basic realm="Karapace Schema Registry"'},
        ) from exc
