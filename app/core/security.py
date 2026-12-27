import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import bcrypt
import jwt
from fastapi import Depends, Query, Request
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials


from app.core.config import get_settings
from app.core.errors import AppError

VALID_ROLES = {"customer", "restaurant", "rider", "admin"}
bearer_scheme = HTTPBearer(
    scheme_name="BearerAuth",
    auto_error=False
)

@dataclass(frozen=True)
class AuthUser:
    id: uuid.UUID
    role: str
    email: str


def hash_password(password: str) -> str:
    salt = bcrypt.gensalt(rounds=10)
    return bcrypt.hashpw(password.encode("utf-8"), salt).decode("utf-8")


def verify_password(password: str, password_hash: str) -> bool:
    return bcrypt.checkpw(password.encode("utf-8"), password_hash.encode("utf-8"))


def create_access_token(
    user_id: uuid.UUID | str,
    role: str,
    email: str = "",
    expires_minutes: int | None = None,
) -> str:
    settings = get_settings()
    ttl = settings.jwt_expire_minutes if expires_minutes is None else expires_minutes
    now = datetime.now(timezone.utc)
    payload = {
        "sub": str(user_id),
        "role": role,
        "email": email,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=ttl)).timestamp()),
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> AuthUser:
    settings = get_settings()
    try:
        payload = jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
        )
    except jwt.ExpiredSignatureError:
        raise AppError(401, "TOKEN_EXPIRED", "Authentication token has expired")
    except jwt.InvalidTokenError:
        raise AppError(401, "INVALID_TOKEN", "Invalid authentication token")

    sub = payload.get("sub")
    role = payload.get("role")
    if not sub or role not in VALID_ROLES:
        raise AppError(401, "INVALID_TOKEN", "Token payload is missing required claims")
    try:
        user_uuid = uuid.UUID(str(sub))
    except ValueError:
        raise AppError(401, "INVALID_TOKEN", "Token subject is not a valid UUID")
    return AuthUser(id=user_uuid, role=role, email=str(payload.get("email", "")))


def _extract_bearer(request: Request, token_query: str | None = None) -> str:
    auth_header = request.headers.get("Authorization", "")
    if auth_header.startswith("Bearer "):
        token = auth_header[7:].strip()
        if token:
            return token
    if token_query:
        return token_query.strip()
    raise AppError(401, "UNAUTHORIZED", "Missing Bearer authentication token")


async def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> AuthUser:
    if not credentials or credentials.scheme.lower() != "bearer":
        raise AppError(401, "UNAUTHORIZED", "Missing Bearer authentication token")

    return decode_access_token(credentials.credentials)


async def get_current_user_sse(
    request: Request,
    token: str | None = Query(default=None),
) -> AuthUser:
    raw = _extract_bearer(request, token_query=token)
    return decode_access_token(raw)


def require_roles(*roles: str):
    allowed = set(roles)

    async def dependency(user: AuthUser = Depends(get_current_user)) -> AuthUser:
        if user.role not in allowed:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Role '{user.role}' is not permitted for this action",
                {"required_roles": sorted(allowed)},
            )
        return user

    return dependency
