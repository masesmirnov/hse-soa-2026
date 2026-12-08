import uuid
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import bcrypt
import jwt
from fastapi import Request

from marketplace_api.models.error_code import ErrorCode
from marketplace_api.models.extra_models import TokenModel
from marketplace_api.models.role import Role
from marketplace_api.models.token_pair import TokenPair

from .config import settings
from .errors import ApiError

ALGORITHM = 'HS256'
BCRYPT_MAX_BYTES = 72


@dataclass(frozen=True)
class CurrentUser:
    id: uuid.UUID
    role: Role


current_user: ContextVar[CurrentUser] = ContextVar('current_user')


def hash_password(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


def check_password(password: str, password_hash: str) -> bool:
    secret = password.encode()
    return len(secret) <= BCRYPT_MAX_BYTES and bcrypt.checkpw(secret, password_hash.encode())


def _token(user_id: uuid.UUID, role: str, token_type: str, lifetime: timedelta) -> str:
    now = datetime.now(timezone.utc)
    claims = {'sub': str(user_id), 'role': role, 'type': token_type, 'iat': now, 'exp': now + lifetime}
    return jwt.encode(claims, settings.jwt_secret, algorithm=ALGORITHM)


def issue_tokens(user_id: uuid.UUID, role: str) -> TokenPair:
    access_lifetime = timedelta(minutes=settings.access_token_ttl_minutes)
    return TokenPair(
        access_token=_token(user_id, role, 'access', access_lifetime),
        refresh_token=_token(user_id, role, 'refresh', timedelta(days=settings.refresh_token_ttl_days)),
        token_type='Bearer',
        expires_in=int(access_lifetime.total_seconds()),
    )


def read_refresh_token(token: str) -> uuid.UUID:
    try:
        claims = jwt.decode(token, settings.jwt_secret, algorithms=[ALGORITHM])
    except jwt.InvalidTokenError:
        raise ApiError(ErrorCode.REFRESH_TOKEN_INVALID, 'Refresh token is invalid or expired')
    if claims.get('type') != 'refresh':
        raise ApiError(ErrorCode.REFRESH_TOKEN_INVALID, 'Refresh token is invalid or expired')
    return uuid.UUID(claims['sub'])


async def authenticate(request: Request) -> TokenModel:
    scheme, _, token = request.headers.get('Authorization', '').partition(' ')
    if scheme.lower() != 'bearer' or not token:
        raise ApiError(ErrorCode.TOKEN_INVALID, 'Bearer access token is required')
    try:
        claims = jwt.decode(token, settings.jwt_secret, algorithms=[ALGORITHM])
    except jwt.ExpiredSignatureError:
        raise ApiError(ErrorCode.TOKEN_EXPIRED, 'Access token has expired')
    except jwt.InvalidTokenError:
        raise ApiError(ErrorCode.TOKEN_INVALID, 'Access token is invalid')
    if claims.get('type') != 'access':
        raise ApiError(ErrorCode.TOKEN_INVALID, 'Access token is invalid')
    user = CurrentUser(id=uuid.UUID(claims['sub']), role=Role(claims['role']))
    current_user.set(user)
    request.state.user_id = str(user.id)
    return TokenModel(sub=claims['sub'])


def require_role(*roles: Role) -> CurrentUser:
    user = current_user.get()
    if user.role not in roles:
        raise ApiError(ErrorCode.ACCESS_DENIED, f'Role {user.role.value} is not allowed to do this')
    return user
