from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from marketplace_api.models.error_code import ErrorCode
from marketplace_api.models.token_pair import TokenPair

from .db import Session, User
from .errors import ApiError, validation_error
from .security import BCRYPT_MAX_BYTES, check_password, hash_password, issue_tokens, read_refresh_token


async def register(email: str, password: str, role: str) -> User:
    if len(password.encode()) > BCRYPT_MAX_BYTES:
        raise validation_error('body.password', f'Must be at most {BCRYPT_MAX_BYTES} bytes in UTF-8')
    already_exists = ApiError(ErrorCode.USER_ALREADY_EXISTS, f'User {email} already exists')
    try:
        async with Session.begin() as session:
            if await session.scalar(select(User.id).where(User.email == email)):
                raise already_exists
            user = User(email=email, password_hash=hash_password(password), role=role)
            session.add(user)
    except IntegrityError:
        raise already_exists
    return user


async def login(email: str, password: str) -> TokenPair:
    async with Session() as session:
        user = await session.scalar(select(User).where(User.email == email))
    if user is None or not check_password(password, user.password_hash):
        raise ApiError(ErrorCode.INVALID_CREDENTIALS, 'Wrong email or password')
    return issue_tokens(user.id, user.role)


async def refresh(refresh_token: str) -> TokenPair:
    user_id = read_refresh_token(refresh_token)
    async with Session() as session:
        user = await session.get(User, user_id)
    if user is None:
        raise ApiError(ErrorCode.REFRESH_TOKEN_INVALID, 'Refresh token is invalid or expired')
    return issue_tokens(user.id, user.role)


async def ensure_admin(email: str, password: str) -> None:
    async with Session.begin() as session:
        if not await session.scalar(select(User.id).where(User.email == email)):
            session.add(User(email=email, password_hash=hash_password(password), role='ADMIN'))
