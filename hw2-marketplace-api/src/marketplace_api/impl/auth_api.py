from marketplace import users
from marketplace.responses import created
from marketplace_api.apis.auth_api_base import BaseAuthApi
from marketplace_api.models.login_request import LoginRequest
from marketplace_api.models.refresh_request import RefreshRequest
from marketplace_api.models.register_request import RegisterRequest
from marketplace_api.models.role import Role
from marketplace_api.models.token_pair import TokenPair
from marketplace_api.models.user_response import UserResponse


class AuthApi(BaseAuthApi):
    async def register(self, register_request: RegisterRequest):
        user = await users.register(register_request.email, register_request.password, register_request.role)
        return created(UserResponse(id=user.id, email=user.email, role=Role(user.role)))

    async def login(self, login_request: LoginRequest) -> TokenPair:
        return await users.login(login_request.email, login_request.password)

    async def refresh(self, refresh_request: RefreshRequest) -> TokenPair:
        return await users.refresh(refresh_request.refresh_token)
