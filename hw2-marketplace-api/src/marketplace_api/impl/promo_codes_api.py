from marketplace import promo_codes
from marketplace.db import PromoCode
from marketplace.money import money
from marketplace.responses import created
from marketplace.security import require_role
from marketplace_api.apis.promo_codes_api_base import BasePromoCodesApi
from marketplace_api.models.discount_type import DiscountType
from marketplace_api.models.promo_code_create import PromoCodeCreate
from marketplace_api.models.promo_code_response import PromoCodeResponse
from marketplace_api.models.role import Role


def to_response(promo_code: PromoCode) -> PromoCodeResponse:
    return PromoCodeResponse(
        id=promo_code.id,
        code=promo_code.code,
        discount_type=DiscountType(promo_code.discount_type),
        discount_value=float(promo_code.discount_value),
        min_order_amount=float(promo_code.min_order_amount),
        max_uses=promo_code.max_uses,
        current_uses=promo_code.current_uses,
        valid_from=promo_code.valid_from,
        valid_until=promo_code.valid_until,
        active=promo_code.active,
    )


class PromoCodesApi(BasePromoCodesApi):
    async def create_promo_code(self, promo_code_create: PromoCodeCreate):
        require_role(Role.SELLER, Role.ADMIN)
        promo_code = await promo_codes.create_promo_code({
            'code': promo_code_create.code,
            'discount_type': promo_code_create.discount_type.value,
            'discount_value': money(promo_code_create.discount_value),
            'min_order_amount': money(promo_code_create.min_order_amount),
            'max_uses': promo_code_create.max_uses,
            'valid_from': promo_code_create.valid_from,
            'valid_until': promo_code_create.valid_until,
            'active': promo_code_create.active,
        })
        return created(to_response(promo_code))
