from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from marketplace_api.models.error_code import ErrorCode

from .db import PromoCode, Session
from .errors import ApiError, validation_error


async def create_promo_code(fields: dict) -> PromoCode:
    for field in ('valid_from', 'valid_until'):
        if fields[field].tzinfo is None:
            raise validation_error(f'body.{field}', 'Must include a timezone offset')
    if fields['valid_until'] <= fields['valid_from']:
        raise validation_error('body.valid_until', 'Must be later than valid_from')
    if fields['discount_type'] == 'PERCENTAGE' and fields['discount_value'] > Decimal('100'):
        raise validation_error('body.discount_value', 'Percentage discount must not exceed 100')
    already_exists = ApiError(ErrorCode.PROMO_CODE_ALREADY_EXISTS, f'Promo code {fields["code"]} already exists')
    try:
        async with Session.begin() as session:
            if await session.scalar(select(PromoCode.id).where(PromoCode.code == fields['code'])):
                raise already_exists
            promo_code = PromoCode(**fields)
            session.add(promo_code)
    except IntegrityError:
        raise already_exists
    return promo_code
