from decimal import ROUND_HALF_UP, Decimal

CENT = Decimal('0.01')


def money(value: float | int | Decimal) -> Decimal:
    return Decimal(str(value)).quantize(CENT, rounding=ROUND_HALF_UP)
