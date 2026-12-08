import uuid
from collections import Counter
from datetime import timedelta
from decimal import Decimal

from sqlalchemy import func, select

from marketplace_api.models.error_code import ErrorCode
from marketplace_api.models.role import Role

from .config import settings
from .db import Order, OrderItem, Product, PromoCode, Session, User, UserOperation
from .errors import ApiError, validation_error
from .money import money
from .security import CurrentUser

ACTIVE_STATUSES = ('CREATED', 'PAYMENT_PENDING')
TRANSITIONS = {
    'CREATED': {'PAYMENT_PENDING', 'CANCELED'},
    'PAYMENT_PENDING': {'PAID', 'CANCELED'},
    'PAID': {'SHIPPED'},
    'SHIPPED': {'COMPLETED'},
    'COMPLETED': set(),
    'CANCELED': set(),
}
MAX_PERCENTAGE_DISCOUNT_SHARE = Decimal('0.7')
MAX_ITEM_QUANTITY = 999
MAX_ORDER_AMOUNT = Decimal('9999999999.99')


def ensure_transition(order: Order, target: str) -> None:
    if target not in TRANSITIONS[order.status]:
        raise ApiError(
            ErrorCode.INVALID_STATE_TRANSITION,
            f'Order cannot go from {order.status} to {target}',
            {'from': order.status, 'to': target},
        )


def merge_items(items: list[tuple[uuid.UUID, int]]) -> dict[uuid.UUID, int]:
    quantities = Counter()
    for product_id, quantity in items:
        quantities[product_id] += quantity
    for product_id, quantity in quantities.items():
        if quantity > MAX_ITEM_QUANTITY:
            raise validation_error('body.items', f'Total quantity of product {product_id} must be at most {MAX_ITEM_QUANTITY}')
    return dict(quantities)


def _order_total(items: list[OrderItem]) -> Decimal:
    total = sum((item.price_at_order * item.quantity for item in items), Decimal('0.00'))
    if total > MAX_ORDER_AMOUNT:
        raise validation_error('body.items', f'Order total must be at most {MAX_ORDER_AMOUNT}')
    return total


async def _check_rate_limit(session, user_id: uuid.UUID, operation_type: str) -> None:
    last = await session.execute(
        select(UserOperation.created_at, func.now())
        .where(UserOperation.user_id == user_id, UserOperation.operation_type == operation_type)
        .order_by(UserOperation.created_at.desc())
        .limit(1)
    )
    row = last.first()
    limit = timedelta(minutes=settings.order_rate_limit_minutes)
    if row is not None and row.now - row.created_at < limit:
        raise ApiError(
            ErrorCode.ORDER_LIMIT_EXCEEDED,
            f'{operation_type} is allowed once per {settings.order_rate_limit_minutes} min',
            {'operation_type': operation_type, 'retry_after_seconds': int((limit - (row.now - row.created_at)).total_seconds()) + 1},
        )


async def _lock_products(session, product_ids) -> dict[uuid.UUID, Product]:
    products = await session.scalars(
        select(Product).where(Product.id.in_(product_ids)).order_by(Product.id).with_for_update()
    )
    return {product.id: product for product in products}


def _reserve(products: dict[uuid.UUID, Product], quantities: dict[uuid.UUID, int]) -> None:
    missing = [str(product_id) for product_id in quantities if product_id not in products]
    if missing:
        raise ApiError(ErrorCode.PRODUCT_NOT_FOUND, 'Some products do not exist', {'product_ids': missing})
    inactive = [str(product_id) for product_id in quantities if products[product_id].status != 'ACTIVE']
    if inactive:
        raise ApiError(ErrorCode.PRODUCT_INACTIVE, 'Some products are not active', {'product_ids': inactive})
    shortage = [
        {'product_id': str(product_id), 'requested': quantity, 'available': products[product_id].stock}
        for product_id, quantity in quantities.items()
        if products[product_id].stock < quantity
    ]
    if shortage:
        raise ApiError(ErrorCode.INSUFFICIENT_STOCK, 'Not enough stock', {'items': shortage})
    for product_id, quantity in quantities.items():
        products[product_id].stock -= quantity


def _release(products: dict[uuid.UUID, Product], items: list[OrderItem]) -> None:
    for item in items:
        products[item.product_id].stock += item.quantity


def _discount(promo_code: PromoCode, total: Decimal) -> Decimal:
    if promo_code.discount_type == 'PERCENTAGE':
        discount = total * promo_code.discount_value / 100
        return money(discount) if discount <= total * MAX_PERCENTAGE_DISCOUNT_SHARE else Decimal('0.00')
    return min(promo_code.discount_value, total)


def _is_valid_now(promo_code: PromoCode, now) -> bool:
    return promo_code.active and promo_code.valid_from <= now <= promo_code.valid_until


async def _find_order(session, user: CurrentUser, order_id: uuid.UUID, lock: bool = True) -> Order:
    order = await session.get(Order, order_id, with_for_update=lock)
    if order is None:
        raise ApiError(ErrorCode.ORDER_NOT_FOUND, f'Order {order_id} not found', {'order_id': str(order_id)})
    if user.role != Role.ADMIN and order.user_id != user.id:
        raise ApiError(ErrorCode.ORDER_OWNERSHIP_VIOLATION, 'Order belongs to another user')
    return order


async def get_order(user: CurrentUser, order_id: uuid.UUID) -> Order:
    async with Session() as session:
        return await _find_order(session, user, order_id, lock=False)


async def create_order(user: CurrentUser, items: list[tuple[uuid.UUID, int]], code: str | None) -> Order:
    quantities = merge_items(items)
    async with Session.begin() as session:
        await session.execute(select(User.id).where(User.id == user.id).with_for_update())
        await _check_rate_limit(session, user.id, 'CREATE_ORDER')

        active_order = await session.scalar(
            select(Order.id).where(Order.user_id == user.id, Order.status.in_(ACTIVE_STATUSES)).limit(1)
        )
        if active_order is not None:
            raise ApiError(ErrorCode.ORDER_HAS_ACTIVE, 'User already has an active order', {'order_id': str(active_order)})

        products = await _lock_products(session, quantities)
        _reserve(products, quantities)

        order = Order(
            user_id=user.id,
            status='CREATED',
            promo_code=None,
            items=[
                OrderItem(product_id=product_id, quantity=quantity, price_at_order=products[product_id].price)
                for product_id, quantity in quantities.items()
            ],
        )
        total = _order_total(order.items)
        discount = Decimal('0.00')
        if code is not None:
            promo_code = await session.scalar(select(PromoCode).where(PromoCode.code == code).with_for_update())
            now = await session.scalar(select(func.now()))
            if promo_code is None or not _is_valid_now(promo_code, now) or promo_code.current_uses >= promo_code.max_uses:
                raise ApiError(ErrorCode.PROMO_CODE_INVALID, f'Promo code {code} is not valid', {'promo_code': code})
            if total < promo_code.min_order_amount:
                raise ApiError(
                    ErrorCode.PROMO_CODE_MIN_AMOUNT,
                    f'Order total is below {promo_code.min_order_amount}',
                    {'min_order_amount': str(promo_code.min_order_amount), 'total_amount': str(total)},
                )
            discount = _discount(promo_code, total)
            promo_code.current_uses += 1
            order.promo_code = promo_code

        order.total_amount = total - discount
        order.discount_amount = discount
        session.add(order)
        session.add(UserOperation(user_id=user.id, operation_type='CREATE_ORDER'))
    return order


async def update_order(user: CurrentUser, order_id: uuid.UUID, items: list[tuple[uuid.UUID, int]]) -> Order:
    quantities = merge_items(items)
    async with Session.begin() as session:
        order = await _find_order(session, user, order_id)
        if order.status != 'CREATED':
            raise ApiError(
                ErrorCode.INVALID_STATE_TRANSITION,
                f'Order can be updated only in CREATED status, now {order.status}',
                {'from': order.status},
            )
        await _check_rate_limit(session, user.id, 'UPDATE_ORDER')

        products = await _lock_products(session, {*quantities, *(item.product_id for item in order.items)})
        _release(products, order.items)
        _reserve(products, quantities)

        order.items = [
            OrderItem(product_id=product_id, quantity=quantity, price_at_order=products[product_id].price)
            for product_id, quantity in quantities.items()
        ]
        total = _order_total(order.items)
        discount = Decimal('0.00')
        if order.promo_code_id is not None:
            promo_code = await session.get(PromoCode, order.promo_code_id, with_for_update=True, populate_existing=True)
            now = await session.scalar(select(func.now()))
            if _is_valid_now(promo_code, now) and total >= promo_code.min_order_amount:
                discount = _discount(promo_code, total)
            else:
                promo_code.current_uses -= 1
                order.promo_code = None

        order.total_amount = total - discount
        order.discount_amount = discount
        order.updated_at = func.now()
        session.add(UserOperation(user_id=user.id, operation_type='UPDATE_ORDER'))
    return order


async def cancel_order(user: CurrentUser, order_id: uuid.UUID) -> Order:
    async with Session.begin() as session:
        order = await _find_order(session, user, order_id)
        ensure_transition(order, 'CANCELED')

        products = await _lock_products(session, {item.product_id for item in order.items})
        _release(products, order.items)

        if order.promo_code_id is not None:
            promo_code = await session.get(PromoCode, order.promo_code_id, with_for_update=True, populate_existing=True)
            promo_code.current_uses -= 1

        order.status = 'CANCELED'
    return order
