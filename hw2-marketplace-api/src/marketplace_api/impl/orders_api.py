from uuid import UUID

from marketplace import orders
from marketplace.db import Order
from marketplace.responses import created
from marketplace.security import require_role
from marketplace_api.apis.orders_api_base import BaseOrdersApi
from marketplace_api.models.order_create import OrderCreate
from marketplace_api.models.order_item_response import OrderItemResponse
from marketplace_api.models.order_response import OrderResponse
from marketplace_api.models.order_status import OrderStatus
from marketplace_api.models.order_update import OrderUpdate
from marketplace_api.models.role import Role


def to_response(order: Order) -> OrderResponse:
    return OrderResponse(
        id=order.id,
        user_id=order.user_id,
        status=OrderStatus(order.status),
        items=[
            OrderItemResponse(product_id=item.product_id, quantity=item.quantity, price_at_order=float(item.price_at_order))
            for item in order.items
        ],
        promo_code=order.promo_code.code if order.promo_code else None,
        total_amount=float(order.total_amount),
        discount_amount=float(order.discount_amount),
        created_at=order.created_at,
        updated_at=order.updated_at,
    )


class OrdersApi(BaseOrdersApi):
    async def create_order(self, order_create: OrderCreate):
        user = require_role(Role.USER, Role.ADMIN)
        items = [(item.product_id, item.quantity) for item in order_create.items]
        return created(to_response(await orders.create_order(user, items, order_create.promo_code)))

    async def get_order(self, id: UUID) -> OrderResponse:
        user = require_role(Role.USER, Role.ADMIN)
        return to_response(await orders.get_order(user, id))

    async def update_order(self, id: UUID, order_update: OrderUpdate) -> OrderResponse:
        user = require_role(Role.USER, Role.ADMIN)
        items = [(item.product_id, item.quantity) for item in order_update.items]
        return to_response(await orders.update_order(user, id, items))

    async def cancel_order(self, id: UUID) -> OrderResponse:
        user = require_role(Role.USER, Role.ADMIN)
        return to_response(await orders.cancel_order(user, id))
