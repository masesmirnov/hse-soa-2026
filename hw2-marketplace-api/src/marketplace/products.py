import uuid

from sqlalchemy import func, select

from marketplace_api.models.error_code import ErrorCode
from marketplace_api.models.role import Role

from .db import Product, Session
from .errors import ApiError
from .security import CurrentUser


async def list_products(page: int, size: int, status: str | None, category: str | None) -> tuple[list[Product], int]:
    query = select(Product)
    if status is not None:
        query = query.where(Product.status == status)
    if category is not None:
        query = query.where(Product.category == category)
    async with Session() as session:
        total = await session.scalar(select(func.count()).select_from(query.subquery()))
        products = await session.scalars(
            query.order_by(Product.created_at.desc(), Product.id).offset(page * size).limit(size)
        )
        return list(products), total


async def get_product(product_id: uuid.UUID) -> Product:
    async with Session() as session:
        product = await session.get(Product, product_id)
    if product is None:
        raise ApiError(ErrorCode.PRODUCT_NOT_FOUND, f'Product {product_id} not found', {'product_id': str(product_id)})
    return product


async def create_product(user: CurrentUser, fields: dict) -> Product:
    product = Product(**fields, seller_id=user.id)
    async with Session.begin() as session:
        session.add(product)
    return product


async def _owned_product(session, user: CurrentUser, product_id: uuid.UUID) -> Product:
    product = await session.get(Product, product_id, with_for_update=True)
    if product is None:
        raise ApiError(ErrorCode.PRODUCT_NOT_FOUND, f'Product {product_id} not found', {'product_id': str(product_id)})
    if user.role == Role.SELLER and product.seller_id != user.id:
        raise ApiError(ErrorCode.ACCESS_DENIED, 'Sellers can change only their own products')
    return product


async def update_product(user: CurrentUser, product_id: uuid.UUID, fields: dict) -> Product:
    async with Session.begin() as session:
        product = await _owned_product(session, user, product_id)
        for name, value in fields.items():
            setattr(product, name, value)
    return product


async def archive_product(user: CurrentUser, product_id: uuid.UUID) -> None:
    async with Session.begin() as session:
        product = await _owned_product(session, user, product_id)
        product.status = 'ARCHIVED'
