from uuid import UUID

from marketplace import products
from marketplace.db import Product
from marketplace.money import money
from marketplace.responses import created, no_content
from marketplace.security import require_role
from marketplace_api.apis.products_api_base import BaseProductsApi
from marketplace_api.models.product_create import ProductCreate
from marketplace_api.models.product_page import ProductPage
from marketplace_api.models.product_response import ProductResponse
from marketplace_api.models.product_status import ProductStatus
from marketplace_api.models.product_update import ProductUpdate
from marketplace_api.models.role import Role


def to_response(product: Product) -> ProductResponse:
    return ProductResponse(
        id=product.id,
        name=product.name,
        description=product.description,
        price=float(product.price),
        stock=product.stock,
        category=product.category,
        status=ProductStatus(product.status),
        seller_id=product.seller_id,
        created_at=product.created_at,
        updated_at=product.updated_at,
    )


def to_fields(body: ProductCreate | ProductUpdate) -> dict:
    return {
        'name': body.name,
        'description': body.description,
        'price': money(body.price),
        'stock': body.stock,
        'category': body.category,
        'status': body.status.value,
    }


class ProductsApi(BaseProductsApi):
    async def list_products(self, page: int, size: int, status: ProductStatus | None, category: str | None) -> ProductPage:
        found, total = await products.list_products(page, size, status.value if status else None, category)
        return ProductPage(items=[to_response(product) for product in found], total_elements=total, page=page, size=size)

    async def create_product(self, product_create: ProductCreate):
        user = require_role(Role.SELLER, Role.ADMIN)
        return created(to_response(await products.create_product(user, to_fields(product_create))))

    async def get_product(self, id: UUID) -> ProductResponse:
        return to_response(await products.get_product(id))

    async def update_product(self, id: UUID, product_update: ProductUpdate) -> ProductResponse:
        user = require_role(Role.SELLER, Role.ADMIN)
        return to_response(await products.update_product(user, id, to_fields(product_update)))

    async def archive_product(self, id: UUID):
        user = require_role(Role.SELLER, Role.ADMIN)
        await products.archive_product(user, id)
        return no_content()
