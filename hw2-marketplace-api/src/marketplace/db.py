import uuid
from datetime import datetime
from decimal import Decimal

from sqlalchemy import DateTime, FetchedValue, ForeignKey, Numeric, String
from sqlalchemy.dialects.postgresql import ENUM
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from .config import settings

engine = create_async_engine(settings.database_url)
Session = async_sessionmaker(engine, expire_on_commit=False)


class Base(DeclarativeBase):
    __mapper_args__ = {'eager_defaults': True}
    type_annotation_map = {datetime: DateTime(timezone=True)}


class User(Base):
    __tablename__ = 'users'

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    email: Mapped[str] = mapped_column(String(255))
    password_hash: Mapped[str] = mapped_column(String(100))
    role: Mapped[str] = mapped_column(ENUM('USER', 'SELLER', 'ADMIN', name='user_role', create_type=False))
    created_at: Mapped[datetime] = mapped_column(server_default=FetchedValue())


class Product(Base):
    __tablename__ = 'products'

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(String(255))
    description: Mapped[str | None] = mapped_column(String(4000))
    price: Mapped[Decimal] = mapped_column(Numeric(12, 2))
    stock: Mapped[int]
    category: Mapped[str] = mapped_column(String(100))
    status: Mapped[str] = mapped_column(ENUM('ACTIVE', 'INACTIVE', 'ARCHIVED', name='product_status', create_type=False))
    seller_id: Mapped[uuid.UUID] = mapped_column(ForeignKey('users.id'))
    created_at: Mapped[datetime] = mapped_column(server_default=FetchedValue())
    updated_at: Mapped[datetime] = mapped_column(server_default=FetchedValue(), server_onupdate=FetchedValue())


class PromoCode(Base):
    __tablename__ = 'promo_codes'

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    code: Mapped[str] = mapped_column(String(20))
    discount_type: Mapped[str] = mapped_column(ENUM('PERCENTAGE', 'FIXED_AMOUNT', name='discount_type', create_type=False))
    discount_value: Mapped[Decimal] = mapped_column(Numeric(12, 2))
    min_order_amount: Mapped[Decimal] = mapped_column(Numeric(12, 2))
    max_uses: Mapped[int]
    current_uses: Mapped[int] = mapped_column(default=0)
    valid_from: Mapped[datetime]
    valid_until: Mapped[datetime]
    active: Mapped[bool] = mapped_column(default=True)


class Order(Base):
    __tablename__ = 'orders'

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey('users.id'))
    status: Mapped[str] = mapped_column(
        ENUM('CREATED', 'PAYMENT_PENDING', 'PAID', 'SHIPPED', 'COMPLETED', 'CANCELED', name='order_status', create_type=False)
    )
    promo_code_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey('promo_codes.id'))
    total_amount: Mapped[Decimal] = mapped_column(Numeric(12, 2))
    discount_amount: Mapped[Decimal] = mapped_column(Numeric(12, 2), default=Decimal('0'))
    created_at: Mapped[datetime] = mapped_column(server_default=FetchedValue())
    updated_at: Mapped[datetime] = mapped_column(server_default=FetchedValue(), server_onupdate=FetchedValue())

    items: Mapped[list['OrderItem']] = relationship(cascade='all, delete-orphan', lazy='selectin')
    promo_code: Mapped[PromoCode | None] = relationship(lazy='selectin')


class OrderItem(Base):
    __tablename__ = 'order_items'

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    order_id: Mapped[uuid.UUID] = mapped_column(ForeignKey('orders.id'))
    product_id: Mapped[uuid.UUID] = mapped_column(ForeignKey('products.id'))
    quantity: Mapped[int]
    price_at_order: Mapped[Decimal] = mapped_column(Numeric(12, 2))


class UserOperation(Base):
    __tablename__ = 'user_operations'

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey('users.id'))
    operation_type: Mapped[str] = mapped_column(ENUM('CREATE_ORDER', 'UPDATE_ORDER', name='operation_type', create_type=False))
    created_at: Mapped[datetime] = mapped_column(server_default=FetchedValue())
