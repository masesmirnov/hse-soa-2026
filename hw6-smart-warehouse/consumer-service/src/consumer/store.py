import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from cassandra.cluster import Session
from cassandra.query import UNSET_VALUE, BatchStatement, BatchType

MAX_CLOCK_AHEAD = timedelta(days=1)


class ProcessingError(Exception):
    def __init__(self, code: str, reason: str):
        super().__init__(reason)
        self.code = code
        self.reason = reason


@dataclass
class Stock:
    available: int = 0
    reserved: int = 0
    last_event_at: datetime | None = None


class WarehouseStore:
    def __init__(self, session: Session):
        self.session = session
        self.select_stock = session.prepare(
            'SELECT available_quantity, reserved_quantity, last_event_at FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?'
        )
        self.select_totals = session.prepare(
            'SELECT total_available, total_reserved FROM inventory_by_product WHERE product_id = ? LIMIT 1'
        )
        self.select_processed = session.prepare('SELECT event_id FROM processed_events WHERE event_id = ?')
        self.select_order = session.prepare('SELECT status, last_event_at, product_id, zone_id, quantity FROM orders WHERE order_id = ?')
        self.update_product_zone = session.prepare(
            'UPDATE inventory_by_product_zone SET available_quantity = ?, reserved_quantity = ?, last_event_at = ? WHERE product_id = ? AND zone_id = ?'
        )
        self.update_product = session.prepare(
            'UPDATE inventory_by_product SET available_quantity = ?, reserved_quantity = ?, total_available = ?, total_reserved = ? '
            'WHERE product_id = ? AND zone_id = ?'
        )
        self.update_zone = session.prepare(
            'UPDATE inventory_by_zone SET available_quantity = ?, reserved_quantity = ? WHERE zone_id = ? AND product_id = ?'
        )
        self.insert_history = session.prepare(
            'INSERT INTO inventory_history (product_id, event_date, event_time, event_id, event_type, zone_id, to_zone_id, quantity, schema_version, supplier_id) '
            'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)'
        )
        self.upsert_order = session.prepare(
            'UPDATE orders SET status = ?, created_at = ?, completed_at = ?, last_event_at = ? WHERE order_id = ?'
        )
        self.insert_order_item = session.prepare(
            'INSERT INTO orders (order_id, product_id, zone_id, quantity) VALUES (?, ?, ?, ?)'
        )
        self.insert_processed = session.prepare('INSERT INTO processed_events (event_id, processed_at) VALUES (?, ?)')

    def is_processed(self, event_id: uuid.UUID) -> bool:
        return self.session.execute(self.select_processed, (event_id,)).one() is not None

    def stock(self, product_id: str, zone_id: str) -> Stock:
        row = self.session.execute(self.select_stock, (product_id, zone_id)).one()
        if row is None:
            return Stock()
        return Stock(row.available_quantity, row.reserved_quantity, row.last_event_at.replace(tzinfo=timezone.utc))

    def totals(self, product_id: str) -> tuple[int, int]:
        row = self.session.execute(self.select_totals, (product_id,)).one()
        return (row.total_available or 0, row.total_reserved or 0) if row else (0, 0)

    def prepare(self, event_type: str, event: dict, schema_version: int, written_at: datetime) -> tuple[str, BatchStatement | None]:
        event_id = event['event_id']
        if self.is_processed(event_id):
            return 'duplicate', None
        if event['timestamp'] > written_at + MAX_CLOCK_AHEAD:
            raise ProcessingError('VALIDATION_ERROR', f'Timestamp {event["timestamp"].isoformat()} is more than a day ahead of the Kafka write time')
        handler = getattr(self, f'_{event_type.lower()}')
        batch = BatchStatement(batch_type=BatchType.LOGGED)
        outcome = handler(batch, event, schema_version)
        batch.add(self.insert_processed, (event_id, datetime.now(timezone.utc)))
        return outcome, batch

    def _is_stale(self, stock: Stock, moment: datetime) -> bool:
        return stock.last_event_at is not None and moment < stock.last_event_at

    def _write_stock(self, batch, product_id: str, zone_id: str, stock: Stock, totals: tuple[int, int], moment: datetime) -> None:
        last_event_at = max(moment, stock.last_event_at) if stock.last_event_at else moment
        batch.add(self.update_product_zone, (stock.available, stock.reserved, last_event_at, product_id, zone_id))
        batch.add(self.update_product, (stock.available, stock.reserved, totals[0], totals[1], product_id, zone_id))
        batch.add(self.update_zone, (stock.available, stock.reserved, zone_id, product_id))

    def _history(self, batch, event: dict, event_type: str, version: int, zone_id: str | None, quantity: int,
                 to_zone_id: str | None = None, supplier_id: str | None = None) -> None:
        batch.add(self.insert_history, (
            event['product_id'], event['timestamp'].date(), event['timestamp'], event['event_id'], event_type,
            zone_id, to_zone_id or UNSET_VALUE, quantity, version, supplier_id or UNSET_VALUE,
        ))

    def _change_stock(self, batch, event: dict, event_type: str, version: int, available_delta: int, reserved_delta: int,
                      supplier_id: str | None = None) -> str:
        product_id, zone_id, quantity = event['product_id'], event['zone_id'], event['quantity']
        if quantity <= 0:
            raise ProcessingError('VALIDATION_ERROR', f'Invalid quantity: {quantity} (must be positive)')
        stock = self.stock(product_id, zone_id)
        if self._is_stale(stock, event['timestamp']):
            return 'stale'
        available = stock.available + available_delta * quantity
        reserved = stock.reserved + reserved_delta * quantity
        if available < 0:
            raise ProcessingError('INSUFFICIENT_STOCK', f'Only {stock.available} available in {zone_id}, requested {quantity}')
        if reserved < 0:
            raise ProcessingError('INSUFFICIENT_RESERVE', f'Only {stock.reserved} reserved in {zone_id}, requested {quantity}')
        total_available, total_reserved = self.totals(product_id)
        totals = (total_available + available - stock.available, total_reserved + reserved - stock.reserved)
        self._write_stock(batch, product_id, zone_id, Stock(available, reserved, stock.last_event_at), totals, event['timestamp'])
        self._history(batch, event, event_type, version, zone_id, quantity, supplier_id=supplier_id)
        return 'applied'

    def _product_received(self, batch, event: dict, version: int) -> str:
        supplier_id = event.get('supplier_id') if version >= 2 else None
        return self._change_stock(batch, event, 'PRODUCT_RECEIVED', version, 1, 0, supplier_id)

    def _product_shipped(self, batch, event: dict, version: int) -> str:
        return self._change_stock(batch, event, 'PRODUCT_SHIPPED', version, -1, 0)

    def _product_reserved(self, batch, event: dict, version: int) -> str:
        return self._change_stock(batch, event, 'PRODUCT_RESERVED', version, -1, 1)

    def _product_released(self, batch, event: dict, version: int) -> str:
        return self._change_stock(batch, event, 'PRODUCT_RELEASED', version, 1, -1)

    def _product_moved(self, batch, event: dict, version: int) -> str:
        product_id, source_zone, target_zone, quantity = event['product_id'], event['from_zone_id'], event['to_zone_id'], event['quantity']
        if quantity <= 0:
            raise ProcessingError('VALIDATION_ERROR', f'Invalid quantity: {quantity} (must be positive)')
        if source_zone == target_zone:
            raise ProcessingError('VALIDATION_ERROR', 'from_zone_id and to_zone_id must differ')
        source, target = self.stock(product_id, source_zone), self.stock(product_id, target_zone)
        if self._is_stale(source, event['timestamp']) or self._is_stale(target, event['timestamp']):
            return 'stale'
        if source.available < quantity:
            raise ProcessingError('INSUFFICIENT_STOCK', f'Only {source.available} available in {source_zone}, requested {quantity}')
        totals = self.totals(product_id)
        source.available -= quantity
        target.available += quantity
        self._write_stock(batch, product_id, source_zone, source, totals, event['timestamp'])
        self._write_stock(batch, product_id, target_zone, target, totals, event['timestamp'])
        self._history(batch, event, 'PRODUCT_MOVED', version, source_zone, quantity, to_zone_id=target_zone)
        return 'applied'

    def _inventory_counted(self, batch, event: dict, version: int) -> str:
        product_id, zone_id, counted = event['product_id'], event['zone_id'], event['counted_quantity']
        if counted < 0:
            raise ProcessingError('VALIDATION_ERROR', f'Invalid counted_quantity: {counted} (must not be negative)')
        stock = self.stock(product_id, zone_id)
        if self._is_stale(stock, event['timestamp']):
            return 'stale'
        total_available, total_reserved = self.totals(product_id)
        totals = (total_available + counted - stock.available, total_reserved)
        self._write_stock(batch, product_id, zone_id, Stock(counted, stock.reserved, stock.last_event_at), totals, event['timestamp'])
        self._history(batch, event, 'INVENTORY_COUNTED', version, zone_id, counted)
        return 'applied'

    def _order_created(self, batch, event: dict, version: int) -> str:
        order_id = event['order_id']
        if not event['items']:
            raise ProcessingError('VALIDATION_ERROR', f'Order {order_id} has no items')
        if self.session.execute(self.select_order, (order_id,)).one() is not None:
            raise ProcessingError('ORDER_ALREADY_EXISTS', f'Order {order_id} already exists')
        quantities = Counter()
        for item in event['items']:
            if item['quantity'] <= 0:
                raise ProcessingError('VALIDATION_ERROR', f'Invalid quantity: {item["quantity"]} (must be positive)')
            quantities[(item['product_id'], item['zone_id'])] += item['quantity']
        stocks = {key: self.stock(*key) for key in quantities}
        for (product_id, zone_id), quantity in quantities.items():
            if stocks[(product_id, zone_id)].available < quantity:
                raise ProcessingError('INSUFFICIENT_STOCK', f'Only {stocks[(product_id, zone_id)].available} of {product_id} available in {zone_id}, requested {quantity}')
        totals = {product_id: self.totals(product_id) for product_id, _ in quantities}
        for (product_id, zone_id), quantity in quantities.items():
            stock = stocks[(product_id, zone_id)]
            stock.available -= quantity
            stock.reserved += quantity
            totals[product_id] = (totals[product_id][0] - quantity, totals[product_id][1] + quantity)
            batch.add(self.insert_order_item, (order_id, product_id, zone_id, quantity))
        for (product_id, zone_id), stock in stocks.items():
            self._write_stock(batch, product_id, zone_id, stock, totals[product_id], stock.last_event_at)
        batch.add(self.upsert_order, ('CREATED', event['timestamp'], UNSET_VALUE, event['timestamp'], order_id))
        return 'applied'

    def _order_completed(self, batch, event: dict, version: int) -> str:
        order_id = event['order_id']
        items = list(self.session.execute(self.select_order, (order_id,)))
        if not items:
            raise ProcessingError('ORDER_NOT_FOUND', f'Order {order_id} does not exist')
        order = items[0]
        if event['timestamp'] < order.last_event_at.replace(tzinfo=timezone.utc):
            return 'stale'
        if order.status != 'CREATED':
            raise ProcessingError('INVALID_ORDER_STATE', f'Order {order_id} is {order.status}')
        stocks = {(item.product_id, item.zone_id): self.stock(item.product_id, item.zone_id) for item in items}
        totals = {item.product_id: self.totals(item.product_id) for item in items}
        for item in items:
            stock = stocks[(item.product_id, item.zone_id)]
            if stock.reserved < item.quantity:
                raise ProcessingError('INSUFFICIENT_RESERVE', f'Only {stock.reserved} of {item.product_id} reserved in {item.zone_id}')
            stock.reserved -= item.quantity
            totals[item.product_id] = (totals[item.product_id][0], totals[item.product_id][1] - item.quantity)
        for (product_id, zone_id), stock in stocks.items():
            self._write_stock(batch, product_id, zone_id, stock, totals[product_id], stock.last_event_at)
        batch.add(self.upsert_order, ('COMPLETED', UNSET_VALUE, event['timestamp'], event['timestamp'], order_id))
        return 'applied'
