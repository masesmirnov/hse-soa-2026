CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id         text,
    zone_id            text,
    available_quantity int,
    reserved_quantity  int,
    last_event_at      timestamp,
    PRIMARY KEY ((product_id, zone_id))
);

CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id         text,
    zone_id            text,
    available_quantity int,
    reserved_quantity  int,
    total_available    int STATIC,
    total_reserved     int STATIC,
    PRIMARY KEY ((product_id), zone_id)
);

CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id            text,
    product_id         text,
    available_quantity int,
    reserved_quantity  int,
    PRIMARY KEY ((zone_id), product_id)
);

CREATE TABLE IF NOT EXISTS orders (
    order_id      text,
    product_id    text,
    zone_id       text,
    quantity      int,
    status        text STATIC,
    created_at    timestamp STATIC,
    completed_at  timestamp STATIC,
    last_event_at timestamp STATIC,
    PRIMARY KEY ((order_id), product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS inventory_history (
    product_id     text,
    event_date     date,
    event_time     timestamp,
    event_id       uuid,
    event_type     text,
    zone_id        text,
    to_zone_id     text,
    quantity       int,
    schema_version int,
    PRIMARY KEY ((product_id, event_date), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id     uuid PRIMARY KEY,
    processed_at timestamp
) WITH default_time_to_live = 604800;
