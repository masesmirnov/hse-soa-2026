CREATE TYPE booking_status AS ENUM ('CONFIRMED', 'CANCELLED');

CREATE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE bookings (
    id              UUID PRIMARY KEY,
    user_id         VARCHAR(64)    NOT NULL,
    flight_id       UUID           NOT NULL,
    passenger_name  VARCHAR(200)   NOT NULL,
    passenger_email VARCHAR(255)   NOT NULL,
    seat_count      INTEGER        NOT NULL CHECK (seat_count > 0),
    total_price     DECIMAL(12, 2) NOT NULL CHECK (total_price > 0),
    status          booking_status NOT NULL DEFAULT 'CONFIRMED',
    created_at      TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE INDEX idx_bookings_user ON bookings (user_id, created_at DESC);

CREATE TRIGGER bookings_updated_at
    BEFORE UPDATE ON bookings
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
