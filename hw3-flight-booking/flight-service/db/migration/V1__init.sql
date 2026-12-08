CREATE TYPE flight_status AS ENUM ('SCHEDULED', 'DEPARTED', 'CANCELLED', 'COMPLETED');
CREATE TYPE reservation_status AS ENUM ('ACTIVE', 'RELEASED', 'EXPIRED');

CREATE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE airlines (
    code CHAR(2)      PRIMARY KEY CHECK (code ~ '^[A-Z0-9]{2}$'),
    name VARCHAR(100) NOT NULL
);

CREATE TABLE airports (
    code CHAR(3)      PRIMARY KEY CHECK (code ~ '^[A-Z]{3}$'),
    name VARCHAR(100) NOT NULL,
    city VARCHAR(100) NOT NULL
);

CREATE TABLE flights (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    flight_number   VARCHAR(4)    NOT NULL CHECK (flight_number ~ '^[0-9]{1,4}$'),
    airline_code    CHAR(2)       NOT NULL REFERENCES airlines (code),
    origin          CHAR(3)       NOT NULL REFERENCES airports (code),
    destination     CHAR(3)       NOT NULL REFERENCES airports (code),
    departure_time  TIMESTAMPTZ   NOT NULL,
    arrival_time    TIMESTAMPTZ   NOT NULL,
    total_seats     INTEGER       NOT NULL CHECK (total_seats > 0),
    available_seats INTEGER       NOT NULL CHECK (available_seats >= 0),
    price           DECIMAL(12, 2) NOT NULL CHECK (price > 0),
    status          flight_status NOT NULL DEFAULT 'SCHEDULED',
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CHECK (available_seats <= total_seats),
    CHECK (arrival_time > departure_time),
    CHECK (origin <> destination)
);

CREATE UNIQUE INDEX uq_flights_number_departure_date
    ON flights (airline_code, flight_number, ((departure_time AT TIME ZONE 'UTC')::date));
CREATE INDEX idx_flights_route ON flights (origin, destination, departure_time);

CREATE TRIGGER flights_updated_at
    BEFORE UPDATE ON flights
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE seat_reservations (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    flight_id  UUID               NOT NULL REFERENCES flights (id),
    booking_id UUID               NOT NULL UNIQUE,
    seat_count INTEGER            NOT NULL CHECK (seat_count > 0),
    status     reservation_status NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMPTZ        NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ        NOT NULL DEFAULT now()
);

CREATE INDEX idx_seat_reservations_flight ON seat_reservations (flight_id);

CREATE TRIGGER seat_reservations_updated_at
    BEFORE UPDATE ON seat_reservations
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
