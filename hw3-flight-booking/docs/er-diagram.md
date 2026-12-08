# ER-диаграмма

Две базы: `flights` у Flight Service и `bookings` у Booking Service. Связи между базами только логические, через id, внешних ключей между сервисами нет.

```mermaid
erDiagram
    airlines ||--o{ flights : "выполняет"
    airports ||--o{ flights : "вылет из (origin)"
    airports ||--o{ flights : "прилёт в (destination)"
    flights ||--o{ seat_reservations : "места"

    airlines {
        char(2) code PK "IATA-код авиакомпании, SU"
        varchar(100) name
    }
    airports {
        char(3) code PK "IATA-код аэропорта, SVO"
        varchar(100) name
        varchar(100) city
    }
    flights {
        uuid id PK
        varchar(4) flight_number "цифры номера, UNIQUE с airline_code и датой вылета UTC"
        char(2) airline_code FK "код авиакомпании, начало полного номера SU1234"
        char(3) origin FK
        char(3) destination FK "не равен origin"
        timestamptz departure_time
        timestamptz arrival_time "позже departure_time"
        int total_seats "больше 0"
        int available_seats "от 0 до total_seats"
        decimal price "DECIMAL(12,2), больше 0"
        flight_status status "SCHEDULED, DEPARTED, CANCELLED, COMPLETED"
        timestamptz created_at
        timestamptz updated_at
    }
    seat_reservations {
        uuid id PK
        uuid flight_id FK
        uuid booking_id UK "id бронирования из Booking Service"
        int seat_count "больше 0"
        reservation_status status "ACTIVE, RELEASED, EXPIRED"
        timestamptz created_at
        timestamptz updated_at
    }
    bookings {
        uuid id PK "он же booking_id в seat_reservations"
        varchar(64) user_id
        uuid flight_id "id рейса из Flight Service"
        varchar(200) passenger_name
        varchar(255) passenger_email
        int seat_count "больше 0"
        decimal total_price "DECIMAL(12,2), больше 0, цена на момент брони"
        booking_status status "CONFIRMED, CANCELLED"
        timestamptz created_at
        timestamptz updated_at
    }
```

Почему это 3NF. В каждой таблице все неключевые поля зависят только от первичного ключа. Название авиакомпании зависит от её кода, а не от рейса, поэтому вынесено в `airlines`. Город и название аэропорта зависят от IATA-кода, поэтому вынесены в `airports`. Код авиакомпании не дублируется в номере рейса: в `flight_number` лежат только цифры, а полный номер `SU1234` собирается в запросе как `airline_code || flight_number`. Иначе `airline_code` зависел бы от части номера, и можно было бы записать рейс `SU1234` авиакомпании `DP`. Дата вылета для уникальности берётся выражением в индексе `UNIQUE (airline_code, flight_number, (departure_time AT TIME ZONE 'UTC')::date)`, отдельной колонки под неё нет.

Два поля хранятся намеренно, хотя их можно вычислить. `available_seats` равно `total_seats` минус места активных резерваций, но это счётчик, который требует условие: его проверяет и уменьшает `ReserveSeats` под `SELECT ... FOR UPDATE` в одной транзакции с созданием резервации, поэтому он не расходится с резервациями. `total_price` в `bookings` это снимок цены на момент бронирования, а не значение из текущей цены рейса.

Ограничения целостности заданы в миграциях через CHECK: свободных мест не меньше нуля и не больше общего числа, места и цена строго положительные, прилёт позже вылета, аэропорты вылета и прилёта разные, коды проверяются регулярным выражением. Одной брони соответствует ровно одна резервация благодаря `UNIQUE (booking_id)`.
