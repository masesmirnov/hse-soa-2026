# Бронирование авиабилетов: gRPC + Redis

Два сервиса со своими базами. Booking Service принимает REST-запросы клиентов и хранит бронирования, Flight Service отвечает за рейсы и места и отдаёт их по gRPC, а чтения кэширует в Redis.

```
Client (REST) → Booking Service → (gRPC, x-api-key) → Flight Service
                      ↓                                   ↓
                 PostgreSQL                 PostgreSQL + Redis (Sentinel)
```

## Запуск

Нужен Docker с Compose.

```bash
docker compose up --build
```

Поднимаются две PostgreSQL, для каждой свой Flyway, Redis master с репликой и три Sentinel, Flight Service на порту 50051 и Booking Service на http://localhost:8080 (Swagger на `/docs`). В базе рейсов уже лежат рейсы на 1–3 апреля 2027 года, например `SU1234` из SVO в LED.

```bash
curl "http://localhost:8080/flights?origin=SVO&destination=LED&date=2027-04-01"
curl -X POST http://localhost:8080/bookings -H "Content-Type: application/json" \
  -d '{"user_id": "u1", "flight_id": "11111111-1111-1111-1111-111111111111", "passenger_name": "Иван Петров", "passenger_email": "ivan@example.com", "seat_count": 2}'
docker compose exec flight-db psql -U flights -d flights -c "SELECT flight_number, available_seats FROM flights;"
```

Flight Service можно звать напрямую через grpcurl по proto-файлу из репозитория:

```bash
grpcurl -plaintext -import-path proto -proto flight/v1/flight_service.proto -H "x-api-key: local-flight-service-key" -d '{"id": "66666666-6666-6666-6666-666666666666", "price_kopecks": 650000}' localhost:50051 flight.v1.FlightService/UpdateFlight
```

## Контракт и кодогенерация

Контракт лежит в [proto/flight/v1/flight_service.proto](proto/flight/v1/flight_service.proto). Методы называются по бизнес-операциям: `SearchFlights`, `GetFlight`, `ReserveSeats`, `ReleaseReservation` и `UpdateFlight` (меняет цену или статус рейса). Все даты передаются как `google.protobuf.Timestamp`, в том числе дата поиска: Booking Service передаёт полночь по UTC, Flight Service берёт из неё дату. Статусы передаются как enum, цена в копейках как `int64`, чтобы не терять точность. Для каждого метода в комментариях перечислены коды ошибок: `NOT_FOUND`, `RESOURCE_EXHAUSTED`, `FAILED_PRECONDITION`, `INVALID_ARGUMENT`, `ALREADY_EXISTS`, `UNAUTHENTICATED`.

Код генерирует `grpc_tools.protoc` в первой стадии Dockerfile каждого сервиса, в git он не попадает. Чтобы посмотреть его локально, хватит одной команды:

```bash
docker build -f flight-service/Dockerfile --target generated --output flight-service/src .
```

REST-контракт Booking Service описан моделями pydantic, FastAPI строит по ним Swagger. Ошибки приходят в формате `{"error_code": "...", "message": "..."}`, коды gRPC переводятся в HTTP так: `NOT_FOUND` в 404, `INVALID_ARGUMENT` в 400, `RESOURCE_EXHAUSTED`, `FAILED_PRECONDITION` и `ALREADY_EXISTS` в 409, `UNAVAILABLE` и `DEADLINE_EXCEEDED` в 503 с общим текстом, чтобы наружу не уходили внутренние адреса из ошибки gRPC. На любой другой код клиент получает 502 с общим текстом, подробности остаются в логе Booking Service.

## Данные

У каждого сервиса своя база и свои миграции Flyway: [flight-service/db/migration](flight-service/db/migration) и [booking-service/db/migration](booking-service/db/migration). Схема в 3NF и ограничения целостности описаны в [docs/er-diagram.md](docs/er-diagram.md).

## Бронирование и транзакции

Создание бронирования: Booking Service сначала генерирует `booking_id`, вызывает `GetFlight` и берёт цену, потом `ReserveSeats`, потом считает `total_price = seat_count * price` и пишет бронь в свою базу. Если `ReserveSeats` вернул ошибку, бронь не создаётся. Если ошибка была `UNAVAILABLE` или `DEADLINE_EXCEEDED`, Flight Service мог успеть закоммитить резервацию, а ответ потерялся, поэтому Booking Service вызывает `ReleaseReservation`. Если места зарезервированы, а запись в базу не прошла, сервис тоже вызывает `ReleaseReservation`, чтобы не оставить висящую резервацию. Компенсация идёт в фоне со своим дедлайном, потому что дедлайн запроса к этому моменту может уже истечь, а клиент сразу получает исходную ошибку. Если компенсация не прошла, Booking Service пишет это в лог и повторяет её, не больше 12 попыток, со случайной паузой, предел которой растёт как 1, 2, 4 с и так далее, но не выше 30 с. Потом он пишет в лог, что сдался. Это фоновые повторы, а им по лекции можно больше попыток и пауз длиннее, чем запросу пользователя. Каждая попытка ещё проходит через Retry с тремя попытками. Повторы здесь на двух уровнях, поэтому, как советует лекция, у них согласован общий бюджет: не больше 36 вызовов на бронь, а пока Circuit Breaker открыт, вызовы во Flight Service не уходят вовсе. Вызов идемпотентен, а `NOT_FOUND` значит, что резервации не было и возвращать нечего.

`ReserveSeats` во Flight Service выполняется одной транзакцией: `SELECT ... FROM flights ... FOR UPDATE`, проверка статуса и свободных мест, `UPDATE flights SET available_seats = available_seats - n`, `INSERT` резервации. Блокировка строки рейса не даёт двум запросам одновременно забрать последнее место: из десяти параллельных броней на рейс с двумя местами проходят ровно две. `ReleaseReservation` тоже одной транзакцией возвращает места и ставит резервации статус `RELEASED`. Статус `EXPIRED` есть в схеме по условию, но истечение резерваций по времени здесь не сделано: если Booking Service упадёт раньше компенсации или все 12 попыток не пройдут, резервация останется `ACTIVE`.

Отмена брони: Booking Service проверяет статус `CONFIRMED`, вызывает `ReleaseReservation` и только после успеха ставит `CANCELLED`. Транзакцию в базе на время gRPC-вызова он не держит: `ReleaseReservation` идемпотентен, и две одновременные отмены вернут места один раз.

## Аутентификация между сервисами

Flight Service проверяет metadata `x-api-key` на каждом вызове в серверном интерцепторе [auth.py](flight-service/src/flight_service/auth.py) и без верного ключа отвечает `UNAUTHENTICATED`. Booking Service добавляет ключ в клиентском интерцепторе. Ключ обоим сервисам передаётся через переменную окружения `FLIGHT_SERVICE_API_KEY`, без неё Flight Service не стартует.

## Кэширование

Стратегия Cache-Aside в [cache.py](flight-service/src/flight_service/cache.py): сначала читаем Redis, при промахе идём в базу и кладём ответ в кэш с TTL 5 минут (`CACHE_TTL_SECONDS`). Кэшируются рейс по ключу `flight:{id}` и результат поиска по ключу `search:{origin}:{destination}:{date}`, где для поиска без даты вместо даты стоит `any`. Значения хранятся как сериализованные protobuf-сообщения.

`ReserveSeats`, `ReleaseReservation` и `UpdateFlight` после коммита удаляют ключ рейса и оба ключа поиска по его маршруту, поэтому в кэше не остаётся устаревших мест и цен. Через секунду те же ключи удаляются ещё раз: если параллельный `GetFlight` прочитал строку до коммита, а записал её в кэш уже после первого удаления, такая устаревшая копия проживёт не больше секунды. Полностью гонку это не закрывает: если такое чтение займёт больше секунды, копия доживёт до конца TTL. Если Redis недоступен, удаление повторяется с паузой 1, 2, 4 с и так далее, пока не пройдёт, но не дольше TTL: после него ключи истекают сами. Каждое обращение пишет в лог `cache hit` или `cache miss`, каждое удаление пишет `cache invalidated`. Если Redis недоступен, сервис пишет предупреждение и читает из базы. Сам клиент `redis-py` у соединений через Sentinel команды не повторяет, поэтому обход кэша стоит не больше таймаута 0,5 с на команду.

Redis работает в режиме Sentinel: master, реплика и три Sentinel с кворумом 2. Клиент `redis.asyncio.sentinel` спрашивает адрес master у Sentinel. У узлов Redis фиксированные IP в отдельной сети `cache`: если остановить контейнер, его DNS-имя пропадает, и Sentinel на поиске имени уходит в режим TILT и не переключает master. Проверка: `docker compose stop redis-master`, через 5–6 секунд Sentinel пишет `+switch-master` и назначает master реплику, а сервис всё это время отвечает из базы.

## Отказоустойчивость Booking Service

Вызовы во Flight Service проходят через три клиентских интерцептора из [interceptors.py](booking-service/src/booking_service/interceptors.py), снаружи внутрь: Circuit Breaker, Retry, API key.

Retry делает до трёх попыток (`GRPC_RETRY_ATTEMPTS`) со случайными паузами до 100 и до 200 мс (`GRPC_RETRY_BASE_DELAY_MS`, предел каждой следующей вдвое больше). Случайный разброс (jitter) нужен, чтобы после общего сбоя клиенты не повторяли запросы одновременно. Повтор бывает только на `UNAVAILABLE` и `DEADLINE_EXCEEDED`, на `INVALID_ARGUMENT`, `NOT_FOUND` и `RESOURCE_EXHAUSTED` ошибка сразу уходит наверх. У каждой попытки свой timeout 2 секунды (`GRPC_TIMEOUT_SECONDS`), а все вызовы одного HTTP-запроса вместе с повторами укладываются в общий дедлайн 5 секунд (`GRPC_DEADLINE_SECONDS`), который ставится при входе запроса. Каждая попытка получает не больше оставшегося времени, и если его не хватает на паузу, повторов больше нет. Поэтому при создании брони `ReserveSeats` получает только то, что осталось после `GetFlight`, а компенсация в фоне отсчитывает свои 5 секунд на каждый вызов. Когда повторы кончились, в лог пишется, сколько было попыток и сколько ушло времени. `ReserveSeats` идемпотентен по `booking_id`: повторный вызов с тем же id возвращает уже созданную резервацию, места второй раз не списываются, а повтор с другим рейсом или числом мест получает `ALREADY_EXISTS`.

Circuit Breaker считает неудачей только `UNAVAILABLE` и `DEADLINE_EXCEEDED` после всех повторов, бизнес-ошибки значат, что сервис жив. Пять неудач за 30 секунд переводят его из `CLOSED` в `OPEN`. В `OPEN` вызовы сразу получают 503 без похода во Flight Service. Через 15 секунд он переходит в `HALF_OPEN` и пропускает один пробный запрос: успех возвращает `CLOSED`, ошибка снова `OPEN`. Параметры задаются переменными `CIRCUIT_BREAKER_FAILURE_THRESHOLD`, `CIRCUIT_BREAKER_WINDOW_SECONDS` и `CIRCUIT_BREAKER_OPEN_TIMEOUT_SECONDS`, переходы видны в логе:

```
ERROR booking_service.grpc retry /flight.v1.FlightService/GetFlight gave up after 3 attempts in 213 ms: UNAVAILABLE
WARNING booking_service.grpc circuit breaker CLOSED -> OPEN
WARNING booking_service.grpc circuit breaker OPEN -> HALF_OPEN
WARNING booking_service.grpc circuit breaker HALF_OPEN -> CLOSED
```

Проверка: `docker compose stop flight-service`, несколько запросов `GET /flights/{id}`, затем `docker compose start flight-service` и через 15 секунд ещё один запрос.
