# Онлайн-кинотеатр: Kafka + ClickHouse

Pipeline событий для аналитики онлайн-кинотеатра. Movie Service принимает и генерирует события просмотров, публикует их в Kafka в формате Avro, ClickHouse сам читает их из топика, Aggregation Service считает бизнес-метрики и пишет их в PostgreSQL и в S3, Grafana показывает дашборд.

```
Movie Service → Kafka (3 брокера, Schema Registry) → ClickHouse (Kafka Engine → MergeTree)
                                                          ↓
                       Grafana ← агрегаты в ClickHouse ← Aggregation Service → PostgreSQL → S3
```

## Запуск

Нужен Docker с Compose.

```bash
docker compose up --build
```

Поднимаются три брокера Kafka, Schema Registry, ClickHouse, PostgreSQL с Flyway, S3-хранилище RustFS, Movie Service, Aggregation Service и Grafana. Одноразовые контейнеры создают топик (`kafka-init`) и регистрируют схему (`schema-init`), потом завершаются. Генератор при старте досыпает историю за 10 прошлых дней и дальше шлёт живой поток, поэтому метрики, retention и дашборд заполнены сразу.

| Что | Где |
|---|---|
| Movie Service, HTTP API | http://localhost:8000/docs |
| Aggregation Service | http://localhost:8001/docs |
| Grafana, дашборд «Онлайн-кинотеатр: аналитика» | http://localhost:3000, вход `admin` / `admin` |
| Schema Registry | http://localhost:8081/subjects |
| ClickHouse HTTP | http://localhost:8123 |
| Консоль S3 | http://localhost:9001, `cinema` / `cinema-secret-key` |

```bash
curl -X POST http://localhost:8000/events -H "Content-Type: application/json" \
  -d '{"user_id": "user-1", "movie_id": "movie-007", "event_type": "VIEW_STARTED", "device_type": "TV", "session_id": "s-1", "progress_seconds": 0}'
docker compose exec clickhouse clickhouse-client --user cinema --password cinema --database cinema \
  --query "SELECT event_date, count(), uniqExact(user_id) FROM movie_events GROUP BY event_date ORDER BY event_date"
curl -X POST http://localhost:8001/aggregate/2026-11-28
curl -X POST http://localhost:8001/export/2026-11-28
```

## Схема события и топик

Схема описана на Avro в [schemas/movie_event.avsc](schemas/movie_event.avsc): все поля из задания, `event_type` и `device_type` как enum, `timestamp` как `timestamp-millis` в UTC, `progress_seconds` как `["null", "int"]`, потому что он есть только у событий просмотра. Avro выбран, потому что ClickHouse читает его из Kafka форматом `AvroConfluent` и сам берёт схему из того же реестра, так что схема описана в одном месте. Контейнер `schema-init` ставит субъекту `movie-events-value` совместимость BACKWARD и регистрирует схему, в логе видно `schema id 1, version 1`. Продюсер не регистрирует схемы сам (`auto.register.schemas=false`) и берёт последнюю версию из реестра, поэтому изменить схему можно только через реестр с проверкой совместимости.

Топик `movie-events`: 3 партиции, `replication.factor=3`, `min.insync.replicas=2`. Ключ партиционирования `user_id`. Все события одного пользователя попадают в одну партицию и читаются по порядку, а это нужно, чтобы `VIEW_STARTED` в сессии шёл раньше `VIEW_FINISHED`. Пользователей много, и нагрузка ровно расходится по партициям. С ключом `movie_id` популярный фильм собрал бы горячую партицию, а события одной сессии всё равно шли бы по порядку, но порядок между фильмами одного пользователя терялся бы.

## Movie Service

[producer](producer) на FastAPI и confluent-kafka. `POST /events` проверяет JSON моделью (enum, длины, `progress_seconds >= 0` и только у событий `VIEW_*`, время со смещением), потом проверяет запись по Avro-схеме из реестра и только потом отправляет. Ошибка валидации даёт 400, успешная отправка 201 с `event_id`, партицией и offset. Если клиент не передал `event_id` и `timestamp`, их проставляет сервис.

Продюсер работает с `acks=all` и `enable.idempotence=true`, поэтому запись подтверждают все реплики из ISR (синхронные реплики), а их не меньше двух, и повторы внутри клиента не дублируют сообщения. Если доставка всё-таки не удалась, сервис делает до 5 попыток со случайными паузами до 100, 200, 400 и 800 мс между ними и только потом отвечает 503. Случайный разброс (jitter) нужен, чтобы после сбоя брокеров повторы не шли одной волной. Внутри каждой попытки клиент Kafka сам повторяет отправку, пока не выйдет `delivery.timeout.ms` в 3 секунды, поэтому общий бюджет запроса ограничен: при упавших брокерах сервис отвечает 503 не позже чем через 17 секунд. Каждая публикация пишется в лог: `published event_id=... event_type=... timestamp=... partition=... offset=...`.

Генератор в [generator.py](producer/src/producer/generator.py) моделирует пользователей: каждый день приходят 40 новых, а вернуться через N дней пользователь может с вероятностью, которая падает с возрастом. Сессия выглядит как в жизни: иногда поиск, потом `VIEW_STARTED` с прогрессом 0, паузы и продолжения с растущим `progress_seconds`, а затем либо `VIEW_FINISHED` с полной длительностью фильма, либо пауза без досмотра. Иногда после досмотра идёт лайк. Популярность фильмов распределена по закону Ципфа. После старта пользователи из истории продолжают возвращаться раз в день с той же вероятностью. История генерируется детерминированно в пределах суток, с `event_id` через `uuid5`, поэтому перезапуск генератора в тот же день не плодит дубли. На следующий день история сдвигается, поэтому перед новым запуском стенд удаляют: `docker compose down`.

## ClickHouse

Таблицы создаются при старте из [clickhouse/init/01_schema.sql](clickhouse/init/01_schema.sql):
- `movie_events_queue` на движке Kafka читает топик в формате `AvroConfluent` и сама берёт схему из Schema Registry по id из сообщения;
- `movie_events` на `ReplacingMergeTree` хранит события: партиции по месяцам, сортировка `(event_date, event_type, movie_id, user_id, event_id)` под запросы за день по типу события, фильму и пользователю;
- `movie_events_mv` перекладывает каждую пачку из Kafka-таблицы в `movie_events`.

Доставка в Kafka at-least-once, поэтому событие может прийти дважды. `ReplacingMergeTree` схлопывает строки с одинаковым ключом сортировки, в который входит `event_id`, а запросы агрегации читают с `FINAL`.

## Интеграционный тест

```bash
docker compose run --rm tests
```

[tests/test_pipeline.py](tests/test_pipeline.py) отправляет событие через HTTP API продюсера и ждёт, пока оно появится в ClickHouse, затем сверяет все поля. Второй тест проверяет, что невалидное событие получает 400 с кодом `VALIDATION_ERROR`. Каждый запуск работает со своим `user_id` и в конце удаляет свои строки, поэтому тест можно гонять сколько угодно раз.

## Aggregation Service

[aggregator](aggregator) работает в своём контейнере и читает только ClickHouse. Раз в `AGGREGATION_INTERVAL_SECONDS` (по умолчанию 60 с) он пересчитывает последние `AGGREGATION_WINDOW_DAYS` дней (по умолчанию 14), чтобы retention досчитывался по мере прихода новых дней. `POST /aggregate/{date}` пересчитывает конкретную дату сразу. Каждый расчёт пишет в лог начало, конец, число обработанных событий и время.

| Метрика | Как считается |
|---|---|
| DAU | `uniqExact(user_id)` за день |
| Среднее время просмотра | `avgIf(progress_seconds, event_type = 'VIEW_FINISHED')` |
| Топ фильмов | `countIf(event_type = 'VIEW_STARTED')` по фильму и `row_number() OVER (ORDER BY views DESC)` |
| Конверсия | `countIf(VIEW_FINISHED) / countIf(VIEW_STARTED)` |
| Retention D1, D7 | когорта это пользователи с первым событием в этот день (`min(event_date)`). Метрика за дату D: доля когорты D−1 (для D7 когорты D−7), у которой есть события в D, поэтому за прошедший день она уже окончательная |

Результаты материализуются в ClickHouse в таблицы `daily_metrics`, `daily_top_movies` и `retention_cohorts` на `ReplacingMergeTree(computed_at)`: повторный расчёт за ту же дату добавляет строку, и при чтении с `FINAL` остаётся последняя. Для heatmap в `retention_cohorts` по каждой когорте лежат дни 0–7: размер когорты через `max(...) OVER ()`, прошедший день без вернувшихся записывается нулём. Затем они пишутся в PostgreSQL, схема в [aggregator/db/migration/V1__init.sql](aggregator/db/migration/V1__init.sql): `daily_metrics (metric_date, metric_name, value, computed_at)` с первичным ключом по дате и имени и `daily_top_movies`. Запись идемпотентная: `INSERT ... ON CONFLICT DO UPDATE` для метрик, удаление и вставка топа в одной транзакции. При ошибке подключения к PostgreSQL сервис делает до 3 попыток с паузой, а если не помогло, день пересчитается в следующем цикле.

## Grafana

Datasource ClickHouse и дашборд подключаются провижинингом из [grafana](grafana), плагин ClickHouse ставится при старте. Дашборд читает только агрегаты из таблиц выше, сырые события он не трогает:
- Retention по когортам: строки это когорты по дню первой активности, столбцы Day 0–Day 7, в ячейке доля вернувшихся;
- DAU, конверсия просмотра и среднее время просмотра по дням;
- топ фильмов за вчера.

## Экспорт в S3

S3-хранилище здесь RustFS, совместимый с S3 аналог MinIO: MinIO перестал публиковать образы. В первом цикле нового дня Aggregation Service выгружает агрегаты за вчера из PostgreSQL в `s3://movie-analytics/daily/YYYY-MM-DD/aggregates.json`: все метрики дня с временем вычисления и топ фильмов. Ещё раз вчерашний день выгружается, только если в нём прибавились события: они пришли с опозданием или генератор ещё досылает историю после старта. Повторная выгрузка за ту же дату перезаписывает файл. `POST /export/{date}` выгружает конкретную дату вручную. Если PostgreSQL или S3 недоступны, ошибка пишется в лог, дата запоминается и выгружается в следующем цикле.

## Отказоустойчивость Kafka

Три брокера в режиме KRaft, каждый одновременно контроллер: с двумя контроллерами кворум не пережил бы отказа одного. У топика RF=3 и `min.insync.replicas=2`, у служебных топиков тоже RF=3, Schema Registry хранит схемы в топике `_schemas` с RF=3. Health check есть у всех долгоживущих контейнеров. Проверка: `docker compose stop kafka-2`, продюсер и ClickHouse продолжают работать на двух брокерах.
