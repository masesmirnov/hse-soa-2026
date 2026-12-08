# Умный склад: Kafka + Cassandra

Event-driven система управления складом. WMS Service публикует события складских операций в Kafka, Consumer Service читает их, ведёт актуальное состояние склада в кластере Cassandra из трёх нод, проблемные события отправляет в DLQ, а метрики отдаёт Prometheus и Grafana.

```
WMS Service → Kafka warehouse-events (Avro, Schema Registry) → Consumer Service → Cassandra, 3 ноды
                                                                     ↓          ↘
                                                       warehouse-events-dlq    /metrics → Prometheus → Grafana
```

## Запуск

Нужен Docker с Compose, на всё около 6 ГБ памяти.

```bash
docker compose up --build
```

Ноды Cassandra стартуют по очереди, поэтому полный запуск занимает 3–5 минут. Одноразовые контейнеры создают топики (`kafka-init`), регистрируют схемы событий (`schema-init`) и применяют миграции Cassandra (`cassandra-migrations`), потом завершаются.

| Что | Где |
|---|---|
| WMS Service, HTTP API | http://localhost:8080/docs |
| Consumer, метрики и health | http://localhost:8000/metrics, http://localhost:8000/health |
| Prometheus и алерты | http://localhost:9090/alerts |
| Grafana, дашборд «Склад: consumer» | http://localhost:3000, вход `admin` / `admin` |
| Schema Registry | http://localhost:8081/subjects |

Отправить событие и посмотреть состояние:

```bash
curl -X POST http://localhost:8080/events -H "Content-Type: application/json" \
  -d '{"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 100}'
docker exec cassandra-1 cqlsh -k warehouse -e "CONSISTENCY QUORUM; SELECT * FROM inventory_by_product_zone WHERE product_id = 'SKU-001' AND zone_id = 'ZONE-A';"
```

WMS принимает любое из восьми событий: `PRODUCT_RECEIVED`, `PRODUCT_SHIPPED`, `PRODUCT_MOVED` (`from_zone_id`, `to_zone_id`), `PRODUCT_RESERVED`, `PRODUCT_RELEASED`, `INVENTORY_COUNTED` (`counted_quantity`), `ORDER_CREATED` (`order_id`, `items` с `product_id`, `zone_id`, `quantity`) и `ORDER_COMPLETED`. Поля `event_id` и `timestamp` можно передать, чтобы повторить событие или отправить его задним числом. WMS проверяет только схему и длину строк (до 64 символов): событие с отрицательным количеством он пропустит, а бизнес-правила проверяет consumer.

## Kafka consumer

Consumer в группе `warehouse-state-consumer` с выключенным автокоммитом. Offset коммитится синхронно только после того, как событие записано в Cassandra или отправлено в DLQ, поэтому семантика at-least-once. После рестарта consumer продолжает с последнего закоммиченного offset. Если коммит offset не удался, это пишется в лог, а событие придёт ещё раз и будет распознано как дубль. Каждое событие пишется в лог: `processed event_id=... event_type=... schema_version=... partition=... offset=... outcome=...`.

Если Cassandra или Schema Registry временно недоступны (`Unavailable`, таймаут, нет живых нод, ошибка сети или ответ 5xx у реестра), consumer повторяет вызов на месте, пока зависимость не ответит: пауза случайная до 0,5, 1, 2, 4 с и дальше не больше 30 с (экспоненциальный back-off с верхним пределом и jitter, чтобы повторы не шли одной волной). Свои повторы у драйвера Cassandra (`FallthroughRetryPolicy`) и у клиента реестра (`max.retries: 0`) выключены, чтобы повторы были на одном уровне. Если ошибка случилась уже на записи batch, повторяется тот же batch с теми же значениями, без нового чтения: после таймаута неизвестно, записался ли он, часть таблиц может быть уже обновлена, а пересчёт от такого состояния применил бы событие дважды. Схему события consumer спрашивает у реестра один раз и дальше держит в памяти. В лог пишется начало сбоя, а после успешного вызова — сколько было попыток и времени и какая была последняя ошибка.

Числа попыток здесь нет сознательно, и это отступление от слайда 18 лекции 10 («Определить максимальное кол-во попыток»): после последней попытки событию некуда деться без потери. В DLQ по лекции уходит сообщение с постоянной ошибкой, а здесь ошибка не в событии, а в хранилище: в DLQ ушли бы все события подряд, а следующие события того же товара применились бы к остатку без них. Коммитить offset без записи нельзя по условию, и цикл обработки по условию не должен падать. Для зависимости, которой нужно время на восстановление, лекция советует back-off с верхним пределом паузы и jitter, поэтому ограничена пауза, а не число попыток. Пока идут повторы, цикл не падает, при недоступной Cassandra `/health` отвечает 503, лаг растёт. Если ожидание длится дольше 5 минут (`max.poll.interval.ms`), Kafka выводит consumer из группы, коммит после записи не пройдёт, и событие придёт ещё раз как дубль.

Отправку в DLQ клиент Kafka повторяет сам в пределах 10 секунд (`delivery.timeout.ms`). Если и тогда DLQ недоступен, consumer завершается без коммита: отправить событие некуда, а второй уровень повторов поверх клиента не нужен. Контейнер перезапускается сам (`restart: unless-stopped`) и читает событие снова.

Ключ сообщения в Kafka это `product_id`, а для заказов `order_id`. События одного товара попадают в одну партицию и обрабатываются по порядку. Consumer работает одним экземпляром, а все изменения одного события он сначала читает, потом пишет. При нескольких экземплярах заказ из одной партиции и событие того же товара из другой могли бы одновременно менять одну строку остатков, поэтому масштабировать consumer можно только вместе с переходом на ключ, который сводит заказ и его товары в одну партицию.

## Модель данных в Cassandra

Миграции лежат в [migrations](migrations) и применяются при старте контейнером `cassandra-migrations`: он создаёт keyspace и выполняет `V*.cql` по порядку, запоминая применённые в таблице `schema_migrations`.

| Таблица | Ключ | Запрос |
|---|---|---|
| `inventory_by_product_zone` | `((product_id, zone_id))` | остаток товара в зоне: одна партиция, одна строка |
| `inventory_by_product` | `((product_id), zone_id)` + статические `total_available`, `total_reserved` | все зоны товара одной партицией, итог по товару лежит в статических колонках партиции |
| `inventory_by_zone` | `((zone_id), product_id)` | все товары в зоне |
| `orders` | `((order_id), product_id, zone_id)` + статические `status`, `created_at`, `completed_at`, `last_event_at` | заказ одной партицией: позиции строками, статус в статических колонках |
| `inventory_history` | `((product_id, event_date), event_time, event_id)` | история событий товара за день для аудита, новые сверху, пишутся события `PRODUCT_*` и `INVENTORY_COUNTED`, а заказы видны в `orders`; день в ключе не даёт партиции товара расти без предела |
| `processed_events` | `(event_id)`, TTL 7 дней | какие события уже применены |

Таблицы спроектированы под запросы, JOIN нет. Остатки денормализованы в три таблицы, чтобы каждый запрос из задания читал одну партицию. Partition key выбран по тому, что стоит в `WHERE`: товар и зона, товар, зона. Clustering key сортирует строки внутри партиции: зоны внутри товара, товары внутри зоны, события товара за день по времени.

## Обработка событий

| Событие | Что меняется |
|---|---|
| `PRODUCT_RECEIVED` | `available += quantity` |
| `PRODUCT_SHIPPED` | `available -= quantity` |
| `PRODUCT_MOVED` | `available -= quantity` в исходной зоне, `+= quantity` в целевой |
| `PRODUCT_RESERVED` | `available -= quantity`, `reserved += quantity` |
| `PRODUCT_RELEASED` | `reserved -= quantity`, `available += quantity` |
| `INVENTORY_COUNTED` | `available = counted_quantity` |
| `ORDER_CREATED` | заказ в статусе `CREATED`, резерв по каждой позиции |
| `ORDER_COMPLETED` | заказ `COMPLETED`, `reserved -= quantity` по позициям |

Обработка детерминирована: результат зависит только от события и сохранённого состояния. Одно событие меняет все связанные таблицы одним `LOGGED BATCH`, в него же входит отметка в `processed_events`. Logged batch Cassandra применяет целиком: сначала записывает batch в batchlog на других нодах и, если координатор упадёт посередине, доприменяет его оттуда. Это атомарность без изоляции: в итоге применятся все изменения, но в моменте читатель может увидеть одну таблицу уже обновлённой, а другую ещё нет.

Идемпотентность: перед обработкой consumer ищет `event_id` в `processed_events` и пропускает дубль. Отметка ставится в том же batch, что и изменения, поэтому повтор после падения между записью и коммитом offset тоже распознаётся.

События вне порядка: в `inventory_by_product_zone` хранится `last_event_at`, время последнего применённого события товара. Если пришло событие товара старше, оно пропускается и в лог пишется `outcome=stale`. Заказы идут с ключом `order_id` в другую партицию, и их порядок относительно событий товара не гарантирован, поэтому они меняют остаток дельтой и не трогают `last_event_at` остатка. Порядок событий самого заказа проверяется по `last_event_at` в `orders`. Событие, время которого опережает запись сообщения в Kafka больше чем на сутки, уходит в DLQ как `VALIDATION_ERROR`, иначе оно навсегда сделало бы устаревшими все следующие события товара. Время сравнивается со временем записи в Kafka, а не с текущим, чтобы при повторном чтении результат был тем же.

## Dead Letter Queue

Если событие нельзя применить, consumer отправляет его в топик `warehouse-events-dlq` и коммитит offset, обработка дальше не блокируется. В DLQ уходит JSON с исходным событием, кодом и текстом ошибки, временем и местом в Kafka:

```json
{"original_event": {"event_id": "...", "product_id": "SKU-005", "zone_id": "ZONE-A", "quantity": -5, ...},
 "event_type": "PRODUCT_SHIPPED", "schema_version": 1,
 "error_reason": "Invalid quantity: -5 (must be positive)", "error_code": "VALIDATION_ERROR",
 "failed_at": "2026-12-01T12:00:00+00:00", "kafka_metadata": {"topic": "warehouse-events", "partition": 2, "offset": 41}}
```

Коды ошибок: `VALIDATION_ERROR` (количество не больше нуля, отрицательный пересчёт, одинаковые зоны при перемещении, заказ без позиций, время события опережает запись в Kafka больше чем на сутки), `INSUFFICIENT_STOCK`, `INSUFFICIENT_RESERVE`, `ORDER_NOT_FOUND`, `ORDER_ALREADY_EXISTS`, `INVALID_ORDER_STATE`, `PROCESSING_ERROR` (событие не удалось прочитать или Cassandra отклонила запрос как неверный).

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic warehouse-events-dlq --from-beginning
```

## Кластер Cassandra

Три ноды `cassandra-1`, `cassandra-2`, `cassandra-3` в одном кластере, keyspace с `NetworkTopologyStrategy` и `replication_factor = 3`. Запись идёт с `QUORUM`, то есть подтверждается двумя репликами из трёх. Consumer подключается драйвером `scylla-driver`: это совместимый форк `cassandra-driver` с тем же модулем `cassandra`, а у самого `cassandra-driver` нет сборки под Python 3.15.

Чтение тоже `QUORUM`. Consumer читает текущий остаток, прибавляет изменение и записывает результат, поэтому он обязан видеть свою предыдущую запись. При чтении и записи кворумом 2 + 2 > 3: наборы реплик пересекаются, и запись, подтверждённая кворумом, видна следующему чтению кворумом. `ONE` был бы быстрее, но мог вернуть устаревший остаток с отставшей реплики, и consumer перезаписал бы его неверным значением. Цена в том, что каждое чтение ждёт двух реплик.

Проверка отказоустойчивости:

```bash
docker exec cassandra-1 nodetool status
docker stop cassandra-2
curl -X POST http://localhost:8080/events -H "Content-Type: application/json" \
  -d '{"event_type": "PRODUCT_SHIPPED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 5}'
docker exec cassandra-1 cqlsh -e "CONSISTENCY ONE; SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-001' AND zone_id = 'ZONE-A';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-001' AND zone_id = 'ZONE-A';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY ALL; SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-001' AND zone_id = 'ZONE-A';"
docker start cassandra-2
```

С одной остановленной нодой `ONE` и `QUORUM` работают, а `ALL` получает ошибку `Unavailable`: живых реплик две, а нужно три.

## Мониторинг

Consumer отдаёт на `/metrics`:
- `consumer_lag{partition}`, последний offset топика минус закоммиченный offset группы;
- `events_processed_total{event_type}`;
- `event_processing_duration_seconds` (histogram);
- `cassandra_write_errors_total`, неудачные попытки записать событие в Cassandra, включая чтение остатка перед записью: когда Cassandra недоступна, падает уже оно.

`/health` отвечает 200, если consumer подключён к Kafka и Cassandra отвечает на чтение с `QUORUM`, иначе 503. Prometheus снимает метрики раз в 5 секунд. Рядом работает kafka-exporter: он считает лаг группы со стороны брокера (`kafka_consumergroup_lag`) и не зависит от того, жив ли consumer. В [prometheus/alerts.yml](prometheus/alerts.yml) два алерта: `ConsumerLagHigh` при суммарном лаге больше 100 дольше 15 секунд и `ConsumerDown`, если метрики consumer недоступны. Алерт и панель лага берут `consumer_lag`, а пока consumer не отдаёт метрики, `kafka_consumergroup_lag`. Дашборд в Grafana показывает лаг по партициям, события в секунду, ошибки записи в Cassandra и p95 времени обработки.

Consumer считает лаг в отдельном потоке из закоммиченных offset группы на брокере, поэтому он обновляется, даже пока обработка стоит на повторах. Рост лага показывают остановкой consumer:

```bash
docker compose stop consumer
curl -X POST "http://localhost:8080/generate?count=500"
docker compose start consumer
```

Пока consumer остановлен, лаг виден по метрике kafka-exporter, через 15 секунд срабатывают `ConsumerLagHigh` и `ConsumerDown`. После `docker compose start consumer` он дочитывает накопленное с последнего закоммиченного offset, и лаг уходит в ноль.

## Эволюция схемы

Каждый тип события это отдельная Avro-схема в [schemas](schemas), субъект в Schema Registry называется `warehouse-events-warehouse.events.<Тип>` (стратегия TopicRecordName), поэтому разные типы живут в одном топике и версионируются независимо. Совместимость BACKWARD: новая схема должна читать данные, записанные старой. Это разрешает добавлять поля со значением по умолчанию и удалять поля, а запрещает добавлять поле без значения по умолчанию и несовместимо менять тип.

`ProductReceived` версии 2 добавляет поле `supplier_id` типа `["null", "string"]` со значением по умолчанию `null`. При старте `schema-init` регистрирует все файлы `<Тип>.vN.avsc` по возрастанию N, каждую следующую версию сначала проверяет на совместимость с последней (`POST /compatibility/subjects/.../versions/latest`). WMS отправляет версию 2, если в запросе есть `supplier_id`, иначе версию 1, так что в топике лежат обе. Версию можно задать явно полем `schema_version`.

Consumer берёт id схемы из первых 5 байт значения сообщения (формат Confluent: нулевой байт и 4 байта id), узнаёт по нему в реестре тип события и его версию и обрабатывает версии явно: для версии 2 берёт `supplier_id` из события, для версии 1 пишет `null`. Колонку `supplier_id` в `inventory_history` добавляет миграция `V2__supplier_id.cql`. Номер версии тоже пишется в историю.

Как добавить новую версию события:
1. Скопировать `<Тип>.vN.avsc` в `<Тип>.vN+1.avsc` и добавить поле со значением по умолчанию. BACKWARD разрешил бы и удалить поле, но поля, которые читает consumer, мы не удаляем.
2. Если поле нужно хранить, добавить миграцию `migrations/V<номер>__<описание>.cql` с `ALTER TABLE ... ADD`.
3. В consumer добавить ветку для новой версии в обработчик этого типа.
4. Перезапустить `schema-init`: он проверит совместимость и зарегистрирует схему. Затем обновить consumer.
5. Пересобрать WMS: он загружает все файлы схем при старте и принимает новую версию в поле `schema_version`. Если новое поле надо передавать, добавить его в модель запроса WMS. Отправлять новую версию только после обновления consumer.
