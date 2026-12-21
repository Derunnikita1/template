# Trip Service

Go-сервис для создания и завершения поездок, хранения маршрутов и фонового запроса координат. HTTP и gRPC используют общие бизнес-сценарии. Kafka принимает команды создания поездок и передаёт события завершения.

## Запуск

Нужны Go из `go.mod`, Docker, tripgoctl и make. Для проверок также нужны protoc, golangci-lint и C-компилятор для `-race`. Для ручной проверки gRPC пригодится grpcurl.

```bash
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
make migrate
make run
```

Команды запускаются из корня репозитория. `tripgoctl environment start` создаёт `.env` с адресами базы, коллектора, Push gRPC и Kafka. `connect` выводит ссылки на Jaeger, Grafana и Redpanda Console. HTTP по умолчанию слушает `:8080`, gRPC — `:9091`. Все настройки описаны в `.env.example`.

`make generate` пересобирает OpenAPI, protobuf и моки. Для protobuf нужен внешний `protoc` (при проверке использован 31.1). Версии Go-плагинов закреплены в `go.mod`, Makefile сам собирает их в `.cache`. Импорт опубликованного `push.proto` переопределяется флагом генерации; сам контракт сохранён.

```bash
make generate
make lint
make test
make test-integration
```

Интеграционные тесты используют PostgreSQL и Redpanda из окружения с применёнными миграциями. Kafka-тест создаёт изолированные временные топики и группу, проверяет DLQ, дубликат и оффсет и убирает тестовые данные.

## HTTP и gRPC

| gRPC-метод | HTTP |
|---|---|
| `CreateTrip` | `POST /api/v1/trips` |
| `GetTrip` | `GET /api/v1/trips/{tripId}` |
| `FinishTrip` | `POST /api/v1/trips/{tripId}/finish` |
| `AddPosition` | `POST /api/v1/trips/{tripId}/positions` |
| `ListPositions` | `GET /api/v1/trips/{tripId}/positions` |
| `WatchTripPositions` | Поток новых координат по gRPC |

`ListPositions` в gRPC допускает необязательный включительный интервал `from`–`to` и `limit`. Нулевой лимит возвращает весь подходящий маршрут, отсортированный по `recorded_at, id`.

```bash
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"service":"tripgo.trip.v1.TripService"}' localhost:9091 grpc.health.v1.Health/Check
grpcurl -plaintext -d '{"trip_id":"<UUID>"}' localhost:9091 tripgo.trip.v1.TripService/GetTrip
```

### Потоковая подписка на координаты

```bash
grpcurl -plaintext -d '{"trip_id":"<UUID>"}' localhost:9091 tripgo.trip.v1.TripService/WatchTripPositions
```

Открой поток для активной поездки. Новые координаты, сохранённые через HTTP или gRPC, приходят после коммита. У каждого подписчика свой буфер, `POSITION_STREAM_BUFFER` по умолчанию равен 32. При переполнении поток этого подписчика завершается с `RESOURCE_EXHAUSTED`. Другие подписчики продолжают получать точки. Поток закрывается при завершении поездки, отключении клиента или остановке сервиса.

| Доменная ошибка | gRPC | HTTP |
|---|---|---|
| Ошибка валидации | `INVALID_ARGUMENT` | 400 |
| `ErrTripNotFound` | `NOT_FOUND` | 404 |
| `ErrTripCompleted` | `FAILED_PRECONDITION` | 409 |
| `ErrDriverBusy` | `ALREADY_EXISTS` | 409 |
| Неожиданная ошибка | `INTERNAL` | 500 |

## Архитектура

HTTP- и gRPC-хендлеры преобразуют вход в типы сценариев. Доменные правила, транзакции и репозитории используются обоими транспортами. Интерфейсы объявляют пакеты-потребители, контейнер собирает зависимости и управляет временем жизни серверов и фоновых задач.

Сканер ЛР3 выбирает устаревшие активные поездки по `COALESCE(last_position_at, started_at)`. Общие воркеры берут задачи из ограниченного канала. Отмена инвалидирует токен задачи. Push-гейтвей теперь использует одно gRPC-соединение и `PUSH_REQUEST_TIMEOUT`. HTTP-клиент Push удалён. Интерфейс воркера и его реализация сохранены.

## Kafka

| Топик | Ключ | Назначение и заголовки |
|---|---|---|
| `trip.events.v1` | `trip_id` | JSON-событие `trip.completed`. Заголовки `event_type`, `event_id`, `content-type: application/json`. |
| `trip.commands.v1` | `driver_id` | JSON-команда создания поездки, `content-type: application/json`. Группа `trip-service`. |
| `trip.commands.v1.dlq` | Исходный ключ | Исходное тело и заголовки плюс `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at`. |

Публикуй команды через Redpanda Console с ключом, равным `driver_id`. Примеры JSON есть в `contracts/events/README.md`. Общий ключ сохраняет порядок команд одного водителя в партиции. `trip_id` группирует события одной поездки.

```text
Команда → проверка JSON → транзакция с processed_commands и trips
  ├─ новая команда сохранена → ok → коммит оффсета
  ├─ command_id уже обработан → duplicate → коммит оффсета
  └─ ошибка → публикация в DLQ → dlq → коммит оффсета
```

Обработка идёт по порядку внутри партиции. Партиции одной выборки обрабатываются параллельно, до восьми записей на выборку. Коммит двигает оффсет только через обработанный префикс. Если запись в DLQ или коммит оффсета не подтвердились, оффсет необработанной записи сохраняется для повторной доставки. Отдельных ретраев бизнес-операций нет. Повторный запуск команды безопасен благодаря уникальному `command_id`. Отложенный внешний ключ позволяет зарегистрировать идентификатор команды перед созданием поездки и проверить ссылку при коммите.


Входящий gRPC извлекает W3C TraceContext из metadata. Push-клиент добавляет его в исходящий вызов. Kafka producer создаёт publish-спан и добавляет TraceContext в заголовки, consumer извлекает их перед вызовом use case. Логи коррелируются по `trace_id`. Метрики включают `rpc.server.duration`, `rpc.client.duration`, `messaging.publish.duration`, `tripgo.events.published`, `tripgo.commands.consumed` и `tripgo.consumer.lag`.

При остановке HTTP и gRPC завершают текущие вызовы, сканер прекращает запись в канал, воркеры дочитывают очередь. Consumer завершает уже начатые записи и коммитит обработанные оффсеты. Затем закрываются клиенты, пул PostgreSQL и телеметрия.

## Устойчивость

- Повторы Push и Kafka используют `PUSH_RETRY_MAX_ATTEMPTS`, `PUSH_BACKOFF_INITIAL`, `PUSH_BACKOFF_MAX`, `PUSH_BACKOFF_MULTIPLIER` и `PUSH_BACKOFF_JITTER`. Для Push общий бюджет задаёт `PUSH_REQUEST_TIMEOUT`, для публикации Kafka — `BROKER_TIMEOUT`.
- Для Push повторяются `UNAVAILABLE`, `DEADLINE_EXCEEDED` и `RESOURCE_EXHAUSTED`. Последний уважает `Retry-After` и `RetryInfo`. Постоянные ошибки (например, `INVALID_ARGUMENT`) возвращаются сразу. Ожидание учитывает отмену контекста.
- Общий token bucket использует `PUSH_RATE_LIMIT_RPS` и `PUSH_RATE_LIMIT_BURST`. При исчерпании токенов попытка сразу отклоняется, освобождая воркер. Метрики — `tripgo.retry.attempts` и `tripgo.ratelimit.decisions`.

## Transactional Outbox (вариант A)

Завершение поездки и вставка в `outbox_events` коммитятся вместе. Каждые `OUTBOX_POLL_INTERVAL` фоновый воркер одним запросом выбирает до `OUTBOX_BATCH_SIZE` идентификаторов. Для каждого события он заново проверяет готовность и блокирует строку через `FOR UPDATE SKIP LOCKED` в отдельной транзакции. Более позднее событие поездки ждёт публикации предыдущего. При сбое сохраняются `attempts`, `last_error` и время следующей попытки. Метрики — `tripgo.outbox.pending`, `tripgo.outbox.published` и гистограмма `tripgo.outbox.age`.

Если Kafka подтвердила публикацию, а PostgreSQL не подтвердил запись `published_at`, событие может быть отправлено повторно с тем же `event_id`. Потребитель может дедуплицировать по этому ID.

Проверка вручную: при выключенном брокере завершить поездку и найти в `outbox_events` строку с пустым `published_at`. После запуска брокера проверить сообщение в `trip.events.v1` и заполненный `published_at`.

### Circuit Breaker для Push Service

Один breaker защищает все воркеры и применяется перед лимитером к каждой сетевой попытке. После PUSH_BREAKER_FAILURES последовательных временных ошибок он открывается. В течение PUSH_BREAKER_COOLDOWN обращения отклоняются сразу. Затем пропускается одна проба за раз. PUSH_BREAKER_SUCCESSES успешных проб закрывают breaker, неудачная проба вновь открывает его. Локальный отказ лимитера, отмена задачи и ошибки валидации не считаются сбоями Push. Переходы видны в tripgo.circuit_breaker.transitions по меткам from и to.
