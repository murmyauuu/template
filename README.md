# TripGo

Сервис поездок для курса «Разработка микросервисов на Go».
Текущая работа — лабораторная № 4. Сервис поездок доступен по HTTP и gRPC.
Push Service вызывается по gRPC или HTTP в зависимости от конфигурации.
Завершение поездки публикует событие в Kafka при настроенном брокере.
Consumer создаёт поездки по командам Kafka и отправляет необработанные команды в DLQ.
Клиенты gRPC могут подписаться на новые координаты активной поездки.

## Состояние

Сервис создаёт, возвращает и завершает поездки, отвечает на `/health` и `/ready`.
Конфигурация читается из env, HTTP-типы и интерфейсы сгенерированы из контракта
курса. Миграции создают таблицы поездок, историю статусов и ключи идемпотентности; репозитории
работают через `pgx` и `squirrel`. Создание и завершение записывают поездку
и историю в одной транзакции. Создание поддерживает `Idempotency-Key`.
Сервис можно собрать и запустить в контейнере через `deploy/Dockerfile`.

## Архитектура

Код разложен по слоям с однонаправленными зависимостями: транспорт и
репозитории знают про usecase, usecase знает про домен, домен не знает ни про
кого. Правило закреплено `depguard` в `.golangci.yml`.

- `internal/domain/trip/` — доменная модель поездки: статусы, переходы
  (`Finish`), доменные ошибки (`ErrTripNotFound`, `ErrTripCompleted`,
  `ErrDriverBusy`, `ErrIdempotencyConflict`) и `ValidationError`. Не импортирует
  `net/http`, `chi`, `pgx`, `squirrel`, `otel`, `api`.
- `internal/model/` — не заведён отдельно: единственная сущность, переходящая
  между слоями, это сама `domain/trip.Trip` (следуя примеру лекции 06).
- `internal/usecase/trip/{create,get,finish}/` — бизнес-сценарии. Каждый пакет
  содержит `contract.go` с интерфейсами зависимостей (потребитель объявляет, что
  ему нужно) и `usecase.go`. Зависимости приходят через конструктор и известны
  только по интерфейсам.
- `internal/http/trip/{create,get,finish}/` — транспорт: хендлеры, `contract.go`
  (интерфейс usecase), `convert.go` (конвертация `api` ↔ `domain`).
- `internal/http/domainerror/` — единый маппинг «доменная ошибка → HTTP-ответ»
  (`Problem`), один `switch` по `errors.Is`/`errors.As`.
- `internal/http/middleware/` — `Tracing (otelhttp) → Logging → Metrics → Recover`.
- `internal/repository/trip/` — репозиторий поездки и ключей идемпотентности,
  `convert.go` (маппинг squirrel ↔ `domain.Trip`).
- `internal/infra/postgres/` — пул pgx + `Executor`/`ExecutorFromContext`.
- `internal/infra/postgres/transaction/` — менеджер транзакций (`TxManager`).
- `internal/infra/telemetry/` — инициализация OpenTelemetry и `slog`.
- `internal/container/` — единственное место, где создаются конкретные реализации
  и связываются между собой (`pgxpool.New`, конструкторы репозиториев).

Интерфейсы зависимостей объявлены в `contract.go` того пакета, который их
использует (потребитель), неэкспортируемыми. Моки генерируются `mockgen` через
`//go:generate` в `mocks_test.go` рядом с кодом.

## Требования

- Go 1.26 или новее;
- `protoc` (генерация проверяется с `libprotoc 36.2`);
- Docker с запущенным daemon;
- GNU Make;
- `tripgoctl` из [course-infra](https://github.com/course-go-autumn-2026/course-infra).

`tripgoctl` поддерживает Linux и macOS. На Windows команды окружения
выполняются в WSL. Go, Make и CLI должны быть доступны в терминале,
из которого запускается соответствующая команда.

## Окружение

В корне лежит официальный `environment.toml` лабораторной № 4:
PostgreSQL, observability, Push Service и Redpanda.
Новые компоненты приложения на этом этапе не запускаются.

В терминале Linux/macOS из корня проекта:

```sh
tripgoctl doctor
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
```

В WSL рабочая копия ЛР4 доступна по пути `/mnt/d/template-lab4`.
Если CLI установлен в пользовательский каталог, добавьте его в PATH
текущего терминала:

```sh
export PATH="$HOME/.local/bin:$PATH"
cd /mnt/d/template-lab4
```

Во время работы оставляйте сеанс Ubuntu открытым: остановка WSL останавливает
его Docker daemon и локальный кластер. Если дистрибутив был остановлен,
после его запуска повторите `tripgoctl cluster start` и
`tripgoctl environment start`.

Адрес PostgreSQL берётся из `.env`, который создаёт `tripgoctl`.
Этот файл, каталог `.tripgo/` и собранные бинарники исключены из Git.
Makefile загружает безопасный `.env.example` для всех целей. Только `run`,
`migrate`, `migrate-down` и `migrate-status` дополнительно читают `.env`.
`generate`, `build`, `test`, `test-integration` и `lint` этот файл не читают;
совместный вызов этих целей с runtime-целями запрещён.
Настройки можно переопределить при вызове Make, например `make run HTTP_ADDR=:8081`.

## Наблюдаемость

Инструменты телеметрии фиксированы каталогом курса:

| Инструмент | Тип | Назначение |
|---|---|---|
| `http.server.request.duration` | гистограмма | длительность HTTP-запросов, `http.route` — шаблон маршрута |
| `http.server.active_requests` | up-down counter | запросы в обработке; `+1` до вызова следующего обработчика, `-1` в `defer` |
| `db.client.operation.duration` | гистограмма | длительность операций с базой |
| `tripgo.trips.created` | счётчик | успешно созданные поездки, без повторов по идемпотентности |
| `tripgo.trips.completed` | счётчик | успешно завершённые поездки |
| `tripgo.trips.active` | gauge | число поездок в статусе `active`; увеличивается после коммита создания, уменьшается после коммита завершения |
| `tripgo.positions.saved` | счётчик | сохранённые точки маршрута, только после коммита |
| `tripgo.stale_checks` | счётчик | результат постановки в очередь: `queued`, `duplicate` или `dropped` |
| `tripgo.position_requests.queue.size` | gauge | число задач, ожидающих обработки |
| `tripgo.position_requests.workers.active` | gauge | число воркеров, занятых запросом |
| `tripgo.position_requests` | счётчик | результат запроса: `success`, `error` или `cancelled` |
| `tripgo.position_requests.duration` | гистограмма | длительность запроса в секундах с лейблом результата |

У `http.server.active_requests` в `http.route` пишется `unmatched`. У
`http.server.request.duration` в `http.route` пишется шаблон маршрута.

## Опрос устаревших поездок

```mermaid
flowchart LR
    T[Тикер] --> S[Сканер]
    S -->|один SQL| DB[(PostgreSQL)]
    DB -->|список поездок| S
    S -->|неблокирующая вставка| Q{Очередь с дедупликацией}
    Q --> W1[Воркер 1]
    Q --> W2[Воркер 2]
    Q --> WN[Воркер N]
    W1 --> G[Гейтвей Push Service]
    W2 --> G
    WN --> G
    H[POST позиции] -->|отмена задачи| Q
```

Сканер — одна горутина на тикере `POSITION_CHECK_INTERVAL`. Каждый тик он
забирает одним запросом активные поездки, у которых прошло больше
`POSITION_STALE_AFTER` с момента последней координаты, а если её не было — с
момента начала. Условие времени и сортировка считаются в базе. Состояние поездок
в памяти не хранится.

Очередь ограничена `POSITION_QUEUE_SIZE` и дедуплицирует по `trip_id`. Проверка
и вставка идут под одним мьютексом. При переполнении задача дропается, увеличивается
счётчик `tripgo.stale_checks{result="dropped"}` и пишется `Warn`. Хендлер
сохранения координаты вызывает `Remove`. Воркер перед запросом проверяет
`Active`; при отсутствии записи result равен `cancelled`.

Пул содержит ровно `POSITION_WORKERS` горутин. У каждой задачи таймаут
`PUSH_REQUEST_TIMEOUT`. Ошибка одного запроса не останавливает воркер. Спан
обработки содержит `link` на спан проверки.

Порядок остановки: HTTP-сервер, сканер, очередь, воркеры, рабочий контекст,
клиент Push Service, пул базы.

## Конфигурация

Приложение читает только переменные окружения. При прямом запуске бинарника
их нужно передать самостоятельно; файлы `.env` читает Makefile.
Все переменные из `.env.example` заданы в примере; обязательные проверяются при старте, таймауты должны быть положительными.

| Переменная | Назначение |
|---|---|
| `HTTP_ADDR` | Адрес сервера в формате `host:port` |
| `LOG_LEVEL` | Уровень логов `debug`, `info`, `warn` или `error` |
| `SHUTDOWN_TIMEOUT` | Общий бюджет остановки сервиса |
| `HTTP_READ_TIMEOUT` | Время чтения запроса |
| `HTTP_READ_HEADER_TIMEOUT` | Время чтения заголовков |
| `HTTP_WRITE_TIMEOUT` | Время записи ответа |
| `HTTP_IDLE_TIMEOUT` | Время ожидания следующего запроса на соединении |
| `DATABASE_URL` | URL подключения к PostgreSQL |
| `DATABASE_MAX_CONNS` | Максимальное число соединений, больше нуля |
| `DATABASE_MIN_CONNS` | Минимальное число соединений, от нуля до максимума |
| `DATABASE_MAX_CONN_LIFETIME` | Максимальное время жизни соединения |
| `DATABASE_CONNECT_TIMEOUT` | Таймаут подключения к БД |
| `DATABASE_QUERY_TIMEOUT` | Таймаут запроса к БД |
| `IDEMPOTENCY_TTL` | Срок действия ключа создания, в примере `24h` |
| `OTEL_SERVICE_NAME` | Имя сервиса в ресурсе телеметрии |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Адрес коллектора OTLP |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | Протокол экспорта: `http/protobuf` или `grpc` |
| `OTEL_RESOURCE_ATTRIBUTES` | Дополнительные атрибуты ресурса OpenTelemetry |
| `OTEL_TRACES_SAMPLER` | Стратегия сэмплирования трейсов |
| `OTEL_TRACES_SAMPLER_ARG` | Аргумент стратегии: доля трейсов от нуля до единицы |
| `POSITION_CHECK_INTERVAL` | Период сканера устаревших поездок, по умолчанию `30s` |
| `POSITION_STALE_AFTER` | Возраст координаты, после которого поездку опрашиваем, по умолчанию `60s` |
| `POSITION_WORKERS` | Число воркеров пула, по умолчанию `4` |
| `POSITION_QUEUE_SIZE` | Ёмкость очереди, по умолчанию `100` |
| `PUSH_HTTP_URL` | HTTP-адрес Push Service. Требуется при пустом `PUSH_GRPC_ADDR` |
| `PUSH_REQUEST_TIMEOUT` | Таймаут одного запроса к Push Service, по умолчанию `1s` |
| `GRPC_ADDR` | Адрес gRPC-сервера, по умолчанию `:9091` |
| `PUSH_GRPC_ADDR` | Адрес gRPC Push Service `host:port`, создаётся `tripgoctl` в `.env` |
| `BROKER_BROKERS` | Список адресов Kafka `host:port` через запятую. Пустое значение отключает producer и consumer |
| `TRIP_EVENTS_TOPIC` | Топик событий, по умолчанию `trip.events.v1` |
| `TRIP_COMMANDS_TOPIC` | Топик команд, по умолчанию `trip.commands.v1` |
| `TRIP_COMMANDS_DLQ_TOPIC` | Топик ошибок команд, по умолчанию `trip.commands.v1.dlq` |
| `CONSUMER_GROUP` | Группа потребителя, по умолчанию `trip-service` |

При заданном `PUSH_GRPC_ADDR` сервис использует gRPC с одним переиспользуемым
соединением. При пустом `PUSH_GRPC_ADDR` используется `PUSH_HTTP_URL`.
Для выбора HTTP при `make run` задайте `PUSH_GRPC_ADDR=` в `.env`.

Исходящий `SendPush` использует `PUSH_REQUEST_TIMEOUT`. Логи содержат
`grpc_code` при ошибке, а гистограмма `rpc.client.duration` в секундах
записывает `rpc.method` и `rpc.grpc.status_code`. Коды `UNAVAILABLE`,
`DEADLINE_EXCEEDED` и `RESOURCE_EXHAUSTED` видны отдельно.
При подключении новых компонентов проверка обязательных адресов будет расширена.

Продолжительности записываются с единицей измерения, например `5s` или `30m`.
При ошибке конфигурации возвращается имя переменной; пароль из URL в ошибку
не попадает.

## Генерация и сборка

В `go.mod` закреплены Go tools: `oapi-codegen v2.5.1`, `mockgen v0.6.0`,
`goose v3.24.1`, `protoc-gen-go v1.36.12` и `protoc-gen-go-grpc v1.6.2`.
Глобальная установка Go-плагинов не нужна. `make generate` получает пути
к protobuf-плагинам через `go tool -n`; требуются Go, GNU Make, `mkdir`
и установленный `protoc` в PATH. Другой путь задаётся как `make generate PROTOC=/путь/к/protoc`.

`make generate` обновляет OpenAPI, все моки и оба protobuf-контракта.
Результаты protobuf лежат в `internal/generated/{trip,push}/v1/`.
Go-пакет опубликованного `push.proto` переопределяется опциями `Mpush/v1/push.proto`
для обоих плагинов, сам контракт не меняется.
Собственный `trip_service.proto` содержит пять unary-методов и server-streaming
`WatchTripPositions`.

```sh
make generate
go build ./...
go vet ./...
make test
```

В `api/oapi-codegen.yaml` перечислены операции:
`createTrip`, `getTrip`, `finishTrip`, `createTripPosition`, `listTripPositions`,
`health`, `ready`.
Результат лежит в `api/trip.gen.go`; этот файл не редактируется вручную.
Опубликованные OpenAPI, `push.proto` и форматы событий не изменяются.
`trip_service.proto` — собственный дополняемый контракт сервиса.
`make test` запускает все тесты с `-race` и печатает итоговое покрытие
пакетов `internal/domain/...` и `internal/usecase/...` (порог — не ниже 50%).

## Запуск

После `tripgoctl environment start` из корня проекта:

```sh
make migrate
make run
```

В другом терминале:

```sh
curl -i http://localhost:8080/health
curl -i http://localhost:8080/ready
```

Обе проверки возвращают `200` и `{"status":"ok"}`, когда БД доступна.
`/health` не обращается к PostgreSQL. `/ready` делает `Ping` с бюджетом
`DATABASE_QUERY_TIMEOUT`; при сбое возвращает `503` и `{"status":"unavailable"}`.
После восстановления БД готовность проверяется снова, перезапуск не требуется.

При старте выполняется отдельный `Ping` в пределах `DATABASE_CONNECT_TIMEOUT`.
Если подключение не удалось, сервис завершается с ошибкой до запуска HTTP.
Размер пула, время жизни и таймаут подключения берутся из env.

`SIGINT` (Ctrl+C) и `SIGTERM` запускают остановку. HTTP и gRPC прекращают
принимать соединения и дожидаются текущих запросов. Затем останавливаются
фоновые задачи и закрывается пул PostgreSQL. На весь процесс
отведён `SHUTDOWN_TIMEOUT`. Если бюджет исчерпан, процесс пишет ошибку в лог
и завершается с ненулевым кодом. Логи выводятся в stdout в формате JSON.

`make build` создаёт бинарник `bin/trip-service`. При его прямом запуске
переменные окружения нужно передать самостоятельно.

## Миграции

```sh
make migrate
make migrate-status
```

`00001_create_trips.sql` создаёт поездки с ограничениями координат, цены,
статуса и времени завершения. Частичный уникальный индекс
`trips_active_driver_uniq` действует только для `status = 'active'`: конкурентные
вставки одному водителю дают одну поездку, остальные получают `23505`.
После завершения поездки водитель снова может получить активную поездку.

`00002_create_trip_status_history.sql` создаёт журнал статусов с внешним ключом
на поездку и `ON DELETE CASCADE`.

`00003_create_trip_idempotency.sql` хранит ключ, SHA-256 данных запроса, исходный
ответ и срок действия. Индекс по `expires_at` используется для очистки.

`00004_positions.sql` добавляет таблицу координат, колонку `last_position_at`
и индекс для поиска поездок без свежих координат.

`00005_processed_commands.sql` добавляет журнал обработанных Kafka-команд.

`make migrate-down` откатывает одну последнюю миграцию. Полный откат выполняется
пятью вызовами в порядке, обратном применению миграций.
`make migrate` применяет их снова. Откат удаляет данные соответствующей таблицы.
Уже применённые SQL-файлы не редактируются; изменения схемы идут новыми миграциями.

## Проверка операций

### Событие завершения поездки

После успешного коммита PostgreSQL сценарий завершения публикует JSON в
`TRIP_EVENTS_TOPIC` (по умолчанию `trip.events.v1`). Ключ записи — `trip_id`.
Заголовки — `event_type=trip.completed`, `event_id` и
`content-type=application/json`. UUID события одинаков в заголовке и теле.
При наличии входящей трассы добавляется W3C TraceContext.

Сервис ждёт подтверждение брокера до двух секунд. После коммита попытка отправки
продолжается независимо от отмены входящего запроса. Ошибка публикации фиксируется
в логе уровня `ERROR` и счётчике `tripgo.events.published` с `result=error`.
Завершённая поездка при этом остаётся в БД, а HTTP и gRPC возвращают успех.
Событие может потеряться при сбое после коммита БД и до доставки в Kafka.
При потере подтверждения доставка остаётся неизвестной. Повторный запрос
завершения получает ошибку «поездка уже завершена» и событие не отправляет.

Интеграционный тест `TestKafkaFinishPublishesEvent` завершает поездку через HTTP
и читает событие из Kafka. Задайте `DATABASE_URL`, `TRIPGO_TEST_KAFKA_BROKERS` и
`TRIPGO_TEST_KAFKA_EVENTS_TOPIC` с именем отдельного пустого топика. На брокере
также нужны топики с тем же именем и суффиксами `.commands` и `.commands.dlq`.

```sh
go test -tags integration ./cmd/trip-service -run '^TestKafkaFinishPublishesEvent$' -v
```

### Команды создания поездки

При заданном `BROKER_BROKERS` consumer читает `TRIP_COMMANDS_TOPIC` (по
умолчанию `trip.commands.v1`) в группе `CONSUMER_GROUP` (`trip-service`).
Ключ записи — `driver_id`, тело — JSON по контракту команды, заголовок —
`content-type: application/json`. Вставка
`command_id` в `processed_commands` и создание поездки выполняются в одной
транзакции. При повторном `command_id` новая поездка не создаётся.

Автокоммит отключён. Offset подтверждается после коммита БД, распознанного
дубля или подтверждённой отправки в `TRIP_COMMANDS_DLQ_TOPIC`
(`trip.commands.v1.dlq`). Consumer берёт до четырёх записей за чтение,
обрабатывает разные партиции параллельно, а записи одной партиции последовательно.
Запись в DLQ сохраняет исходные ключ, тело и заголовки. Дополнительные заголовки —
`dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`,
`dlq.original_offset` и `dlq.occurred_at`.
После успешной отправки в DLQ consumer пишет лог уровня `ERROR` и продолжает
обработку партиции. При сбое отправки в DLQ или коммита offset партиция
приостанавливается на две секунды и возобновляет чтение с первой
неподтверждённой записи. Пока партиция остаётся у этого consumer, результат
бизнес-операции хранится в памяти и повторяется только неподтверждённая
операция Kafka. Другие партиции продолжают обработку. При потере
подтверждения или смене владельца возможна повторная запись в DLQ.

Счётчик `tripgo.commands.consumed` различает `ok`, `duplicate` и `dlq`.
Отправка в DLQ также записывает длительность в `messaging.publish.duration`.
Каждые пять секунд `tripgo.consumer.lag` измеряет суммарный разрыв между
концом партиций топика команд и подтверждёнными offset группы. Для партиции
без коммита отсчёт начинается с первой доступной записи.

Для проверки сквозного сценария задайте `DATABASE_URL`,
`TRIPGO_TEST_KAFKA_BROKERS` и `TRIPGO_TEST_KAFKA_TOPIC`. Тесту нужны PostgreSQL
с применёнными миграциями и отдельный Kafka-топик без параллельных отправителей.
Каждый прогон читает записи с текущего конца топика.

```sh
go test -tags integration ./internal/consumer/tripcommands -run '^TestKafkaCommandCreatesExactlyOneTrip$' -v
```

Для `TestKafkaDLQThenCreatesTrip` задайте имена двух отдельных тестовых топиков
в `TRIPGO_TEST_KAFKA_DLQ_INPUT_TOPIC` и `TRIPGO_TEST_KAFKA_DLQ_TOPIC`.
`TestKafkaRecoversWhenDLQBecomesAvailable` использует тот же тестовый топик
команд и создаёт одноразовый DLQ. Для этого сценария нужен отдельный брокер
с выключенным автосозданием топиков.

#### Проверка в Redpanda Console

1. Откройте Redpanda Console по адресу из `tripgoctl connect` и перейдите к
   `trip.commands.v1`. Опубликуйте [пример команды](contracts/events/README.md)
   с новыми `command_id` и `driver_id`. В ключ записи положите тот же
   `driver_id` и задайте `content-type: application/json`.
2. Отправьте ту же запись ещё раз. В PostgreSQL обе доставки соответствуют
   одной строке в `processed_commands` и одной поездке.
3. С тем же ключом и заголовком отправьте текст `{broken`. Откройте запись
   в `trip.commands.v1.dlq` и разверните её тело и заголовки.
4. Отправьте следующую корректную команду с новыми `command_id` и `driver_id`.
   Проверьте появление поездки и нулевой лаг группы.

```sh
rpk group describe trip-service --brokers "$BROKER_BROKERS"
```

### Сквозная трассировка

Входящий gRPC читает W3C TraceContext из метаданных. Исходящий вызов Push Service
передаёт его в метаданных, а producer окончания поездки — в заголовках Kafka.
Consumer команд извлекает `traceparent` и `tracestate` из записи. Его спан
`consume <топик>` продолжает трассу отправителя, а запросы PostgreSQL становятся
дочерними спанами. Без валидного заголовка обработка начинает новую трассу.

Для `TestKafkaTraceAcrossGRPCAndPostgres` задайте `TRIPGO_TEST_KAFKA_TRACE_TOPIC`
с именем отдельного тестового топика команд, `TRIPGO_TEST_KAFKA_BROKERS` и
`DATABASE_URL`. Для экспорта в Jaeger укажите полный OTLP/HTTP URL трассировки
в `TRIPGO_TEST_JAEGER_OTLP`, включая `/v1/traces`. Тестовый gRPC-отправитель
публикует команду, а consumer создаёт поездку в PostgreSQL. `TRACE_ID` из
вывода теста позволяет найти цепочку gRPC → publish → consume → PostgreSQL
в Jaeger.

### gRPC

Сервис `tripgo.trip.v1.TripService` предоставляет `CreateTrip`, `GetTrip`,
`FinishTrip`, `AddPosition`, `ListPositions` и `WatchTripPositions`. Для `ListPositions` доступны
включительные границы `from` и `to` и параметр `limit`.
`CreateTrip` по gRPC принимает поля protobuf-запроса. HTTP-заголовок
`Idempotency-Key` относится к HTTP API.

Health и reflection доступны на том же адресе. Пример для локального запуска:

```sh
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"service":"tripgo.trip.v1.TripService"}' localhost:9091 grpc.health.v1.Health/Check
```

`WatchTripPositions` принимает `trip_id` активной поездки. Каждый подписчик
получает новые координаты после сохранения через HTTP или gRPC. Историю
координат можно получить через `ListPositions`. Подписка действует в пределах
экземпляра сервиса, который сохранил координату. У каждого потока буфер из
16 координат. При переполнении сервер прекращает рассылку для подписчика
и завершает его RPC с `RESOURCE_EXHAUSTED`. При заполненном окне HTTP/2
клиент увидит этот статус после чтения данных, уже переданных gRPC.
При успешном `FinishTrip` сервер даёт до двух секунд на отправку очереди
и закрывает поток. Остановка сервиса закрывает потоки, а отмена запроса
снимает подписку.

```sh
grpcurl -plaintext -d '{"trip_id":"<UUID активной поездки>"}' localhost:9091 tripgo.trip.v1.TripService/WatchTripPositions
```

Для RPC пишутся логи и серверные спаны. Гистограмма `rpc.server.duration`
измеряется в секундах с атрибутами `rpc.method` и `rpc.grpc.status_code`.

| Ошибка | Код gRPC |
|---|---|
| Ошибка валидации | `INVALID_ARGUMENT` |
| Поездка отсутствует | `NOT_FOUND` |
| Поездка завершена | `FAILED_PRECONDITION` |
| У водителя есть активная поездка | `ALREADY_EXISTS` |
| Буфер подписчика переполнен | `RESOURCE_EXHAUSTED` |
| Внутренняя ошибка | `INTERNAL` |

### HTTP

При запущенном сервисе:

```sh
curl -i -X POST localhost:8080/api/v1/trips \
  -H 'Content-Type: application/json' \
  -d '{"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
       "driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5",
       "start_point":{"latitude":59.9398,"longitude":30.3146},
       "end_point":{"latitude":59.9290,"longitude":30.3626},"price":1450}'
```

Ожидаются `201`, полная поездка и заголовок `Location`. Скопируйте `id` из ответа:

```sh
TRIP_ID='<id из ответа>'
curl -i "localhost:8080/api/v1/trips/$TRIP_ID"
curl -i -X POST "localhost:8080/api/v1/trips/$TRIP_ID/finish"
curl -i -X POST "localhost:8080/api/v1/trips/$TRIP_ID/finish"
```

Чтение и первое завершение возвращают `200`, повторное завершение — `409`
с `code = trip_completed`. До завершения повторное создание тому же водителю
возвращает `409 driver_busy`; после завершения можно создать следующую поездку.
Случайный отсутствующий UUID даёт `404 trip_not_found`, некорректное тело или
UUID — `400 invalid_request`. Ошибки имеют тип `application/problem+json`.

В JSON создания обязательны ровно пять полей, а в каждой точке — `latitude`
и `longitude`. Отсутствующие поля, `null`, лишние поля и неверный регистр имён
отклоняются. Нулевые UUID пользователя и водителя запрещены, координаты ограничены диапазонами
`[-90, 90]` и `[-180, 180]`, цена — неотрицательный `int64` в рублях.
Размер тела ограничен 64 КиБ, `Content-Type` — `application/json` с допустимыми
параметрами. У завершения тело пустое.

## Идемпотентность создания

Клиент может передать UUID в `Idempotency-Key`. Первый запрос получает `201`,
повтор с теми же данными — `200` и исходную поездку с тем же `Location`.
Другое тело с тем же ключом даёт `409 idempotency_conflict`. Без заголовка
создание работает обычным образом.

```sh
IDEMPOTENCY_KEY='7f1c2a54-6d0e-4a3b-9f21-0c8e5b3a77d1'
TRIP_JSON='{"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id":"9d2caf1a-0563-4393-a802-45f0f30c3261",
  "start_point":{"latitude":59.9398,"longitude":30.3146},
  "end_point":{"latitude":59.9290,"longitude":30.3626},"price":1450}'
for attempt in 1 2; do
  curl -i -X POST localhost:8080/api/v1/trips \
    -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $IDEMPOTENCY_KEY" -d "$TRIP_JSON"
done
```

Хеш считается от JSON сгенерированной структуры после валидации: пробелы,
порядок полей и формат записи одинаковых координат не создают конфликт.
В БД хранится снимок ответа создания. Повтор не меняется даже после завершения
поездки. Для текущего состояния используется `GET`.

Ключ действует `IDEMPOTENCY_TTL`, по умолчанию в примере 24 часа. Повтор не
продлевает срок. После истечения ключ можно использовать для нового запроса;
обычные ограничения водителя продолжают действовать. При запросах с ключом
удаляется до 100 других просроченных записей через `FOR UPDATE SKIP LOCKED`.
При отсутствии таких запросов записи остаются в таблице, но уже не дают повторный
ответ. Очистка не удаляет поездки и историю.

Ключ резервируется через `INSERT ... ON CONFLICT ... DO UPDATE` внутри того же
`Do`, что поездка, история и сохранение ответа. Конкурирующий запрос ждёт
освобождения строки ключа и затем получает сохранённый ответ либо конфликт.
Просроченная запись заменяется новым резервированием. Если создание не удалось,
транзакция откатывает и ключ: после исправления причины запрос можно повторить.

## Решения

Менеджер транзакций находится в `internal/infra/postgres/transaction/transaction.go`.
`Do(ctx, fn)` открывает транзакцию и передаёт её в callback через приватный ключ
контекста. `ExecutorFromContext(ctx, pool)` возвращает эту транзакцию, если она
есть, или пул для вызова вне `Do`. Это позволяет репозиторию получать исполнителя
без аргумента `pgx.Tx` в своих методах.

Бизнес-операции находятся в `internal/usecase/trip/{create,get,finish}/` и используют интерфейс
`TxManager` с единственным методом `Do`. Создание внутри callback добавляет
поездку и переход `NULL → active`, завершение — обновление и переход
`active → completed`. Ошибка второй записи отменяет первую. UUID и время
генерирует сервис; время округляется до микросекунд, которые хранит PostgreSQL.

Если callback возвращает `nil`, менеджер делает commit. Ошибка возвращается
вызывающему коду, а отложенный rollback отменяет изменения. При панике этот же
rollback выполняется при раскрутке стека, после чего исходная паника идёт дальше.
После успешного commit повторный rollback возвращает `pgx.ErrTxClosed`, который
можно игнорировать. Другие ошибки rollback объединяются с исходной ошибкой;
ошибка commit также возвращается наружу.

Вложенный `Do` передаёт callback текущий контекст: новые транзакция, соединение
и savepoint не создаются. Commit и rollback выполняет внешний вызов.
Ошибку вложенного callback возвращают из внешнего callback.

На транзакцию вместе с callback и commit отводится `DATABASE_QUERY_TIMEOUT`.
Для rollback создаётся отдельный контекст через `context.WithoutCancel` с тем же
таймаутом.

Изоляция задаётся явно при `BeginTx`: `READ COMMITTED`. Запрет двух активных
поездок держит уникальный индекс. Корректность создания не зависит от
предварительного чтения состояния водителя.

Запросы репозиториев собирает `squirrel` с плейсхолдерами `$N`. Значения передаются
отдельно от SQL. В `driver_busy` превращается только ошибка `23505` индекса
`trips_active_driver_uniq`; нарушение других ограничений остаётся внутренней ошибкой.
Вызовы репозиториев ограничены `DATABASE_QUERY_TIMEOUT` и сохраняют контекст
транзакции. Время из PostgreSQL приводится к UTC. Поле `last_position_at`
в HTTP-ответах содержит максимальное время записи координаты или `null`,
если координат ещё нет.

Общий сценарий получения координат поддерживает включительные границы `from`
и `to` и лимит `limit`. Ноль означает отсутствие лимита, положительные значения
выше 10000 ограничиваются до 10000. HTTP возвращает полный список в порядке
времени записи и идентификатора точки.

Репозиторий завершает поездку условным `UPDATE ... WHERE status = 'active'`
с `RETURNING`. Если два запроса приходят одновременно, PostgreSQL блокирует строку
на время первого обновления. После его commit второй запрос повторно проверяет
условие и не обновляет завершённую поездку. Дополнительное чтение различает
отсутствующую и уже завершённую поездки. Без условия второй запрос мог бы
перезаписать `finished_at` и добавить лишнюю запись истории.

## Контейнер

Из корня проекта в Linux/WSL:

```sh
docker build -f deploy/Dockerfile -t trip-service:lab2 .
make migrate
docker run --rm --name trip-service --network host \
  --env-file .env.example --env-file .env trip-service:lab2
```

Сначала должны быть запущены PostgreSQL и выполнен `tripgoctl connect`.
`--network host` позволяет использовать адрес БД из `.env` без замены `localhost`.
В другом терминале `curl -i localhost:8080/ready` должен вернуть `200`.
Остановка: `docker stop trip-service`, внутри сервис получает `SIGTERM`.

Сборка выполняется в `golang:1.24.13-alpine` с `CGO_ENABLED=0`, `-trimpath`
и `-ldflags='-s -w'`. Итоговый образ основан на `scratch` и содержит один файл
`/trip-service`; пользователь — `65532:65532`. В образе нет исходников,
компилятора и кеша. `.dockerignore` допускает в контекст только файлы сборки
и Go-исходники, исключая тесты, Git, `.env` и состояние `tripgoctl`.

Измеренный размер для `linux/amd64` — **10 506 424 байта (10,02 МиБ)**:

```sh
docker image inspect trip-service:lab2 --format '{{.Size}}'
```

## Структура

```text
cmd/trip-service/    точка входа приложения
internal/           код сервиса
api/                сгенерированные HTTP-типы и интерфейсы
contracts/          опубликованные контракты и собственный trip_service.proto
migrations/         SQL-миграции goose
deploy/             файлы контейнерного запуска
```

Все работы выполняются в одном репозитории. Лабораторная № 4 ведётся
в ветке `homework/04`; подготовлен только первый этап без запуска новых компонентов.
