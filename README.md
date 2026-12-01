# Coaching backend

Go API + PostgreSQL + Redis + S3/MinIO + Kafka. Python/MediaPipe/LLM подключается отдельным воркером.

## Запуск на Windows

Нужны Go 1.27.1+ и Docker Desktop с Linux containers. API работает на хосте, инфраструктура — в Docker.

```powershell
Copy-Item .env.example .env
docker compose up -d --wait postgres redis minio kafka
docker compose run --rm kafka-init
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/dev.ps1
```

Скрипт загружает `.env`; сам Go читает переменные окружения. API создаёт приватный bucket и применяет начальную схему PostgreSQL в транзакции с advisory lock. Для последующих изменений схемы нужно добавить версионированные миграции.

Проверка: `http://127.0.0.1:8080/healthz`, `/readyz`. MinIO Console: `http://localhost:9001`, данные входа в `.env`. PostgreSQL на хосте: `localhost:15432`, Redis: `localhost:16379`. Остановка без удаления данных: `docker compose down`.

```powershell
go test ./...
go vet ./...
go build -o bin/coaching-api.exe ./cmd/api
docker compose config --quiet
```

Сквозной smoke-тест: загрузить переменные `.env` в окружение, задать `$env:INTEGRATION='1'`, выполнить `go test ./... -count=1 -timeout 90s`. Он требует запущенную инфраструктуру и созданные топики, проверяет upload → outbox → Kafka → запись результата, повтор подтверждения и одноразовый ticket. ML-результат в тесте синтетический; декодирование видео не проверяется. Тест удаляет свои записи и объекты, тестовые события остаются в Kafka до истечения retention.

## API

Все `/v1/*` требуют `Authorization: Bearer <API_TOKEN>`. Это общий ключ для локальной разработки. Перед многопользовательским запуском нужны пользовательская авторизация, проверка владельца анализа, квоты и HTTPS. Не включать общий ключ в опубликованный frontend/mobile bundle.

| Метод | Путь | Назначение |
|---|---|---|
| GET | `/healthz` | Процесс отвечает |
| GET | `/readyz` | PostgreSQL, Redis, S3 bucket, Kafka TCP |
| POST | `/v1/analyses` | Создать анализ и форму загрузки |
| POST | `/v1/analyses/{id}/complete-upload` | Проверить объект и поставить задачу |
| GET | `/v1/analyses/{id}` | Статус и результат |
| POST | `/v1/live/tickets` | Одноразовый WebSocket ticket на 60 секунд |
| GET | `/v1/live` | WebSocket для кадров позы |

`readyz` не проверяет Python-воркер или наличие топиков Kafka.

### Видео

1. `POST /v1/analyses`, JSON:

```json
{"sport":"boxing","movement":"jab","content_type":"video/mp4"}
```

2. Ответ `201`: `id`, `status: uploading`, `upload.url`, `upload.fields`. Отправить multipart POST прямо в `upload.url`: все `upload.fields`, затем `file` с видео **последним**. В браузере использовать FormData, Content-Type вручную не задавать. Срок формы — 15 минут, размер — 1–524288000 байт. Форматы: mp4, webm, quicktime. MIME проверяется по метаданным; реальный контейнер, кодек и длительность должен проверить Python перед декодированием.
3. `POST /v1/analyses/{id}/complete-upload` без тела → `202 queued`. Повторный вызов возвращает текущий статус без новой задачи.
4. `GET /v1/analyses/{id}` → `uploading | queued | completed | failed`. Без Python задача останется `queued`.

Очистка брошенных загрузок пока не реализована. Форма действует до истечения срока: для production нужны неизменяемые версии объектов или перенос в закрытый префикс после подтверждения, чтобы повторная загрузка не меняла вход поставленной задачи.

### Контракт Kafka для Python

JSON UTF-8, ключ сообщения — `analysis_id`. С хоста брокер доступен на `localhost:9092`, из Compose-сети — `kafka:19092`; S3 из сети — `minio:9000`. Секреты S3 передавать через окружение воркера.

Go → Python, topic `analysis.requests.v1`:

```json
{
  "version": 1,
  "analysis_id": "550e8400-e29b-41d4-a716-446655440000",
  "sport": "boxing",
  "movement": "jab",
  "bucket": "videos",
  "object_key": "uploads/550e8400-e29b-41d4-a716-446655440000/source"
}
```

Python → Go, topic `analysis.results.v1`:

```json
{
  "version": 1,
  "analysis_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "completed",
  "result": {
    "timeline": [{"start_ms": 1200, "end_ms": 1500, "label": "jab"}],
    "recommendations": [{"timestamp_ms": 1400, "text": "Верни руку в защиту"}]
  }
}
```

Ошибка: `status: failed`, `result: {"error":"unsupported video codec"}`. `result` пока произвольный JSON, кроме null: timeline и recommendations — пример будущего ML-контракта.

Transactional outbox сохраняет статус и событие одной транзакцией; горутина публикует с повторными попытками. Доставка at least once: Python обязан дедуплицировать по `analysis_id` и фиксировать offset после обработки/публикации результата. Первый терминальный результат переводит `queued` в `completed/failed`, повторы игнорируются. Go фиксирует offset после сохранения. Невалидные сообщения логируются по partition/offset и пропускаются; DLQ и автоматический retry анализа пока отсутствуют. Большие артефакты хранить в S3, результат Kafka держать до 1 MiB с учётом лимитов брокера.

### Live

Нативный клиент может передать Bearer при handshake. Для браузера получить `ticket` через авторизованный `POST /v1/live/tickets`, затем открыть `ws://127.0.0.1:8080/v1/live?ticket=<ticket>`. Ticket хранится в Redis, живёт 60 секунд и используется один раз. Не логировать query string с ticket. Браузерные origin задаются `ALLOWED_ORIGINS`.

Приветствие: `{"type":"session","session_id":"...","feedback_enabled":false}`.

```json
{"type":"pose","timestamp_ms":0,"landmarks":[{"x":0.5,"y":0.4,"z":-0.1,"visibility":0.98}]}
```

В кадре обязательно **33** точки в порядке MediaPipe, в примере одна. Координаты конечные; visibility от 0 до 1, timestamp_ms строго увеличивается в соединении, начиная с 0 или больше. ACK: `{"type":"ack","timestamp_ms":0}`. Лимиты: 30 кадров/сек с burst 30, 32 KiB/сообщение, 30 секунд без кадра закрывают соединение. Новый сокет создаёт новую сессию.

Live реализует транспорт и валидацию: кадры пока не пересылаются в ML, рекомендации не рассчитываются. Следующий этап — live-инференс в Python и обратный канал подсказок. Между MediaPipe JS и ML Kit нужно согласовать нормализацию координат, ориентацию камеры, зеркальность и confidence/visibility. Redis сейчас используется для live tickets.

## Структура

- `cmd/api` — запуск, подключения, graceful shutdown.
- `internal/config` — конфигурация окружения.
- `internal/httpapi` — REST, CORS, dev Bearer, WebSocket.
- `internal/store` — PostgreSQL и начальная SQL-схема.
- `internal/events` — Kafka producer, outbox, consumer результатов.
- `compose.yaml` — инфраструктура с постоянными volumes, порты только на localhost.
- `Dockerfile` — отдельная сборка API.

Для API в контейнере указать адреса сервисов и `HTTP_ADDR=:8080`. Для подписанных форм S3 hostname в подписи должен быть доступен браузеру; локальный сценарий запускает Go на хосте.

Документация: [pgxpool](https://pkg.go.dev/github.com/jackc/pgx/v5/pgxpool), [kafka-go](https://pkg.go.dev/github.com/segmentio/kafka-go), [minio-go](https://pkg.go.dev/github.com/minio/minio-go/v7), [websocket](https://pkg.go.dev/github.com/coder/websocket).
