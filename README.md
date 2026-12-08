# Асинхронный процессинг платежей

API принимает платёж и отвечает сразу после записи в PostgreSQL. Worker обрабатывает платёж через RabbitMQ, вызывает эмулятор шлюза и отправляет результат на webhook.

## Стек и структура

Python 3.12, FastAPI, Pydantic v2, Pydantic Settings, SQLAlchemy Async, asyncpg, PostgreSQL, Alembic, RabbitMQ, FastStream и HTTPX. Для запуска используется Docker Compose, для зависимостей и проверок - uv, pytest, Ruff и mypy.

| Каталог | Ответственность |
| --- | --- |
| `app/api` | Маршруты, аутентификация, валидация и преобразование ошибок в HTTP-ответы |
| `app/services` | Транзакции, идемпотентность, обработка платежей, Outbox и доставка webhook |
| `app/repositories` | SQLAlchemy-запросы, атомарные операции и блокировки |
| `app/models` и `app/schemas` | ORM-модели и контракты API, сообщений и webhook |
| `app/consumers` и `app/messaging` | Приём, подтверждение и маршрутизация сообщений RabbitMQ |
| `app/gateways` и `app/core` | Эмулятор шлюза, настройки, подключение, аутентификация и общие типы |
| `migrations` и `tests` | Миграции Alembic, модульные и интеграционные тесты |

## Запуск

```sh
cp .env.example .env
docker compose up --build -d
docker compose ps
docker compose logs -f api consumer
```


## Миграции и проверки

Применение и сверка миграций в запущенном окружении.

```sh
docker compose exec api alembic upgrade head
docker compose exec api alembic check
```

Локальные проверки.

```sh
uv sync --locked
uv run ruff check .
uv run ruff format --check .
uv run mypy app
uv run pytest tests/unit
docker compose config --quiet
docker compose build
git diff --check
```

Для интеграционных тестов поднимите отдельные PostgreSQL и RabbitMQ, затем примените миграции к тестовой базе.

```sh
COMPOSE_PROJECT_NAME=async-payments-test POSTGRES_PORT=55432 RABBITMQ_PORT=55672 \
  RABBITMQ_MANAGEMENT_PORT=55673 docker compose up -d --wait postgres rabbitmq
export TEST_DATABASE_URL='postgresql+asyncpg://payments:payments@127.0.0.1:55432/payments'
export TEST_RABBITMQ_URL='amqp://payments:payments@127.0.0.1:55672/'
DATABASE_URL="$TEST_DATABASE_URL" RABBITMQ_URL="$TEST_RABBITMQ_URL" uv run alembic upgrade head
uv run pytest --cov=app --cov-report=term-missing
COMPOSE_PROJECT_NAME=async-payments-test docker compose down
```

В PowerShell используйте присваивания вида `$env:TEST_DATABASE_URL = '...'`. Без тестовых DSN pytest пропускает соответствующие интеграционные проверки. Для проверки отката на выделенной пустой базе выполните `uv run alembic downgrade base`, затем `uv run alembic upgrade head`.

## Ограничения

- Возможен повтор внешней операции после сбоя между вызовом и записью результата. Реальный шлюз должен обрабатывать повтор по `payment_id`, получатель webhook - по `Idempotency-Key`. Поэтому сервис не гарантирует выполнение внешних действий ровно один раз.
- Лимит в три попытки относится к цепочке сообщений. После аварии число вызовов может быть больше.
- В Compose один узел PostgreSQL и один узел RabbitMQ. Quorum-очереди одного узла сохраняют сообщения на его томе и не дают отказоустойчивости при потере узла. Очистка опубликованных событий и разбор DLQ требуют отдельной эксплуатации.
- Аутентификация общая для экземпляра сервиса. Webhook передаётся по HTTP или HTTPS без подписи. При внешнем использовании нужны TLS на входе API и управляемая политика исходящего трафика.
