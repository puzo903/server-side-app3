# Вариант №18 — Асинхронное выполнение вычислительных задач

## 1. Общее описание

Веб-приложение на базе Bottle и SQLite для асинхронного приёма, постановки
в очередь и выполнения вычислительных задач (транскодирование WAV в MP3
через `ffmpeg` и расчёт параметров аудио с помощью CLI-утилиты `src.cli`).

Архитектура включает:
- HTTP API (11 маршрутов `/public/api/v2/...` с базовой аутентификацией
  RFC 7617 и access-логированием запросов в консоль сервера).
- Фоновый обработчик (`BackgroundWorker`), периодически опрашивающий БД
  SQLite по UML-диаграмме последовательностей и журналирующий этапы
  выполнения в `journal.log`.
- WebSocket-подсистему (`src/ws.py`, RFC 6455) для доставки обновлений
  статусов задачи клиенту (`ApiClient.execute_instruction_async`).
- Интеграционные тесты (`tests/test_integration.py`) и тесты на основе
  модели (`tests/test_model.py`, `hypothesis.stateful.RuleBasedStateMachine`).

## 2. Описание всех функций и настроек

### Конфигурация (`config.json` и CLI-флаги `src.server`)
- `host` (`--host`) — адрес привязки сервера (по умолчанию `127.0.0.1`).
- `port` (`--port`) — порт HTTP/WebSocket-сервера (по умолчанию `8000`).
- `username` (`-u`, `--username`), `password` (`-p`, `--password`) —
  учётные данные RFC 7617 Basic Auth.
- `db_path` (`--db-path`) — путь к файлу БД SQLite (по умолчанию `app.db`).
- `poll_interval_seconds` (`--poll-interval`) — интервал ожидания `N`
  в секундах при пустой очереди задач (по умолчанию `2`).
- `log_file` — путь к файлу журнала воркера (по умолчанию `journal.log`).
- `-c`, `--config` — путь к JSON-файлу конфигурации (по умолчанию `config.json`).

### Структура проекта (`src/` и `tests/`)
- `src/constants.py` — именованные константы (HTTP-коды, состояния задач
  `pending`, `working`, `ok`, `exception`, ограничения аудио и WebSocket).
- `src/storage.py` — слой доступа к SQLite на чистом SQL (`Member`,
  `Instruction`, `Response`, отчёт за 9 минут по формуле варианта 18).
- `src/cli.py` — CLI-утилита расчёта метрик и конвертации WAV -> MP3.
- `src/worker.py` — фоновый обработчик `BackgroundWorker` и запись в `journal.log`.
- `src/app.py` — маршруты Bottle HTTP API (`PUT /public/api/v2/instruction/store/:id`
  сохраняет задачу без синхронного запуска).
- `src/ws.py` — RFC 6455 WebSocket-сервер/клиент, `WsgiWebSocketServer`
  и логирование HTTP/WebSocket-запросов.
- `src/client.py` — клиент `ApiClient`, включая асинхронный метод
  `execute_instruction_async(uid, data)`.
- `src/server.py` — точка входа сервера с корректной остановкой по `Ctrl+C`.
- `tests/test_integration.py` — сквозные интеграционные тесты API и CLI.
- `tests/test_model.py` — MBT-тесты (`RuleBasedStateMachine`) на базе `hypothesis`.

## 3. Команды для сборки проекта и запуска тестов

### Linux / macOS (`Makefile` и `run.sh`)
```bash
make install
./run.sh        # или make run
make test
make coverage