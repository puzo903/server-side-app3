# Вариант №18 — Асинхронное выполнение вычислительных задач

## 1. Общее описание

Веб-приложение на базе Bottle и SQLite для асинхронного приёма, постановки
в очередь и выполнения вычислительных задач (транскодирование и расчёт
метрик WAV -> MP3 с помощью CLI-утилиты `src.cli`).

Архитектура включает:
- HTTP API (11 эндпоинтов с базовой аутентификацией RFC 7617).
- Отдельный фоновый процесс (`BackgroundWorker`), периодически
  опрашивающий БД по диаграмме последовательностей (рис. 36) и
  журналирующий этапы работы в `journal.log`.
- WebSocket-подсистему (`src/ws.py`) для мгновенной доставки статусов
  задачи клиенту (`ApiClient.execute_instruction_async`).

## 2. Описание всех функций и настроек

### Конфигурация (`config.json`)
- `host` — адрес привязки сервера (по умолчанию `127.0.0.1`).
- `port` — порт HTTP/WebSocket-сервера (по умолчанию `8000`).
- `username`, `password` — учётные данные RFC 7617 Basic Auth.
- `db_path` — путь к файлу базы данных SQLite (`app.db`).
- `poll_interval_seconds` — параметр `N` (интервал ожидания в секундах
  при пустой очереди задач).
- `log_file` — имя файла журнала (`journal.log`).

### Основные модули (`src/`)
- `src/constants.py` — именованные константы (HTTP-коды, состояния задач
  `pending`, `working`, `ok`, `exception`, параметры аудио и WebSocket).
- `src/storage.py` — слой доступа к SQLite (`Member`, `Instruction`,
  `Response`, отчёт по формуле 18).
- `src/cli.py` — утилита командной строки для расчёта параметров и
  конвертации WAV -> MP3.
- `src/worker.py` — фоновый обработчик `BackgroundWorker` и журналирование
  в `journal.log`.
- `src/app.py` — маршруты Bottle HTTP API (`PUT /public/api/v2/instruction/store/:id`
  только сохраняет задачу без синхронного запуска).
- `src/ws.py` — RFC 6455 WebSocket-сервер/клиент и `WsgiWebSocketServer`.
- `src/client.py` — класс `ApiClient`, включая асинхронный метод
  `execute_instruction_async(uid, data)`.
- `src/server.py` — точка входа сервера с чтением `config.json` и CLI-флагов.

## 3. Команды для сборки проекта и запуска тестов

Установка зависимостей:
```bash
make install
```

Запуск сервера:
```bash
./run.sh
```
или:
```bash
make run
```

Запуск тестов и отчёта покрытия ветвей (`coverage`):
```bash
make test
make coverage
```

## 4. Примеры использования

### Пример 1 (JSON-параметры)
```python
from src.client import ApiClient

client = ApiClient(base_url="http://127.0.0.1:8000")
client.store_member(1, {"ip": "127.0.0.1", "user_agent": "demo"})
res = client.execute_instruction_async(
    101,
    {
        "argument": '{"sample_rate": 44100, "channels": 2, "bitrate_kbps": 128, "duration_sec": 2.0}',
        "member": 1,
        "description": "json-example",
    },
)
print(res["instruction"]["state"], res["response"]["response"])
```

### Пример 2 (Key-Value формат)
```python
res = client.execute_instruction_async(
    102,
    {
        "argument": "sample_rate: 48000\nchannels: 1\nbitrate_kbps: 192\nduration_sec: 1.5",
        "member": 1,
        "description": "kv-example",
    },
)
```

### Пример 3 (Формат с пробелами)
```python
res = client.execute_instruction_async(
    103,
    {
        "argument": "22050 2 96 3.0",
        "member": 1,
        "description": "space-example",
    },
)
```
