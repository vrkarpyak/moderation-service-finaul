# Сервис модерации объявлений

FastAPI проверяет объявление сразу или возвращает номер задачи для фоновой проверки. Модель считает нарушением объявление без фотографий у непроверенного продавца. `true` означает, что есть нарушение.

[Скринкаст · 1 мин 27 с](docs/demo.mp4) · [Пример запроса и логи](#сквозной-trace_id) · [Результаты k6](#результаты-нагрузочного-теста) · [SLO](SLO.md) · [Сработавший алерт](#проверка-алерта)

В [видео](docs/demo.mp4) показана задача №95 для объявления №42. На 00:12 виден ответ API, на 00:22 — событие в Redpanda Console, затем логи воркера, результат проверки и два обращения к кэшу. С 01:07 показаны Prometheus и Grafana. Для записи использован отдельный HTTP-клиент. Те же запросы можно отправить через Swagger или `curl`. Если GitHub не открывает видео в браузере, выберите **Download raw file**.

## Запуск

Нужны Python 3.12 и Docker с Compose v2 на Linux или macOS. Выполняйте команды из корня проекта. Если остались запущенные стенды предыдущих заданий, освободите порты 5435, 6379, 9092, 8080, 9090, 3000 и 8000–8004.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps yandex-pgmigrate==1.0.13
sh scripts/prepare.sh
```

Мигратор использует `psycopg2-binary`, PyYAML и sqlparse из `requirements.txt`. Отдельная установка с `--no-deps` исключает сборку второго драйвера `psycopg2` из исходников.

[Скрипт подготовки](scripts/prepare.sh) запускает `docker compose up -d --wait`, создаёт топики через [rpk](docker/redpanda/create_topics.sh), применяет [миграции](db/migrations) и добавляет 1 000 объявлений. Если скрипт уже отработал, следующий блок можно пропустить. Эти команды позволяют выполнить подготовку вручную после старта контейнеров со стандартными настройками.

```bash
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
python -m scripts.seed
```

Список созданных ID попадёт в `load/items.json`. Каждый запуск `seed` добавляет новую выборку и обновляет файл. Для повторного запуска уже подготовленного стенда достаточно `docker compose up -d --wait`.

В трёх терминалах из корня проекта запустите процессы. Для проверки и нагрузки используйте задержку модели от 50 до 300 мс.

**1. API**

```bash
source .venv/bin/activate
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 python -m uvicorn main:app --host 0.0.0.0 --port 8000
```

**2. Relay**

```bash
source .venv/bin/activate
python -m workers.outbox_relay
```

**3. Три воркера одной группы**

```bash
source .venv/bin/activate
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 sh scripts/start_workers.sh
```

Для одного воркера запустите `MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 python -m workers.moderation_worker` вместо скрипта. В этом режиме два порта воркеров в Prometheus будут недоступны.

Откройте [Swagger](http://localhost:8000/docs), [Redpanda Console](http://localhost:8080), [Prometheus](http://localhost:9090/targets) и [Grafana](http://localhost:3000/d/moderation/moderation). Для остановки нажмите Ctrl+C в терминалах, затем выполните `docker compose down`. Данные PostgreSQL, брокера и Prometheus останутся в именованных томах.

## Проверка API

Для новой базы подойдёт `item_id=42`. После повторного наполнения возьмите любой актуальный ID из `load/items.json`. При проверке кэша используйте одно открытое объявление.

```bash
base=http://localhost:8000
curl -i "$base/health/ready"

curl -i "$base/predict" -H 'Content-Type: application/json' \
  -d '{"seller_id":1,"is_verified_seller":false,"item_id":42,"name":"Велосипед","description":"Продам городской велосипед","category":1,"images_qty":0}'

curl -w '\n%{time_total} s\n' "$base/simple_predict?item_id=42"
curl -w '\n%{time_total} s\n' "$base/simple_predict?item_id=42"
curl -s "$base/metrics" | grep -E '^(cache_requests_total|model_predictions_total)'
```

| Запрос | Что делает | Успешный ответ |
| --- | --- | --- |
| `POST /predict` | Проверяет поля из JSON | `200`, `true` или `false` |
| `GET /simple_predict?item_id=42` | Загружает объявление и продавца одним `join` | `200`, `true` или `false` |
| `POST /async_predict` | Принимает `{"item_id":42}` и создаёт задачу | `202`, `task_id` и `pending` |
| `GET /moderation_result/{task_id}` | Возвращает статус, результат и текст ошибки | `200`, `pending`, `completed` или `failed` |
| `POST /close` | Закрывает объявление, удаляет результаты, неопубликованные события и ключи кэша | `204` без тела |

ID должен быть положительным целым числом. Ошибка входных данных даёт `400`, неизвестная задача или отсутствующее в базе объявление для проверки по ID — `404`. После закрытия повторные проверки этого объявления возвращают `404`. При перегрузке или недоступности модели API отдаёт `503`.

## Сквозной trace_id

```bash
curl -i http://localhost:8000/async_predict \
  -H 'Content-Type: application/json' \
  -H 'X-Request-ID: moderation-demo-42' \
  -d '{"item_id":42}'
```

В записи API вернул `202` с заголовком `X-Request-ID: moderation-demo-42` и телом `{"task_id":95,"status":"pending"}`. Подставьте номер своей задачи в следующий запрос и в проверку после закрытия. Если статус ещё `pending`, повторите его через секунду.

```bash
curl -i http://localhost:8000/moderation_result/95
grep -h '"trace_id": "moderation-demo-42"' logs/api.jsonl logs/relay.jsonl logs/worker-*.jsonl
```

Результат из записи и три строки из логов этого запроса приведены ниже.

```json
{"task_id":95,"status":"completed","is_violation":true,"error_message":null}
```

```jsonl
{"time": "2026-12-22T12:07:02.501+00:00", "process": "api", "level": "INFO", "trace_id": "moderation-demo-42", "message": "enqueued task 95 for item 42 event 2656a3c8-16da-45dc-a1e7-797ba63d3292"}
{"time": "2026-12-22T12:07:02.552+00:00", "process": "relay", "level": "INFO", "trace_id": "moderation-demo-42", "message": "published event 2656a3c8-16da-45dc-a1e7-797ba63d3292 to moderation.requests"}
{"time": "2026-12-22T12:07:02.687+00:00", "process": "worker", "level": "INFO", "trace_id": "moderation-demo-42", "message": "completed task 95 event 2656a3c8-16da-45dc-a1e7-797ba63d3292"}
```

Middleware кладёт валидный `X-Request-ID` в `ContextVar` или генерирует новый ID. Он попадает в ответ, колонку `outbox.trace_id` и [заголовок Kafka](docs/kafka-headers.png). Воркер восстанавливает контекст для каждого сообщения. В лейблах Prometheus используются шаблоны маршрутов без ID объявлений, задач и трассировок.

![Задача 95 в топике moderation.requests, ключ 42](docs/kafka.png)

В конце проверки можно закрыть объявление. Следующий `GET` для этой задачи вернёт `404`. Перед нагрузочным тестом создайте свежую выборку через `python -m scripts.seed`, если закрывали объявления из предыдущей.

```bash
curl -i http://localhost:8000/close -H 'Content-Type: application/json' -d '{"item_id":42}'
curl -i http://localhost:8000/moderation_result/95
```

## Устройство сервиса

- [routes](routes) принимает HTTP-запросы, [models](models) описывает контракты, [services](services) содержит правила модерации, управление задачами и ограничение нагрузки.
- [repositories](repositories) работает с данными, [clients](clients) открывает подключения к PostgreSQL, Redis и Kafka. [Миграция V005](db/migrations/V005__advertisements.sql) переименовывает таблицу `items` в `advertisements` с сохранением данных и связи `seller_id → users.id`.
- [workers](workers) содержит relay и Kafka consumer. В [jobs](jobs) лежат задания по расписанию. [observability](observability) объединяет метрики, трассировку и конфигурацию мониторинга.
- [Аудит синхронных проверок](services/audit.py) запускается через FastAPI `BackgroundTasks` после успешного ответа `/predict` или `/simple_predict`. Записи с результатом и `trace_id` попадают в `logs/predictions.jsonl`.

### Доставка и порядок обработки

API в одной транзакции создаёт `moderation_results` и `outbox`. Relay выбирает неопубликованные события с `for update skip locked` и ставит `published_at` после подтверждения Kafka. Если процесс остановится между публикацией и фиксацией транзакции, событие может прийти ещё раз.

Воркер читает по одному сообщению. Он сохраняет `event_id` в `processed_events` и результат проверки в одной транзакции. Повторная доставка не меняет готовый результат. Временная ошибка даёт до трёх попыток с паузами 0,5 и 1 с плюс случайная добавка до 250 мс. Неисправимые ошибки и исчерпанные попытки попадают в `moderation.requests.dlq`. Воркер вручную подтверждает следующий offset после успешной обработки или подтверждённой отправки в DLQ. При сбое между отправкой в DLQ и коммитом возможен дубль в DLQ.

По `SIGTERM` или `SIGINT` воркер перестаёт брать новые события, завершает текущее, подтверждает offset и закрывает consumer и producer. Если подтвердить offset при остановке не удалось, событие прочитается повторно.

**Порядок одного объявления сохраняется в порядке записи в Kafka.** Relay передаёт `item_id` как ключ. Пока число партиций и алгоритм распределения неизменны, события одного ключа идут в одну партицию. В группе её читает один воркер последовательно, включая повторы. Параллельные HTTP-запросы могут зафиксироваться в БД в другом порядке. На снимке у группы `moderation-worker` три участника, по одной партиции на процесс, суммарный lag равен нулю.

![Распределение партиций между тремя воркерами](docs/consumer-groups.png)

### Кэш и закрытие

Сначала сервис проверяет Redis. При промахе `/simple_predict` получает признаки одним запросом, освобождает соединение на время расчёта и перед заполнением кэша проверяет, не закрыли ли объявление. Для `/predict` учитывается отпечаток всех входных полей. Статус задачи кэшируется отдельно по `task_id`.

Готовый результат живёт 300 с, промежуточный `pending` — 5 с. Воркер сбрасывает ключ задачи при смене статуса. Закрытие удаляет ключи объявления, входного JSON и всех его задач. Проверка под блокировкой строки защищает от перезаписи результата после закрытия. Если Redis не принял `DEL`, текущий процесс запоминает ключ и повторяет удаление при чтении. В других процессах при таком сбое старое значение может сохраниться до TTL.

## Задания по расписанию

```bash
source .venv/bin/activate
mkdir -p logs
python -m jobs.moderation_monitor
python -m jobs.outbox_cleanup
tail -1 logs/moderation_monitor.log
sed "s|/absolute/path/to/moderation-service|$PWD|g" jobs/crontab.example
```

Добавьте две полученные строки через `crontab -e`. Если используется своя база, укажите `DATABASE_URL` и в окружении cron. [Монитор](jobs/moderation_monitor.py) каждые пять минут записывает размер очередей, возраст старейших задач и число ошибок за час. Поле `alert` становится истинным при ожидании дольше десяти минут. От наложения запусков на одном хосте защищает `flock`.

[Очистка](jobs/outbox_cleanup.py) в 03:15 удаляет опубликованные больше суток назад записи outbox и обработанные события старше семи дней. Если `pg_try_advisory_lock` не получил блокировку, процесс сразу выходит.

## Настройки и отказы

Все параметры читаются из окружения в [settings.py](settings.py). После изменения перезапустите соответствующий процесс.

| Переменные | Значения по умолчанию |
| --- | --- |
| `DATABASE_URL` | `postgresql://postgres:postgres@localhost:5435/hw` |
| `DB_POOL_SIZE`, `DB_ACQUIRE_TIMEOUT_S` | 10 подключений на процесс, 0,5 с ожидания |
| `REDIS_URL`, `REDIS_TIMEOUT_S`, `REDIS_PREFIX` | `redis://localhost:6379/0`, 0,15 с, `moderation:final` |
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_GROUP` | `localhost:9092`, `moderation-worker` |
| `MODERATION_TOPIC`, `MODERATION_DLQ_TOPIC` | `moderation.requests`, `moderation.requests.dlq` |
| `WORKER_METRICS_PORT`, `RELAY_METRICS_PORT` | 8001 и 8002 |
| `LOGS_DIR` | `logs` в корне проекта |
| `MODEL_DELAY_MIN_S`, `MODEL_DELAY_MAX_S` | 0,1 и 6 с |
| `MODEL_FAILURE_RATE`, `MODEL_TIMEOUT_S` | 0 и 3 с |
| `MODEL_MAX_CONCURRENCY`, `MODEL_QUEUE_TIMEOUT_S` | 8 мест и 0,05 с ожидания |

Без переопределения задержки часть вызовов модели длится дольше таймаута 3 с. В этом случае синхронные запросы получают `503`, а воркер повторяет попытку. Лимит активных вызовов общий для обеих синхронных ручек в одном процессе. Если `asyncio.Semaphore` занят дольше 50 мс, API возвращает `503` и `Retry-After: 1`. Попадания в кэш не занимают место.

Проверить деградацию на локальном стенде можно так.

```bash
docker compose stop redis
curl -i http://localhost:8000/health/ready
curl -i 'http://localhost:8000/simple_predict?item_id=12'
docker compose start redis
curl -i http://localhost:8000/health/ready
```

При остановке Redis `/health/ready` вернул `200 degraded`, проверка объявления через PostgreSQL — `200`. После восстановления Redis без перезапуска API первый запрос занял 222 мс, повторный — 1,04 мс. При недоступном PostgreSQL `/health/live` ответил `200`, `/health/ready` и запрос на промахе кэша — `503`.

## Тесты

```bash
source .venv/bin/activate
pytest -m "not integration"
docker compose up -d --wait postgres redis
pytest -m integration
pytest
```

Юнит-тесты работают без внешних сервисов. Kafka producer и consumer заменены моками. Для интеграционных тестов нужны PostgreSQL и Redis. Фикстуры применяют миграции в отдельной временной схеме и используют индивидуальные префиксы Redis. После тестов удаляются только данные этого запуска.

## Мониторинг

Проверьте [метрики API](http://localhost:8000/metrics) и [Targets](http://localhost:9090/targets). Для полного запуска каждые 5 с Prometheus опрашивает API на порту 8000, relay на 8002 и воркеры на 8001, 8003 и 8004. Все пять адресов должны иметь статус `UP`.

[Дашборд Grafana](http://localhost:3000/d/moderation/moderation) и источник Prometheus подключаются автоматически. [JSON дашборда](observability/grafana/provisioning/dashboards/json/moderation.json) содержит 17 панелей. Чтобы увидеть активность очереди, создайте несколько задач через `/async_predict`. Смотрите `outbox_unpublished`, `outbox_oldest_unpublished_age_seconds`, `moderation_messages_total` и `moderation_task_e2e_seconds`. Для проверки кэша в [Prometheus](http://localhost:9090/graph) выполните `cache_requests_total{job="api"}` до и после двух запросов по одному ID. Дайте сборщику 5 с на обновление данных.

[Расчёты SLI и бюджета ошибок](SLO.md) задают для `/simple_predict` две цели за 30 суток. Доступность должна быть не ниже 99,5%, а 99% ответов должны укладываться в 350 мс. Правила можно проверить из контейнера.

```bash
docker compose exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
docker compose exec -T prometheus promtool test rules /etc/prometheus/alerts.test.yml
```

## Нагрузочное тестирование

[Сценарий k6](load/k6.js) отправляет `GET /simple_predict` по случайному ID из 1 000 объявлений. Открытая модель `constant-arrival-rate` задаёт темп старта новых запросов независимо от длительности предыдущих. Используйте API с задержкой модели 50–300 мс из раздела запуска. Оставьте неизменным файл `load/items.json` между прогонами.

```bash
docker compose run --rm k6 run -e RATE=35 -e DURATION=30s /scripts/k6.js
```

Для холодного старта перед каждой серией используйте новый префикс Redis, например `REDIS_PREFIX=bench-35` перед командой запуска API. Для тёплого сразу повторите ступень 120 с тем же префиксом. Чтобы повторить сравнение без ограничения, перезапустите API.

```bash
REDIS_PREFIX=bench-unlimited MODEL_MAX_CONCURRENCY=0 MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 \
  python -m uvicorn main:app --host 0.0.0.0 --port 8000
```

Во втором терминале повторите нагрузку.

```bash
docker compose run --rm k6 run -e RATE=120 -e DURATION=30s /scripts/k6.js
```

При нарушении порогов k6 завершится с ненулевым кодом. В `success_duration` входят только ответы `200`, в `http_req_duration` — все ответы.

### Результаты нагрузочного теста

Один процесс API, три воркера, 30 с на ступень. Задержка равномерная от 50 до 300 мс, таймаут 3 с, вероятность искусственной ошибки 0. Отдельно раз в 2 с создавалась фоновая задача для графиков relay и воркеров. В таблицу входят только запросы k6. Ссылки в первой колонке открывают исходные отчёты. Долю попаданий считал по [изменениям счётчиков API](docs/k6/counters.json) за прогон.

| Кэш и заданные RPS | Факт, RPS | p50, мс | p95, мс | p99, мс | Ошибки / запросы | Доля ошибок | Попадания |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [Холодный, 20](docs/k6/low.json) | 19,97 | 131,92 | 292,93 | 301,65 | 0 / 601 | 0% | 24,96% |
| [Холодный, 35](docs/k6/medium.json) | 34,86 | 110,88 | 287,67 | 300,76 | 0 / 1 050 | 0% | 37,05% |
| [Холодный, 50](docs/k6/edge.json) | 49,77 | 59,60 | 278,25 | 300,16 | 16 / 1 501 | 1,07% | 47,50% |
| [Холодный, 120](docs/k6/heavy.json) | 119,27 | 1,06 | 271,62 | 317,77 | 500 / 3 601 | 13,89% | 59,76% |
| [Тёплый, 120](docs/k6/warm.json) | 120,03 | 0,77 | 2,75 | 151,63 | 0 / 3 601 | 0% | 98,25% |
| [Холодный, 120 без лимита](docs/k6/unlimited.json) | 120,03 | 0,65 | 256,87 | 293,70 | 0 / 3 601 | 0% | 72,45% |

Генератор не пропустил ни одной итерации. Все ответы уложились в 350 мс, включая быстрые отказы. При восьми местах на холодном старте **35 RPS** прошли обе проверки, а **50 RPS** уже нарушили цель доступности. Точная граница между этими ступенями не измерялась.

Узкое место — число одновременных вызовов модели. При средней длительности 175 мс восемь мест дают около `8 / 0,175 ≈ 46` расчётов в секунду. На старте почти каждый запрос требует расчёта. По мере прогрева больше запросов обслуживает Redis. На 120 RPS после прогрева p95 снизился с 271,62 до 2,75 мс, все 3 601 запроса завершились успешно.

![Переход с 50 на 120 RPS при лимите 8. Видны всплеск 5xx и насыщение модели](docs/grafana.png)

На втором снимке обе ступени идут по 120 RPS. Слева холодный старт, справа тёплый. После прогрева падают число одновременных вызовов модели и доля 5xx.

![Два прогона на 120 RPS с холодным и тёплым кэшем](docs/cold-warm.png)

Показатели в верхней строке отражают доступную историю Prometheus и выбранный интервал. В таблице каждая строка рассчитана за отдельный прогон.

### Ограничение нагрузки

На холодном старте при 120 RPS сравнил одни и те же настройки с ограничением и без него. Пик измерен опросом `model_in_flight`. Время восстановления оценено от планового конца 30 с до завершения k6 и проверки нулевых `http_in_flight_requests` и `model_in_flight`. В него входит время завершения генератора.

| Лимит | Пик вызовов | p99 успешных, мс | Доля ошибок | Восстановление | Контрольный запрос |
| --- | ---: | ---: | ---: | ---: | ---: |
| 8 | 8 | 320,34 | 13,89% | ≈ 0,30 с | 200 за 1,22 мс |
| Отключён | 24 | 293,70 | 0% | ≈ 0,12 с | 200 за 0,56 мс |

При лимите 8 счётчик `model_rejected_total` вырос на 500, что совпало с числом ошибок. В обоих режимах очередь быстро опустела. В этом эксперименте без лимита задержка успешных ответов была ниже, а пик одновременных вызовов вырос втрое. Модель имитирует работу через `asyncio.sleep`, поэтому эксперимент не измеряет расход CPU или памяти реальной модели.

## Проверка алерта

На стенде с чистой историей Prometheus и холодным кэшем перезапустите API с 20% вероятности ошибки модели. Во втором терминале дайте нагрузку на две минуты.

```bash
REDIS_PREFIX=bench-fault MODEL_FAILURE_RATE=0.2 MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 \
  python -m uvicorn main:app --host 0.0.0.0 --port 8000
```

```bash
docker compose run --rm k6 run -e RATE=6 -e DURATION=120s /scripts/k6.js
```

В [отчёте k6](docs/k6/fault.json) 104 ошибки на 721 запрос (14,42%). Кэш обслужил часть запросов без модели. При доле 5xx выше 7,2% одновременно за час и за пять минут в течение одной минуты [SimplePredictErrorBudgetBurn](http://localhost:9090/alerts) перешёл в `firing`. На стенде с накопленным успешным трафиком может понадобиться более длинный прогон. После проверки верните `MODEL_FAILURE_RATE=0`.

![Prometheus фиксирует срабатывание SimplePredictErrorBudgetBurn](docs/alert.png)

## Среда проверки

Запись, нагрузочные тесты и проверка отказов выполнены локально с Python 3.12, PostgreSQL 16.2, Redis 7.4.7, Apache Kafka 3.9.1, Redpanda Console 2.7.2, Prometheus 2.54.1, Grafana 11.1.4 и k6 0.54.0. Для запуска через [Compose](docker-compose.yml) задан Kafka-совместимый брокер Redpanda. Конфигурация проверена через `docker compose --profile load config -q`, правила проверены через `promtool`. Полный запуск контейнеров в этой среде не проверялся. Порты контейнеров привязаны к localhost, анонимный доступ Grafana предназначен для локального стенда.
