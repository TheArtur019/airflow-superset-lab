# Airflow + PostgreSQL + Superset Data Pipeline

[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Apache Superset](https://img.shields.io/badge/Apache%20Superset-4.1-20A6C9?logo=apachesuperset&logoColor=white)](https://superset.apache.org/)

Практический data engineering проект: ежедневная загрузка продаж из CSV в PostgreSQL, проверка качества данных в Apache Airflow и публикация витрины для аналитики в Apache Superset.

Проект демонстрирует полный цикл обработки данных: генерация тестовых файлов, планирование, staging, data quality checks, атомарную публикацию, обработку ошибок и визуализацию.

## Ключевые возможности

- Ежедневный DAG в Apache Airflow для двух магазинов.
- Валидация структуры CSV, обязательных полей, типов и ключей.
- Проверка дубликатов, отрицательных цен и некорректной локальной даты продажи.
- Повторы задач для временных ошибок PostgreSQL.
- Неизменяемая при ошибках публикация: загрузка и обновление витрины выполняются только после успешных проверок.
- Атомарная замена данных за календарный день через `DELETE + INSERT` в одной транзакции.
- Статусы запуска с ошибками и временем последней попытки в отдельной mart-таблице.
- Отдельный SQL-слой для staging, витрины и анализа покрытия.
- Apache Superset для построения dashboards поверх PostgreSQL.
- Docker Compose с изолированными окружениями и persistent volumes.

## Архитектура

```text
                         data/generated/incoming/YYYY-MM-DD
                         store_01.csv + store_02.csv
                                        |
                                        v
                              Apache Airflow DAG
                         ┌──────────────────────┐
                         │ locate_files         │
                         └──────────┬───────────┘
                                    v
                         ┌──────────────────────┐
                         │ load_staging         │
                         └──────────┬───────────┘
                                    v
                    ┌───────────────┴───────────────┐
                    v                               v
         validate_keys                      validate_values
                    └───────────────┬───────────────┘
                                    v
                            publish_day
                                    |
                                    v
         staging.sales_lines -> mart.daily_sales
                                    |
                                    v
                         PostgreSQL warehouse
                                    |
                                    v
                           Apache Superset
```

Основные компоненты:

| Компонент | Назначение |
|---|---|
| Airflow 3.4 | Планирование, orchestration и retry-механизм |
| PostgreSQL 16 | Airflow metadata DB и отдельный sales warehouse |
| Redis 7.2 | Брокер задач для CeleryExecutor |
| Apache Superset 4.1.2 | BI-визуализация витрины данных |
| Docker Compose | Воспроизводимый запуск всего стека |

## Структура проекта

```text
.
├── compose.yaml                 # Основная инфраструктура Airflow
├── compose.override.yaml        # Warehouse и Superset
├── config/airflow.cfg           # Конфигурация Airflow
├── dags/
│   ├── dag_demo.py              # Базовый пример загрузки
│   └── sales_checked.py         # Production-like pipeline с валидациями
├── sql/
│   ├── 01_init.sql              # Schemas, staging и mart
│   └── 02_daily_sales_status.sql # Статусы и view покрытия
├── tools/
│   └── generate_sales.py        # Генератор тестового набора данных
├── superset/
│   ├── Dockerfile               # Образ Superset с PostgreSQL driver
│   └── superset_config.py       # Конфигурация Superset
└── scenario_a.drawio            # Схема сценария
```

## Быстрый старт

### Требования

- Docker Desktop с включённым Docker Compose
- Минимум 4 ГБ RAM и 2 CPU для Docker
- PowerShell или совместимый терминал

### 1. Создать файл `.env`

Минимальный набор переменных:

```dotenv
AIRFLOW_UID=50000
FERNET_KEY=<случайный-base64-ключ>
AIRFLOW__API_AUTH__JWT_SECRET=<случайный-токен>
AIRFLOW__API_AUTH__JWT_ISSUER=airflow
WAREHOUSE_PASSWORD=<пароль-warehouse>
SUPERSET_SECRET_KEY=<случайный-длинный-токен>
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=airflow
```

Пример генерации секретов в PowerShell:

```powershell
[Convert]::ToBase64String((1..32 | ForEach-Object { Get-Random -Minimum 0 -Maximum 256 }))
[guid]::NewGuid().ToString("N")
```

Безопаснее хранить уникальные значения в `.env`; файл исключён из Git через `.gitignore`.

### 2. Сгенерировать тестовые данные

```powershell
python tools/generate_sales.py
```

Генератор создаёт 56 дневных наборов за период с 7 сентября по 1 ноября 2026 года. В набор намеренно включены кейсы для обучения обработке ошибок:

- отсутствующий CSV;
- пустой файл;
- дубликат ключа;
- изменения объёма продаж;
- изменение цены;
- `repair/`-копии для восстановления данных.

### 3. Запустить инфраструктуру

```powershell
docker compose up -d --build
docker compose ps
```

На первый запуск инициализируется metadata DB, создаётся пользователь Airflow и запускаются все сервисы.

### 4. Открыть интерфейсы

| Сервис | Адрес | Учётные данные |
|---|---|---|
| Airflow UI | http://localhost:8080 | Значения `_AIRFLOW_WWW_USER_USERNAME` и `_AIRFLOW_WWW_USER_PASSWORD` |
| Superset | http://localhost:8088 | Создаётся в п. 5 |

### 5. Инициализировать Superset

```powershell
docker compose exec superset superset db upgrade
docker compose exec superset superset init
docker compose exec superset superset fab create-admin
```

Затем в Superset создайте PostgreSQL datasource:

```text
postgresql+psycopg2://lab:<WAREHOUSE_PASSWORD>@warehouse:5432/sales
```

Dashboard можно строить на таблице `mart.daily_sales` и view `mart.daily_sales_coverage`.

## Запуск DAG

Основной pipeline находится в [dags/sales_checked.py](dags/sales_checked.py).

1. Откройте http://localhost:8080.
2. Найдите DAG `sales_checked`.
3. Включите DAG.
4. Запустите backfill одной из логически допустимых дат:

```powershell
docker compose exec airflow-apiserver airflow dags backfill `
  -s 2026-09-07 `
  -e 2026-10-31 `
  sales_checked
```

Выполните backfill по конкретному условию или запустите вручную граф через UI. Для Windows PowerShell обратный апостроф используется как перенос строки.

## Data quality и обработка ошибок

Pipeline проверяет:

- наличие обоих CSV-файлов;
- точный набор колонок;
- соответствие `store_id` имени магазина;
- отсутствие лишних или пустых значений;
- целочисленные `line_no`, `quantity` и `unit_price_minor`;
- уникальность `(store_id, receipt_id, line_no)`;
- положительную величину продажи и неотрицательную цену;
- совпадение локальной даты продажи с `sale_date`.

Временные ошибки PostgreSQL повторяются дважды с интервалом в одну минуту. Ошибки входных данных не повторяются автоматически: сначала необходимо исправить источник.

Для каждой попытки обновляется:

```text
mart.daily_sales_status
  sale_date
  store_id
  last_attempt_status: processing | success | failed
  attempted_at
  reason
```

View `mart.daily_sales_coverage` объединяет календарь 7 сентября — 31 октября 2026 года с фактом публикации и статусом загрузки. Это позволяет видеть пропущенные и ошибочные даты.

## Пример сценария восстановления

1. Запустите DAG для даты с отсутствующим файлом, например `2026-09-12`.
2. Проверьте failed-триггер и поле `reason`.
3. Скопируйте корректный файл из `data/generated/repair/2026-09-12/store_02.csv`.
4. Поместите его в `data/generated/incoming/2026-09-12/store_02.csv`.
5. В Airflow очистите задачи `locate_files` и downstream-задачи этого запуска.
6. Повторно запустите DAG на ту же дату.

Для сбоя с дубликатом аналогично исправьте исходный CSV и очистите `load_staging`, проверки и публикацию.

## Проверка в PostgreSQL

Подключиться к warehouse:

```powershell
docker compose exec warehouse psql -U lab -d sales
```

Проверить опубликованные данные:

```sql
SELECT *
FROM mart.daily_sales
ORDER BY sale_date, store_id;

SELECT *
FROM mart.daily_sales_status
ORDER BY sale_date, store_id;

SELECT *
FROM mart.daily_sales_coverage
WHERE NOT published
   OR last_attempt_status = 'failed';
```

Запрос для агрегатов за период:

```sql
SELECT
    sale_date,
    sum(receipt_count) AS receipts,
    sum(units) AS units,
    sum(revenue_minor) AS revenue_minor
FROM mart.daily_sales
GROUP BY sale_date
ORDER BY sale_date;
```

## Полезные команды

```powershell
# Статус контейнеров
docker compose ps

# Логи конкретного DAG execution
docker compose logs --tail=200 airflow-scheduler
docker compose logs --tail=200 airflow-worker

# Остановить стек
docker compose down

# Остановить стек и удалить volumes
docker compose down -v

# Проверить конфигурацию Compose
docker compose config
```

Команду удаления volumes используйте только на тестовом окружении: она удалит базы Airflow и warehouse вместе с данными Superset.

## Возможные проблемы

### Compose сообщает, что переменная окружения отсутствует

Проверьте наличие `.env` в корне проекта и заполнение:

- `FERNET_KEY`
- `WAREHOUSE_PASSWORD`
- `SUPERSET_SECRET_KEY`

### Airflow не видит DAG

Проверьте синтаксис:

```powershell
docker compose exec airflow-apiserver python /opt/airflow/dags/sales_checked.py
```

Затем откройте логи scheduler и убедитесь, что volume с [dags/](dags/) смонтирован.

### Superset не подключается к warehouse

Используйте имя контейнера `warehouse`, а не `localhost`, и проверьте пароль из переменной `WAREHOUSE_PASSWORD`:

```text
postgresql+psycopg2://lab:<WAREHOUSE_PASSWORD>@warehouse:5432/sales
```

## Стек и практические навыки

- Apache Airflow DAG, TaskFlow API, cron timetable, timezone, backfill.
- CeleryExecutor, Redis, PostgreSQL metadata database.
- Docker Compose, volumes, healthchecks, service dependencies.
- Python ETL и чтение CSV с проверкой входных данных.
- PostgreSQL schemas, staging tables, marts, constraints и views.
- Транзакционная публикация данных.
- Data quality rules и наблюдаемость через status/reason.
- Retry и failure callback patterns.
- Apache Superset и role-based read-only пользователь для mart.
