# Data Vault ETL

Учебный ETL-проект: данные продаж из CSV загружаются порциями в PostgreSQL, проходят слои Raw Vault и Business Vault, затем попадают в звездообразную витрину для анализа в Metabase. Prefect управляет последовательностью загрузки и обновления слоёв.

## Pipeline

```text
CSV → stg (staging) → rv (Raw Vault) → bv (Business Vault) → mart (витрины) → Metabase
```

`etl.batch_registry` хранит стабильный timestamp для каждого `batch_id` и обеспечивает воспроизводимые повторные запуски.

1. **Staging (`stg`)** — исходные строки хранятся как текст. Каждая строка помечается `batch_id` и стабильным `load_dts`.
2. **Raw Vault (`rv`)** — процедура `rv.load_raw_vault(batch_id)` загружает хабы, линки и саттелиты; изменения атрибутов сохраняются как новые версии.
3. **Business Vault (`bv`)** — обновляются PIT клиента, мост строк заказа и RFM-сегменты; рассчитываются координаты филиалов и показатели строк заказов.
4. **Витрины (`mart`)** — обновляются измерения даты, клиента (SCD2), товара и филиала, а также факт продаж `mart.fact_sales`.
5. **Аналитика** — Metabase подключается к PostgreSQL. Для примеров бизнес-запросов см. [`docs/10_demo_queries.sql`](docs/10_demo_queries.sql).

Prefect flow выполняет входящие шаги для порции (справочники, заказы и/или имитированные изменения клиентов), а затем последовательно запускает Raw Vault, Business Vault и витрины. Обновление слоёв также можно вызвать непосредственно SQL-процедурами.

## Состав проекта

- `data/` — CSV-источники:
  - `Customers.csv`, `Categories.csv`, `Branches.csv` (разделитель `;`);
  - `Orders.csv`, `Order_Details.csv` (разделитель `,`).
- `ddl/` — DDL слоёв и процедуры обновления; при первом создании БД файлы автоматически применяются PostgreSQL в алфавитном порядке.
- `etl/load_staging.py` — загрузка CSV в staging.
- `flows/dv_flow.py` — Prefect flow для запуска одной порции.
- `flows/simulate_stream.py` — последовательная симуляция нескольких порций и волны изменений клиентов.
- `docs/` — SQL для профилирования данных, демонстрационных запросов и настройки BI-reader.

## Требования и запуск

Нужны Docker Compose, Python 3 и CSV-файлы в `data/`.

Из корня проекта в PowerShell запустите PostgreSQL, Prefect Server и Metabase:

```powershell
docker compose up -d
```

Сервисы:

- PostgreSQL: `localhost:5432`, база `dv`, пользователь/пароль `dv`/`dv`;
- Prefect UI: http://localhost:4200;
- Metabase: http://localhost:3000.

Создайте Python-окружение и установите зависимости:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Приложения используют DSN из `PG_DSN`. По умолчанию это `postgresql://dv:dv@localhost:5432/dv`. Если база или учётные данные отличаются, задайте переменную до запуска:

```powershell
$env:PG_DSN = "postgresql://user:password@localhost:5432/database"
```

Для flow путь к CSV по умолчанию — `data/` в корне проекта. Его можно переопределить переменной `DV_DATA_DIR`. У загрузчика staging путь задаётся флагом `--data-dir`.

## Использование

### Запустить одну порцию через Prefect flow

Загрузить справочники, затем первые 100 000 заказов:

```powershell
python .\flows\dv_flow.py --batch-id 0 --load-refs
python .\flows\dv_flow.py --batch-id 1 --facts-offset 0 --facts-limit 100000
```

Следующую порцию запустите с новым `batch-id` и соответствующим смещением:

```powershell
python .\flows\dv_flow.py --batch-id 2 --facts-offset 100000 --facts-limit 100000
```

`--facts-offset` и `--facts-limit` применяются к строкам заказов; загрузчик сам подбирает строки `Order_Details.csv` для заказов выбранной порции. Аргумент `--load-refs` включает загрузку справочников `Customers`, `Categories` и `Branches`.

Чтобы имитировать изменения профиля и адреса части клиентов, запустите порцию с ненулевыми долями от 0 до 1:

```powershell
python .\flows\dv_flow.py --batch-id 3 --addr-share 0.03 --prof-share 0.01
```

Если используются факты и изменения клиентов в одном flow, используйте уникальный batch ID для этой комбинированной порции.

### Симулировать последовательную подачу данных

Показать план без выполнения:

```powershell
python .\flows\simulate_stream.py --dry-run
```

Выполнить план по умолчанию:

```powershell
python .\flows\simulate_stream.py
```

Параметры симулятора:

- `--sizes 100000,100000,200000` — размеры порций заказов;
- `--wave-after 2` — добавить волну изменений после второй порции заказов; `0` отключает волну;
- `--addr-share 0.03` и `--prof-share 0.01` — доли изменений;
- `--skip-refs` — пропустить загрузку справочников.

Симулятор по умолчанию использует batch 0 для справочников, далее назначает batch ID по порядку порций и волн.

### Запустить flow как сервис в Prefect UI

В отдельном PowerShell-окне, из корня проекта:

```powershell
$env:PREFECT_API_URL = "http://localhost:4200/api"
python .\flows\dv_flow.py --serve
```

Оставьте процесс запущенным. После этого deployment `dv-batch` будет доступен в Prefect UI; для запуска задайте `batch_id` и нужные параметры flow. При запуске flow локально из командной строки Prefect Server не обязателен.

### Загрузить только staging

Для диагностики или ручного выполнения без обновления последующих слоёв:

```powershell
python .\etl\load_staging.py refs --data-dir .\data --batch-id 0
python .\etl\load_staging.py facts --data-dir .\data --batch-id 1 --offset 0 --limit 100000
```

Для справочников `--truncate` очищает соответствующие staging-таблицы целиком перед загрузкой; без флага удаляется только указанная порция. Для фактов повторная загрузка удаляет данные только с тем же `batch_id`.

### Ручное обновление SQL-слоёв

Если staging загружен отдельно, слои можно обновить вручную:

```sql
CALL rv.load_raw_vault(1);
CALL bv.refresh_business_vault();
CALL mart.refresh_mart();
```

Замените `1` на ID загруженной порции. Для SQL-проверок качества данных используйте [`docs/02_profiling.sql`](docs/02_profiling.sql); этот файл предназначен для запуска после загрузки staging.

## Повторные запуски и сброс

- Повторное использование `batch_id` сохраняет его исходный `load_dts` в `etl.batch_registry`, чтобы повторная загрузка не выглядела новой версией данных.
- Staging-загрузка фактов перезаписывает строки только выбранного batch. Загрузка справочников без `--truncate` также заменяет только строки этого batch.
- Raw Vault и процедуры обновления downstream-слоёв рассчитаны на повторные вызовы для уже загруженных данных.
- Используйте новый `batch_id` для новой порции. Не меняйте содержимое порции при повторном использовании ID. (если данные измениились, то ставьте новый `batch_id`)
- DDL в `docker-entrypoint-initdb.d` применяется только при первом создании базы на пустом томе. Изменения SQL-файлов сами по себе не переинициализируют существующую БД.

Чтобы полностью пересоздать локальную базу и данные сервисов:

```powershell
docker compose down -v
docker compose up -d
```

**Внимание:** `down -v` удалит постоянные Docker-тома PostgreSQL, Prefect и Metabase вместе с их данными.

## BI и полезные SQL-файлы

В Metabase добавьте PostgreSQL с хостом `postgres` при подключении из контейнера Metabase или `localhost` при подключении с хоста; база — `dv`, порт — `5432`. Для ограниченного read-only доступа подготовлен [`docs/13_bi_reader.sql`](docs/13_bi_reader.sql). Перед использованием проверьте и при необходимости измените пароль роли в этом SQL-файле.

- [`docs/10_demo_queries.sql`](docs/10_demo_queries.sql) — запросы для демонстрации истории и бизнес-анализа.
- Статистика загрузок доступна в витринах Metabase:
  `mart.v_batch_load_statistics` — одна строка на порцию с количеством строк по источникам;
  `mart.v_load_statistics` — детальная статистика загрузки каждого источника.
- [`docs/02_profiling.sql`](docs/02_profiling.sql) — проверки и профилирование staging.
