"""
Prefect-flow: одна порция данных проходит все слои.

    staging -> Raw Vault -> Business Vault -> витрины

Порция может содержать любое сочетание:
  * load_refs            : справочники (Customers, Categories, Branches)
  * facts_limit / offset : порция заказов и их строк
  * customer_*_share     : «волна» изменений клиентов (новый адрес / профиль)

Все шаги идемпотентны, поэтому retry и повторный запуск порции безопасны.

Запуск одной порции:
    python flows/dv_flow.py --batch-id 2 --facts-offset 100000 --facts-limit 100000

Запуск как сервис с параметрами в Prefect UI (http://localhost:4200):
    python flows/dv_flow.py --serve

Перед запуском (чтобы запуски были видны в UI):
    export PREFECT_API_URL=http://localhost:4200/api
"""
import argparse
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from prefect import flow, task

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "etl"))
import load_staging as ls  # noqa: E402

DSN = os.getenv("PG_DSN", "postgresql://dv:dv@localhost:5432/dv")
DATA_DIR = Path(os.getenv("DV_DATA_DIR", ROOT / "data"))


def _execute(sql: str, params):
    with psycopg.connect(DSN) as conn:
        conn.execute(sql, params)


# ---------------------------------------------------------------------
# Задачи
# ---------------------------------------------------------------------
@task(retries=2, retry_delay_seconds=10)
def t_load_refs(batch_id: int, data_dir: str):
    with psycopg.connect(DSN) as conn:
        ls.load_refs(conn, Path(data_dir), batch_id, truncate=False)


@task(retries=2, retry_delay_seconds=10)
def t_load_facts(batch_id: int, offset: int, limit: int, data_dir: str):
    with psycopg.connect(DSN) as conn:
        ls.load_facts(conn, Path(data_dir), batch_id, offset, limit)
        n_o = conn.execute("SELECT count(*) FROM stg.orders WHERE batch_id = %s",
                           (batch_id,)).fetchone()[0]
    if n_o == 0:
        raise ValueError(f"Порция {batch_id}: заказов нет (offset={offset} за пределами файла?)")


CUSTOMER_CHANGES_SQL = """
WITH base AS (   -- актуальная версия каждого клиента в staging
    SELECT DISTINCT ON (userid) *
    FROM stg.customers
    ORDER BY userid, load_dts DESC
),
chosen AS (
    SELECT b.*, random() AS r FROM base b
),
picked AS (
    SELECT c.*, row_number() OVER (ORDER BY random()) AS rn
    FROM chosen c
    WHERE c.r < %(addr)s + %(prof)s
),
donors AS (      -- адреса случайных других клиентов как «новые адреса»
    SELECT region, city, town, district, addresstext,
           row_number() OVER (ORDER BY random()) AS rn
    FROM base
)
INSERT INTO stg.customers
    (userid, username_, namesurname, status_, usergender, userbirthdate,
     region, city, town, district, addresstext, load_dts, record_source, batch_id)
SELECT p.userid,
       CASE WHEN p.r <  %(prof)s THEN regexp_replace(p.username_, '@.*$', '@newmail.com')
            ELSE p.username_ END,
       p.namesurname, p.status_, p.usergender, p.userbirthdate,
       CASE WHEN p.r >= %(prof)s THEN d.region      ELSE p.region      END,
       CASE WHEN p.r >= %(prof)s THEN d.city        ELSE p.city        END,
       CASE WHEN p.r >= %(prof)s THEN d.town        ELSE p.town        END,
       CASE WHEN p.r >= %(prof)s THEN d.district    ELSE p.district    END,
       CASE WHEN p.r >= %(prof)s THEN d.addresstext ELSE p.addresstext END,
       %(load_dts)s, 'Customers.csv#simulated_changes', %(batch)s
FROM picked p
JOIN donors d ON d.rn = p.rn
"""


@task(retries=1, retry_delay_seconds=5)
def t_customer_changes(batch_id: int, addr_share: float, prof_share: float):
    """Волна изменений клиентов. Если порция уже сгенерирована, повторно не генерируем
    (случайные данные дали бы другой результат и сломали идемпотентность)."""
    with psycopg.connect(DSN) as conn:
        load_dts = ls.batch_load_dts(conn, batch_id)
        exists = conn.execute("SELECT count(*) FROM stg.customers WHERE batch_id = %s",
                              (batch_id,)).fetchone()[0]
        if exists:
            ls.record_load_stat(conn, batch_id, "customers", exists, time.perf_counter())
            return
        started_at = time.perf_counter()
        conn.execute(CUSTOMER_CHANGES_SQL,
                     {"addr": addr_share, "prof": prof_share, "batch": batch_id, "load_dts": load_dts})
        conn.commit()
        n = conn.execute("SELECT count(*) FROM stg.customers WHERE batch_id = %s",
                         (batch_id,)).fetchone()[0]
        ls.record_load_stat(conn, batch_id, "customers", n, started_at)


@task(retries=1, retry_delay_seconds=5)
def t_raw_vault(batch_id: int):
    _execute("CALL rv.load_raw_vault(%s)", (batch_id,))


@task(retries=1, retry_delay_seconds=5)
def t_business_vault(batch_id: int):
    _execute("CALL bv.refresh_business_vault()", None)


@task(retries=1, retry_delay_seconds=5)
def t_mart(batch_id: int):
    _execute("CALL mart.refresh_mart()", None)


# ---------------------------------------------------------------------
# Flow
# ---------------------------------------------------------------------
@flow(name="dv-batch")
def dv_batch(
    batch_id: int,
    load_refs: bool = False,
    facts_limit: int = 0,
    facts_offset: int = 0,
    customer_addr_share: float = 0.0,
    customer_prof_share: float = 0.0,
    data_dir: str = str(DATA_DIR),
) -> dict:
    started = time.time()
    started_at = datetime.now(timezone.utc)
    kinds = []

    try:
        if load_refs:
            t_load_refs(batch_id, data_dir)
            kinds.append("refs")
        if facts_limit > 0:
            t_load_facts(batch_id, facts_offset, facts_limit, data_dir)
            kinds.append("facts")
        if customer_addr_share + customer_prof_share > 0:
            t_customer_changes(batch_id, customer_addr_share, customer_prof_share)
            kinds.append("customer_wave")
        if not kinds:
            raise ValueError("Порция пуста: укажите load_refs, facts_limit или долю изменений клиентов")

        t_raw_vault(batch_id)
        t_business_vault(batch_id)
        t_mart(batch_id)

        kind = "+".join(kinds)
        with psycopg.connect(DSN) as conn:
            ls.record_batch_load_stat(conn, batch_id, kind, started_at, "success")
        return {"batch_id": batch_id, "kind": kind,
                "duration_s": round(time.time() - started, 1)}
    except Exception:
        kind = "+".join(kinds) if kinds else "empty"
        with psycopg.connect(DSN) as conn:
            ls.record_batch_load_stat(conn, batch_id, kind, started_at, "failed")
        raise


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--serve", action="store_true", help="поднять сервис запусков с параметрами в Prefect UI")
    ap.add_argument("--batch-id", type=int)
    ap.add_argument("--load-refs", action="store_true")
    ap.add_argument("--facts-limit", type=int, default=0)
    ap.add_argument("--facts-offset", type=int, default=0)
    ap.add_argument("--addr-share", type=float, default=0.0)
    ap.add_argument("--prof-share", type=float, default=0.0)
    a = ap.parse_args()

    if a.serve:
        dv_batch.serve(name="dv-batch")
    else:
        if a.batch_id is None:
            ap.error("--batch-id обязателен (или используйте --serve)")
        dv_batch(
            batch_id=a.batch_id, load_refs=a.load_refs,
            facts_limit=a.facts_limit, facts_offset=a.facts_offset,
            customer_addr_share=a.addr_share, customer_prof_share=a.prof_share,
        )
