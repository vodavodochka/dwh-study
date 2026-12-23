"""
Загрузка CSV в staging (схема stg) через COPY.

Справочники (Customers, Categories, Branches) грузятся целиком.
Факты (Orders + Order_Details) грузятся порциями: каждая порция получает свой
batch_id. Так мы симулируем поток данных: сначала небольшой сэмпл,
потом добавляем порции и перезапускаем слои Raw Vault / витрин.

Примеры:
    python load_staging.py refs  --data-dir ./data --batch-id 0 --truncate
    python load_staging.py facts --data-dir ./data --batch-id 1 --offset 0      --limit 100000
    python load_staging.py facts --data-dir ./data --batch-id 2 --offset 100000 --limit 100000

"""
import argparse
import csv
import itertools
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg

DSN = os.getenv("PG_DSN", "postgresql://dv:dv@localhost:5432/dv")

csv.field_size_limit(2**31 - 1)

# таблица -> (файл, разделитель)
SOURCES = {
    "customers": ("Customers.csv", ";"),
    "categories": ("Categories.csv", ";"),
    "branches": ("Branches.csv", ";"),
    "orders": ("Orders.csv", ","),
    "order_details": ("Order_Details.csv", ","),
}


def open_csv(data_dir: Path, table: str):
    """Открывает CSV, возвращает (file, header, reader). utf-8-sig убирает BOM."""
    name, delim = SOURCES[table]
    f = open(data_dir / name, newline="", encoding="utf-8-sig")
    reader = csv.reader(f, delimiter=delim)
    header = [h.strip().lower() for h in next(reader)]
    return f, header, reader


def batch_load_dts(conn, batch_id: int):
    """load_dts порции фиксируется при первом упоминании batch_id (etl.batch_registry),
    поэтому перезагрузка порции не меняет её время и не создаёт ложных версий в Raw Vault."""
    with conn.cursor() as cur:
        cur.execute("INSERT INTO etl.batch_registry (batch_id) VALUES (%s) ON CONFLICT DO NOTHING",
                    (batch_id,))
        cur.execute("SELECT load_dts FROM etl.batch_registry WHERE batch_id = %s", (batch_id,))
        load_dts = cur.fetchone()[0]
    conn.commit()
    return load_dts


def copy_rows(cur, table: str, header: list, rows, batch_id: int, load_dts) -> int:
    cols = header + ["batch_id", "load_dts"]
    n = 0
    with cur.copy(f"COPY stg.{table} ({', '.join(cols)}) FROM STDIN") as cp:
        for row in rows:
            if len(row) != len(header):
                raise ValueError(
                    f"{table}: строка {n + 2} содержит {len(row)} полей, "
                    f"ожидалось {len(header)}: {row[:3]}..."
                )
            cp.write_row(row + [batch_id, load_dts])
            n += 1
    return n


def record_load_stat(
    conn,
    batch_id: int,
    source_table: str,
    row_count: int,
    started_at: float,
    status: str = "success",
):
    """Записывает статистику staging-загрузки для отчётов в Metabase."""
    duration_ms = int((time.perf_counter() - started_at) * 1000)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO etl.load_statistics
                (batch_id, source_table, rows_loaded, started_at, finished_at,
                 duration_ms, status)
            VALUES
                (%s, %s, %s,
                 clock_timestamp() - (%s * interval '1 millisecond'),
                 clock_timestamp(), %s, %s)
            ON CONFLICT (batch_id, source_table) DO UPDATE
            SET rows_loaded = EXCLUDED.rows_loaded,
                started_at = EXCLUDED.started_at,
                finished_at = EXCLUDED.finished_at,
                duration_ms = EXCLUDED.duration_ms,
                status = EXCLUDED.status
            WHERE etl.load_statistics.status <> 'success'
            """,
            (
                batch_id,
                source_table,
                row_count,
                duration_ms,
                duration_ms,
                status,
            ),
        )
    conn.commit()


def record_batch_load_stat(
    conn,
    batch_id: int,
    kind: str,
    started_at: datetime,
    status: str = "success",
):
    """Записывает полное время выполнения batch flow во всех слоях."""
    finished_at = datetime.now(timezone.utc)
    duration_ms = int((finished_at - started_at).total_seconds() * 1000)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO etl.batch_load_statistics
                (batch_id, kind, started_at, finished_at, duration_ms, status)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (batch_id) DO UPDATE
            SET kind = EXCLUDED.kind,
                started_at = EXCLUDED.started_at,
                finished_at = EXCLUDED.finished_at,
                duration_ms = EXCLUDED.duration_ms,
                status = EXCLUDED.status
            """,
            (batch_id, kind, started_at, finished_at, duration_ms, status),
        )
    conn.commit()


def load_refs(conn, data_dir: Path, batch_id: int, truncate: bool):
    load_dts = batch_load_dts(conn, batch_id)
    for table in ("customers", "categories", "branches"):
        t0 = time.time()
        started_at = time.perf_counter()
        f, header, reader = open_csv(data_dir, table)
        with f, conn.cursor() as cur:
            if truncate:
                cur.execute(f"TRUNCATE stg.{table}")
            else:
                cur.execute(f"DELETE FROM stg.{table} WHERE batch_id = %s", (batch_id,))
            n = copy_rows(cur, table, header, reader, batch_id, load_dts)
        conn.commit()
        record_load_stat(conn, batch_id, table, n, started_at)
        print(f"stg.{table:<14} {n:>12,} строк  batch={batch_id}  {time.time() - t0:.1f}s")


def load_facts(conn, data_dir: Path, batch_id: int, offset: int, limit: int):
    load_dts = batch_load_dts(conn, batch_id)
    # 1) порция заказов
    f, header, reader = open_csv(data_dir, "orders")
    with f:
        chunk = list(itertools.islice(reader, offset, offset + limit))
    if not chunk:
        print("Порция заказов пуста: offset за пределами файла.")
        started_at = time.perf_counter()
        record_load_stat(conn, batch_id, "orders", 0, started_at)
        return
    order_idx = header.index("orderid")
    order_ids = {row[order_idx] for row in chunk}

    t0 = time.time()
    started_at = time.perf_counter()
    with conn.cursor() as cur:
        cur.execute("DELETE FROM stg.orders WHERE batch_id = %s", (batch_id,))
        n = copy_rows(cur, "orders", header, chunk, batch_id, load_dts)
    conn.commit()
    record_load_stat(conn, batch_id, "orders", n, started_at)
    print(f"stg.orders         {n:>12,} строк  batch={batch_id}  {time.time() - t0:.1f}s")

    # 2) строки этих заказов (один проход по файлу Order_Details)
    t0 = time.time()
    started_at = time.perf_counter()
    f, header, reader = open_csv(data_dir, "order_details")
    det_idx = header.index("orderid")
    with f, conn.cursor() as cur:
        cur.execute("DELETE FROM stg.order_details WHERE batch_id = %s", (batch_id,))
        rows = (r for r in reader if r[det_idx] in order_ids)
        n = copy_rows(cur, "order_details", header, rows, batch_id, load_dts)
    conn.commit()
    record_load_stat(conn, batch_id, "order_details", n, started_at)
    print(f"stg.order_details  {n:>12,} строк  batch={batch_id}  {time.time() - t0:.1f}s")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    for name in ("refs", "facts"):
        s = sub.add_parser(name)
        s.add_argument("--data-dir", type=Path, default=Path("./data"))
        s.add_argument("--batch-id", type=int, required=True)
        if name == "refs":
            s.add_argument("--truncate", action="store_true",
                           help="очистить ВСЕ порции таблицы (по умолчанию удаляется только эта порция)")
        else:
            s.add_argument("--offset", type=int, default=0, help="сколько заказов пропустить")
            s.add_argument("--limit", type=int, default=100_000, help="сколько заказов взять")

    a = p.parse_args()
    with psycopg.connect(DSN) as conn:
        if a.cmd == "refs":
            load_refs(conn, a.data_dir, a.batch_id, a.truncate)
        else:
            load_facts(conn, a.data_dir, a.batch_id, a.offset, a.limit)


if __name__ == "__main__":
    main()
