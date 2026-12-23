"""
Симуляция потока данных: гоняет flow dv-batch по плану растущих порций.

План по умолчанию (--sizes 100000,100000,200000,400000 --wave-after 2):

    batch 0  справочники
    batch 1  заказы 0..100k
    batch 2  заказы 100k..200k
    batch 3  волна изменений клиентов (новые адреса / профили)
    batch 4  заказы 200k..400k
    batch 5  заказы 400k..800k

Запуск повторно безопасен: все шаги идемпотентны, уже загруженные порции
дают «+0». Результаты запусков не сохраняются в базе данных.

    python flows/simulate_stream.py --dry-run
    python flows/simulate_stream.py
    python flows/simulate_stream.py --sizes 100000,100000,200000,400000,800000 --wave-after 2
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from dv_flow import dv_batch  # noqa: E402


def build_plan(sizes, wave_after, addr_share, prof_share, skip_refs):
    plan, batch_id, offset = [], 0, 0
    if not skip_refs:
        plan.append({"batch_id": 0, "load_refs": True})
    for i, size in enumerate(sizes, start=1):
        batch_id += 1
        plan.append({"batch_id": batch_id, "facts_limit": size, "facts_offset": offset})
        offset += size
        if wave_after and i == wave_after:
            batch_id += 1
            plan.append({"batch_id": batch_id,
                         "customer_addr_share": addr_share,
                         "customer_prof_share": prof_share})
    return plan


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sizes", default="100000,100000,200000,400000",
                    help="размеры порций заказов через запятую")
    ap.add_argument("--wave-after", type=int, default=2,
                    help="после какой по счёту порции заказов делать волну изменений клиентов (0 = не делать)")
    ap.add_argument("--addr-share", type=float, default=0.03, help="доля клиентов со сменой адреса")
    ap.add_argument("--prof-share", type=float, default=0.01, help="доля клиентов со сменой профиля")
    ap.add_argument("--skip-refs", action="store_true", help="не загружать справочники (batch 0)")
    ap.add_argument("--dry-run", action="store_true", help="только показать план")
    a = ap.parse_args()

    sizes = [int(x) for x in a.sizes.split(",") if x.strip()]
    plan = build_plan(sizes, a.wave_after, a.addr_share, a.prof_share, a.skip_refs)

    print("План симуляции:")
    for step in plan:
        print("  ", step)
    if a.dry_run:
        return

    for step in plan:
        print(f"\n=== batch {step['batch_id']} ===")
        dv_batch(**step)


if __name__ == "__main__":
    main()
