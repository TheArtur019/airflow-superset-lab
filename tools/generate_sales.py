import csv
from datetime import date, timedelta
from pathlib import Path
from random import Random

ROOT = Path("data/generated")
START = date(2026, 9, 7)
STORES = {"store_01": 24, "store_02": 18}
WEEKDAY = (0.90, 0.95, 1.00, 1.05, 1.15, 1.35, 1.20)
FIELDS = (
    "store_id", "receipt_id", "line_no", "sold_at",
    "category", "quantity", "unit_price_minor",
)
DUPLICATE = (2, "store_01")
EMPTY = (4, "store_02")
MISSING = (5, "store_02")
PRICE_CHANGE = (1, "store_01")
VOLUME_CHANGES = {
    (35, "store_01"): 1.65,
    (44, "store_02"): 0.50,
    (51, "store_01"): 1.20,
}


def write_csv(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(header)
        writer.writerows(rows)


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    rng = Random(42)
    for offset in range(56):
        day = START + timedelta(days=offset)
        for store, base in STORES.items():
            case = (offset, store)
            multiplier = VOLUME_CHANGES.get(case, 1.0)
            count = round(base * WEEKDAY[day.weekday()] * multiplier)
            count += rng.randint(-1, 1)
            second_price = 15_000 if case == PRICE_CHANGE else 12_500
            basket = ((1, "food", 1, 15_000),
                      (2, "household", 2, second_price))
            rows = [
                (store, receipt, line, f"{day}T12:00:00+03:00",
                 category, quantity, price)
                for receipt in range(1, count + 1)
                for line, category, quantity, price in basket
            ]

            name = Path(str(day), f"{store}.csv")
            if case in (DUPLICATE, MISSING):
                write_csv(ROOT / "repair" / name, FIELDS, rows)
            if case == MISSING:
                continue
            if case == DUPLICATE:
                rows.append(rows[0])
            if case == EMPTY:
                rows = []

            write_csv(ROOT / "incoming" / name, FIELDS, rows)

    write_csv(
        ROOT / "injected_changes.csv",
        ("sale_date", "store_id", "receipt_count_multiplier"),
        ((START + timedelta(days=offset), store, factor)
         for (offset, store), factor in VOLUME_CHANGES.items()),
    )


if __name__ == "__main__":
    main()
