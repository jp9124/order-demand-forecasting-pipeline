"""Partition raw grocery orders CSV into day-of-week subdirectories.

Useful for simulating daily batch drops into either the full-load directory
(`data/raw`) or the incremental ingestion directory (`data/incremental/raw`).
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
from collections import defaultdict
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("partition_orders")


def partition_orders_by_dow(input_csv: str, output_dir: str, days: list[int] | None = None) -> dict[int, int]:
    """Split an orders CSV into `<output_dir>/<dow>/orders_<dow>.csv` partitions.

    Args:
        input_csv: Path to the source orders CSV file.
        output_dir: Root directory where day-of-week subdirectories are created.
        days: Optional subset of days (0-6) to write; writes all days if omitted.

    Returns:
        Mapping of day_of_week -> number of rows written.
    """
    selected_days = set(days) if days is not None else None
    rows_by_dow: dict[int, list[dict[str, str]]] = defaultdict(list)

    with open(input_csv, mode="r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames or "order_dow" not in reader.fieldnames:
            raise ValueError("Input CSV must contain an 'order_dow' column.")
        fieldnames = reader.fieldnames

        for row in reader:
            dow = int(row["order_dow"])
            if selected_days is None or dow in selected_days:
                rows_by_dow[dow].append(row)

    os.makedirs(output_dir, exist_ok=True)
    counts: dict[int, int] = {}

    for dow in sorted(rows_by_dow):
        dow_dir = Path(output_dir) / str(dow)
        dow_dir.mkdir(parents=True, exist_ok=True)
        out_path = dow_dir / f"orders_{dow}.csv"

        with open(out_path, mode="w", encoding="utf-8", newline="") as out_f:
            writer = csv.DictWriter(out_f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows_by_dow[dow])

        counts[dow] = len(rows_by_dow[dow])
        logger.info("Wrote %d orders for day %d -> %s", counts[dow], dow, out_path)

    return counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Partition orders CSV by day of week (0-6).")
    parser.add_argument(
        "--input",
        default="data/sample/orders.csv",
        help="Path to source orders CSV (default: data/sample/orders.csv).",
    )
    parser.add_argument(
        "--output-dir",
        default="data/raw",
        help="Output root directory for partitioned CSVs (default: data/raw).",
    )
    parser.add_argument(
        "--days",
        type=int,
        nargs="+",
        choices=range(7),
        default=None,
        help="Optional subset of days (0-6) to export (e.g., --days 0 1 2).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    counts = partition_orders_by_dow(args.input, args.output_dir, args.days)
    logger.info("Partitioning complete: %d total rows across %d days.", sum(counts.values()), len(counts))


if __name__ == "__main__":
    main()
