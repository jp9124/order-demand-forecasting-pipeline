"""Unit tests for the day-of-week order partitioning script."""

import csv
import tempfile
import unittest
from pathlib import Path

from scripts.partition_orders import partition_orders_by_dow


class TestPartitionOrders(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp_dir.name)
        self.sample_csv = self.root / "orders.csv"
        with open(self.sample_csv, "w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["order_id", "order_dow", "order_hour_of_day", "fresh fruits"])
            writer.writerow([1, 0, 10, 3])
            writer.writerow([2, 0, 14, 1])
            writer.writerow([3, 2, 15, 2])
            writer.writerow([4, 5, 9, 4])

    def tearDown(self):
        self.tmp_dir.cleanup()

    def test_partition_all_days(self):
        out_dir = self.root / "out_all"
        counts = partition_orders_by_dow(str(self.sample_csv), str(out_dir))
        self.assertEqual(counts, {0: 2, 2: 1, 5: 1})
        self.assertTrue((out_dir / "0" / "orders_0.csv").exists())
        self.assertTrue((out_dir / "2" / "orders_2.csv").exists())
        self.assertTrue((out_dir / "5" / "orders_5.csv").exists())

    def test_partition_subset_of_days(self):
        out_dir = self.root / "out_subset"
        counts = partition_orders_by_dow(str(self.sample_csv), str(out_dir), days=[0, 2])
        self.assertEqual(counts, {0: 2, 2: 1})
        self.assertFalse((out_dir / "5").exists())


if __name__ == "__main__":
    unittest.main()
