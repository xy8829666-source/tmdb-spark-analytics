"""Fast checks for the scale experiment. No Spark or psutil required."""
import csv
import tempfile
import unittest
from pathlib import Path

from benchmark_scale import ROOT, generate, shuffle_bytes


class ScaleTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "test.csv"

    def test_base_is_byte_identical(self):
        generate(self.path, 1)
        self.assertEqual(self.path.read_bytes(), (ROOT / "data/sample.csv").read_bytes())

    def test_multiline_fields_and_unique_ids_survive_repetition(self):
        generate(self.path, 10)
        with self.path.open(encoding="utf-8", newline="") as stream:
            rows = list(csv.reader(stream))
        self.assertEqual([int(row[3]) for row in rows], list(range(1, 1121)))
        self.assertTrue(all(len(row) == 20 for row in rows))
        self.assertEqual(sum("\n" in row[7] for row in rows), 10)
        self.assertEqual(sum(int(r[0]) > 0 and int(r[12]) > 0 for r in rows), 1000)

    def test_reject_failed_tasks_and_missing_metrics(self):
        self.path.write_text("10,0,500,300\n", encoding="utf-8")
        self.assertEqual(shuffle_bytes(self.path), (10, 500, 300))
        for bad in ("10,1,500,300", "10,0,0,300", "10,0,500", ""):
            with self.subTest(summary=bad):
                self.path.write_text(bad, encoding="utf-8")
                with self.assertRaises(ValueError):
                    shuffle_bytes(self.path)


if __name__ == "__main__":
    unittest.main()
