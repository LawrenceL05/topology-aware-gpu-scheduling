from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from examples._feedback import gpu_window, paired_schedule


class Phase3Screen(unittest.TestCase):
    def test_matched_orders(self):
        cells = {(b, d): [n for n in order if n.startswith("feedback")]
                 for b, (_, d), order in paired_schedule()}
        self.assertEqual(len(cells), 6)
        for delay in (-12, 0, 12):
            self.assertEqual(cells[0, delay], cells[1, delay][::-1])
            self.assertCountEqual(cells[0, delay], ["feedback_compute", "feedback_endpoint"])
        self.assertEqual(sum(len(order) for _, _, order in paired_schedule()), 14)

    def test_gpu_coverage(self):
        with TemporaryDirectory() as d:
            path = Path(d)/"gpu.csv"
            path.write_text("ns,index,gpu_pct\n" + "".join(
                f"{t*200000000},0,90\n" for t in range(230)))
            with self.assertRaises(RuntimeError):
                gpu_window(path, 0)
            with path.open("a") as f:
                for t in range(230):
                    f.write(f"{t*200000000},1,{80 if 75 <= t < 225 else 0}\n")
            self.assertEqual(gpu_window(path, 0), [90,80])
