import unittest
from examples.phase2_single import qualifies


class Screen(unittest.TestCase):
    def setUp(self):
        self.base = dict(block=0, trace="a", name="baseline", gpu=80, tokens_s=1000, p95_ms=1000)
        self.opt = dict(self.base, name="optimized", gpu=85, tokens_s=1100, p95_ms=1100)

    def test_inclusive_and_order_independent(self):
        self.assertTrue(qualifies([self.base, self.opt]))
        self.assertTrue(qualifies([self.opt, self.base]))

    def test_reject_invalid_pairs(self):
        for change in (dict(trace="b"), dict(block=1), dict(name="baseline"),
                       dict(gpu=84.9), dict(tokens_s=1099), dict(p95_ms=1101)):
            self.assertFalse(qualifies([self.base, dict(self.opt, **change)]))
        self.assertFalse(qualifies([self.opt]))
        self.assertFalse(qualifies([dict(self.base, gpu=81), self.opt]))
        self.assertFalse(qualifies([dict(self.base, gpu=65), dict(self.opt, gpu=84)]))
