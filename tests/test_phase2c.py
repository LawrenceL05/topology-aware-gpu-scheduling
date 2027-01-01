import unittest
from examples._phase2c import confirm, sustained


class Phase2C(unittest.TestCase):
    def test_pair(self):
        a = dict(name="baseline", block=0, trace="x", p95_ms=1000, tokens_s=1000,
                 full_tokens_s=1000, gpu=95)
        b = dict(a, name="optimized", p95_ms=1100, tokens_s=950, full_tokens_s=950, gpu=85)
        self.assertTrue(confirm([a, b]))
        self.assertTrue(confirm([b, a]))
        self.assertFalse(confirm([a]))
        for change in (dict(gpu=84), dict(trace="y"), dict(block=1), dict(tokens_s=949),
                       dict(full_tokens_s=949), dict(p95_ms=1101)):
            self.assertFalse(confirm([a, dict(b, **change)]))
        self.assertFalse(confirm([dict(a, p95_ms=1200), dict(b, p95_ms=1201)]))

    def test_capacity(self):
        window = dict(p95_ms=1200)
        self.assertTrue(sustained([window]*3))
        self.assertFalse(sustained([window]*2))
        self.assertFalse(sustained([window, dict(p95_ms=1201), window]))
