import unittest
import random
from proof import join_verified as join

link = "0" * 64


class External(unittest.TestCase):
    def test_mix(self):
        rng = random.Random(485)
        for _ in range(150):
            events = [(i, str(i), "m") for i in range(1, 11)]
            binds = [x + (3, 4) for x in events]
            receipts = [x + (True,) for x in events]
            for group in events, binds, receipts:
                for _ in range(3):
                    item = rng.choice(group)
                    group.append(
                        (rng.randrange(1, 14), str(rng.randrange(1, 14)), "m")
                        + item[3:]
                    )
                rng.shuffle(group)
            expected = []
            for x in events:
                found = True
                for group in events, binds, receipts:
                    matches = [z[:3] for z in group if z[0] == x[0] or z[1] == x[1]]
                    found = found and matches == [x]
                expected.append(4 if found and x[0] > 2 else 0)
            self.assertEqual(
                join(
                    (x + (link,) for x in events),
                    iter(binds),
                    (x + (link,) for x in receipts),
                    3,
                    2,
                    {"m": 4},
                ),
                expected,
            )

    def test_invalid(self):
        for v in (True, False, -1, 1.5, "1"):
            self.assertRaises(ValueError, join, [], [(3, "c", "m", v, 8)], [], 1, 2, {})
        for s in ("a\n", "a\r", "\x00", "a\x7f", "é", ""):
            self.assertRaises(
                ValueError, join, [], [], [(3, "c", s, True, link)], 1, 2, {}
            )

    def test_order(self):
        rows = [(n, str(n), "v") for n in range(10000, 0, -1)]
        self.assertEqual(
            join(
                (x + (link,) for x in rows),
                (x + (1, 8) for x in reversed(rows)),
                (x + (True, link) for x in rows),
                1,
                0,
                {"v": 8},
            ),
            [8] * 10000,
        )
