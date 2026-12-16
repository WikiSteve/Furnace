import unittest
from itertools import product
from proof import join_verified


class TestMatrix(unittest.TestCase):
    def test_all_combinations(self):
        links = (None, "1" * 64, "f" * 64)
        base = (2, "x", "m")
        for a, b, k, complete, dup in product(
            links, links, (None, 1, 2), (True, False), range(4)
        ):
            with self.subTest(a=a, b=b, k=k, complete=complete, dup=dup):
                rows = [[base + (a,)], [base + (3, 1)], [base + (complete, b)]]
                if dup:
                    rows[dup - 1] *= 2
                policy = {} if k is None else {"m": k}
                args = (*map(iter, rows), 3, 1, policy)
                if complete and not dup and (k == 2 or (a and b and a != b)):
                    self.assertRaises(ValueError, join_verified, *args)
                else:
                    expected = int(
                        bool(complete and not dup and k == 1 and a and a == b)
                    )
                    self.assertEqual(join_verified(*args), [expected] * len(rows[0]))

    def test_reverse_order(self):
        events = [(i, str(i), "m", format(i, "064x")) for i in range(1, 1001)]
        bindings = [e[:3] + (3, 42) for e in events]
        receipts = [e[:3] + (True, e[-1]) for e in events]
        self.assertEqual(
            join_verified(
                iter(events), reversed(bindings), reversed(receipts), 3, 3, {"m": 42}
            ),
            [0] * 3 + [42] * 997,
        )
