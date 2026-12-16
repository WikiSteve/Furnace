import unittest
from proof import join_verified
from functools import partial

link = "a" * 64
join = partial(join_verified, policy={"m": 7, "n": 9})

a = (2, "a", "m")
b = (3, "b", "n")
e = [a + (link,), b + (link,)]
p = [a + (1, 7), b + (1, 9)]
r = [a + (True, link), b + (True, link)]


class Checks(unittest.TestCase):
    def test_ok(self):
        self.assertEqual(join(iter(e), reversed(p), iter(r), 1, 1), [7, 9])

    def test_past(self):
        self.assertEqual(join(e, p, r, 1, 2), [0, 9])
        self.assertEqual(join(e, p, r, 2, 1), [0, 0])

    def test_collision(self):
        for i in range(3):
            for x in (a, (2, "c", "q"), (4, "a", "q")):
                sets = [e, p, r]
                sets[i] = sets[i] + [x + sets[i][0][3:]]
                self.assertEqual(join(*sets, 1, 0)[:2], [0, 9])

    def test_split(self):
        self.assertEqual(
            join(e, [(2, "b", "m", 1, 7), (3, "a", "n", 1, 9)], r, 1, 0), [0, 0]
        )

    def test_unverified(self):
        self.assertEqual(join(e, p, [a + (False, link)], 1, 0), [0, 0])
        self.assertEqual(join(e, [], r, 1, 0), [0, 0])
        self.assertEqual(join(e, p, [(2, "a", "n", True, link)], 1, 0), [0, 0])

    def test_malformed(self):
        for i, rows in enumerate([e, p, r]):
            for j in range((3, 5, 4)[i]):
                for v in (None, 0, " ", 1.0):
                    sets = [e, p, r]
                    sets[i] = rows + [rows[0][:j] + (v,) + rows[0][j + 1 :]]
                    self.assertRaises(ValueError, join, *sets, 1, 0)
            self.assertRaises(
                ValueError,
                join,
                *[
                    rows + [list(rows[0]), ()] if k == i else x
                    for k, x in enumerate([e, p, r])
                ],
                1,
                0,
            )

    def test_policy(self):
        for x, y in [(True, 0), (0, 1), (1, False), (1, -1)]:
            self.assertRaises(ValueError, join, e, p, r, x, y)


x, y = "a" * 64, "0" * 64
E = [a + (x,), b + (y,)]
R = [a + (True, x), b + (True, y)]
P = {"m": 7, "n": 9}


class Verified(unittest.TestCase):
    def test_match(self):
        self.assertEqual(join_verified(iter(E), reversed(p), iter(R), 1, 1, P), [7, 9])

    def test_missing(self):
        self.assertEqual(join_verified([a + (None,), E[1]], p, R, 1, 1, P), [0, 9])
        self.assertEqual(join_verified(E, p, [a + (True, None), R[1]], 1, 1, P), [0, 9])
        self.assertEqual(join_verified(E, p, R, 1, 1, {"n": 9}), [0, 9])

    def test_conflict(self):
        self.assertRaises(
            ValueError, join_verified, E, p, [R[0], b + (True, x)], 1, 1, P
        )
        self.assertRaises(ValueError, join_verified, E, p, R, 1, 1, {"m": 9, "n": 7})

    def test_duplicate(self):
        for i, extra in enumerate([a + (None,), a + (1, 9), a + (False, y)]):
            rows = [E, p, R]
            rows[i] = rows[i] + [extra]
            self.assertEqual(
                join_verified(*rows, 1, 1, P), [0, 9, 0] if not i else [0, 9]
            )

    def test_excluded(self):
        self.assertEqual(join_verified(E, p, R, 2, 1, P), [0, 0])
        self.assertEqual(join_verified(E, p, R, 1, 2, P), [0, 9])
        self.assertEqual(join_verified(E, p, [a + (False, x)], 1, 1, P), [0, 0])

    def test_malformed(self):
        for z in ("", "A" * 64, x + "\n", "g" * 64, False, 7):
            self.assertRaises(ValueError, join_verified, [a + (z,)], [], [], 1, 1, P)
            self.assertRaises(
                ValueError, join_verified, [], [], [a + (False, z)], 1, 1, P
            )
        for bad in ([], {"m": True}, {"m": 0}, {"a b": 2}):
            self.assertRaises(ValueError, join_verified, [], [], [], 1, 1, bad)
