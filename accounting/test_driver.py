"""Separate driver behavior checks, not a production admission claim."""

import unittest
import test_owner as fixture
from selection import record


class ChangeCount(unittest.TestCase):
    def test_count_changes_on(self):
        case = fixture.Owner()
        case.setUp()
        self.addCleanup(case.doCleanups)
        case.db.execute("PRAGMA count_changes=ON")
        try:
            record(case.db, *fixture.ARGS)
        except ValueError:
            self.assertEqual(
                case.rows(), [], "insert remained pending after reported rejection"
            )
            raise
        self.assertEqual(case.rows(), [(11, fixture.CALL, 3, fixture.MODEL)])


class CountChangesOwner(fixture.Owner):
    def setUp(self):
        super().setUp()
        self.db.execute("PRAGMA count_changes=ON")
