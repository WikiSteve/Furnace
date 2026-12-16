"""Independent acceptance for proof.join_verified. No provider or database required."""

import unittest

from proof import join_verified


class VerifiedSnapshotTests(unittest.TestCase):
    event = (101, "call-A", "m", "a" * 64)
    binding = (101, "call-A", "m", 2, 21)
    receipt = (101, "call-A", "m", True, "a" * 64)

    def test_initial_policy_controls_even_when_iterator_changes_original(self):
        for changed_source in range(3):
            with self.subTest(
                source=("events", "bindings", "receipts")[changed_source]
            ):
                policy = {"m": 21}
                rows = [self.event, (101, "call-A", "m", 2, 22), self.receipt]

                def change_on_read(row):
                    policy["m"] = 22
                    yield row

                sources = [iter([row]) for row in rows]
                sources[changed_source] = change_on_read(rows[changed_source])
                with self.assertRaises(ValueError):
                    join_verified(*sources, 2, 100, policy)
                self.assertEqual(policy, {"m": 22})

    def test_full_source_collision_denies_only_affected_events(self):
        # The second row is unrelated and must retain its credit. Feed the
        # entire source once, including a collision well past the first row.
        for source in ("events", "bindings", "receipts"):
            for attempt, call in ((101, "different"), (999, "call-A")):
                with self.subTest(source=source, attempt=attempt, call=call):
                    rows = {
                        "events": [self.event],
                        "bindings": [self.binding],
                        "receipts": [self.receipt],
                    }
                    for i in range(102, 232):
                        triple = (i, f"call-{i}", "m")
                        link = f"{i:064x}"
                        rows["events"].append(triple + (link,))
                        rows["bindings"].append(triple + (2, 21))
                        rows["receipts"].append(triple + (True, link))
                    # Even an ineligible row participates in uniqueness.
                    suffix = {
                        "events": (None,),
                        "bindings": (1, 21),
                        "receipts": (False, None),
                    }
                    rows[source].append((attempt, call, "m") + suffix[source])
                    expected = [0] + [21] * 130
                    if source == "events":
                        expected.append(0)
                    actual = join_verified(
                        iter(rows["events"]),
                        iter(rows["bindings"]),
                        iter(rows["receipts"]),
                        2,
                        100,
                        {"m": 21},
                    )
                    self.assertEqual(actual, expected)

    def test_complete_source_reused_call_denies_both_otherwise_valid_rows(self):
        events = [self.event, (102, "call-A", "m", "b" * 64)]
        bindings = [self.binding, (102, "call-A", "m", 2, 21)]
        receipts = [self.receipt, (102, "call-A", "m", True, "b" * 64)]
        self.assertEqual(
            join_verified(
                iter(events), iter(bindings), iter(receipts), 2, 100, {"m": 21}
            ),
            [0, 0],
        )


if __name__ == "__main__":
    unittest.main()
