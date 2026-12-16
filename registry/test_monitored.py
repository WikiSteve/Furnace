"""Test exactly one monitored postpaid Meta lane (meta / monitored / muse-ember-1.1); every other Meta path denied.
Synthetic data only; no credentials, no network."""

import os
import tempfile
import time
import unittest

import receiver
import reconciliation
import registry
import research_notes
from registry import Registry, make_event, validate_event

POSTPAID = dict(
    account="example-account",
    login_method="operator",
    plan="Meta direct, monitored",
    quota="unknown until Furnace Monitor observes usage",
    pricing="postpaid, billed per token",
    expires_at=None,
    notes="Monitored by operator until revoked.",
)


class Tmp(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.reg = Registry(os.path.join(self.dir.name, "r.sqlite"))
        self.inbox = receiver.Receiver(os.path.join(self.dir.name, "i.sqlite"))

    def tearDown(self):
        self.dir.cleanup()

    def up(
        self,
        gen=1,
        models=("muse-ember-1.1",),
        details=POSTPAID,
        provider="meta",
        lane="monitored",
    ):
        return self.reg.enqueue(provider, lane, gen, "upsert", list(models), details=details)


class Allowed(Tmp):
    def test_constants_mirrored(self):
        self.assertEqual(
            (registry.META_PROVIDER, registry.META_LANE, registry.META_MODEL),
            (receiver.META_PROVIDER, receiver.META_LANE, receiver.META_MODEL),
        )
        self.assertEqual(registry.EXCLUDED, receiver.EXCLUDED)

    def test_upsert_then_revoke(self):
        e = self.up()
        self.assertEqual(e["models"], ["muse-ember-1.1"])
        self.assertEqual(self.reg.latest("meta", "monitored"), e)
        r = self.reg.enqueue("meta", "monitored", 2, "revoke", [])
        self.assertEqual(self.reg.latest("meta", "monitored")["action"], "revoke")
        self.assertIsNone(self.reg.private_account("meta", "monitored", 2)["secret_ref"])
        self.assertEqual(
            [x["event_id"] for x in self.reg.pending()], [e["event_id"], r["event_id"]]
        )

    def test_receiver_monitored_never_free(self):
        e = self.up()
        self.inbox.accept(e)
        (row,) = list(self.inbox.monitored())
        self.assertEqual(
            (
                row["model"],
                row["billing"],
                row["free"],
                row["cost_usd"],
                row["cost_status"],
            ),
            ("muse-ember-1.1", "postpaid", False, None, "unknown"),
        )
        (u,) = list(self.inbox.unresolved())
        self.assertEqual(u["reason"], "monitored_postpaid_checks_required")
        self.inbox.accept(make_event("meta", "monitored", 2, "revoke", []))
        self.assertEqual(list(self.inbox.monitored()), [])
        self.assertEqual(list(self.inbox.unresolved()), [])

    def test_reconciliation_head(self):
        self.assertEqual(
            reconciliation.parse_head(["meta", "monitored", 1, "a" * 64])[0],
            ("meta", "monitored"),
        )


class Denied(Tmp):
    def refuse(self, fn, *a, **k):
        with self.assertRaises(ValueError):
            fn(*a, **k)

    def test_other_model(self):
        for models in (
            ["muse-ember-1.0"],
            ["Muse-Ember-1.1"],
            ["meta/muse-ember-1.1"],
            ["muse-ember-1.1", "x"],
            ["muse-ember-1.1", "muse-ember-1.1"],
            [],
        ):
            self.refuse(self.up, models=models)
            self.refuse(make_event, "meta", "monitored", 1, "upsert", models)

    def test_revoke_with_models(self):
        self.up()
        self.refuse(self.reg.enqueue, "meta", "monitored", 2, "revoke", ["muse-ember-1.1"])

    def test_other_lane(self):
        for lane in ("default", "free", "main", "monitored-2", "meta", "direct-meta"):
            self.refuse(self.up, lane=lane)

    def test_aliases(self):
        for provider in ("direct-meta", "meta-direct", "Meta", "meta ", "META"):
            self.refuse(self.up, provider=provider)
            self.refuse(make_event, provider, "monitored", 1, "upsert", ["muse-ember-1.1"])

    def test_unlisted_lookalike_is_ordinary_opaque_name(self):
        # Pre-existing behaviour, unchanged: only meta/direct-meta/meta-direct are excluded. A look-alike such as
        # "meta-ai" is an ordinary opaque provider with no Meta privileges: it cannot use the monitored lane's
        # exemption, stays out of ROUTES, and is never a free candidate unless a real free proof exists.
        e = self.reg.enqueue("meta-ai", "monitored", 1, "upsert", ["muse-ember-1.1"])
        self.inbox.accept(e)
        self.assertEqual(list(self.inbox.monitored()), [])
        (u,) = list(self.inbox.unresolved())
        self.assertEqual(u["reason"], "unsupported_route")

    def test_alias_as_lane_elsewhere(self):
        for lane in ("meta", "direct-meta", "meta-direct"):
            self.refuse(self.reg.enqueue, "opencode-go", lane, 1, "upsert", ["m"])

    def test_decimal_prices(self):
        event = make_event("meta", "monitored", 1, "upsert", ["muse-ember-1.1"])
        for price in ("$0.03", "$0.99", "0.03 USD", "$0.00001"):
            with self.subTest(price=price):
                registry.private_record(
                    event, dict(POSTPAID, pricing=f"postpaid {price} per million")
                )
        for price in ("$0", "$0.00", "0 USD", "0.000 USD"):
            with self.subTest(price=price):
                self.refuse(
                    registry.private_record, event, dict(POSTPAID, pricing=f"postpaid {price}")
                )
        for field in ("pricing", "notes", "plan", "quota"):
            with self.subTest(field=field):
                self.refuse(registry.private_record, event, dict(POSTPAID, **{field: 1}))

    def test_details_required_and_postpaid(self):
        self.refuse(self.up, details=None)
        for k, v in (
            ("pricing", "billed per token"),
            ("pricing", "postpaid, free tier"),
            ("pricing", "postpaid at $0"),
            ("pricing", "postpaid; 0 USD so far"),
            ("plan", "postpaid zero-cost trial"),
            ("notes", "postpaid but no cost"),
            ("quota", "free"),
        ):
            self.refuse(self.up, details=dict(POSTPAID, **{k: v}))
        self.assertIsNone(self.reg.latest("meta", "monitored"))

    def test_tampered_event(self):
        e = make_event("meta", "monitored", 1, "upsert", ["muse-ember-1.1"])
        bad = dict(e, models=["llama-x"])
        self.refuse(validate_event, bad)
        import hashlib

        body = {k: v for k, v in bad.items() if k != "event_id"}
        bad["event_id"] = hashlib.sha256(registry.canonical(body).encode()).hexdigest()
        self.refuse(validate_event, bad)
        self.refuse(receiver.validate_event, bad)

    def test_receiver_aliases_and_models(self):
        good = make_event("meta", "monitored", 1, "upsert", ["muse-ember-1.1"])
        import hashlib

        for change in (
            dict(provider="direct-meta"),
            dict(lane="default"),
            dict(models=["llama-x"]),
            dict(models=[]),
            dict(provider="opencode-go", lane="meta"),
        ):
            body = {k: v for k, v in dict(good, **change).items() if k != "event_id"}
            ev = dict(
                body,
                event_id=hashlib.sha256(receiver.canonical(body).encode()).hexdigest(),
            )
            self.refuse(receiver.validate_event, ev)

    def test_generic_catalog_promotion(self):
        for label in ("Meta", "meta", "Direct Meta", "meta-direct"):
            self.refuse(
                self.reg.import_matrix,
                [
                    dict(
                        provider=label,
                        lane="monitored",
                        models=[dict(id="muse-ember-1.1")],
                    )
                ],
            )
            self.refuse(self.reg.import_matrix, [dict(provider="vercel", lane=label, models=[])])

    def test_research_notes_denied(self):
        now = int(time.time())
        note = dict(
            provider="meta",
            model="muse-ember-1.1",
            source="official_catalog",
            source_url="https://example.com/meta",
            observed_at=now - 10,
            valid_until=now + 100,
            status="advertised_free",
            note="synthetic",
        )
        self.refuse(research_notes.validate_batch, [note])

    def test_never_free_candidate(self):
        e = self.up()
        self.inbox.accept(e)
        now = int(time.time())
        for account in ("monitored", "example-account", "meta"):
            ready = receiver.Ready(e["event_id"], account, now, True, 5)
            proof = receiver.Qualification(
                e["event_id"],
                account,
                "muse-ember-1.1",
                "muse-ember-1.1",
                now,
                "lead",
                "public",
                True,
                True,
                False,
                "responses",
            )
            self.assertFalse(receiver.eligible(e, ready, proof, now))
            self.assertEqual(
                self.inbox.candidates(
                    "lead",
                    "public",
                    True,
                    now,
                    readiness={("meta", "monitored"): ready},
                    qualifications=[proof],
                ),
                [],
            )

    def test_reconciliation_heads_denied(self):
        for provider, lane in (
            ("meta", "default"),
            ("direct-meta", "monitored"),
            ("vercel", "meta"),
        ):
            self.refuse(reconciliation.parse_head, [provider, lane, 1, "a" * 64])


if __name__ == "__main__":
    unittest.main()
