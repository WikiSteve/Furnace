# Qualifying routes in parallel

The scheduler distributes work across providers and accounts with a SQLite journal. Default concurrency limits are 32 total, six per provider and two per account. Supply a shared group limit when several accounts draw on the same quota.

Use one journal owner and opaque identifiers. A job names one provider, account and model. Select an exact revision before submitting a job. Reuse the journal after restart and reconcile uncertain sends against independent receipts. Never treat a missing response as permission to retry.

The caller supplies the async send function, verifies entitlement and enforces deadlines. The tests use simulated replies. They require no external service or keys.

Run from this directory on Linux.

```sh
python3 -B -m unittest
python3 -B check_regressions.py
```
