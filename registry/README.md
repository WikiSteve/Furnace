# Furnace Registry

Furnace Registry tracks which account generation a publisher registered and whether a receiver acknowledged it. It keeps account notes and research local. Registration alone grants no access to a model.

## Run the tests

Use Python 3.11 or later on Linux. Run this from the directory containing `receiver.py`.

```sh
python3 -EsB -m unittest discover -v
```

The tests use temporary directories, synthetic accounts and substitutes for SSH and credential sealing. They make no inference requests. No provider key is needed.

## Follow a registration

1. The publisher uses `operator_io.intake` to save a credential in a local vault and journal an account generation. A rotation creates a new generation.
2. The publisher sends the registration and credential to a paired receiver over an operator-managed SSH connection. The receiver uses `systemd-creds` to seal the credential and returns a receipt without the credential.
3. The publisher checks the receipt and both histories. If an acknowledgment is lost, reconcile the **same generation** with the same receiver. Keep outstanding records intact.
4. An independent caller supplies current account readiness and model qualification evidence. The receiver projects eligible candidates for the requested role. The caller still owns authorization, price, quota and availability checks before sending.

For example, two successful checks of the same model revision on the same account produce one candidate. Another eligible account produces a separate candidate. Candidate identity includes provider, account, model, revision and role. Order follows the first eligible occurrence.

## Integration limits

- The built-in candidate mapping covers OpenCode Go and Token Harbor. Other providers can appear in the inventory without being selectable.
- Projection requires public tool use, the Responses interface, fresh free-route evidence and no paid fallback. Readiness requires positive quota or, if quota is unknown, recent evidence of settled zero cost. Missing cost remains unknown.
- The monitored postpaid record is metadata only and never enters the free candidate list.
- The qualification scheduler tracks one target per provider, account and model. Choose one revision and role for each target before scheduling. Do not treat repeated evidence as extra capacity.

## Before connecting real systems

Use one publisher and one dedicated receiver with fresh, owner-only state directories and a stable pairing. The standalone sync client expects matching runtime files on both hosts. See `registry_sync.py` for the fixed installation paths, epoch format and SSH settings. An upsert transfers the actual credential, so verify the destination independently before enabling publication.

Do not point acknowledged history at a replacement receiver or clear acknowledgments to force delivery. Stop the publisher and reconcile outstanding work before transferring responsibility. This module provides no migration service, background timer or automatic deployment.
