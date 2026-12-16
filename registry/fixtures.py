"""Synthetic metadata-only peer for exercising the real reconciliation loop."""

import reconciliation


def tick(source, target, deliver):
    def probe(data):
        return reconciliation.remote(target, data, credential_ready=lambda event: True)

    return reconciliation.tick(source, probe, deliver)
