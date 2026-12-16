"""Persist a verified selection without committing the caller's transaction."""

import sqlite3

MAX_ID = (1 << 63) - 1


def record(db, attempt, call, model, link, generation, cutoff):
    """Call inside the ledger writer transaction, after verifying account scope.

    A selection does not prove a successful send. Fail the transaction if the
    attempt is already bound, stale, closed or belongs to a different request.
    """
    if any(type(n) is not int for n in (attempt, generation, cutoff)):
        raise ValueError("invalid identifier")
    if not (0 <= cutoff < attempt <= MAX_ID and 1 <= generation <= MAX_ID):
        raise ValueError("invalid boundary")
    for code in (call, model):
        if (
            type(code) is not str
            or not code
            or any(not 33 <= ord(c) <= 126 for c in code)
        ):
            raise ValueError("invalid code")
    if (
        type(link) is not str
        or len(link) != 64
        or any(c not in "0123456789abcdef" for c in link)
    ):
        raise ValueError("invalid request link")
    if not db.in_transaction:
        raise ValueError("missing writer transaction")
    try:
        cursor = db.execute(
            "INSERT OR ABORT INTO go_binding(attempt_id, call_id, generation, model) "
            "SELECT ?, ?, ?, ? FROM attempt "
            "JOIN gateway_attempt ON gateway_attempt.attempt_id = attempt.id "
            "JOIN gateway_request ON gateway_request.call_id = gateway_attempt.call_id "
            "WHERE attempt.id = ? "
            "AND gateway_attempt.call_id = ? COLLATE BINARY "
            "AND gateway_request.call_id = ? COLLATE BINARY "
            "AND attempt.route COLLATE BINARY = 'go' "
            "AND attempt.outcome COLLATE BINARY = 'started' "
            "AND gateway_request.status IS NULL "
            "AND gateway_request.request_link COLLATE BINARY = ?",
            (attempt, call, generation, model, attempt, call, call, link),
        )
        # With count_changes enabled SQLite returns a row before rowcount is final.
        cursor.fetchall()
    except sqlite3.Error:
        raise ValueError("selection not recorded") from None
    if cursor.rowcount != 1:
        raise ValueError("unmatched selection")
