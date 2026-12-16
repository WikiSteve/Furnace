def unique_calls(db, attempts):
    """Return a dict mapping each requested attempt to its unique call or None.
    This is only a collision check, not a grant. Even one sibling anywhere outside
    the requested page makes the call ambiguous. Use both complete tables:
    gateway_attempt(attempt_id INTEGER PRIMARY KEY, call_id TEXT NOT NULL)
    go_binding(attempt_id INTEGER PRIMARY KEY, call_id TEXT NOT NULL)
    Both rows must agree exactly, including case. Each table must contain that
    call exactly once. Missing rows, invalid calls (not nonempty ASCII 33..126)
    and mismatches map to None. No implicit text coercion. An unrelated bad row
    must not veto a different valid call. Trust the schema and the connection only.
    Require an existing transaction, never change data or transaction state.
    attempts is a single-use iterable, not str, bytes, bytearray, or dict.
    Allow up to 128 distinct strict ints 1..2**63-1. Reject duplicates.
    Validate before SQL. Preserve request order, including misses. For nonempty
    input do one read-only parameterized SELECT or WITH statement, returning at
    most one row per requested attempt, never interpolate values. Empty returns
    {} without a query. On invalid input or SQLite errors raise ValueError with
    no input values. Only sqlite3 import allowed. No other functions or files.
    """
    if isinstance(attempts, (str, bytes, bytearray, dict)):
        raise ValueError("invalid input")
    ids = []
    seen = set()
    failed = False
    try:
        for x in attempts:
            if type(x) is not int or x < 1 or x > 9223372036854775807 or x in seen:
                failed = True
                break
            seen.add(x)
            ids.append(x)
            if len(ids) > 128:
                failed = True
                break
    except Exception:
        failed = True
    if failed:
        raise ValueError("invalid input")
    if not ids:
        return {}
    result = {}
    for x in ids:
        result[x] = None
    placeholders = ""
    for _ in ids:
        if placeholders:
            placeholders = placeholders + ",?"
        else:
            placeholders = "?"
    sql = (
        "SELECT g.attempt_id, typeof(g.call_id), typeof(b.call_id), "
        "CAST(g.call_id AS BLOB), CAST(b.call_id AS BLOB) "
        "FROM gateway_attempt AS g "
        "JOIN go_binding AS b ON b.attempt_id = g.attempt_id "
        "WHERE g.attempt_id IN (" + placeholders + ") "
        "AND typeof(g.call_id) = typeof(b.call_id) "
        "AND CAST(g.call_id AS BLOB) = CAST(b.call_id AS BLOB) "
        "AND NOT EXISTS (SELECT g2.attempt_id FROM gateway_attempt AS g2 "
        "WHERE g2.attempt_id <> g.attempt_id "
        "AND g2.call_id = g.call_id "
        "AND typeof(g2.call_id) = typeof(g.call_id) "
        "AND CAST(g2.call_id AS BLOB) = CAST(g.call_id AS BLOB)) "
        "AND NOT EXISTS (SELECT b2.attempt_id FROM go_binding AS b2 "
        "WHERE b2.attempt_id <> b.attempt_id "
        "AND b2.call_id = b.call_id "
        "AND typeof(b2.call_id) = typeof(b.call_id) "
        "AND CAST(b2.call_id AS BLOB) = CAST(b.call_id AS BLOB))"
    )
    rows = []
    failed = False
    try:
        if not db.in_transaction:
            failed = True
        else:
            rows = db.execute(sql, tuple(ids)).fetchall()
    except Exception:
        failed = True
    if failed:
        raise ValueError("invalid input")
    try:
        for row in rows:
            aid = row[0]
            if type(aid) is not int or aid not in result:
                continue
            if row[1] not in ("text", b"text") or row[2] not in ("text", b"text"):
                continue
            gcall = row[3]
            bcall = row[4]
            if (
                type(gcall) is not bytes
                or type(bcall) is not bytes
                or gcall != bcall
                or not gcall
            ):
                continue
            chars = []
            bad = False
            for v in gcall:
                if v < 33 or v > 126:
                    bad = True
                    break
                chars.append(chr(v))
            if not bad:
                result[aid] = "".join(chars)
    except Exception:
        failed = True
    if failed:
        raise ValueError("invalid input")
    return result
