import sqlite3


def finalized_prefix(db, events):
    """Return the longest finalized prefix in the caller's SQLite snapshot.

    Pass up to 128 (sequence, attempt_id) pairs in increasing sequence order.
    An unlinked attempt is final. A linked attempt requires an exact text
    match and an integer status, including failure statuses. See README.md
    for the writer ordering guarantee needed before advancing a cursor.
    """
    try:
        if isinstance(events, (str, bytes, bytearray, dict)):
            raise ValueError("invalid")
        iterator = iter(events)
        sentinel = object()
        page = []
        previous_seq = 0
        top = 9223372036854775807
        for _ in range(129):
            item = next(iterator, sentinel)
            if item is sentinel:
                break
            if len(page) >= 128:
                raise ValueError("invalid")
            if type(item) is not tuple or len(item) != 2:
                raise ValueError("invalid")
            seq = item[0]
            attempt = item[1]
            if type(seq) is not int or type(attempt) is not int:
                raise ValueError("invalid")
            if seq < 1 or seq > top or attempt < 1 or attempt > top:
                raise ValueError("invalid")
            if seq <= previous_seq:
                raise ValueError("invalid")
            previous_seq = seq
            page.append((seq, attempt))
        if not db.in_transaction:
            raise ValueError("invalid")
        if not page:
            return []
        if not (db.row_factory is None or db.row_factory is sqlite3.Row):
            raise ValueError("invalid")
        if not (db.text_factory is str or db.text_factory is bytes):
            raise ValueError("invalid")
        distinct = list(dict.fromkeys(attempt for _, attempt in page))
        placeholders = ",".join("?" for _value in distinct)
        sql = (
            "SELECT a.attempt_id, "
            "CASE WHEN r.call_id IS NULL THEN 0 ELSE 1 END "
            "FROM main.gateway_attempt AS a "
            "LEFT JOIN main.gateway_request AS r "
            "ON r.call_id = a.call_id "
            "AND typeof(a.call_id) = 'text' "
            "AND typeof(r.call_id) = 'text' "
            "AND CAST(r.call_id AS BLOB) = CAST(a.call_id AS BLOB) "
            "AND typeof(r.status) = 'integer' "
            "WHERE a.attempt_id IN (" + placeholders + ")"
        )
        rows = db.execute(sql, distinct).fetchall()
        final_by_attempt = {}
        for row in rows:
            if len(row) != 2:
                raise ValueError("invalid")
            attempt_id = row[0]
            final_flag = row[1]
            if type(attempt_id) is not int or type(final_flag) is not int:
                raise ValueError("invalid")
            if final_flag < 0 or final_flag > 1:
                raise ValueError("invalid")
            if attempt_id not in distinct or attempt_id in final_by_attempt:
                raise ValueError("invalid")
            final_by_attempt[attempt_id] = final_flag == 1
        result = []
        for seq, attempt in page:
            if attempt in final_by_attempt and not final_by_attempt[attempt]:
                break
            result.append((seq, attempt))
        return result
    except Exception:
        # Raise outside the handler so database errors stay out of the exception chain.
        pass
    raise ValueError("invalid ledger page")
