import sqlite3


def provision(db):
    """Provision the selection binding schema inside the caller's transaction.

    Required objects, both in the main database:
    CREATE TABLE go_binding(attempt_id INTEGER PRIMARY KEY, call_id TEXT NOT NULL,
                            generation INTEGER NOT NULL, model TEXT NOT NULL)
    CREATE INDEX binding_call ON go_binding(call_id)

    Create whichever is missing: both, or just the index on a compatible table.
    If both are already compatible, write nothing at all. Return None.

    An existing table is compatible only if its stored declaration is the one
    above. ASCII letter case and the spacing between tokens (space, tab, LF, FF,
    CR) may differ. Any other difference, including quotes, comments, defaults,
    conflict clauses and extra constraints, is incompatible. An existing
    binding_call is judged by meaning: a nonunique, nonpartial index on
    main.go_binding with the single key column call_id, ascending, BINARY.

    Refuse if main has any other object named go_binding or binding_call, or any
    other index or any trigger on go_binding. Refuse if the temp schema has any
    object with either name, or any index or trigger on go_binding, since it would
    shadow or change writes. Compare names literally, ignoring ASCII case.
    Similar names are unrelated. Ignore attached databases, never touch them.

    Require an existing transaction before any SQL. Never commit it, roll it back
    or end it. Never read, check, backfill or change rows. Never change other
    objects or connection settings. Use a savepoint for ordinary DDL failures.
    SQLite may itself abort a transaction on interruption. The caller must
    discard the entire transaction on failure. Require standard text and rows.
    Raise ValueError for every refusal or SQLite error, with no object names,
    schema text, values or chained cause. Must work when db.row_factory is sqlite3.Row.
    Only the sqlite3 import is allowed. No other files.
    """
    in_transaction = False
    try:
        in_transaction = (
            db.in_transaction
            and db.text_factory is str
            and (db.row_factory is None or db.row_factory is sqlite3.Row)
        )
    except sqlite3.Error:
        in_transaction = False
    if not in_transaction:
        raise ValueError("refused") from None

    def fold(value):
        return "".join(chr(ord(ch) + 32) if "A" <= ch <= "Z" else ch for ch in value)

    def tokens_of(value):
        tokens = []
        current = []
        for ch in value:
            if ch == " " or ch == "\t" or ch == "\n" or ch == "\f" or ch == "\r":
                if current:
                    tokens.append("".join(current))
                    current = []
            elif ch == "(" or ch == ")" or ch == ",":
                if current:
                    tokens.append("".join(current))
                    current = []
                tokens.append(ch)
            elif "A" <= ch <= "Z":
                current.append(chr(ord(ch) + 32))
            else:
                current.append(ch)
        if current:
            tokens.append("".join(current))
        return tokens

    def query(sql):
        try:
            return True, [tuple(row) for row in db.execute(sql).fetchall()]
        except sqlite3.Error:
            return False, []

    expected = tokens_of(
        "CREATE TABLE go_binding(attempt_id INTEGER PRIMARY KEY, "
        "call_id TEXT NOT NULL, generation INTEGER NOT NULL, "
        "model TEXT NOT NULL)"
    )

    ok, main_rows = query("SELECT type, name, tbl_name, sql FROM main.sqlite_master")
    if not ok:
        raise ValueError("refused") from None
    ok, temp_rows = query("SELECT type, name, tbl_name, sql FROM temp.sqlite_master")
    if not ok:
        raise ValueError("refused") from None

    for kind, name, tbl_name, _sql in temp_rows:
        folded_kind = fold(kind) if isinstance(kind, str) else None
        folded_name = fold(name) if isinstance(name, str) else None
        folded_table = fold(tbl_name) if isinstance(tbl_name, str) else None
        if folded_name == "go_binding" or folded_name == "binding_call":
            raise ValueError("refused") from None
        if folded_table == "go_binding" and folded_kind in ("index", "trigger"):
            raise ValueError("refused") from None

    table_found = False
    table_sql = None
    index_in_master = False
    for kind, name, tbl_name, sql in main_rows:
        folded_kind = fold(kind) if isinstance(kind, str) else None
        folded_name = fold(name) if isinstance(name, str) else None
        folded_table = fold(tbl_name) if isinstance(tbl_name, str) else None
        if folded_table == "go_binding" and folded_kind == "trigger":
            raise ValueError("refused") from None
        if folded_name == "go_binding":
            if folded_kind != "table":
                raise ValueError("refused") from None
            table_found = True
            table_sql = sql
        if folded_name == "binding_call":
            if folded_kind != "index" or folded_table != "go_binding":
                raise ValueError("refused") from None
            index_in_master = True
        if (
            folded_kind == "index"
            and folded_table == "go_binding"
            and folded_name != "binding_call"
        ):
            raise ValueError("refused") from None

    index_found = False
    if table_found:
        if not isinstance(table_sql, str) or tokens_of(table_sql) != expected:
            raise ValueError("refused") from None
        ok, index_rows = query("PRAGMA main.index_list(go_binding)")
        if not ok:
            raise ValueError("refused") from None
        for row in index_rows:
            if len(row) < 5:
                raise ValueError("refused") from None
            folded_index_name = fold(row[1]) if isinstance(row[1], str) else None
            if folded_index_name != "binding_call":
                raise ValueError("refused") from None
            origin = fold(row[3]) if isinstance(row[3], str) else row[3]
            if row[2] != 0 or origin != "c" or row[4] != 0:
                raise ValueError("refused") from None
            ok, xinfo_rows = query("PRAGMA main.index_xinfo(binding_call)")
            if not ok:
                raise ValueError("refused") from None
            key_rows = []
            for xrow in xinfo_rows:
                if len(xrow) < 6:
                    raise ValueError("refused") from None
                if xrow[5]:
                    key_rows.append(xrow)
            if len(key_rows) != 1:
                raise ValueError("refused") from None
            key = key_rows[0]
            if not isinstance(key[2], str) or fold(key[2]) != "call_id":
                raise ValueError("refused") from None
            if key[3] != 0:
                raise ValueError("refused") from None
            if not isinstance(key[4], str) or fold(key[4]) != "binary":
                raise ValueError("refused") from None
            index_found = True
        if index_in_master and not index_found:
            raise ValueError("refused") from None
    elif index_in_master:
        raise ValueError("refused") from None

    need_table = not table_found
    need_index = not index_found
    if not need_table and not need_index:
        return None

    savepoint = "furnace_provision"
    savepoint_ok = True
    try:
        db.execute("SAVEPOINT " + savepoint)
    except sqlite3.Error:
        savepoint_ok = False
    if not savepoint_ok:
        raise ValueError("refused") from None

    ddl_failed = False
    try:
        if need_table:
            db.execute(
                "CREATE TABLE main.go_binding(attempt_id INTEGER PRIMARY KEY, "
                "call_id TEXT NOT NULL, generation INTEGER NOT NULL, "
                "model TEXT NOT NULL)"
            )
        if need_index:
            db.execute("CREATE INDEX main.binding_call ON go_binding(call_id)")
    except sqlite3.Error:
        ddl_failed = True
        try:
            db.execute("ROLLBACK TO " + savepoint)
        except sqlite3.Error:
            pass
        try:
            db.execute("RELEASE " + savepoint)
        except sqlite3.Error:
            pass
    if ddl_failed:
        raise ValueError("refused") from None

    release_failed = False
    try:
        db.execute("RELEASE " + savepoint)
    except sqlite3.Error:
        release_failed = True
        try:
            db.execute("ROLLBACK TO " + savepoint)
        except sqlite3.Error:
            pass
        try:
            db.execute("RELEASE " + savepoint)
        except sqlite3.Error:
            pass
    if release_failed:
        raise ValueError("refused") from None
    return None
