"""Acceptance for finalized_prefix. Synthetic SQLite databases only."""
import os
import random
import sqlite3
import tempfile
import unittest
from finality import finalized_prefix

TOP = 2 ** 63 - 1
SCHEMA = ('CREATE TABLE gateway_attempt(attempt_id INTEGER PRIMARY KEY,call_id TEXT NOT NULL %s)',
          'CREATE TABLE gateway_request(call_id TEXT PRIMARY KEY NOT NULL %s,request_link TEXT,status INTEGER)')


def build(links=(), requests=(), collate=('', '')):
    db = sqlite3.connect(':memory:', isolation_level=None)
    for sql, extra in zip(SCHEMA, collate):
        db.execute(sql % extra)
    db.executemany('INSERT INTO gateway_attempt VALUES(?,?)', links)
    db.executemany("INSERT INTO gateway_request VALUES(?,'link',?)", requests)
    db.execute('BEGIN')
    return db


def page(*attempts):
    return [(10 * n, attempt) for n, attempt in enumerate(attempts, 1)]


class Prefix(unittest.TestCase):
    def build(self, *args, **kwargs):
        db = build(*args, **kwargs)
        self.addCleanup(db.close)
        return db

    def advanced(self, db, *attempts):
        """Number of events returned, after checking they are the exact start of the page."""
        events = page(*attempts)
        got = finalized_prefix(db, iter(events))
        self.assertIs(type(got), list)
        self.assertEqual(got, events[:len(got)])
        return len(got)

    def test_stops_at_first_pending(self):
        db = self.build([(i, 'c%d' % i) for i in range(1, 6)],
                        [('c1', 200), ('c2', 503), ('c3', None), ('c4', 200), ('c5', 200)])
        self.assertEqual(self.advanced(db, 1, 2, 3, 4, 5), 2)
        self.assertEqual(self.advanced(db, 3, 1, 2), 0)
        self.assertEqual(self.advanced(db, 1, 2, 4, 5), 4)
        self.assertEqual(self.advanced(db, 5, 4, 3), 2)

    def test_missing_request_defers(self):
        db = self.build([(1, 'a'), (2, 'gone'), (3, 'b')], [('a', 200), ('b', 200)])
        self.assertEqual(self.advanced(db, 1, 2, 3), 1)

    def test_unlinked_attempt_does_not_block(self):
        db = self.build([(1, 'a'), (3, 'b')], [('a', 200), ('b', None)])
        self.assertEqual(self.advanced(db, 2, 1, 99, TOP, 3, 2), 4)

    def test_status_types(self):
        for status, final in ((200, 1), (204, 1), (400, 1), (429, 1), (500, 1), (503, 1), (0, 1),
                              (None, 0), ('done', 0), (b'200', 0), (200.5, 0), ('', 0)):
            with self.subTest(status=status):
                db = self.build([(1, 'a')], [('a', status)])
                self.assertEqual(self.advanced(db, 1), final)

    def test_order_gaps_and_repeats(self):
        db = self.build([(i, 'c%d' % i) for i in range(1, 6)], [('c%d' % i, 200) for i in (1, 2, 4, 5)] + [('c3', None)])
        events = [(1, 5), (2, 1), (7, 5), (8, 5), (400, 2), (TOP - 1, 3), (TOP, 1)]
        self.assertEqual(finalized_prefix(db, events), events[:5])
        self.assertEqual(finalized_prefix(db, (e for e in events[:5])), events[:5])

    def test_shared_calls(self):
        db = self.build([(1, 'retry'), (2, 'other'), (3, 'retry'), (4, 'RETRY'), (500, 'retry')],
                        [('retry', None), ('other', 200), ('RETRY', 200)])
        self.assertEqual(self.advanced(db, 4, 2, 1), 2)
        self.assertEqual(self.advanced(db, 2, 3, 4), 1)
        db.execute("UPDATE gateway_request SET status=502 WHERE call_id='retry'")
        self.assertEqual(self.advanced(db, 1, 2, 3, 4, 500), 5)

    def test_links_match_exact_text(self):
        for collate in (('', ''), ('COLLATE NOCASE', ''), ('', 'COLLATE NOCASE'), ('COLLATE RTRIM', 'COLLATE RTRIM')):
            with self.subTest(collate=collate):
                db = self.build([(1, 'a'), (2, 'A'), (3, 'a '), (4, b'a'), (5, 'a\0x'), (6, 'n\0x'), (8, b'z')],
                                [('a', 200), ('n\0y', 200), (b'z', 200)], collate)
                db.execute("INSERT INTO gateway_attempt VALUES(7,CAST(X'61FF' AS TEXT))")
                self.assertEqual([self.advanced(db, i) for i in range(1, 9)], [1, 0, 0, 0, 0, 0, 0, 0])
                db.execute("INSERT INTO gateway_request VALUES(CAST(X'61FF' AS TEXT),'link',200)")
                self.assertEqual(self.advanced(db, 7, 1, 6), 2)

    def test_empty_page(self):
        db, trace = self.build(), []
        db.set_trace_callback(trace.append)
        for events in ([], (), iter(())):
            self.assertEqual(finalized_prefix(db, events), [])
        self.assertEqual(trace, [])

    def test_bad_input(self):
        class Whole(int):
            pass

        class Pair(tuple):
            pass

        def broken():
            yield 1, 1
            raise RuntimeError('secret-marker')
        db, trace = self.build([(1, 'a')], [('a', None)]), []
        db.set_trace_callback(trace.append)
        good = (1, 1)
        for events in (None, 5, object(), '', 'ab', b'', bytearray(b'ab'), {}, {good: 1}, [1], [None], ['ab'], [[1, 1]],
                       [(1,)], [(1, 1, 1)], [()], [Pair(good)], [(True, 1)], [(1, True)], [(1.0, 1)], [(1, '1')],
                       [(Whole(1), 1)], [(1, Whole(1))], [(0, 1)], [(1, 0)], [(-1, 1)], [(1, -1)], [(TOP + 1, 1)],
                       [(1, TOP + 1)], [good, good], [(2, 1), (1, 1)], [good, (2, 'secret-marker')],
                       [(n, 1) for n in range(1, 129)] + [(128, 1)], broken()):
            with self.subTest(events=type(events)):
                with self.assertRaises(ValueError) as caught:
                    finalized_prefix(db, events)
                self.assertIsNone(caught.exception.__cause__)
                self.assertNotIn('secret-marker', str(caught.exception))
        self.assertEqual(trace, [])
        self.assertTrue(db.in_transaction)

    def test_page_limit(self):
        db, taken = self.build(), []

        def stream(count):
            for n in range(1, count + 1):
                taken.append(n)
                yield n, n
        self.assertEqual(len(finalized_prefix(db, stream(128))), 128)
        taken.clear()
        with self.assertRaises(ValueError):
            finalized_prefix(db, stream(5000))
        self.assertEqual(len(taken), 129)

    def test_requires_transaction(self):
        db, trace = self.build([(1, 'a')], [('a', 200)]), []
        db.execute('COMMIT')
        db.set_trace_callback(trace.append)
        for events in ([(1, 1)], []):
            with self.assertRaises(ValueError):
                finalized_prefix(db, events)
        self.assertEqual(trace, [])
        self.assertFalse(db.in_transaction)

    def test_read_only_single_statement(self):
        db = self.build([(i, 'c%d' % i) for i in range(1, 129)], [('c%d' % i, 200) for i in range(1, 129)])
        db.execute("UPDATE gateway_request SET status=NULL WHERE call_id='c100'")
        changes, trace, denied = db.total_changes, [], []
        allowed = {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION}

        def authorize(action, *rest):
            if action in allowed:
                return sqlite3.SQLITE_OK
            denied.append(action)
            return sqlite3.SQLITE_DENY
        db.set_authorizer(authorize)
        db.set_trace_callback(trace.append)
        self.assertEqual(self.advanced(db, *range(1, 129)), 99)
        db.set_trace_callback(None)
        db.set_authorizer(None)
        self.assertEqual((len(trace), denied), (1, []))
        self.assertEqual(db.total_changes, changes)
        self.assertTrue(db.in_transaction)
        db.execute('ROLLBACK')
        self.assertEqual(db.execute('SELECT count(status) FROM gateway_request').fetchone(), (128,))

    def test_bounded_work(self):
        rows, step, budget = 20000, 100, 30000
        for shared in (False, True):
            with self.subTest(shared=shared):
                call = (lambda i: 'shared' if shared and i % 2 else 'c%d' % i)
                db = self.build([(i, call(i)) for i in range(1, rows + 1)],
                                [('c%d' % i, 200) for i in range(1, rows + 1)] + [('shared', 200)])
                used = [0]

                def tick():
                    used[0] += step
                    return used[0] > budget
                db.set_progress_handler(tick, step)
                try:
                    got = self.advanced(db, *range(rows - 127, rows + 1))
                except ValueError:
                    got = None
                finally:
                    db.set_progress_handler(None, 0)
                self.assertLessEqual(used[0], budget, 'too many SQLite steps for one page')
                self.assertEqual(got, 128)

    def test_connection_settings(self):
        def mapping(cursor, row):
            return {column[0]: value for column, value in zip(cursor.description, row)}
        for rows, text, supported in ((sqlite3.Row, str, True), (None, bytes, True), (sqlite3.Row, bytes, True),
                                      (mapping, str, False), (lambda cursor, row: None, str, False)):
            with self.subTest(rows=rows, text=text):
                db = self.build([(1, 'a'), (2, 'b'), (3, 'c')], [('a', 200), ('b', None), ('c', 200)])
                db.row_factory, db.text_factory = rows, text
                try:
                    got = self.advanced(db, 4, 1, 2, 3)
                except ValueError:
                    self.assertFalse(supported)
                else:
                    self.assertEqual(got, 2)
                self.assertIs(db.row_factory, rows)
                self.assertIs(db.text_factory, text)

    def test_temp_tables_are_ignored(self):
        db = self.build([(1, 'a'), (2, 'b')], [('a', 200), ('b', None)])
        db.execute('CREATE TEMP TABLE gateway_request(call_id TEXT PRIMARY KEY,status INTEGER)')
        db.execute("INSERT INTO temp.gateway_request VALUES('b',200)")
        db.execute('CREATE TEMP TABLE gateway_attempt(attempt_id INTEGER PRIMARY KEY,call_id TEXT)')
        self.assertEqual(self.advanced(db, 1, 2), 1)

    def test_sqlite_errors(self):
        for table in ('gateway_attempt', 'gateway_request'):
            db = self.build([(1, 'a')], [('a', 200)])
            db.execute('DROP TABLE ' + table)
            with self.assertRaises(ValueError) as caught:
                finalized_prefix(db, [(1, 1)])
            self.assertIsNone(caught.exception.__cause__)
            self.assertNotIn('gateway', str(caught.exception))
            self.assertTrue(db.in_transaction)

    def test_late_finalization_in_wal(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'ledger.db')
            writer = sqlite3.connect(path, isolation_level=None)
            reader = sqlite3.connect(path, isolation_level=None)
            try:
                self.assertEqual(writer.execute('PRAGMA journal_mode=WAL').fetchone(), ('wal',))
                for sql in SCHEMA:
                    writer.execute(sql % '')
                writer.execute("INSERT INTO gateway_attempt VALUES(1,'a'),(2,'b')")
                writer.execute("INSERT INTO gateway_request VALUES('a','link',NULL),('b','link',200)")
                reader.execute('BEGIN')
                self.assertEqual(self.advanced(reader, 1, 2), 0)
                writer.execute("UPDATE gateway_request SET status=200 WHERE call_id='a'")
                self.assertEqual(self.advanced(reader, 1, 2), 0, 'must stay inside the caller snapshot')
                reader.execute('COMMIT')
                reader.execute('BEGIN')
                self.assertEqual(self.advanced(reader, 1, 2), 2)
            finally:
                writer.close()
                reader.close()

    def test_replay_never_skips(self):
        # A reader that reopens every round handles each event once, in order, after it is final.
        rng = random.Random(446)
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'ledger.db')
            db = sqlite3.connect(path, isolation_level=None)
            for sql in SCHEMA:
                db.execute(sql % '')
            calls = ['c%d' % i for i in range(60)]
            links = {i: rng.choice(calls) for i in range(1, 91) if i % 9}
            db.executemany('INSERT INTO gateway_attempt VALUES(?,?)', links.items())
            db.executemany("INSERT INTO gateway_request VALUES(?,'link',NULL)", [(c,) for c in calls])
            db.close()
            events = [(n, rng.randint(1, 90)) for n in range(1, 301)]
            waiting, final, cursor, done = calls[:], set(), 0, []
            rng.shuffle(waiting)
            while waiting or cursor < len(events):
                db = sqlite3.connect(path, isolation_level=None)
                if waiting:
                    call = waiting.pop()
                    db.execute('UPDATE gateway_request SET status=? WHERE call_id=?', (rng.choice((200, 429, 503)), call))
                    final.add(call)
                db.execute('BEGIN')
                batch = [e for e in events if e[0] > cursor][:rng.randint(1, 128)]
                got = finalized_prefix(db, iter(batch))
                self.assertEqual(got, batch[:len(got)])
                self.assertTrue(all(links.get(a) is None or links[a] in final for _, a in got))
                if len(got) < len(batch):
                    self.assertNotIn(links[batch[len(got)][1]], final, 'stopped at a final event')
                elif not got:
                    self.assertEqual(batch, [])
                done += got
                cursor = done[-1][0] if done else 0
                db.execute('COMMIT')
                db.close()
            self.assertEqual(done, events)
