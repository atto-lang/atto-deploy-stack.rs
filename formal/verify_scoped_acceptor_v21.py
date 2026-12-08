"""Independent SQLite scope reference; not native Rust qualification."""
import itertools
import sqlite3
import tempfile
from pathlib import Path

SQL = (Path(__file__).resolve().parents[1] / 'crates/atto-control-plane/src/quorum_schema.sql').read_text()
ID = bytes([1])*16
DOMAIN = bytes([9])*16
ROSTER = bytes([7])*32
SCOPE = (ID, DOMAIN, ROSTER)
B = 65537

def enc(n):
    return n.to_bytes(8, 'big')

def connect(p):
    c = sqlite3.connect(p, isolation_level=None)
    assert c.execute('PRAGMA journal_mode=WAL').fetchone()[0] == 'wal'
    c.execute('PRAGMA synchronous=FULL')
    return c

def row(c):
    return c.execute('SELECT identity,domain,roster,promised,accepted_ballot,accepted_value FROM quorum_acceptor').fetchone()

def prepare(c, expected, request, ballot):
    if expected[1:] != request or not ballot >> 16 or not ballot & 65535:
        return None
    c.execute('BEGIN IMMEDIATE')
    try:
        old = row(c)
        if old is None or old[:3] != expected or enc(ballot) < old[3]:
            c.rollback()
            return None
        n = c.execute('UPDATE quorum_acceptor SET promised=? WHERE singleton=1 AND identity=? AND domain=? AND roster=?', (enc(ballot), *expected)).rowcount
        assert n == 1
        c.commit()
        return (expected[0], *request, ballot, old[4], old[5])
    except BaseException:
        c.rollback()
        raise

def main():
    cases = admitted = 0
    with tempfile.TemporaryDirectory() as tmp:
        p = Path(tmp)/'scope.db'
        c = connect(p)
        c.executescript(SQL)
        c.execute('INSERT INTO quorum_acceptor VALUES(1,?,?,?,?,?,?)', (*SCOPE, enc(B), enc(B), bytes([8])*32))
        for mask, wire, ballot in itertools.product(range(8), range(4), [0,1,65536,B,B+1,131073,2**63,2**64-1]):
            stored = tuple(bytes([5])*len(x) if mask & (1<<i) else x for i,x in enumerate(SCOPE))
            req = tuple(bytes([6])*len(x) if wire & (1<<i) else x for i,x in enumerate(SCOPE[1:]))
            c.execute('UPDATE quorum_acceptor SET identity=?,domain=?,roster=?,promised=?', (*stored, enc(B)))
            before = row(c)
            want = mask == wire == 0 and ballot >= B and ballot >> 16 != 0 and ballot & 65535 != 0
            got = prepare(c,SCOPE,req,ballot)
            assert (got is not None) == want
            if want:
                assert got == (ID,DOMAIN,ROSTER,ballot,enc(B),bytes([8])*32)
                assert row(c) == (*SCOPE,enc(ballot),enc(B),bytes([8])*32)
                admitted += 1
            else:
                assert row(c) == before
            cases += 1
        c.execute('UPDATE quorum_acceptor SET identity=?,domain=?,roster=?,promised=?', (*SCOPE,enc(B)))
        c.close()
        c = connect(p)
        assert prepare(c,SCOPE,(DOMAIN,ROSTER),131073)[-2:] == (enc(B),bytes([8])*32)
        c.close()
        c = connect(p)
        assert row(c)[3] == enc(131073)
        c.close()
    print({'sqlite':sqlite3.sqlite_version,'cases':cases,'admitted':admitted,'rejected':cases-admitted,'reopen_checks':2})

if __name__ == '__main__':
    main()
