"""Process-crash reference for SQLite scale reservation CAS, not Rust qualification."""
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path


def connect(path):
    db = sqlite3.connect(path, isolation_level=None, timeout=10)
    db.execute('PRAGMA synchronous=FULL')
    return db


def worker(path, action, committed):
    db = connect(path)
    db.execute('BEGIN IMMEDIATE')
    if action == 'reserve':
        changed = db.execute('UPDATE desired SET pending=? WHERE id=1 AND pending IS NULL', ('ticket',)).rowcount
    else:
        changed = db.execute('UPDATE desired SET pending=NULL WHERE id=1 AND pending=?', ('ticket',)).rowcount
    assert changed == 1
    if committed:
        db.commit()
    os._exit(77)


def verify():
    counts = {}
    with tempfile.TemporaryDirectory() as root:
        for action in ('reserve', 'settle'):
            for committed in (False, True):
                for i in range(4):
                    path = Path(root) / f'{action}-{committed}-{i}.db'
                    db = connect(path)
                    assert db.execute('PRAGMA journal_mode=WAL').fetchone()[0] == 'wal'
                    db.execute('CREATE TABLE desired(id INTEGER PRIMARY KEY, revision INTEGER, pending TEXT)')
                    initial = None if action == 'reserve' else 'ticket'
                    db.execute('INSERT INTO desired VALUES(1,2,?)', (initial,))
                    db.close()
                    result = subprocess.run([sys.executable, __file__, str(path), action, str(int(committed))], timeout=15)
                    assert result.returncode == 77
                    expected = ('ticket' if action == 'reserve' else None) if committed else initial
                    db = connect(path)
                    assert db.execute('SELECT revision,pending FROM desired WHERE id=1').fetchone() == (2, expected)
                    assert db.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
                    db.close()
                    key = f'{action}_{"after" if committed else "before"}_commit'
                    counts[key] = counts.get(key, 0) + 1
    print(f'SQLite {sqlite3.sqlite_version}: {counts}; total={sum(counts.values())}')


if __name__ == '__main__':
    if len(sys.argv) == 4:
        worker(sys.argv[1], sys.argv[2], sys.argv[3] == '1')
    else:
        verify()
