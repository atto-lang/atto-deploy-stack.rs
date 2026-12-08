"""Independent SQLite audit-atomicity reference, not Rust implementation execution."""
import sqlite3
import tempfile
from pathlib import Path


def require(condition):
    if not condition:
        raise RuntimeError('desired-scale audit invariant failed')


def mutate(db, action):
    db.execute('BEGIN IMMEDIATE')
    try:
        revision, replicas, ticket = db.execute('SELECT * FROM desired').fetchone()
        if action == 'set':
            db.execute('UPDATE desired SET revision=?,replicas=?', (revision+1, replicas+1))
        elif action == 'reserve':
            if ticket is not None:
                db.execute('COMMIT')
                return
            db.execute('UPDATE desired SET ticket=?', (str(revision),))
        elif action == 'settle':
            require(ticket is not None)
            db.execute('UPDATE desired SET ticket=NULL WHERE ticket=?', (ticket,))
        else:
            raise ValueError('unknown action')
        db.execute('INSERT INTO audit(action) VALUES(?)', (action,))
        db.execute('COMMIT')
    except BaseException:
        if db.in_transaction:
            db.execute('ROLLBACK')
        raise


def state(db):
    return (db.execute('SELECT * FROM desired').fetchone(),
            db.execute('SELECT action FROM audit ORDER BY rowid').fetchall())


def main():
    checks = 0
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / 'ledger.sqlite'
        db = sqlite3.connect(path, isolation_level=None)
        db.executescript('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; CREATE TABLE desired(revision INTEGER, replicas INTEGER, ticket TEXT); CREATE TABLE audit(action TEXT); INSERT INTO desired VALUES(1,2,NULL);')
        for action, expected in [('set', (2,3,None)), ('reserve', (2,3,'2')), ('settle', (2,3,None))]:
            before = state(db)
            db.execute("CREATE TRIGGER fault BEFORE INSERT ON audit BEGIN SELECT RAISE(ABORT,'injected audit failure'); END")
            try:
                mutate(db, action)
            except sqlite3.IntegrityError:
                pass
            else:
                raise RuntimeError('expected injected audit failure')
            require(state(db) == before)
            checks += 1
            db.close()
            db = sqlite3.connect(path, isolation_level=None)
            db.execute('PRAGMA synchronous=FULL')
            require(state(db) == before)
            checks += 1
            db.execute('DROP TRIGGER fault')
            mutate(db, action)
            require(state(db) == (expected, before[1] + [(action,)]))
            checks += 1
            if action == 'reserve':
                before_replay = state(db)
                mutate(db, 'reserve')
                require(state(db) == before_replay)
                checks += 1
        db.close()
    print(f'{checks} audit atomicity/reopen/recovery checks passed')


if __name__ == '__main__':
    main()
