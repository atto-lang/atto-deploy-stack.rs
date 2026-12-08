"""Independent first-dispatch claim reference; not the Rust implementation."""
import sqlite3
import tempfile
import threading
import multiprocessing as mp
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def check(value):
    if not value:
        raise RuntimeError('first-dispatch invariant failed')


def connect(path):
    db = sqlite3.connect(path, timeout=5, isolation_level=None)
    db.execute('PRAGMA synchronous=FULL')
    return db


def claim(path, payload, fault=False):
    db = connect(path)
    try:
        db.execute('BEGIN IMMEDIATE')
        row = db.execute('SELECT payload FROM intents WHERE key=?', ('key',)).fetchone()
        if row is not None:
            db.execute('ROLLBACK')
            return 'duplicate' if row[0] == payload else 'conflict'
        db.execute('INSERT INTO intents VALUES(?,?)', ('key', payload))
        db.execute('INSERT INTO audit VALUES(?)', (None if fault else 'intent',))
        db.execute('COMMIT')
        return 'new'
    except sqlite3.IntegrityError:
        db.execute('ROLLBACK')
        return 'fault'
    finally:
        db.close()


def crash_after_claim(path):
    if claim(path, 'a') != 'new':
        os._exit(91)
    os._exit(92)


def initialize(path):
    db = connect(path)
    db.executescript('PRAGMA journal_mode=WAL; CREATE TABLE intents(key TEXT PRIMARY KEY,payload TEXT NOT NULL); CREATE TABLE audit(event TEXT NOT NULL);')
    db.close()


def inspect(path, expected):
    db = connect(path)
    try:
        check(db.execute('SELECT count(*) FROM intents').fetchone()[0] == expected)
        check(db.execute('SELECT count(*) FROM audit').fetchone()[0] == expected)
    finally:
        db.close()


def main():
    races = crashes = faults = 0
    for _ in range(16):
        with tempfile.TemporaryDirectory() as tmp:
            for same in (True, False):
                path = str(Path(tmp) / f'race-{same}.sqlite')
                initialize(path)
                barrier = threading.Barrier(2)
                def worker(payload):
                    barrier.wait(timeout=5)
                    return claim(path, payload)
                with ThreadPoolExecutor(max_workers=2) as pool:
                    got = sorted(pool.map(worker, ('a', 'a' if same else 'b')))
                check(got == ['duplicate' if same else 'conflict', 'new'])
                inspect(path, 1)
                races += 1
            path = str(Path(tmp) / 'crash.sqlite')
            initialize(path)
            child = mp.get_context('spawn').Process(target=crash_after_claim, args=(path,))
            child.start()
            child.join(5)
            if child.is_alive():
                child.kill()
                child.join()
                raise RuntimeError('child timeout')
            check(child.exitcode == 92)
            check(claim(path, 'a') == 'duplicate')
            check(claim(path, 'b') == 'conflict')
            inspect(path, 1)
            crashes += 1
            path = str(Path(tmp) / 'fault.sqlite')
            initialize(path)
            check(claim(path, 'a', True) == 'fault')
            inspect(path, 0)
            check(claim(path, 'a') == 'new')
            inspect(path, 1)
            faults += 1
    print(f'{races} concurrent claim races; {crashes} process-crash recovery trials; {faults} audit rollback trials: PASS')


if __name__ == '__main__':
    main()
