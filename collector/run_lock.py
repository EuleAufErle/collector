import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def run_lock(path: Path) -> Iterator[None]:
    database = sqlite3.connect(path, timeout=0, isolation_level=None)
    try:
        # This file keeps the lifetime lock independent of the queue transaction.
        database.execute('BEGIN IMMEDIATE')
        yield
    except sqlite3.OperationalError as error:
        if getattr(error, 'sqlite_errorcode', None) == sqlite3.SQLITE_BUSY and not database.in_transaction:
            raise RuntimeError('another collector is already running for this data directory') from error
        raise
    finally:
        database.close()
