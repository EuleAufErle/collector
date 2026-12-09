import logging
import os
import re
import sqlite3
import time
from contextlib import contextmanager
from logging.handlers import RotatingFileHandler
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import uuid4

from .run_lock import run_lock


LOG_FORMAT = '%(asctime)s %(levelname)s %(name)s %(message)s'
SERVICE_ROLES = ('collector', 'web', 'telegram')
LAUNCHER_ROLE = 'launcher'
LAUNCHER_TOKEN_ENV = 'COLLECTOR_LAUNCHER_TOKEN'


@contextmanager
def service_log(directory: Path, role: str, level: str, *, current=lambda: True):
    root = logging.getLogger()
    previous = root.level
    if not current():
        raise RuntimeError(f'Collector instance was replaced: {directory.parent}')
    logs = directory / 'logs'
    logs.mkdir(mode=0o700, exist_ok=True)
    handler = RotatingFileHandler(logs / f'{role}.log', maxBytes=5 * 1024**2, backupCount=3, encoding='utf-8')
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    handler.addFilter(lambda _record: current())
    root.setLevel(level)
    root.addHandler(handler)
    try:
        yield
    finally:
        root.removeHandler(handler)
        root.setLevel(previous)
        handler.close()


def _write_marker(path: Path, token: str):
    with NamedTemporaryFile(dir=path.parent, mode='w', encoding='ascii', delete=False) as stream:
        temporary = Path(stream.name)
        stream.write(token)
    try:
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def _token(path: Path):
    try:
        return path.read_text(encoding='ascii')
    except FileNotFoundError:
        return None


def service_lock(directory: Path, role: str) -> Path:
    return directory / ('.run-lock.sqlite' if role == 'collector' else f'.{role}-lock.sqlite')


def active_token(directory: Path, role: str):
    return _token(directory / f'.{role}-active')


def signal_stop(directory: Path, role: str, token: str):
    _write_marker(directory / f'.{role}-stop', token)


@contextmanager
def stop_channel(directory: Path, role: str, *, current=lambda: True, token=None):
    active = directory / f'.{role}-active'
    request = directory / f'.{role}-stop'
    launcher = os.environ.get(LAUNCHER_TOKEN_ENV, '') if role in SERVICE_ROLES else ''
    if launcher and not re.fullmatch(r'[a-f0-9]{32}', launcher):
        raise ValueError('Invalid Collector launcher token')
    token = token or launcher or uuid4().hex
    if not current():
        raise RuntimeError(f'Collector instance was replaced: {directory.parent}')
    _write_marker(active, token)
    try:
        def stopping():
            return (not current() or _token(request) == token
                    or (bool(launcher) and (active_token(directory, LAUNCHER_ROLE) != launcher
                                            or _token(directory / f'.{LAUNCHER_ROLE}-stop') == launcher)))

        yield stopping
    finally:
        if current() and _token(active) == token:
            active.unlink(missing_ok=True)
            if _token(request) == token:
                request.unlink(missing_ok=True)


def request_stop(directory: Path, role: str, timeout=45, *, current=lambda: True):
    if not current():
        return False
    if not directory.is_dir():
        raise ValueError(f'Unknown data directory: {directory}')
    lock = service_lock(directory, role)
    try:
        with run_lock(lock):
            return False
    except RuntimeError:
        pass
    active = directory / f'.{role}-active'
    deadline = time.monotonic() + timeout
    token = _token(active)
    while token is None and current() and time.monotonic() < deadline:
        try:
            with run_lock(lock):
                return False
        except RuntimeError:
            time.sleep(0.2)
            token = _token(active)
    if not current():
        return False
    if token is None:
        raise RuntimeError(f'{role} holds its lock but has no active stop channel')
    signal_stop(directory, role, token)
    while time.monotonic() < deadline:
        if not current():
            return True
        try:
            with run_lock(lock):
                return True
        except RuntimeError:
            if _token(active) not in (token, None):
                return True
        time.sleep(0.2)
    raise RuntimeError(f'{role} stop requested; shutdown is still in progress')
