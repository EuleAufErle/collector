import logging
import os
import signal
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from time import monotonic, sleep
from uuid import uuid4

import yaml

from .config import ConfigLoader
from .run_lock import run_lock
from .runtime import (
    LAUNCHER_ROLE, LAUNCHER_TOKEN_ENV, SERVICE_ROLES, active_token, request_stop, service_lock,
    signal_stop, stop_channel,
)


_COMMANDS = {
    'collector': ('run', '--no-telegram', '--no-web'),
    'web': ('web', 'serve'),
    'telegram': ('telegram', 'run'),
}
log = logging.getLogger(__name__)


def _selected_roles(settings, *, web, telegram):
    document = yaml.load(settings.read_text(encoding='utf-8-sig'), Loader=ConfigLoader)
    if not isinstance(document, dict):
        raise ValueError('config must be a mapping')
    yield 'collector'
    for role, enabled in (('web', web), ('telegram', telegram)):
        if enabled and role in document:
            yield role
        elif enabled:
            log.info('Skipping %s: no %s settings in %s', role, role, settings)


def _start(role, settings, instance, token):
    process_options = {'creationflags': subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == 'nt' else {
        'start_new_session': True,
    }
    return subprocess.Popen(
        [sys.executable, '-m', 'collector', *_COMMANDS[role], '--config', str(settings)],
        cwd=instance.directory.parent, env=os.environ | {LAUNCHER_TOKEN_ENV: token}, **process_options,
    )


def _check_processes(processes):
    running = False
    for role, process in processes.items():
        status = process.poll()
        if status is None:
            running = True
        elif status != 0:
            raise RuntimeError(f'{role} exited with status {status}')
    return running


def _shutdown(processes, instance, token, stop_requested):
    running = {role: process for role, process in processes.items() if process.poll() is None}
    if not running:
        return
    try:
        if not stop_requested():
            signal_stop(instance.directory, LAUNCHER_ROLE, token)
    finally:
        deadline = monotonic() + 30
        for role, process in running.items():
            try:
                process.wait(timeout=max(0, deadline - monotonic()))
            except subprocess.TimeoutExpired:
                log.warning('%s did not stop within the grace period', role)
                process.kill()
                process.wait()


def run_services(settings, instance, *, web=True, telegram=True):
    directory = instance.directory
    token = uuid4().hex
    received_signal = None

    def interrupt(signum, _frame):
        nonlocal received_signal
        received_signal = signum

    with (run_lock(service_lock(directory, LAUNCHER_ROLE)),
          stop_channel(directory, LAUNCHER_ROLE, current=instance.current, token=token) as stop_requested):
        roles = tuple(_selected_roles(settings, web=web, telegram=telegram))
        for role in roles:
            if stop_requested():
                return 0
            try:
                with run_lock(service_lock(directory, role)):
                    pass
            except RuntimeError as error:
                if stop_requested():
                    return 0
                raise RuntimeError(f'{role} is already running in {directory.parent}') from error

        def stopping():
            return received_signal is not None or stop_requested()

        processes = {}
        handlers = {signum: signal.signal(signum, interrupt) for signum in (signal.SIGINT, signal.SIGTERM)}
        try:
            for role in roles:
                if stopping():
                    break
                processes[role] = _start(role, settings, instance, token)
                if role == 'collector' and len(roles) > 1:
                    # The collector migrates the database before the web process opens it.
                    deadline = monotonic() + 30
                    while active_token(directory, role) != token and not stopping():
                        if not _check_processes(processes) or monotonic() >= deadline:
                            raise RuntimeError('collector failed to start')
                        sleep(0.1)
            while not stopping() and _check_processes(processes):
                sleep(0.1)
        finally:
            try:
                _shutdown(processes, instance, token, stop_requested)
            finally:
                for signum, previous in handlers.items():
                    signal.signal(signum, previous)
    return 130 if received_signal == signal.SIGINT else 0


def stop_services(instance):
    roles = (LAUNCHER_ROLE, *SERVICE_ROLES)
    failed = []
    with ThreadPoolExecutor(max_workers=len(roles)) as executor:
        requests = {role: executor.submit(request_stop, instance.directory, role, current=instance.current)
                    for role in roles}
        for role, request in requests.items():
            try:
                stopped = request.result()
            except (OSError, RuntimeError, ValueError, sqlite3.Error) as error:
                failed.append(f'{role}: {error}')
            else:
                if role != LAUNCHER_ROLE:
                    print(f'{role}: {"stopped" if stopped else "already stopped"}')
    if failed:
        raise RuntimeError('\n'.join(failed))
