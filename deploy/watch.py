"""Restart a local Collector process after a validated checkout change."""

import argparse
import json
import logging
import subprocess
import sys
import time
from pathlib import Path
from tempfile import gettempdir
from uuid import uuid4

from collector.run_lock import run_lock
from collector.runtime import LOG_FORMAT, request_stop, service_log


PROJECT = Path(__file__).resolve().parents[1]
ROLES = {"collector": ["run"], "web": ["web", "serve"]}
GUI = Path(sys.executable).name.lower() == "pythonw.exe"
PYTHON = Path(sys.executable).with_name("python.exe") if GUI else Path(sys.executable)
FLAGS = subprocess.CREATE_NO_WINDOW if GUI else 0
log = logging.getLogger("collector.watch")

_CHECK_CONFIG = """
import json
import sys
from pathlib import Path
from collector.config import read_config

role, config_arg, override = sys.argv[1:]
config_path = Path(config_arg)
override = Path(override) if override else None
if role == 'web':
    from collector.web.app import read_web_settings
    directory = read_web_settings(config_path, override).data_dir
else:
    config = read_config(config_path, object())
    directory = override or (config_path.parent / config.data_dir if config.data_dir else None)
    if directory is None:
        raise ValueError('Set data_dir in the configuration or pass --data-dir')
    directory = directory.resolve()
if not (directory / 'collector.sqlite').is_file():
    raise ValueError(f'Initialize the data directory first: {directory}')
print(json.dumps(str(directory)))
"""


def snapshot(config):
    files = [config, *(path for path in (PROJECT / "collector").rglob("*")
                       if path.suffix in {".py", ".html", ".css", ".js"})]
    values = {}
    for path in files:
        try:
            stat = path.stat()
            values[path] = (stat.st_mtime_ns, stat.st_size)
        except OSError:
            pass
    return values


def source_python():
    # Ignore old timestamp-based bytecode even for same-size edits within one second.
    prefix = Path(gettempdir()) / f"collector-watch-{uuid4().hex}"
    return [str(PYTHON), "-B", "-X", f"pycache_prefix={prefix}"]


def validate(args, files):
    for path in files:
        if path.suffix == ".py":
            compile(path.read_bytes(), str(path), "exec")
    checked = subprocess.run(
        [*source_python(), "-c", _CHECK_CONFIG, args.role, str(args.config), str(args.data_dir or "")],
        cwd=PROJECT, capture_output=True, text=True, encoding="utf-8", timeout=10, creationflags=FLAGS,
    )
    if checked.returncode:
        detail = checked.stderr.strip().splitlines()
        raise ValueError(detail[-1] if detail else "Configuration check failed")
    return Path(json.loads(checked.stdout))


def start(args, directory):
    command = [*source_python(), "-m", "collector", *ROLES[args.role],
               "--config", str(args.config), "--data-dir", str(directory)]
    if args.role == "web" and args.port is not None:
        command.extend(["--port", str(args.port)])
    output = subprocess.DEVNULL if GUI else None
    child = subprocess.Popen(command, cwd=PROJECT, creationflags=FLAGS, stdout=output, stderr=output)
    log.info("watch_started role=%s pid=%s python=%s", args.role, child.pid, PYTHON)
    return child


def stop(child, directory, role):
    if child.poll() is None:
        if not request_stop(directory, role):
            child.terminate()
        child.wait(timeout=15)


def watch(args):
    observed = snapshot(args.config)
    directory = validate(args, observed)
    initial_dir = directory
    with (run_lock(initial_dir / f".watch-{args.role}.sqlite"),
          service_log(initial_dir, f"watch-{args.role}", "INFO")):
        child = start(args, directory)
        pending_at = None
        failed_pid = None
        try:
            while True:
                status = child.poll()
                if status == 0:
                    log.info("watch_stopped role=%s", args.role)
                    return
                if status is not None and failed_pid != child.pid:
                    log.error("watch_child_failed role=%s code=%s; waiting for edits", args.role, status)
                    failed_pid = child.pid

                time.sleep(0.45)
                current = snapshot(args.config)
                if current != observed:
                    paths = observed.keys() | current.keys()
                    changed = sorted(path.name for path in paths if observed.get(path) != current.get(path))
                    observed = current
                    pending_at = time.monotonic() + 0.8
                    log.info("watch_detected role=%s files=%s", args.role, ", ".join(changed))
                if pending_at is None or time.monotonic() < pending_at:
                    continue
                pending_at = None
                try:
                    new_directory = validate(args, observed)
                except (OSError, SyntaxError, ValueError, subprocess.SubprocessError) as error:
                    log.warning("watch_reload_skipped role=%s error=%s", args.role, error)
                    continue
                if child.poll() == 0:
                    return
                stop(child, directory, args.role)
                directory = new_directory
                log.info("watch_reloading role=%s", args.role)
                child = start(args, directory)
        finally:
            stop(child, directory, args.role)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=ROLES)
    parser.add_argument("--config", type=Path, default=PROJECT / "collector.yaml")
    parser.add_argument("--data-dir", type=Path)
    parser.add_argument("--port", type=int)
    args = parser.parse_args()
    args.config = args.config.resolve()
    if args.data_dir is not None:
        args.data_dir = args.data_dir.resolve()
    if args.port is not None and (args.role != "web" or not 1 <= args.port <= 65535):
        parser.error("--port accepts 1..65535 for the web role")
    logging.basicConfig(format=LOG_FORMAT, level=logging.INFO)
    try:
        watch(args)
    except KeyboardInterrupt:
        pass
    except (OSError, RuntimeError, SyntaxError, ValueError, subprocess.SubprocessError) as error:
        log.error("%s", error)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
