from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from uuid import UUID, uuid4

from .runtime import _write_marker


DATABASE = 'collector.sqlite'
MARKER = '.instance-id'
_LOCAL_NAMES = (
    DATABASE, MARKER, 'media', 'archives', 'web-previews', 'logs',
    'web-sessions.sqlite', '.run-lock.sqlite', '.web-lock.sqlite', '.telegram-lock.sqlite', '.launcher-lock.sqlite',
)


def data_path(root: Path) -> Path:
    directory = root.resolve() / 'data'
    for path in (directory, *(directory / name for name in _LOCAL_NAMES)):
        if path.resolve() != path or path.is_symlink():
            raise ValueError(f'Instance paths must stay inside the project directory: {path}')
    for name in (DATABASE, 'web-sessions.sqlite'):
        path = directory / name
        if path.is_file() and path.stat().st_nlink > 1:
            raise ValueError(f'Instance databases must not be shared through hard links: {path}')
    return directory


def config_path(root: Path, override: Path | None) -> Path:
    path = (root / (override if override is not None else 'collector.yaml')).resolve()
    if not path.is_file():
        raise ValueError(f'Configuration not found: {path}. Run collector init in the project directory.')
    return path


def ensure_generation(directory: Path, *, fresh=False):
    marker = directory / MARKER
    if fresh or not marker.exists():
        _write_marker(marker, uuid4().hex)


def _identity(path: Path):
    info = path.stat()
    return info.st_dev, info.st_ino


@dataclass(frozen=True)
class Instance:
    directory: Path
    generation: str
    data_identity: tuple[int, int]
    db_identity: tuple[int, int]

    @classmethod
    def open(cls, root: Path):
        directory = data_path(root)
        database = directory / DATABASE
        if not database.is_file() or not (directory / MARKER).is_file():
            raise ValueError(f'Instance not initialized: {root}. Run collector init in this directory.')
        generation = (directory / MARKER).read_text(encoding='ascii').strip()
        try:
            if UUID(generation).hex != generation:
                raise ValueError
        except ValueError:
            raise ValueError(f'Invalid Collector instance identifier: {directory / MARKER}') from None
        return cls(directory, generation, _identity(directory), _identity(database))

    @property
    def database(self):
        return self.directory / DATABASE

    @property
    def cookie_scope(self):
        return sha256(f'{self.directory}\0{self.generation}'.encode()).hexdigest()[:20]

    def current(self):
        try:
            return (_identity(self.directory) == self.data_identity
                    and _identity(self.database) == self.db_identity
                    and (self.directory / MARKER).read_text(encoding='ascii').strip() == self.generation)
        except (OSError, UnicodeError):
            return False

    def check(self):
        if not self.current():
            raise RuntimeError(f'Collector instance was replaced: {self.directory.parent}')
