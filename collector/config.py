import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import yaml

from .adapters.booru import E621, Rule34
from .adapters.fourchan import FourChan
from .adapters.twoch import TwoCh
from .http import HttpClient
from .source import ScopeConfig, SourceAdapter


_IMAGEBOARDS = {'4chan': FourChan, '2ch': TwoCh}
IMAGEBOARD_TYPES = frozenset(_IMAGEBOARDS)
_ADAPTERS = {**_IMAGEBOARDS, 'rule34': Rule34, 'e621': E621}
SOURCE_TYPES = tuple(_ADAPTERS)
_UNITS = {'ms': 1, 's': 1000, 'm': 60_000, 'h': 3_600_000, 'd': 86_400_000}
_MIB = 1024 * 1024
DEFAULT_ORIGINALS_LIMIT_BYTES = 1024 * _MIB
MANUAL_SOURCE_ID = '@manual'
POLICY_FIELDS = ('poll_interval', 'originals_limit_mib', 'removal_batch_percent', 'archive_limit_percent')


class ConfigLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        mapping = super().construct_mapping(node, deep=deep)
        if len(mapping) != len(node.value):
            raise ValueError(f'duplicate YAML key at line {node.start_mark.line + 1}')
        return mapping


ConfigLoader.yaml_implicit_resolvers = {
    key: [rule for rule in rules if rule[0] != 'tag:yaml.org,2002:bool']
    for key, rules in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
ConfigLoader.add_implicit_resolver('tag:yaml.org,2002:bool', re.compile(r'^(?:true|false)$', re.I), 'tTfF')


class Quota:
    @property
    def batch_bytes(self) -> int:
        return (self.originals_limit_bytes * self.removal_batch_percent + 99) // 100

    @property
    def archive_limit_bytes(self) -> int:
        return self.originals_limit_bytes * self.archive_limit_percent // 100


@dataclass(frozen=True)
class SourceConfig(Quota):
    adapter: SourceAdapter
    poll_interval_ms: int
    originals_limit_bytes: int = DEFAULT_ORIGINALS_LIMIT_BYTES
    removal_batch_percent: int = 20
    archive_limit_percent: int = 50


@dataclass(frozen=True)
class ManualConfig(Quota):
    poll_interval_ms: int
    originals_limit_bytes: int
    removal_batch_percent: int
    archive_limit_percent: int


@dataclass(frozen=True)
class TelegramConfig:
    token: str
    owner_user_id: int


@dataclass(frozen=True)
class Config:
    sources: dict[str, SourceConfig]
    scopes: list[ScopeConfig]
    download_concurrency: int = 2
    queue_limit: int = 1000
    max_file_bytes: int = 64 * _MIB
    min_free_bytes: int = 256 * _MIB
    max_attempts: int = 6
    scan_timeout_s: float = 45
    download_timeout_s: float = 180
    protect_relevant: bool = False
    log_level: str = 'INFO'
    manual_threads: ManualConfig | None = None
    manual_adapters: dict[str, SourceAdapter] | None = None
    telegram: TelegramConfig | None = None

    @property
    def retention_policies(self):
        return {**self.sources, MANUAL_SOURCE_ID: self.manual_threads} if self.manual_threads else self.sources


def protect_relevant(settings: dict) -> bool:
    value = settings.get('protect_relevant', False)
    if type(value) is not bool:
        raise ValueError('protect_relevant must be true or false')
    return value


def log_level(settings: dict) -> str:
    value = settings.get('log_level', 'INFO')
    if not isinstance(value, str) or value.upper() not in {'DEBUG', 'INFO', 'WARNING', 'ERROR'}:
        raise ValueError('log_level must be DEBUG, INFO, WARNING or ERROR')
    return value.upper()


def _integer(value: object, name: str, low: int, high: int) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f'{name} must be an integer between {low} and {high}')
    return value


def _duration(value: object, name: str) -> int:
    match = re.fullmatch(r'([0-9]+)(ms|s|m|h|d)', value) if isinstance(value, str) else None
    if not match:
        raise ValueError(f'{name} must be a duration such as 30s, 2m or 1h')
    return _integer(int(match[1]) * _UNITS[match[2]], f'{name} in milliseconds', 1, 2_147_483_647)


def _start_date(value, source_id):
    if value is None:
        return None
    if isinstance(value, str) and re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', value):
        try:
            value = date.fromisoformat(value)
        except ValueError:
            pass
    if type(value) is not date:
        raise ValueError(f'{source_id}.start_date must be a calendar date in YYYY-MM-DD format')
    return (value - date(1970, 1, 1)).days * 86_400_000


def read_config(path: Path, http: HttpClient) -> Config:
    return parse_config(path.read_text(encoding='utf-8-sig'), http)


def configured_policies(path: Path | None):
    if path is None:
        return {}
    try:
        return read_config(path, None).retention_policies
    except (OSError, UnicodeError, ValueError, yaml.YAMLError):
        # Status can still show the applied database quotas during an invalid edit.
        return {}


def _quota(options, prefix):
    return (
        _integer(options.get('originals_limit_mib', 1024), f'{prefix}.originals_limit_mib', 1, 1_048_576) * _MIB,
        _integer(options.get('removal_batch_percent', 20), f'{prefix}.removal_batch_percent', 1, 100),
        _integer(options.get('archive_limit_percent', 50), f'{prefix}.archive_limit_percent', 0, 100),
    )


def parse_config(content: str, http: HttpClient) -> Config:
    data = yaml.load(content, Loader=ConfigLoader)
    if not isinstance(data, dict):
        raise ValueError('config must be a mapping')
    entries = data.get('sources')
    if not isinstance(entries, list):
        raise ValueError('sources must be a list, which may be empty with manual threads')
    settings = data.get('manual_threads', {})
    if not isinstance(settings, dict) or settings.keys() - set(POLICY_FIELDS):
        raise ValueError('manual_threads must contain only polling and quota settings')
    manual = ManualConfig(_duration(settings.get('poll_interval', '2m'), 'manual_threads.poll_interval'),
                          *_quota(settings, 'manual_threads'))
    telegram = None
    if 'telegram' in data:
        bot = data['telegram']
        token = bot.get('token') if isinstance(bot, dict) else None
        if not isinstance(token, str) or not re.fullmatch(r'[0-9]{1,20}:[A-Za-z0-9_-]{20,100}', token):
            raise ValueError('telegram.token must contain a BotFather token')
        telegram = TelegramConfig(token, _integer(bot.get('owner_user_id'), 'telegram.owner_user_id', 1, 2**52 - 1))

    sources = {}
    scopes = {}
    for options in entries:
        if not isinstance(options, dict):
            raise ValueError('source must be a mapping')
        source_id = options.get('id')
        source_type = options.get('type')
        if not isinstance(source_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', source_id) or source_id in sources:
            raise ValueError(f'source id must be unique and contain 1–64 letters, digits, underscores or hyphens: {source_id}')
        factory = _ADAPTERS.get(source_type) if isinstance(source_type, str) else None
        if factory is None:
            raise ValueError(f'unknown adapter type for {source_id}: {source_type}')
        interval = _duration(options.get('poll_interval', '2m'), f'{source_id}.poll_interval')
        start_at = _start_date(options.get('start_date'), source_id)
        adapter = factory(dict(options, poll_interval_ms=interval, start_at_ms=start_at), http)
        sources[source_id] = SourceConfig(adapter, interval, *_quota(options, source_id))
        for scope_key in adapter.scopes:
            key = (adapter.namespace, scope_key)
            scopes.setdefault(key, ScopeConfig(source_id, scope_key, source_type, adapter.namespace, start_at))

    return Config(
        sources, list(scopes.values()),
        download_concurrency=_integer(data.get('download_concurrency', 2), 'download_concurrency', 1, 16),
        queue_limit=_integer(data.get('queue_limit', 1000), 'queue_limit', 1, 100_000),
        max_file_bytes=_integer(data.get('max_file_mib', 64), 'max_file_mib', 1, 1_048_576) * _MIB,
        min_free_bytes=_integer(data.get('min_free_mib', 256), 'min_free_mib', 0, 1_048_576) * _MIB,
        max_attempts=_integer(data.get('max_attempts', 6), 'max_attempts', 1, 100),
        scan_timeout_s=_duration(data.get('scan_timeout', '45s'), 'scan_timeout') / 1000,
        download_timeout_s=_duration(data.get('download_timeout', '3m'), 'download_timeout') / 1000,
        protect_relevant=protect_relevant(data),
        log_level=log_level(data),
        manual_threads=manual,
        manual_adapters={name: factory({'boards': ['b']}, http) for name, factory in _IMAGEBOARDS.items()},
        telegram=telegram,
    )
