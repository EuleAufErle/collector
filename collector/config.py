import re
from dataclasses import dataclass
from pathlib import Path

import yaml

from .adapters.fourchan import FourChan
from .http import HttpClient
from .source import ScopeConfig, SourceAdapter


_ADAPTERS = {'4chan': FourChan}
_UNITS = {'ms': 1, 's': 1000, 'm': 60_000, 'h': 3_600_000, 'd': 86_400_000}
_MIB = 1024 * 1024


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


@dataclass(frozen=True)
class SourceConfig:
    adapter: SourceAdapter
    poll_interval_ms: int


@dataclass(frozen=True)
class Config:
    data_dir: str | None
    sources: dict[str, SourceConfig]
    scopes: list[ScopeConfig]
    download_concurrency: int = 2
    queue_limit: int = 1000
    max_file_bytes: int = 64 * _MIB
    min_free_bytes: int = 256 * _MIB
    max_attempts: int = 6
    scan_timeout_s: float = 45
    download_timeout_s: float = 180


def _integer(value: object, name: str, low: int, high: int) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f'{name} must be an integer between {low} and {high}')
    return value


def _duration(value: object, name: str) -> int:
    match = re.fullmatch(r'([0-9]+)(ms|s|m|h|d)', value) if isinstance(value, str) else None
    if not match:
        raise ValueError(f'{name} must be a duration such as 30s, 2m or 1h')
    return _integer(int(match[1]) * _UNITS[match[2]], f'{name} in milliseconds', 1, 2_147_483_647)


def read_config(path: Path, http: HttpClient) -> Config:
    data = yaml.load(path.read_text(encoding='utf-8-sig'), Loader=ConfigLoader)
    if not isinstance(data, dict):
        raise ValueError('config must be a mapping')
    data_dir = data.get('data_dir')
    if data_dir is not None and (not isinstance(data_dir, str) or not data_dir.strip()):
        raise ValueError('data_dir must be a non-empty path')
    entries = data.get('sources')
    if not isinstance(entries, list) or not entries:
        raise ValueError('sources must contain at least one source')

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
        adapter = factory(dict(options, poll_interval_ms=interval), http)
        sources[source_id] = SourceConfig(adapter, interval)
        for scope_key in adapter.scopes:
            key = (adapter.namespace, scope_key)
            scopes.setdefault(key, ScopeConfig(source_id, scope_key, source_type, adapter.namespace))

    return Config(
        data_dir, sources, list(scopes.values()),
        download_concurrency=_integer(data.get('download_concurrency', 2), 'download_concurrency', 1, 16),
        queue_limit=_integer(data.get('queue_limit', 1000), 'queue_limit', 1, 100_000),
        max_file_bytes=_integer(data.get('max_file_mib', 64), 'max_file_mib', 1, 1_048_576) * _MIB,
        min_free_bytes=_integer(data.get('min_free_mib', 256), 'min_free_mib', 0, 1_048_576) * _MIB,
        max_attempts=_integer(data.get('max_attempts', 6), 'max_attempts', 1, 100),
        scan_timeout_s=_duration(data.get('scan_timeout', '45s'), 'scan_timeout') / 1000,
        download_timeout_s=_duration(data.get('download_timeout', '3m'), 'download_timeout') / 1000,
    )
