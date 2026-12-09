import copy
import io
import os
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile

import yaml

from .config import ConfigLoader, IMAGEBOARD_TYPES, POLICY_FIELDS, SOURCE_TYPES, parse_config


POLICY_DEFAULTS = {
    'poll_interval': '2m', 'originals_limit_mib': 1024, 'removal_batch_percent': 20, 'archive_limit_percent': 50,
}


def source_fields(source_type):
    fields = ('boards', 'thread_include') if source_type in IMAGEBOARD_TYPES else ('tags', 'artists')
    if source_type == 'rule34':
        fields += ('user_id', 'api_key_env')
    return (*fields, 'start_date', *POLICY_FIELDS)


class BotConfig:
    def __init__(self, path, db, *, current=lambda: True):
        self.path = path
        self.db = db
        self.current = current

    def read(self):
        raw = self.path.read_bytes()
        try:
            text = raw.decode('utf-8-sig')
            data = yaml.load(text, Loader=ConfigLoader)
            parse_config(text, None)
        except (UnicodeError, yaml.YAMLError, ValueError) as error:
            raise ValueError('В YAML есть ошибка. Исправьте файл на сервере.') from error
        if not isinstance(data, dict) or not isinstance(data.get('sources'), list):
            raise ValueError('В YAML неверно задан список sources.')
        return data, sha256(raw).hexdigest()

    @staticmethod
    def _change(data, action, target, value):
        sources = data['sources']
        if action in {'add', 'replace'}:
            if value['type'] not in SOURCE_TYPES:
                raise ValueError('Выберите доступный тип источника.')
            if any(source['id'] == value['id'] for source in sources):
                raise ValueError('Такой ID уже используется.')
            if action == 'add':
                sources.append(value)
            else:
                for index, source in enumerate(sources):
                    if source['id'] == target:
                        sources[index] = value
                        break
                else:
                    raise ValueError('Источник уже отсутствует.')
        elif action == 'manual':
            name, chosen = value
            if name not in POLICY_FIELDS:
                raise ValueError('Этот параметр ручной очереди недоступен.')
            data.setdefault('manual_threads', copy.deepcopy(POLICY_DEFAULTS))[name] = chosen
        else:
            source = next((item for item in sources if item['id'] == target), None)
            if source is None:
                raise ValueError('Источник уже отсутствует.')
            if action == 'remove':
                sources.remove(source)
            else:
                name, chosen = value
                if name not in source_fields(source['type']):
                    raise ValueError('Этот параметр источника недоступен.')
                source[name] = chosen

    def save(self, revision, action, target=None, value=None):
        if not self.current():
            raise ValueError('Экземпляр Collector был заменён.')
        try:
            from ruamel.yaml import YAML
        except ImportError as error:
            raise ValueError('Установите зависимости Collector с параметром [telegram].') from error

        current, digest = self.read()
        if digest != revision:
            raise ValueError('Конфиг изменился. Откройте настройки снова.')
        expected = copy.deepcopy(current)
        self._change(expected, action, target, copy.deepcopy(value))
        if expected == current:
            return digest
        yaml_editor = YAML()
        yaml_editor.preserve_quotes = True
        raw = self.path.read_bytes()
        if sha256(raw).hexdigest() != revision:
            raise ValueError('Конфиг изменился. Откройте настройки снова.')
        try:
            document = yaml_editor.load(raw.decode('utf-8-sig'))
            self._change(document, action, target, copy.deepcopy(value))
            output = io.StringIO()
            yaml_editor.dump(document, output)
            formatted = output.getvalue()
            candidate = parse_config(formatted, None)
            if yaml.load(formatted, Loader=ConfigLoader) != expected:
                raise ValueError('Изменение затронуло связанные настройки YAML.')
            self.db.validate_scopes(candidate.scopes)
            if action in {'add', 'edit', 'replace'}:
                affected = value['id'] if action in {'add', 'replace'} else target
                source = next(item for item in expected['sources'] if item['id'] == affected)
                peers = [item for item in expected['sources']
                         if item['id'] != affected and item['type'] == source['type']]
                if source['type'] in IMAGEBOARD_TYPES and any(set(source['boards']).intersection(item['boards']) for item in peers):
                    raise ValueError('Доска уже используется другим источником.')
        except ValueError:
            raise
        except Exception as error:
            raise ValueError('Не удалось безопасно обновить YAML.') from error
        content = formatted.encode('utf-8')
        with NamedTemporaryFile(dir=self.path.parent, delete=False) as output_file:
            temporary = Path(output_file.name)
            output_file.write(content)
            output_file.flush()
            os.fsync(output_file.fileno())
        try:
            if not self.current() or sha256(self.path.read_bytes()).hexdigest() != revision:
                raise ValueError('Конфиг изменился. Откройте настройки снова.')
            temporary.replace(self.path)
        finally:
            temporary.unlink(missing_ok=True)
        return sha256(content).hexdigest()
