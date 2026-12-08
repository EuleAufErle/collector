import re
from urllib.parse import urlsplit

from .source import now_ms
from .thread_queue import thread_key


THREAD_HOSTS = {
    'boards.4chan.org': ('4chan', r'/([a-z0-9]{1,8})/thread/([0-9]+)(?:/[^/]+)?/?'),
    'boards.4channel.org': ('4chan', r'/([a-z0-9]{1,8})/thread/([0-9]+)(?:/[^/]+)?/?'),
    '2ch.org': ('2ch', r'/([a-z0-9]{1,16})/res/([0-9]+)\.html'),
    '2ch.hk': ('2ch', r'/([a-z0-9]{1,16})/res/([0-9]+)\.html'),
    '2ch.su': ('2ch', r'/([a-z0-9]{1,16})/res/([0-9]+)\.html'),
}


def parse_thread_url(url):
    try:
        parsed = urlsplit(url)
        site = THREAD_HOSTS.get(parsed.hostname)
        if (site is None or parsed.scheme not in {'https', 'http'} or parsed.port is not None
                or parsed.username is not None or parsed.password is not None):
            return None
    except ValueError:
        return None
    match = re.fullmatch(site[1], parsed.path)
    if not match or len(match[2]) > 16:
        return None
    number = int(match[2])
    return (site[0], match[1], number) if 0 < number <= 2**53 - 1 else None


def canonical_url(key):
    namespace, board, number = key
    if namespace == '4chan':
        return f'https://boards.4chan.org/{board}/thread/{number}'
    return f'https://2ch.org/{board}/res/{number}.html'


class ManualQueue:
    def __init__(self, connection):
        self.db = connection

    def row(self, key):
        return self.db.execute("""
            SELECT * FROM manual_threads WHERE namespace = ? AND board = ? AND thread_id = ?
        """, key).fetchone()

    def active_ids(self, namespace, board):
        return {row[0] for row in self.db.execute("""
            SELECT thread_id FROM manual_threads WHERE namespace = ? AND board = ? AND state = 'active'
        """, (namespace, board))}

    def add(self, key, *, confirm=False):
        row = self.row(key)
        blocked = self.db.execute("""
            SELECT state FROM thread_controls WHERE namespace = ? AND board = ? AND thread_id = ?
        """, key).fetchone()
        if (row and row['state'] == 'removing') or (blocked and blocked[0] in {'canceling', 'purging', 'expired_pending'}):
            return 'busy'
        if row and row['state'] == 'active' and (not blocked or blocked[0] == 'paused'):
            return 'active'
        if (row or blocked) and not confirm:
            return 'confirm'
        if blocked:
            self.db.execute('DELETE FROM thread_controls WHERE namespace = ? AND board = ? AND thread_id = ?', key)
        self.db.execute("""
            INSERT INTO manual_threads (namespace, board, thread_id, state, next_at) VALUES (?, ?, ?, 'active', ?)
            ON CONFLICT (namespace, board, thread_id) DO UPDATE SET state = 'active',
              generation = manual_threads.generation + 1, next_at = excluded.next_at, cursor_json = NULL,
              attempts = 0, last_error = NULL
        """, (*key, now_ms()))
        return 'added'

    def remove(self, key):
        return bool(self.db.execute("""
            UPDATE manual_threads SET state = 'removing', generation = generation + 1
            WHERE namespace = ? AND board = ? AND thread_id = ? AND state IN ('active', 'gone')
        """, key).rowcount)

    def due(self, now, paused_namespaces):
        return next((row for row in self.db.execute("""
            SELECT m.* FROM manual_threads m LEFT JOIN thread_controls t
                ON t.namespace = m.namespace AND t.board = m.board AND t.thread_id = m.thread_id
            WHERE m.state = 'active' AND m.next_at <= ? AND t.state IS NULL ORDER BY m.next_at
        """, (now,)) if row['namespace'] not in paused_namespaces), None)

    def failed(self, row, message, next_at, *, gone=False):
        self.db.execute("""
            UPDATE manual_threads SET state = ?, attempts = attempts + 1, next_at = ?, last_error = ?
            WHERE namespace = ? AND board = ? AND thread_id = ? AND generation = ? AND state = 'active'
        """, ('gone' if gone else 'active', next_at, message, *thread_key(row), row['generation']))

    def list(self):
        return self.db.execute("""
            SELECT m.*, t.state AS thread_state FROM manual_threads m LEFT JOIN thread_controls t
              ON t.namespace = m.namespace AND t.board = m.board AND t.thread_id = m.thread_id
            ORDER BY (m.state = 'removed'), m.next_at DESC LIMIT 20
        """).fetchall()
