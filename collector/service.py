import asyncio
import json
import logging
import random

from .adapters.fourchan import Imageboard
from .config import Config, MANUAL_SOURCE_ID
from .db import CollectorDB
from .original_purge import process as purge_originals
from .retention import Retention, _remove_paths, original_path
from .source import SourceError, now_ms
from .storage import LocalStorage
from .thread_queue import CHECK_INTERVAL_MS, THREAD_KEY, thread_key


_BLOCKED_MS = 3_600_000
_DISK_RETRY_MS = 30_000


def _message(error: Exception) -> str:
    return (str(error) or type(error).__name__)[:1000]


def _backoff(attempts: int) -> int:
    base = min(1500 * 2 ** min(attempts, 8), 240_000)
    return round(base * random.uniform(1, 1.25))


def _retry_after(error: Exception) -> int:
    return getattr(error, 'retry_after_ms', None) or 0


class CollectorService:
    def __init__(self, db: CollectorDB, storage: LocalStorage, config: Config, *, tick_s: float = 1, revision=None):
        self.db = db
        self.storage = storage
        self.config = config
        self.tick_s = tick_s
        self.log = logging.getLogger(__name__)
        self._paused: dict[str, int] = {}
        self._staged_retry_at: dict[int, int] = {}
        self.retention = Retention(db, storage, config)
        self._storage_lock = asyncio.Lock()
        self._blocked_incoming = {}
        self._disk_low = False
        self._fetching = set()
        self._cleanup_retry_at = {}
        self.revision = revision

    async def run(self) -> None:
        self.db.sync_scopes(self.config.scopes, now_ms(), self.config.sources)
        previous = self.db.control('applied_config')
        if self.revision and previous and self.revision != previous:
            interval = self.config.manual_threads.poll_interval_ms if self.config.manual_threads else None
            self.db.reschedule_config(now_ms(), interval)
        self.db.reset_interrupted()
        await self.storage.cleanup(job['stage']['temp_name'] for job in self.db.get_staged())
        await self._clean_removed(set())
        await self.retention.initialize()
        await self.retention.restore_pending()
        for source_id in self.config.retention_policies:
            await self.retention.maintain(source_id)
        self._paused = {row['namespace']: row['until'] for row in self.db.get_namespace_pauses(now_ms())}
        if self.revision:
            self.db.set_control('applied_config', self.revision)
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(self._scan_loop())
            tasks.create_task(self._download_loop())
            tasks.create_task(self._retention_loop())
            tasks.create_task(self._thread_monitor())
            if self.config.manual_threads:
                tasks.create_task(self._manual_loop())

    async def _manual_loop(self):
        pending = None
        while True:
            if (self.db.paused() or MANUAL_SOURCE_ID in self.retention.paused
                    or self.db.pending_count(self.retention.paused, manual=True) >= self.config.queue_limit
                    or await self.storage.free_bytes() <= self.config.min_free_bytes):
                await asyncio.sleep(self.tick_s)
                continue
            if pending is None:
                now = now_ms()
                row = self.db.manual.due(now, {namespace for namespace, end in self._paused.items() if end > now})
                if row is None:
                    await asyncio.sleep(self.tick_s)
                    continue
                adapter = self.config.manual_adapters[row['namespace']]
                try:
                    result = await adapter.scan_thread(row['board'], row['thread_id'],
                                                       json.loads(row['cursor_json'] or 'null'),
                                                       timeout_s=self.config.scan_timeout_s)
                except (SourceError, OSError, TimeoutError) as error:
                    blocked = getattr(error, 'kind', None) == 'blocked'
                    gone = getattr(error, 'kind', None) == 'unavailable'
                    delay = max(_backoff(row['attempts']), _retry_after(error), _BLOCKED_MS if blocked else 0)
                    if blocked or _retry_after(error):
                        self._pause(row['namespace'], error, now_ms() + delay)
                    self.db.manual.failed(row, _message(error), now_ms() + delay, gone=gone)
                    self.log.log(logging.INFO if gone else logging.WARNING,
                                 'manual_thread_scan thread=%s/%s/%s error=%s', *thread_key(row), _message(error))
                    continue
                pending = (row, result, 0)
            row, result, offset = pending
            now = now_ms()
            done, offset = self.db.commit_manual(row, result, now + self.config.manual_threads.poll_interval_ms,
                                                 self.config.queue_limit, now, offset, self.retention.paused)
            pending = None if done else (row, result, offset)

    async def _thread_monitor(self):
        while True:
            if self.db.paused():
                await asyncio.sleep(max(self.tick_s, 2))
                continue
            for row in self.db.threads.due_probes(now_ms()):
                namespace, board, thread_id = thread_key(row)
                adapter = next((source.adapter for source in self.config.sources.values()
                                if isinstance(source.adapter, Imageboard) and source.adapter.namespace == namespace
                                and board in source.adapter.scopes), None)
                if adapter is None and self.config.manual_adapters:
                    adapter = self.config.manual_adapters.get(namespace)
                delay = CHECK_INTERVAL_MS
                gone = False
                if adapter is not None:
                    try:
                        gone = not await adapter.thread_exists(board, thread_id, timeout_s=self.config.scan_timeout_s)
                    except (OSError, TimeoutError, SourceError) as error:
                        delay = max(delay, _retry_after(error), _BLOCKED_MS if getattr(error, 'kind', '') == 'blocked' else 0)
                        self.log.warning('thread_probe_retry namespace=%s board=%s thread=%s error=%s',
                                         namespace, board, thread_id, _message(error))
                if self.db.threads.record_probe(row, gone=gone, delay=delay) and gone:
                    self.log.info('paused_thread_expired namespace=%s board=%s thread=%s', *thread_key(row))
            await asyncio.sleep(max(self.tick_s, 2))

    async def _retention_loop(self) -> None:
        while True:
            async with self._storage_lock:
                purge_originals(self.db, self.storage)
                await self.retention.recover()
                await self.retention.restore_pending()
                for source_id in self.config.retention_policies:
                    required = max((size for owner, size, key in self._blocked_incoming.values()
                                    if owner == source_id and not self.db.threads.state(key)), default=0)
                    await self.retention.maintain(source_id, incoming=required)
            await asyncio.sleep(max(self.tick_s, 2))

    def _pause(self, namespace: str, error: Exception, until: int) -> None:
        previous = self._paused.get(namespace, 0)
        if getattr(error, 'kind', None) == 'paused' and previous > now_ms():
            return
        end = max(until, previous)
        self.db.pause_namespace(namespace, end, _message(error))
        self._paused[namespace] = end

    async def _scan_loop(self) -> None:
        pending = None
        while True:
            if self.db.paused():
                await asyncio.sleep(self.tick_s)
                continue
            disk_low = await self.storage.free_bytes() <= self.config.min_free_bytes
            if disk_low != self._disk_low:
                self._disk_low = disk_low
                self.log.log(logging.WARNING if disk_low else logging.INFO,
                             'disk_reserve_%s reserve_bytes=%s',
                             'reached' if disk_low else 'restored', self.config.min_free_bytes)
            if pending is not None and pending[0]['source_id'] in self.retention.paused:
                pending = None
            if self.db.pending_count(self.retention.paused, manual=False) >= self.config.queue_limit or disk_low:
                await asyncio.sleep(self.tick_s)
                continue

            if pending is None:
                now = now_ms()
                paused = [namespace for namespace, until in self._paused.items() if until > now]
                scopes = self.db.due_scopes(now, paused, 1, self.retention.paused)
                if not scopes:
                    await asyncio.sleep(self.tick_s)
                    continue

                scope = scopes[0]
                source = self.config.sources[scope['source_id']]
                try:
                    options = {}
                    if isinstance(source.adapter, Imageboard):
                        options['excluded_threads'] = (self.db.threads.excluded(scope['namespace'], scope['scope_key'])
                                                       | self.db.manual.active_ids(scope['namespace'], scope['scope_key']))
                    result = await source.adapter.scan(
                        scope['scope_key'], scope['cursor'], timeout_s=self.config.scan_timeout_s, **options,
                    )
                except Exception as error:
                    blocked = getattr(error, 'kind', None) == 'blocked'
                    failed_at = now_ms()
                    delay = max(_backoff(scope['attempts']), _retry_after(error), _BLOCKED_MS if blocked else 0)
                    if blocked or _retry_after(error):
                        self._pause(scope['namespace'], error, failed_at + delay)
                    self.db.set_scan_error(scope, _message(error), failed_at + delay)
                    self.log.warning('scan %s/%s: %s', scope['source_id'], scope['scope_key'], _message(error))
                    continue

                interval = source.poll_interval_ms if result.delay_ms is None else result.delay_ms
                pending = (scope, result, interval, 0)

            scope, result, interval, offset = pending
            if scope['source_id'] in self.retention.paused:
                pending = None
                continue
            finished_at = now_ms()
            done, offset = self.db.commit_scan(
                scope, result.occurrences, result.cursor, finished_at + interval,
                self.config.queue_limit, finished_at, offset, result.warning, self.retention.paused,
            )
            if done:
                if result.warning and result.warning != scope["last_error"]:
                    self.log.warning('scan_partial source=%s issue=%s', scope['source_id'], result.warning)
                self.log.debug('scan_complete source=%s scope=%s occurrences=%s next_in_ms=%s',
                               scope['source_id'], scope['scope_key'], len(result.occurrences), interval)
                pending = None
            else:
                pending = (scope, result, interval, offset)
                await asyncio.sleep(self.tick_s)

    async def _download_loop(self) -> None:
        workers = {}
        async with asyncio.TaskGroup() as tasks:
            while True:
                workers = {job_id: worker for job_id, worker in workers.items() if not worker[0].done()}
                paused = self.db.paused()
                for job_id, (task, key, owner) in workers.items():
                    if not task.cancelling() and job_id in self._fetching and (paused or self.db.job_blocked(owner, key)):
                        task.cancel()
                active = {key for _, key, _ in workers.values()}
                await self._clean_threads(active)
                await self._clean_removed(active)
                if paused:
                    await asyncio.sleep(self.tick_s)
                    continue
                now = now_ms()
                capacity = self.config.download_concurrency - len(workers)
                staged = (job for job in self.db.get_staged(include_blocked=False)
                          if job['id'] not in workers and self._staged_retry_at.get(job['id'], 0) <= now
                          and job['source_id'] in self.config.retention_policies)
                for job in staged:
                    if capacity == 0:
                        break
                    workers[job['id']] = (tasks.create_task(self._finish_staged(job)), thread_key(job), job['source_id'])
                    capacity -= 1

                if capacity > 0 and await self.storage.free_bytes() > self.config.min_free_bytes:
                    now = now_ms()
                    source_ids = [source_id for source_id, source in self.config.sources.items()
                                  if self._paused.get(source.adapter.namespace, 0) <= now
                                  and source_id not in self.retention.paused]
                    if self.config.manual_threads and MANUAL_SOURCE_ID not in self.retention.paused:
                        source_ids.append(MANUAL_SOURCE_ID)
                    cooldowns = [namespace for namespace, until in self._paused.items() if until > now]
                    for job in self.db.get_pending(now, source_ids, capacity, cooldowns):
                        workers[job['id']] = (tasks.create_task(self._download(job)), thread_key(job), job['source_id'])
                await asyncio.sleep(self.tick_s)

    async def _download(self, job: dict) -> None:
        adapter = (self.config.manual_adapters[job['namespace']] if job['source_id'] == MANUAL_SOURCE_ID
                   else self.config.sources[job['source_id']].adapter)
        stage = None
        self._fetching.add(job['id'])
        try:
            async with asyncio.timeout(self.config.download_timeout_s):
                async with adapter.open_media(job['locator']) as media:
                    size = media.size if job['size'] is None else job['size']
                    stage = await self.storage.stage(
                        job['id'], media.stream, size=size, media_type=media.media_type or job['media_type'],
                    )
        except asyncio.CancelledError:
            self.db.fail(job['id'], state='waiting', error=None, next_at=now_ms(), increment=False)
            if stage is not None:
                await self.storage.discard(stage['temp_name'])
            raise
        except Exception as error:
            if stage is not None:
                await self.storage.discard(stage['temp_name'])
            self._fail_download(job, error)
            return
        finally:
            self._fetching.discard(job['id'])

        self.db.stage(job['id'], stage)
        await self._finish_staged(dict(job, stage=stage))

    async def _finish_staged(self, job: dict) -> None:
        async with self._storage_lock:
            if self.db.paused() or self.db.job_blocked(job['source_id'], thread_key(job)):
                return
            await self._publish_staged(job)

    async def _clean_threads(self, active):
        for control in self.db.threads.pending_cleanup():
            key = thread_key(control)
            if key in active or self._cleanup_retry_at.get(key, 0) > now_ms():
                continue
            async with self._storage_lock:
                try:
                    rows = self.db.threads.cleanup_rows(key, control['state'])
                    # A web request can escalate cancel to purge while a cleanup awaits disk I/O.
                    for row in rows:
                        if row['staged_temp_name']:
                            await self.storage.discard(row['staged_temp_name'])
                    if self.db.threads.state(key) != control['state']:
                        continue
                    self._commit_thread_cleanup(control, rows)
                    self._cleanup_retry_at.pop(key, None)
                    self.log.info('thread_cleanup state=%s namespace=%s board=%s thread=%s occurrences=%s',
                                  control['state'], *key, len(rows))
                except (OSError, ValueError, RuntimeError) as error:
                    self._cleanup_retry_at[key] = now_ms() + _DISK_RETRY_MS
                    self.log.warning('thread_cleanup_deferred namespace=%s board=%s thread=%s error=%s',
                                     *key, _message(error))

    async def _clean_removed(self, active):
        connection = self.db._db
        removals = [(row[0], None) for row in connection.execute("SELECT source_id FROM source_cleanup")
                    if row[0] not in self.config.sources]
        removals += [(MANUAL_SOURCE_ID, thread_key(row)) for row in connection.execute(
            "SELECT * FROM manual_threads WHERE state = 'removing'",
        )]
        for source, key in removals:
            if key in active or self._cleanup_retry_at.get((source, key), 0) > now_ms():
                continue
            clause = f'AND {THREAD_KEY}' if key else ''
            async with self._storage_lock:
                try:
                    rows = connection.execute(f"""
                        SELECT o.id AS occurrence_id, j.id AS job_id, j.staged_temp_name, j.staged_hash
                        FROM media_occurrences o JOIN download_jobs j ON j.occurrence_id = o.id
                        WHERE o.source_id = ? AND j.state <> 'done' AND o.media_id IS NULL {clause}
                    """, (source, *(key or ()))).fetchall()
                    for row in rows:
                        if row['staged_temp_name']:
                            await self.storage.discard(row['staged_temp_name'])
                    with self.db._transaction():
                        self.db.threads.forget(rows)
                        self._remove_unlinked_publications(rows)
                        if key:
                            connection.execute("""
                                UPDATE manual_threads SET state = 'removed', cursor_json = NULL, last_error = NULL
                                WHERE namespace = ? AND board = ? AND thread_id = ?
                            """, key)
                        else:
                            connection.execute("""
                                UPDATE scan_scopes SET enabled = 0, cursor_json = NULL, next_at = ?,
                                    attempts = 0, last_success_at = NULL, last_error = NULL WHERE source_id = ?
                            """, (now_ms(), source))
                            connection.execute("DELETE FROM source_cleanup WHERE source_id = ?", (source,))
                    for row in rows:
                        self._blocked_incoming.pop(row['job_id'], None)
                        self._staged_retry_at.pop(row['job_id'], None)
                    self._cleanup_retry_at.pop((source, key), None)
                    self.log.info('source_queue_cleared source=%s thread=%s jobs=%s', source, key, len(rows))
                except (OSError, RuntimeError, ValueError) as error:
                    self._cleanup_retry_at[(source, key)] = now_ms() + _DISK_RETRY_MS
                    self.log.warning('source_queue_cleanup_deferred source=%s error=%s', source, _message(error))

    def _remove_unlinked_publications(self, rows):
        directory = self.storage.media_dir.parent
        for digest in {row['staged_hash'] for row in rows if row['staged_hash']}:
            referenced = self.db._db.execute("""
                SELECT 1 FROM media WHERE blake3 = ?
                UNION ALL SELECT 1 FROM download_jobs WHERE staged_hash = ? LIMIT 1
            """, (digest, digest)).fetchone()
            if not referenced:
                _remove_paths([original_path(directory, {'blake3': digest,
                                                        'storage_key': f'blake3/{digest[:2]}/{digest}'})],
                              self.storage.check_current)

    def _commit_thread_cleanup(self, control, rows):
        key = thread_key(control)
        directory = self.storage.media_dir.parent
        connection = self.db._db
        with self.db._transaction():
            if self.db.threads.state(key) != control['state']:
                return
            originals = {row['media_id']: row for row in rows if row['media_id'] is not None}
            self.db.threads.forget(rows)
            for media_id, row in originals.items():
                if connection.execute("SELECT 1 FROM media_occurrences WHERE media_id = ?", (media_id,)).fetchone():
                    continue
                digest = row['blake3']
                preview = directory / 'web-previews' / 'v1' / digest[:2] / f'{digest}.webp'
                paths = [original_path(directory, row)]
                if preview.resolve() == preview:
                    paths.append(preview)
                _remove_paths(paths, self.storage.check_current)
                self.db.threads.forget_media(media_id)
            self._remove_unlinked_publications(rows)
            state = 'expired' if control['state'] == 'expired_pending' else 'canceled'
            connection.execute("""
                UPDATE thread_controls SET state = ? WHERE namespace = ? AND board = ? AND thread_id = ?
            """, (state, *key))
        for row in rows:
            self._blocked_incoming.pop(row['job_id'], None)
            self._staged_retry_at.pop(row['job_id'], None)

    async def _publish_staged(self, job: dict) -> None:
        stage = job['stage']
        source_id = job['source_id']
        existing = self.retention.existing_state(stage['hash'])
        policy = self.config.retention_policies.get(source_id)
        if existing is None and policy is not None:
            if stage['size'] > policy.originals_limit_bytes:
                await self.storage.discard(stage['temp_name'])
                self.db.fail(job['id'], state='unavailable', error='Attachment exceeds source originals quota',
                             next_at=now_ms(), increment=False)
                self.log.warning('download_exceeds_quota job=%s source=%s bytes=%s', job['id'], source_id, stage['size'])
                return
            if not await self.retention.maintain(source_id, incoming=stage['size']):
                self._blocked_incoming[job['id']] = (source_id, stage['size'], thread_key(job))
                self._staged_retry_at[job['id']] = now_ms() + 2000
                return
        self._blocked_incoming.pop(job['id'], None)
        if self.db.paused() or self.db.job_blocked(source_id, thread_key(job)):
            return
        try:
            if existing in ('archived', 'deleted'):
                digest = stage['hash']
                media = dict(stage, storage_key=f'blake3/{digest[:2]}/{digest}')
                await self.storage.discard(stage['temp_name'])
            else:
                media = await self.storage.publish(stage)
        except Exception as error:
            if getattr(error, 'kind', None) == 'disk':
                self._staged_retry_at[job['id']] = now_ms() + _DISK_RETRY_MS
                self.log.warning('publish %s: %s', job['id'], _message(error))
                return
            await self.storage.discard(job['stage']['temp_name'])
            self._staged_retry_at.pop(job['id'], None)
            self._fail_download(job, error)
            return
        media_id = self.db.finish(job['id'], media, now_ms())
        if media_id is not None:
            self.log.info('media_linked job=%s source=%s media=%s bytes=%s storage=%s',
                          job['id'], source_id, media_id, media['size'], existing or 'original')
        self._staged_retry_at.pop(job['id'], None)

    def _fail_download(self, job: dict, error: Exception) -> None:
        now = now_ms()
        kind = getattr(error, 'kind', 'retry')
        delay = max(_backoff(job['attempts']), _retry_after(error),
                    _BLOCKED_MS if kind == 'blocked' else 0, _DISK_RETRY_MS if kind == 'disk' else 0)
        if kind == 'blocked' or _retry_after(error):
            self._pause(job['namespace'], error, now + delay)
        increment = kind not in ('disk', 'blocked', 'paused')
        state = 'waiting'
        if kind == 'unavailable':
            state = 'unavailable'
        elif increment and job['attempts'] + 1 >= self.config.max_attempts:
            state = 'failed'
        self.db.fail(job['id'], state=state, error=_message(error), next_at=now + delay, increment=increment)
        self.log.warning('download %s %s: %s', job['id'], state, _message(error))
