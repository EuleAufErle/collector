import asyncio
import logging
import random

from .adapters.fourchan import Imageboard
from .config import Config
from .db import CollectorDB
from .retention import Retention, _remove_paths, original_path
from .source import SourceError, now_ms
from .storage import LocalStorage
from .thread_queue import CHECK_INTERVAL_MS, thread_key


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
    def __init__(self, db: CollectorDB, storage: LocalStorage, config: Config, *, tick_s: float = 1):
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

    async def run(self) -> None:
        self.db.sync_scopes(self.config.scopes, now_ms())
        self.db.reset_interrupted()
        await self.storage.cleanup(job['stage']['temp_name'] for job in self.db.get_staged())
        await self.retention.initialize()
        await self.retention.restore_pending()
        for source_id in self.config.sources:
            await self.retention.maintain(source_id)
        self._paused = {row['namespace']: row['until'] for row in self.db.get_namespace_pauses(now_ms())}
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(self._scan_loop())
            tasks.create_task(self._download_loop())
            tasks.create_task(self._retention_loop())
            tasks.create_task(self._thread_monitor())

    async def _thread_monitor(self):
        while True:
            for row in self.db.threads.due_probes(now_ms()):
                namespace, board, thread_id = thread_key(row)
                adapter = next((source.adapter for source in self.config.sources.values()
                                if isinstance(source.adapter, Imageboard) and source.adapter.namespace == namespace
                                and board in source.adapter.scopes), None)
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
                await self.retention.recover()
                await self.retention.restore_pending()
                for source_id in self.config.sources:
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
            disk_low = await self.storage.free_bytes() <= self.config.min_free_bytes
            if disk_low != self._disk_low:
                self._disk_low = disk_low
                self.log.log(logging.WARNING if disk_low else logging.INFO,
                             'disk_reserve_%s reserve_bytes=%s',
                             'reached' if disk_low else 'restored', self.config.min_free_bytes)
            if pending is not None and pending[0]['source_id'] in self.retention.paused:
                pending = None
            if self.db.pending_count(self.retention.paused) >= self.config.queue_limit or disk_low:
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
                        options['excluded_threads'] = self.db.threads.excluded(scope['namespace'], scope['scope_key'])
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
                for job_id, (task, key) in workers.items():
                    if not task.cancelling() and job_id in self._fetching and self.db.threads.state(key):
                        task.cancel()
                await self._clean_threads({key for _, key in workers.values()})
                now = now_ms()
                capacity = self.config.download_concurrency - len(workers)
                staged = (job for job in self.db.get_staged(include_blocked=False)
                          if job['id'] not in workers and self._staged_retry_at.get(job['id'], 0) <= now)
                for job in staged:
                    if capacity == 0:
                        break
                    workers[job['id']] = (tasks.create_task(self._finish_staged(job)), thread_key(job))
                    capacity -= 1

                if capacity > 0 and await self.storage.free_bytes() > self.config.min_free_bytes:
                    now = now_ms()
                    source_ids = [source_id for source_id, source in self.config.sources.items()
                                  if self._paused.get(source.adapter.namespace, 0) <= now
                                  and source_id not in self.retention.paused]
                    for job in self.db.get_pending(now, source_ids, capacity):
                        workers[job['id']] = (tasks.create_task(self._download(job)), thread_key(job))
                await asyncio.sleep(self.tick_s)

    async def _download(self, job: dict) -> None:
        adapter = self.config.sources[job['source_id']].adapter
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
            if self.db.threads.state(thread_key(job)):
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

    def _commit_thread_cleanup(self, control, rows):
        key = thread_key(control)
        directory = self.storage.media_dir.parent
        connection = self.db._db
        with self.db._transaction():
            if self.db.threads.state(key) != control['state']:
                return
            originals = {row['media_id']: row for row in rows if row['media_id'] is not None}
            hashes = {row['staged_hash'] for row in rows if row['staged_hash']}
            self.db.threads.forget(rows)
            for media_id, row in originals.items():
                if connection.execute("SELECT 1 FROM media_occurrences WHERE media_id = ?", (media_id,)).fetchone():
                    continue
                digest = row['blake3']
                preview = directory / 'web-previews' / 'v1' / digest[:2] / f'{digest}.webp'
                paths = [original_path(directory, row)]
                if preview.resolve() == preview:
                    paths.append(preview)
                _remove_paths(paths)
                self.db.threads.forget_media(media_id)
            for digest in hashes:
                referenced = connection.execute("""
                    SELECT 1 FROM media WHERE blake3 = ?
                    UNION ALL SELECT 1 FROM download_jobs WHERE staged_hash = ? LIMIT 1
                """, (digest, digest)).fetchone()
                if not referenced:
                    _remove_paths([original_path(directory, {'blake3': digest,
                                                            'storage_key': f'blake3/{digest[:2]}/{digest}'})])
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
        policy = self.config.sources.get(source_id)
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
        if self.db.threads.state(thread_key(job)):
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
