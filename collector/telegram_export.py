import asyncio
import logging
from collections import deque
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
from zipfile import BadZipFile

from .exporting import add_artifact, build_zip, finish_artifact, finish_export, records_for, start_export
from .storage import _file_io


log = logging.getLogger(__name__)
DOCUMENT_LIMIT = 49_000_000


def _groups(connection, ids):
    batch, total = [], 0
    for media_id in ids:
        row = connection.execute("SELECT size, retention_state FROM media WHERE id = ?", (media_id,)).fetchone()
        size = row['size'] if row and row['retention_state'] != 'deleted' else 0
        if batch and (total + size > DOCUMENT_LIMIT - 1_000_000 or len(batch) >= 100):
            yield batch
            batch, total = [], 0
        batch.append(media_id)
        total += size
    if batch:
        yield batch


async def send_export(bot, ids):
    db = bot.db
    with db._transaction():
        run = start_export(db._db, 'telegram', bot.settings.owner_user_id)
    delivered = files = metadata_only = oversized = failed = 0
    interrupted = False
    try:
        with TemporaryDirectory(prefix='collector-telegram-export-') as temporary:
            path = Path(temporary) / 'part.zip'
            batches = deque(_groups(db._db, ids))
            part = 0
            while batches and bot.current():
                batch = batches.popleft()
                with db._db:
                    db._db.execute('BEGIN')
                    rows = [row for row in records_for(db._db, batch) if row['is_relevant'] is True]
                if not rows:
                    failed += len(batch)
                    continue
                artifact = uuid4().hex
                try:
                    size, digest, members = await _file_io(
                        build_zip, bot.directory, path, run, artifact, part + 1, rows, bot.current,
                    )
                except (OSError, RuntimeError, BadZipFile):
                    if len(batch) > 1:
                        middle = len(batch) // 2
                        batches.extendleft((batch[middle:], batch[:middle]))
                    else:
                        failed += 1
                        log.warning('telegram_export_file_unavailable export=%s media=%s', run['id'], batch[0])
                    continue
                if size > DOCUMENT_LIMIT and len(batch) > 1:
                    middle = len(batch) // 2
                    batches.extendleft((batch[middle:], batch[:middle]))
                    continue
                part += 1
                filename = f"collector-{run['id']}-{part:03d}.zip"
                with db._transaction():
                    add_artifact(db._db, run, artifact, part, filename, size, digest, members)
                if size > DOCUMENT_LIMIT:
                    oversized += len(batch)
                    with db._transaction():
                        finish_artifact(db._db, artifact, 'failed', {'reason': 'telegram_size_limit'})
                    continue
                try:
                    if part > 1:
                        await asyncio.sleep(1)
                    receipt = await bot.send_export_document(path, filename, run['id'], part)
                finally:
                    path.unlink(missing_ok=True)
                if not bot.current():
                    break
                with db._transaction():
                    finish_artifact(db._db, artifact, 'delivered' if receipt else 'unconfirmed', receipt)
                if receipt:
                    delivered += 1
                    count = sum(bool(name) for _, name in members)
                    files += count
                    metadata_only += len(members) - count
                    failed += len(batch) - len(rows)
                else:
                    failed += len(batch)
    except BaseException:
        interrupted = True
        raise
    finally:
        if bot.current():
            with db._transaction():
                if interrupted:
                    db._db.execute("""
                        UPDATE export_artifacts SET state = 'unconfirmed'
                        WHERE run_id = ? AND state = 'prepared'
                    """, (run['id'],))
                state = 'completed' if files == len(ids) else 'partial' if delivered else 'failed'
                finish_export(db._db, run['id'], state)
    if bot.current():
        summary = (f"Выгрузка {run['id']}\nZIP в чате: {delivered}. Файлы: {files} из {len(ids)}."
                   f"\nТолько метаданные: {metadata_only}. Не подтверждено: {failed}.")
        if oversized:
            summary += f'\nПревысили лимит Telegram: {oversized}. Их можно выгрузить через веб.'
        await bot.tell(summary)
