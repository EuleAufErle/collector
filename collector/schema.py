SCHEMA_VERSION = 8

INITIAL_SCHEMA = """
  CREATE TABLE scan_scopes (
    source_id TEXT NOT NULL,
    scope_key TEXT NOT NULL,
    source_type TEXT NOT NULL,
    namespace TEXT NOT NULL,
    cursor_json TEXT CHECK (cursor_json IS NULL OR json_valid(cursor_json)),
    enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
    next_at INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_success_at INTEGER,
    last_error TEXT,
    PRIMARY KEY (source_id, scope_key)
  ) STRICT;

  CREATE INDEX scan_scopes_due ON scan_scopes (next_at, source_id, scope_key)
    WHERE enabled = 1;

  CREATE TABLE namespace_pauses (
    namespace TEXT PRIMARY KEY,
    until_at INTEGER NOT NULL,
    error TEXT NOT NULL
  ) STRICT;

  CREATE TABLE media (
    id INTEGER PRIMARY KEY,
    blake3 TEXT NOT NULL UNIQUE CHECK (length(blake3) = 64),
    storage_key TEXT NOT NULL UNIQUE,
    size INTEGER NOT NULL CHECK (size >= 0),
    media_type TEXT NOT NULL,
    first_saved_at INTEGER NOT NULL
  ) STRICT;

  CREATE INDEX media_gallery ON media (first_saved_at, id);

  CREATE TABLE media_occurrences (
    id INTEGER PRIMARY KEY,
    namespace TEXT NOT NULL,
    external_key TEXT NOT NULL,
    source_type TEXT NOT NULL,
    source_id TEXT NOT NULL,
    locator_json TEXT NOT NULL CHECK (json_valid(locator_json)),
    source_created_at INTEGER,
    source_url TEXT,
    original_name TEXT,
    source_text TEXT,
    metadata_json TEXT NOT NULL CHECK (json_valid(metadata_json)),
    metadata_version INTEGER NOT NULL CHECK (metadata_version > 0),
    expected_size INTEGER CHECK (expected_size >= 0),
    expected_media_type TEXT,
    discovered_at INTEGER NOT NULL,
    media_id INTEGER REFERENCES media (id),
    linked_at INTEGER,
    UNIQUE (namespace, external_key)
  ) STRICT;

  CREATE INDEX media_occurrences_media ON media_occurrences (media_id);
  CREATE INDEX media_occurrences_source ON media_occurrences (source_type, source_created_at);

  CREATE TABLE download_jobs (
    id INTEGER PRIMARY KEY,
    occurrence_id INTEGER NOT NULL UNIQUE REFERENCES media_occurrences (id),
    state TEXT NOT NULL CHECK (state IN ('waiting', 'downloading', 'staged', 'done', 'failed', 'unavailable')),
    next_at INTEGER NOT NULL,
    queued_at INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error TEXT,
    staged_hash TEXT CHECK (length(staged_hash) = 64),
    staged_size INTEGER CHECK (staged_size >= 0),
    staged_media_type TEXT,
    staged_temp_name TEXT,
    CHECK (
      (state = 'staged' AND staged_hash IS NOT NULL AND staged_size IS NOT NULL
        AND staged_media_type IS NOT NULL AND staged_temp_name IS NOT NULL)
      OR
      (state <> 'staged' AND staged_hash IS NULL AND staged_size IS NULL
        AND staged_media_type IS NULL AND staged_temp_name IS NULL)
    )
  ) STRICT;

  CREATE INDEX download_jobs_due ON download_jobs (next_at, id) WHERE state = 'waiting';
  CREATE INDEX download_jobs_active ON download_jobs (state, queued_at)
    WHERE state IN ('waiting', 'downloading', 'staged');

  CREATE TABLE tag_sessions (
    id INTEGER PRIMARY KEY,
    media_id INTEGER NOT NULL REFERENCES media (id),
    created_at INTEGER NOT NULL
  ) STRICT;

  CREATE INDEX tag_sessions_media ON tag_sessions (media_id, id);

  CREATE TABLE tag_session_items (
    session_id INTEGER NOT NULL REFERENCES tag_sessions (id),
    tag TEXT NOT NULL CHECK (length(tag) > 0),
    PRIMARY KEY (session_id, tag)
  ) STRICT;

  CREATE INDEX tag_session_items_tag ON tag_session_items (tag, session_id);

  CREATE TABLE media_review (
    media_id INTEGER PRIMARY KEY REFERENCES media (id),
    is_relevant INTEGER NOT NULL CHECK (is_relevant IN (0, 1)),
    version INTEGER NOT NULL CHECK (version > 0),
    updated_at INTEGER NOT NULL
  ) STRICT;

  CREATE INDEX media_review_relevance ON media_review (is_relevant, media_id);

  CREATE TABLE media_review_history (
    media_id INTEGER NOT NULL REFERENCES media (id),
    version INTEGER NOT NULL CHECK (version > 0),
    is_relevant INTEGER NOT NULL CHECK (is_relevant IN (0, 1)),
    changed_at INTEGER NOT NULL,
    PRIMARY KEY (media_id, version)
  ) STRICT;
"""

RETENTION_SCHEMA = """
  CREATE TABLE retention_archives (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('building', 'ready', 'purging')),
    size INTEGER NOT NULL DEFAULT 0 CHECK (size >= 0),
    cleaned INTEGER NOT NULL DEFAULT 0 CHECK (cleaned IN (0, 1)),
    created_at INTEGER NOT NULL
  ) STRICT;

  ALTER TABLE media ADD COLUMN owner_source_id TEXT;
  ALTER TABLE media ADD COLUMN deletion_requested_at INTEGER;
  ALTER TABLE media ADD COLUMN retention_state TEXT NOT NULL DEFAULT 'original'
    CHECK (retention_state IN ('original', 'archived', 'deleted'));
  ALTER TABLE media ADD COLUMN retention_changed_at INTEGER;
  ALTER TABLE media ADD COLUMN archive_id INTEGER REFERENCES retention_archives (id);

  UPDATE media SET owner_source_id = (
    SELECT source_id FROM media_occurrences WHERE media_id = media.id
    ORDER BY linked_at IS NULL, linked_at, id LIMIT 1
  );

  CREATE INDEX media_retention_source ON media (owner_source_id, retention_state, first_saved_at, id);
  CREATE INDEX media_retention_archive ON media (archive_id) WHERE archive_id IS NOT NULL;
  CREATE INDEX retention_archives_source ON retention_archives (source_id, created_at, id);

  CREATE TABLE retention_sources (
    source_id TEXT PRIMARY KEY,
    originals_limit INTEGER NOT NULL,
    archive_limit INTEGER NOT NULL,
    batch_bytes INTEGER NOT NULL,
    paused_reason TEXT
  ) STRICT;
"""

RESTORATION_SCHEMA = """
  CREATE TABLE media_restores (
    media_id INTEGER PRIMARY KEY REFERENCES media (id),
    state TEXT NOT NULL CHECK (state IN ('pending', 'failed')),
    requested_at INTEGER NOT NULL,
    error TEXT
  ) STRICT;
  CREATE INDEX media_restores_pending ON media_restores (requested_at) WHERE state = 'pending';
"""

THREAD_QUEUE_SCHEMA = """
  CREATE TABLE thread_controls (
    namespace TEXT NOT NULL,
    board TEXT NOT NULL,
    thread_id INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('paused', 'canceling', 'purging', 'expired_pending', 'canceled', 'expired')),
    changed_at INTEGER NOT NULL,
    next_check_at INTEGER NOT NULL,
    PRIMARY KEY(namespace, board, thread_id)
  ) STRICT;
  CREATE INDEX media_occurrences_thread ON media_occurrences (
    namespace, json_extract(metadata_json, '$.board'), json_extract(metadata_json, '$.thread')
  );
"""

REVIEW_UNDO_SCHEMA = """
  CREATE TABLE review_with_undo (
    media_id INTEGER PRIMARY KEY REFERENCES media (id),
    is_relevant INTEGER CHECK (is_relevant IN (0, 1)),
    version INTEGER NOT NULL CHECK (version > 0),
    updated_at INTEGER NOT NULL
  ) STRICT;
  INSERT INTO review_with_undo SELECT media_id, is_relevant, version, updated_at FROM media_review;
  DROP TABLE media_review;
  ALTER TABLE review_with_undo RENAME TO media_review;
  CREATE INDEX media_review_relevance ON media_review (is_relevant, media_id);

  CREATE TABLE review_history_with_undo (
    media_id INTEGER NOT NULL REFERENCES media (id),
    version INTEGER NOT NULL CHECK (version > 0),
    is_relevant INTEGER CHECK (is_relevant IN (0, 1)),
    changed_at INTEGER NOT NULL,
    PRIMARY KEY (media_id, version)
  ) STRICT;
  INSERT INTO review_history_with_undo SELECT media_id, version, is_relevant, changed_at FROM media_review_history;
  DROP TABLE media_review_history;
  ALTER TABLE review_history_with_undo RENAME TO media_review_history;
"""

TELEGRAM_SCHEMA = """
  CREATE TABLE manual_threads (
    namespace TEXT NOT NULL,
    board TEXT NOT NULL,
    thread_id INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('active', 'removing', 'removed', 'gone')),
    generation INTEGER NOT NULL DEFAULT 1,
    next_at INTEGER NOT NULL,
    cursor_json TEXT CHECK (cursor_json IS NULL OR json_valid(cursor_json)),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    PRIMARY KEY (namespace, board, thread_id)
  ) STRICT;
  CREATE INDEX manual_threads_due ON manual_threads (next_at) WHERE state = 'active';
  CREATE TABLE collector_controls (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;
  CREATE TABLE source_cleanup (source_id TEXT PRIMARY KEY) STRICT;
"""

EXPORT_HISTORY_SCHEMA = """
  CREATE TABLE archive_inventory (
    archive_id INTEGER PRIMARY KEY,
    source_id TEXT NOT NULL,
    size INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    removed_at INTEGER,
    legacy INTEGER NOT NULL DEFAULT 0 CHECK (legacy IN (0, 1))
  ) STRICT;

  CREATE TABLE archive_inventory_items (
    archive_id INTEGER NOT NULL REFERENCES archive_inventory(archive_id),
    blake3 TEXT NOT NULL,
    media_id INTEGER REFERENCES media(id) ON DELETE SET NULL,
    last_rating INTEGER CHECK (last_rating IN (0, 1)),
    PRIMARY KEY (archive_id, blake3)
  ) STRICT;
  CREATE INDEX archive_inventory_media ON archive_inventory_items(media_id);

  INSERT INTO archive_inventory (archive_id, source_id, size, created_at, legacy)
  SELECT id, source_id, size, created_at, 1 FROM retention_archives WHERE state IN ('ready', 'purging');

  INSERT INTO archive_inventory_items (archive_id, blake3, media_id, last_rating)
  SELECT a.archive_id, m.blake3, m.id, r.is_relevant
  FROM archive_inventory a JOIN media m ON m.archive_id = a.archive_id
  LEFT JOIN media_review r ON r.media_id = m.id;

  CREATE TABLE export_runs (
    id TEXT PRIMARY KEY,
    destination TEXT NOT NULL CHECK (destination IN ('web', 'telegram', 'cold')),
    target TEXT NOT NULL,
    requested_at INTEGER NOT NULL,
    finished_at INTEGER,
    state TEXT NOT NULL CHECK (state IN ('preparing', 'completed', 'partial', 'failed'))
  ) STRICT;
  CREATE TABLE export_artifacts (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES export_runs(id),
    part INTEGER NOT NULL,
    filename TEXT NOT NULL,
    size INTEGER,
    blake3 TEXT,
    state TEXT NOT NULL CHECK (state IN ('prepared', 'delivered', 'failed', 'unconfirmed')),
    completed_at INTEGER,
    receipt_json TEXT CHECK (json_valid(receipt_json)),
    UNIQUE (run_id, part)
  ) STRICT;
  CREATE TABLE export_media (
    artifact_id TEXT NOT NULL REFERENCES export_artifacts(id),
    blake3 TEXT NOT NULL,
    media_id INTEGER REFERENCES media(id) ON DELETE SET NULL,
    includes_file INTEGER NOT NULL CHECK (includes_file IN (0, 1)),
    source_archive_id INTEGER,
    PRIMARY KEY (artifact_id, blake3)
  ) STRICT;
  CREATE INDEX export_media_hash ON export_media(blake3);
  CREATE INDEX export_media_media_id ON export_media(media_id);

  CREATE TABLE original_purge_items (
    batch_id TEXT NOT NULL,
    blake3 TEXT NOT NULL,
    media_id INTEGER REFERENCES media(id) ON DELETE SET NULL,
    review_version INTEGER NOT NULL,
    sources_json TEXT CHECK (json_valid(sources_json)),
    state TEXT NOT NULL CHECK (state IN ('queued', 'deleting', 'deleted', 'skipped')),
    next_at INTEGER NOT NULL,
    size INTEGER NOT NULL,
    PRIMARY KEY (batch_id, blake3)
  ) STRICT;
  CREATE INDEX original_purge_due ON original_purge_items(next_at) WHERE state IN ('queued', 'deleting');
  CREATE UNIQUE INDEX original_purge_active ON original_purge_items(media_id) WHERE state IN ('queued', 'deleting');
"""

SOURCE_START_SCHEMA = """
  ALTER TABLE scan_scopes ADD COLUMN start_at_ms INTEGER;
"""
