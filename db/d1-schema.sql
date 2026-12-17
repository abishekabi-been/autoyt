-- Cloudflare D1 (SQLite) Schema for AutoShorts
-- Production-ready serverless schema for Cloudflare D1 deployment

-- 1. Monitored Instagram Profiles (No OAuth, manual public URLs)
CREATE TABLE IF NOT EXISTS monitored_profiles (
    id TEXT PRIMARY KEY,
    profile_url TEXT NOT NULL UNIQUE,
    username TEXT NOT NULL,
    display_name TEXT,
    avatar_url TEXT,
    status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'PAUSED', 'RESTRICTED', 'NOT_FOUND', 'ERROR')),
    status_reason TEXT,
    account_privacy TEXT NOT NULL DEFAULT 'UNKNOWN',
    provider_access_status TEXT NOT NULL DEFAULT 'ACCESSIBLE',
    privacy_source TEXT,
    last_attempted_check_at TEXT,
    last_successful_check_at TEXT,
    current_provider TEXT,
    last_provider_error TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    next_retry_at TEXT,
    linked_instagram_source_id TEXT,
    is_active_source INTEGER NOT NULL DEFAULT 0,
    last_checked_at TEXT,
    reels_detected_count INTEGER DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_monitored_profiles_active ON monitored_profiles(is_active_source);
CREATE INDEX IF NOT EXISTS idx_monitored_profiles_status ON monitored_profiles(status);
CREATE INDEX IF NOT EXISTS idx_monitored_profiles_next_retry ON monitored_profiles(next_retry_at);
CREATE INDEX IF NOT EXISTS idx_monitored_profiles_linked_source ON monitored_profiles(linked_instagram_source_id);

-- 2. Automation Settings (Schedule, Locks, Visibility)
CREATE TABLE IF NOT EXISTS automation_settings (
    id TEXT PRIMARY KEY,
    is_enabled INTEGER NOT NULL DEFAULT 1,
    active_profile_id TEXT REFERENCES monitored_profiles(id) ON DELETE SET NULL,
    polling_interval_minutes INTEGER NOT NULL DEFAULT 30,
    last_successful_check TEXT,
    is_running INTEGER NOT NULL DEFAULT 0,
    lock_acquired_at TEXT,
    max_uploads_per_day INTEGER NOT NULL DEFAULT 2,
    default_visibility TEXT NOT NULL DEFAULT 'private' CHECK (default_visibility IN ('public', 'unlisted', 'private')),
    publishing_paused INTEGER NOT NULL DEFAULT 0,
    drive_folder_id TEXT NOT NULL DEFAULT 'root',
    drive_folder_name TEXT NOT NULL DEFAULT 'Instagram Reels Backup',
    manual_publish_enabled INTEGER NOT NULL DEFAULT 0,
    manual_publish_updated_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- 3. Reels Metadata & Deduplication Store
CREATE TABLE IF NOT EXISTS reels (
    id TEXT PRIMARY KEY,
    profile_id TEXT REFERENCES monitored_profiles(id) ON DELETE SET NULL,
    reel_id TEXT NOT NULL UNIQUE, -- Composite or canonical Instagram Media ID for deduplication
    caption TEXT,
    permalink TEXT NOT NULL,
    media_url TEXT,
    thumbnail_url TEXT,
    duration_seconds REAL,
    published_at TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_reels_profile_id ON reels(profile_id);
CREATE INDEX IF NOT EXISTS idx_reels_published_at ON reels(published_at DESC);
CREATE INDEX IF NOT EXISTS idx_reels_reel_id ON reels(reel_id);

-- 4. Upload Pipeline Jobs (Tracks Reels -> Google Drive -> YouTube Shorts)
CREATE TABLE IF NOT EXISTS upload_jobs (
    id TEXT PRIMARY KEY,
    reel_id TEXT NOT NULL,
    profile_id TEXT REFERENCES monitored_profiles(id) ON DELETE SET NULL,
    account_username TEXT NOT NULL,
    caption TEXT,
    thumbnail_url TEXT,
    original_reel_url TEXT NOT NULL,
    shortcode TEXT,
    media_source_type TEXT DEFAULT 'PUBLIC_PROBE',
    rights_confirmed INTEGER NOT NULL DEFAULT 0,
    rights_status TEXT NOT NULL DEFAULT 'PENDING_RIGHTS_REVIEW',
    rights_decided_at TEXT,
    rights_operator_identity TEXT,
    rights_evidence TEXT,
    source_authorization_id TEXT,
    drive_file_id TEXT,
    drive_file_url TEXT,
    drive_md5_checksum TEXT,
    youtube_video_id TEXT,
    youtube_video_url TEXT,
    encrypted_youtube_upload_session_uri TEXT,
    resolved_provider TEXT,
    media_duration_seconds REAL,
    media_size_bytes INTEGER,
    youtube_privacy_status TEXT,
    stage_retries_json TEXT,
    youtube_title TEXT,
    youtube_description TEXT,
    youtube_tags_json TEXT,
    original_caption TEXT,
    ai_youtube_title TEXT,
    ai_youtube_description TEXT,
    ai_hashtags_json TEXT,
    ai_keywords_json TEXT,
    ai_youtube_category TEXT,
    ai_youtube_category_id TEXT,
    ai_model TEXT,
    ai_generated_at TEXT,
    ai_generation_status TEXT,
    ai_originality_status TEXT,
    ai_originality_reason TEXT,
    ai_similarity_score REAL,
    publishing_mode TEXT,
    bulk_batch_id TEXT,
    bulk_item_id TEXT,
    status TEXT NOT NULL DEFAULT 'RECEIVED' CHECK (status IN (
        'SUBMITTED', 'RIGHTS_VALIDATED', 'WAITING_FOR_AUTHORIZATION',
        'MEDIA_RETRIEVED', 'DRIVE_ARCHIVED', 'METADATA_VALIDATED',
        'QUEUED_FOR_UPLOAD', 'UPLOADING', 'YOUTUBE_PROCESSING', 'COMPLETED',
        'FAILED_RETRYING', 'PERMANENTLY_FAILED',
        'RECEIVED', 'VALIDATING_URL', 'CHECKING_RIGHTS_POLICY', 'RESOLVING_CREATOR',
        'RESOLVING_MEDIA', 'VALIDATING_MEDIA', 'MEDIA_AVAILABLE',
        'ARCHIVING_TO_DRIVE', 'VERIFYING_DRIVE_ARCHIVE', 'STORED_IN_DRIVE',
        'PREPARING_YOUTUBE_METADATA', 'UPLOADING_TO_YOUTUBE',
        'VERIFYING_YOUTUBE_PUBLICATION', 'FAILED',
        'AMBIGUOUS_UPLOAD', 'WAITING_FOR_AUTHORIZED_MEDIA',
        -- Legacy status aliases
        'VALIDATING', 'VERIFYING_UPLOAD',
        'DETECTED', 'DOWNLOADING', 'STORED_DRIVE', 'RETRYING'
    )),
    error_details TEXT,
    retry_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    next_retry_at TEXT,
    last_error_code TEXT,
    last_error_message TEXT,
    permanent_failure_reason TEXT,
    auto_recovered INTEGER NOT NULL DEFAULT 0,
    processing_lease_token TEXT,
    processing_lease_expires_at INTEGER,
    detected_at TEXT NOT NULL,
    completed_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_upload_jobs_status ON upload_jobs(status);
CREATE INDEX IF NOT EXISTS idx_upload_jobs_profile ON upload_jobs(profile_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_upload_jobs_unique_shortcode ON upload_jobs(shortcode) WHERE shortcode IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_upload_jobs_unique_reel_id ON upload_jobs(reel_id);
CREATE INDEX IF NOT EXISTS idx_upload_jobs_next_retry ON upload_jobs(status, next_retry_at);
CREATE INDEX IF NOT EXISTS idx_upload_jobs_drive_file_id ON upload_jobs(drive_file_id) WHERE drive_file_id IS NOT NULL AND TRIM(drive_file_id) != '';
CREATE INDEX IF NOT EXISTS idx_upload_jobs_drive_md5 ON upload_jobs(drive_md5_checksum) WHERE drive_md5_checksum IS NOT NULL AND TRIM(drive_md5_checksum) != '';

-- 5. Chronological Activity Logs
CREATE TABLE IF NOT EXISTS activity_logs (
    id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    message TEXT NOT NULL,
    account_username TEXT,
    details TEXT, -- JSON string
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_activity_logs_created ON activity_logs(created_at DESC);

-- 6. Integrations Configuration
CREATE TABLE IF NOT EXISTS integrations_config (
    service_name TEXT PRIMARY KEY,
    is_connected INTEGER NOT NULL DEFAULT 0,
    config_data TEXT NOT NULL DEFAULT '{}',
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- 7. Stored Google OAuth Credentials (AES-256-GCM Encrypted at Rest)
CREATE TABLE IF NOT EXISTS google_credentials (
    id TEXT PRIMARY KEY DEFAULT 'default',
    encrypted_access_token TEXT NOT NULL,
    encrypted_refresh_token TEXT,
    expires_at INTEGER NOT NULL,
    email TEXT NOT NULL,
    channel_id TEXT,
    channel_title TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- 7b. Dedicated Service Credentials for Google Drive & YouTube (Phase 9.7 Separation)
CREATE TABLE IF NOT EXISTS google_service_credentials (
    service TEXT PRIMARY KEY CHECK (service IN ('drive', 'youtube')),
    encrypted_access_token TEXT NOT NULL,
    encrypted_refresh_token TEXT,
    expires_at INTEGER NOT NULL,
    email TEXT NOT NULL,
    channel_id TEXT,
    channel_title TEXT,
    scope TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_google_service_credentials_expires ON google_service_credentials(expires_at);

-- 8. Ephemeral OAuth States (CSRF State Token Validation & Replay Defense)
CREATE TABLE IF NOT EXISTS oauth_states (
    state TEXT PRIMARY KEY,
    provider TEXT NOT NULL DEFAULT 'google',
    redirect_uri TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    expires_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_oauth_states_expires ON oauth_states(expires_at);

-- 9. Standing Operator Content-Rights Declarations (Phase 11.0)
CREATE TABLE IF NOT EXISTS operator_rights_declarations (
    id TEXT PRIMARY KEY,
    operator_identity TEXT NOT NULL,
    policy_version TEXT NOT NULL DEFAULT '1.0.0',
    status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'REVOKED')),
    declaration_text TEXT NOT NULL,
    declared_at TEXT NOT NULL,
    revoked_at TEXT,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- 10. Bulk Reel URL Batches & Sequential Processing Queue (Bulk Queue Feature)
CREATE TABLE IF NOT EXISTS bulk_batches (
    id TEXT PRIMARY KEY,
    name TEXT,
    total_count INTEGER NOT NULL DEFAULT 0,
    valid_count INTEGER NOT NULL DEFAULT 0,
    invalid_count INTEGER NOT NULL DEFAULT 0,
    pending_count INTEGER NOT NULL DEFAULT 0,
    processing_count INTEGER NOT NULL DEFAULT 0,
    completed_count INTEGER NOT NULL DEFAULT 0,
    failed_count INTEGER NOT NULL DEFAULT 0,
    skipped_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PROCESSING', 'PAUSED', 'COMPLETED', 'FAILED', 'CANCELLED')),
    is_paused INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_bulk_batches_status ON bulk_batches(status);
CREATE INDEX IF NOT EXISTS idx_bulk_batches_created_at ON bulk_batches(created_at DESC);

CREATE TABLE IF NOT EXISTS bulk_queue_items (
    id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES bulk_batches(id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    original_url TEXT NOT NULL,
    shortcode TEXT NOT NULL,
    job_id TEXT REFERENCES upload_jobs(id) ON DELETE SET NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PROCESSING', 'COMPLETED', 'FAILED', 'SKIPPED')),
    lease_token TEXT,
    lease_expires_at INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    rights_confirmed INTEGER NOT NULL DEFAULT 0,
    rights_status TEXT NOT NULL DEFAULT 'PENDING_RIGHTS_REVIEW',
    rights_decided_at TEXT,
    rights_operator_identity TEXT,
    rights_evidence TEXT,
    error_details TEXT,
    result_summary TEXT,
    started_at TEXT,
    completed_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_bulk_queue_items_batch_pos ON bulk_queue_items(batch_id, position ASC);
CREATE INDEX IF NOT EXISTS idx_bulk_queue_items_status ON bulk_queue_items(status);
CREATE INDEX IF NOT EXISTS idx_bulk_queue_items_shortcode ON bulk_queue_items(shortcode);
CREATE INDEX IF NOT EXISTS idx_bulk_queue_items_job_id ON bulk_queue_items(job_id);

-- Initial default records for serverless cold-start
INSERT OR IGNORE INTO automation_settings (
    id, is_enabled, polling_interval_minutes, max_uploads_per_day,
    default_visibility, drive_folder_id, drive_folder_name
) VALUES (
    'default', 1, 30, 2, 'public', 'root', 'Instagram Reels Backup'
);

INSERT OR IGNORE INTO integrations_config (service_name, is_connected, config_data)
VALUES
    ('google_drive', 0, '{"connected":false,"email":"Not connected","target_folder":"Instagram Reels Backup"}'),
    ('youtube', 0, '{"connected":false,"channel_title":"Not connected","channel_id":"None"}'),
    ('meta', 0, '{"connected":false,"app_id":"None (Public URL Mode)","has_secret":false}');

-- ============================================================================
-- 10. Persistent Instagram Profile-to-YouTube Shorts Backfill Engine (Migration 0007)
-- ============================================================================

CREATE TABLE IF NOT EXISTS ig_backfill_profiles (
    id TEXT PRIMARY KEY,
    profile_url TEXT NOT NULL UNIQUE,
    username TEXT NOT NULL,
    display_name TEXT,
    avatar_url TEXT,
    authorization_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (authorization_status IN ('AUTHORIZED', 'PENDING', 'BLOCKED')),
    authorization_text TEXT,
    authorized_by TEXT,
    authorized_at TEXT,
    discovery_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (discovery_status IN ('PENDING', 'IN_PROGRESS', 'DISCOVERED', 'LOGIN_GATED', 'RATE_LIMITED', 'FAILED')),
    discovery_provider TEXT,
    is_active INTEGER NOT NULL DEFAULT 1,
    is_paused INTEGER NOT NULL DEFAULT 0,
    total_reels_discovered INTEGER NOT NULL DEFAULT 0,
    last_discovered_at TEXT,
    last_error TEXT,
    selected_source TEXT,
    source_diagnostics TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_ig_backfill_profiles_username ON ig_backfill_profiles(username);
CREATE INDEX IF NOT EXISTS idx_ig_backfill_profiles_status ON ig_backfill_profiles(discovery_status);

CREATE TABLE IF NOT EXISTS ig_backfill_reels (
    id TEXT PRIMARY KEY,
    profile_id TEXT NOT NULL REFERENCES ig_backfill_profiles(id) ON DELETE CASCADE,
    shortcode TEXT NOT NULL,
    canonical_url TEXT NOT NULL,
    caption TEXT,
    published_at INTEGER NOT NULL,
    published_at_iso TEXT,
    thumbnail_url TEXT,
    duration_seconds REAL,
    discovery_provider TEXT NOT NULL,
    queue_type TEXT NOT NULL DEFAULT 'HISTORICAL' CHECK (queue_type IN ('HISTORICAL', 'NEW_ARRIVAL', 'RETRY')),
    historical_position INTEGER,
    processing_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (processing_status IN ('PENDING', 'PROCESSING', 'COMPLETED', 'FAILED', 'SKIPPED', 'QUOTA_EXHAUSTED', 'BLOCKED')),
    authorization_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (authorization_status IN ('AUTHORIZED', 'PENDING', 'BLOCKED')),
    retry_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    youtube_video_id TEXT,
    youtube_video_url TEXT,
    youtube_privacy_status TEXT DEFAULT 'public',
    drive_file_id TEXT,
    drive_file_url TEXT,
    media_source_url TEXT,
    source_type TEXT DEFAULT 'UNKNOWN',
    provenance_kind TEXT DEFAULT 'UNKNOWN',
    sha256_checksum TEXT,
    last_error TEXT,
    lease_token TEXT,
    lease_expires_at INTEGER,
    processed_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (profile_id, shortcode)
);

CREATE INDEX IF NOT EXISTS idx_ig_backfill_reels_profile_pos ON ig_backfill_reels(profile_id, queue_type, historical_position ASC);
CREATE INDEX IF NOT EXISTS idx_ig_backfill_reels_status ON ig_backfill_reels(processing_status);
CREATE INDEX IF NOT EXISTS idx_ig_backfill_reels_published_at ON ig_backfill_reels(published_at DESC);
CREATE INDEX IF NOT EXISTS idx_ig_backfill_reels_shortcode ON ig_backfill_reels(shortcode);

CREATE TABLE IF NOT EXISTS ig_backfill_checkpoints (
    profile_id TEXT PRIMARY KEY REFERENCES ig_backfill_profiles(id) ON DELETE CASCADE,
    last_completed_position INTEGER NOT NULL DEFAULT 0,
    current_processing_reel_id TEXT REFERENCES ig_backfill_reels(id),
    total_inventory_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'IDLE' CHECK (status IN ('IDLE', 'PROCESSING', 'PAUSED', 'COMPLETED', 'ERROR')),
    last_successful_upload_at TEXT,
    next_scheduled_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS ig_backfill_daily_usage (
    id TEXT PRIMARY KEY,
    profile_id TEXT NOT NULL REFERENCES ig_backfill_profiles(id) ON DELETE CASCADE,
    usage_date TEXT NOT NULL,
    upload_count INTEGER NOT NULL DEFAULT 0,
    max_daily_limit INTEGER NOT NULL DEFAULT 2,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (profile_id, usage_date)
);

CREATE INDEX IF NOT EXISTS idx_ig_backfill_daily_usage_lookup ON ig_backfill_daily_usage(profile_id, usage_date);

CREATE TABLE IF NOT EXISTS ig_backfill_runs (
    id TEXT PRIMARY KEY,
    profile_id TEXT NOT NULL REFERENCES ig_backfill_profiles(id) ON DELETE CASCADE,
    run_date TEXT NOT NULL,
    start_position INTEGER,
    end_position INTEGER,
    items_attempted INTEGER NOT NULL DEFAULT 0,
    items_succeeded INTEGER NOT NULL DEFAULT 0,
    items_failed INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'RUNNING' CHECK (status IN ('RUNNING', 'COMPLETED', 'PAUSED_QUOTA', 'FAILED')),
    error_details TEXT,
    started_at TEXT NOT NULL DEFAULT (datetime('now')),
    finished_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_ig_backfill_runs_profile ON ig_backfill_runs(profile_id, created_at DESC);

CREATE TABLE IF NOT EXISTS ig_backfill_upload_attempts (
    id TEXT PRIMARY KEY,
    reel_id TEXT NOT NULL REFERENCES ig_backfill_reels(id) ON DELETE CASCADE,
    profile_id TEXT NOT NULL REFERENCES ig_backfill_profiles(id) ON DELETE CASCADE,
    attempt_number INTEGER NOT NULL,
    attempted_at TEXT NOT NULL DEFAULT (datetime('now')),
    outcome TEXT NOT NULL CHECK (outcome IN ('SUCCESS', 'FAILED', 'UNCERTAIN_RECONCILED', 'ABORTED')),
    youtube_video_id TEXT,
    youtube_status_code INTEGER,
    error_message TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_ig_backfill_attempts_reel ON ig_backfill_upload_attempts(reel_id, attempt_number);

CREATE TABLE IF NOT EXISTS ig_backfill_provider_health (
    provider_name TEXT PRIMARY KEY,
    status TEXT NOT NULL DEFAULT 'HEALTHY' CHECK (status IN ('HEALTHY', 'DEGRADED', 'DOWN', 'UNCONFIGURED')),
    last_checked_at TEXT NOT NULL DEFAULT (datetime('now')),
    last_error TEXT,
    total_calls INTEGER NOT NULL DEFAULT 0,
    failed_calls INTEGER NOT NULL DEFAULT 0,
    success_rate_percent REAL NOT NULL DEFAULT 100.0,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

INSERT OR IGNORE INTO ig_backfill_provider_health (provider_name, status, last_error)
VALUES
    ('PUBLIC_WEB', 'HEALTHY', NULL),
    ('REMOTE_RESOLVER', 'UNCONFIGURED', 'BACKFILL_RESOLVER_SERVICE_URL not configured'),
    ('DIRECT_MANIFEST', 'HEALTHY', NULL);



-- 8. Persistent Upload Receipt Replay Defense & Atomic Consumption
CREATE TABLE IF NOT EXISTS ig_backfill_consumed_receipts (
    receipt_id TEXT NOT NULL PRIMARY KEY,
    receipt_type TEXT NOT NULL DEFAULT 'PRODUCTION_VERIFIED' CHECK (receipt_type IN ('PRODUCTION_VERIFIED', 'SIMULATION_TEST')),
    profile_id TEXT NOT NULL REFERENCES ig_backfill_profiles(id) ON DELETE CASCADE,
    reel_id TEXT NOT NULL REFERENCES ig_backfill_reels(id) ON DELETE CASCADE,
    shortcode TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    youtube_video_id TEXT NOT NULL,
    youtube_video_url TEXT NOT NULL,
    privacy_status TEXT NOT NULL CHECK (privacy_status = 'private'),
    attempt_tag TEXT NOT NULL,
    verified_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    signature TEXT NOT NULL,
    consumed_at TEXT NOT NULL DEFAULT (datetime('now')),
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (reel_id, attempt_id)
);

CREATE INDEX IF NOT EXISTS idx_ig_backfill_consumed_receipts_profile ON ig_backfill_consumed_receipts(profile_id);
CREATE INDEX IF NOT EXISTS idx_ig_backfill_consumed_receipts_reel ON ig_backfill_consumed_receipts(reel_id);
CREATE INDEX IF NOT EXISTS idx_ig_backfill_consumed_receipts_video ON ig_backfill_consumed_receipts(youtube_video_id);
CREATE INDEX IF NOT EXISTS idx_ig_backfill_consumed_receipts_expires_at ON ig_backfill_consumed_receipts(expires_at);

-- Compatibility schema for existing staging database
CREATE TABLE IF NOT EXISTS ig_backfill_upload_receipts (
    receipt_id TEXT NOT NULL PRIMARY KEY,
    receipt_type TEXT NOT NULL DEFAULT 'PRODUCTION_VERIFIED' CHECK (receipt_type IN ('PRODUCTION_VERIFIED', 'SIMULATION_TEST')),
    profile_id TEXT NOT NULL REFERENCES ig_backfill_profiles(id) ON DELETE CASCADE,
    reel_id TEXT NOT NULL REFERENCES ig_backfill_reels(id) ON DELETE CASCADE,
    shortcode TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    youtube_video_id TEXT NOT NULL,
    youtube_video_url TEXT NOT NULL,
    privacy_status TEXT NOT NULL CHECK (privacy_status = 'private'),
    attempt_tag TEXT NOT NULL,
    verified_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    signature TEXT NOT NULL,
    consumed_at TEXT NOT NULL DEFAULT (datetime('now')),
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (reel_id, attempt_id)
);

CREATE INDEX IF NOT EXISTS idx_ig_backfill_receipts_profile ON ig_backfill_upload_receipts(profile_id);
CREATE INDEX IF NOT EXISTS idx_ig_backfill_receipts_reel ON ig_backfill_upload_receipts(reel_id);
CREATE INDEX IF NOT EXISTS idx_ig_backfill_receipts_video ON ig_backfill_upload_receipts(youtube_video_id);
CREATE INDEX IF NOT EXISTS idx_ig_backfill_receipts_expires_at ON ig_backfill_upload_receipts(expires_at);

-- 9. Transaction Rollback & State Validation Triggers
CREATE TRIGGER IF NOT EXISTS trg_validate_receipt_consumption
BEFORE INSERT ON ig_backfill_consumed_receipts
FOR EACH ROW
BEGIN
  -- Matching reel must exist
  SELECT CASE
    WHEN NOT EXISTS (SELECT 1 FROM ig_backfill_reels WHERE id = NEW.reel_id)
    THEN RAISE(ABORT, '[STATE_ERROR] Matching reel does not exist.')
    WHEN EXISTS (SELECT 1 FROM ig_backfill_reels WHERE id = NEW.reel_id AND processing_status = 'COMPLETED')
    THEN RAISE(ABORT, '[STATE_ERROR] Reel is already COMPLETED. Duplicate confirmation rejected.')
    WHEN EXISTS (SELECT 1 FROM ig_backfill_reels WHERE id = NEW.reel_id AND processing_status NOT IN ('PENDING', 'PROCESSING', 'CLAIMED', 'DOWNLOADING', 'ARCHIVED', 'UPLOADING'))
    THEN RAISE(ABORT, '[STATE_ERROR] Reel is in an invalid processing state.')
  END;

  -- Expected queue position (historical queue must advance sequentially by 1)
  SELECT CASE
    WHEN EXISTS (
      SELECT 1 FROM ig_backfill_reels r
      LEFT JOIN ig_backfill_checkpoints c ON c.profile_id = r.profile_id
      WHERE r.id = NEW.reel_id
        AND r.queue_type = 'HISTORICAL'
        AND r.historical_position IS NOT NULL
        AND (c.profile_id IS NULL OR r.historical_position != (COALESCE(c.last_completed_position, 0) + 1))
    )
    THEN RAISE(ABORT, '[STATE_ERROR] Out-of-order queue progression. Reel position does not match expected checkpoint position.')
  END;
END;

CREATE TRIGGER IF NOT EXISTS trg_validate_reel_completion
BEFORE UPDATE OF processing_status ON ig_backfill_reels
FOR EACH ROW
WHEN NEW.processing_status = 'COMPLETED' AND OLD.processing_status != 'COMPLETED'
BEGIN
  SELECT CASE
    WHEN NEW.queue_type = 'HISTORICAL'
      AND NEW.historical_position IS NOT NULL
      AND EXISTS (
        SELECT 1 FROM ig_backfill_checkpoints c
        WHERE c.profile_id = NEW.profile_id
          AND NEW.historical_position != (COALESCE(c.last_completed_position, 0) + 1)
      )
    THEN RAISE(ABORT, '[STATE_ERROR] Reel completion out of order: historical_position does not match expected checkpoint position.')
  END;
END;

CREATE TRIGGER IF NOT EXISTS trg_validate_checkpoint_advancement
BEFORE UPDATE OF last_completed_position ON ig_backfill_checkpoints
FOR EACH ROW
WHEN NEW.last_completed_position > OLD.last_completed_position
BEGIN
  SELECT CASE
    WHEN NOT EXISTS (
      SELECT 1 FROM ig_backfill_reels
      WHERE profile_id = NEW.profile_id
        AND historical_position = NEW.last_completed_position
        AND processing_status = 'COMPLETED'
    )
    THEN RAISE(ABORT, '[STATE_ERROR] Checkpoint advancement blocked: Target reel is not marked COMPLETED.')
  END;
END;

CREATE TRIGGER IF NOT EXISTS trg_validate_upload_attempt_success
BEFORE INSERT ON ig_backfill_upload_attempts
FOR EACH ROW
WHEN NEW.outcome = 'SUCCESS'
BEGIN
  -- Reel must be COMPLETED
  SELECT CASE
    WHEN NOT EXISTS (
      SELECT 1 FROM ig_backfill_reels
      WHERE id = NEW.reel_id AND processing_status = 'COMPLETED'
    )
    THEN RAISE(ABORT, '[STATE_ERROR] Cannot record successful upload attempt: Reel is not COMPLETED.')
  END;

  -- Checkpoint must have advanced to match this reel's historical position
  SELECT CASE
    WHEN EXISTS (
      SELECT 1 FROM ig_backfill_reels r
      LEFT JOIN ig_backfill_checkpoints c ON c.profile_id = r.profile_id
      WHERE r.id = NEW.reel_id
        AND r.queue_type = 'HISTORICAL'
        AND r.historical_position IS NOT NULL
        AND (c.profile_id IS NULL OR COALESCE(c.last_completed_position, 0) < r.historical_position)
    )
    THEN RAISE(ABORT, '[STATE_ERROR] Cannot record successful upload attempt: Checkpoint was not advanced.')
  END;
END;

-- ============================================================================
-- 11. Sequential 5-Reel Automation Scheduler (Migration 0012)
-- ============================================================================

CREATE TABLE IF NOT EXISTS automation_batches (
    batch_id TEXT PRIMARY KEY,
    profile_id TEXT NOT NULL,
    account_username TEXT NOT NULL,
    target_count INTEGER NOT NULL DEFAULT 5,
    completed_count INTEGER NOT NULL DEFAULT 0,
    current_reel_shortcode TEXT,
    batch_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (batch_status IN (
        'PENDING', 'RUNNING', 'WAITING_INTERVAL', 'COMPLETED', 'FAILED', 'PAUSED'
    )),
    next_execution_at TEXT,
    last_error TEXT,
    execution_lock_token TEXT,
    execution_lock_expires_at INTEGER,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_automation_batches_status ON automation_batches(batch_status);
CREATE INDEX IF NOT EXISTS idx_automation_batches_next ON automation_batches(next_execution_at);

CREATE TABLE IF NOT EXISTS automation_batch_items (
    id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES automation_batches(batch_id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    shortcode TEXT NOT NULL,
    original_url TEXT NOT NULL,
    caption TEXT,
    published_at TEXT,
    job_id TEXT REFERENCES upload_jobs(id) ON DELETE SET NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN (
        'PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'SKIPPED'
    )),
    youtube_video_id TEXT,
    drive_file_id TEXT,
    rights_confirmed INTEGER NOT NULL DEFAULT 0,
    rights_status TEXT NOT NULL DEFAULT 'PENDING_RIGHTS_REVIEW',
    rights_decided_at TEXT,
    rights_operator_identity TEXT,
    rights_evidence TEXT,
    error_details TEXT,
    started_at TEXT,
    completed_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(batch_id, shortcode)
);

CREATE INDEX IF NOT EXISTS idx_automation_batch_items_batch_pos ON automation_batch_items(batch_id, position ASC);
CREATE INDEX IF NOT EXISTS idx_automation_batch_items_status ON automation_batch_items(status);

-- ============================================================================
-- 11. Google Drive to YouTube Shorts FIFO Automation (Migration 0013)
-- ============================================================================

CREATE TABLE IF NOT EXISTS drive_video_queue (
    id TEXT PRIMARY KEY,
    drive_file_id TEXT NOT NULL UNIQUE,
    drive_filename TEXT NOT NULL,
    drive_created_time TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    size_bytes INTEGER NOT NULL DEFAULT 0,
    md5_checksum TEXT,
    position INTEGER NOT NULL,
    queue_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (queue_status IN (
        'PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED', 'SKIPPED'
    )),
    retry_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    lease_token TEXT,
    lease_expires_at INTEGER,
    error_details TEXT,
    discovered_at TEXT NOT NULL DEFAULT (datetime('now')),
    started_at TEXT,
    completed_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_drive_queue_fifo ON drive_video_queue(queue_status, drive_created_time ASC, drive_file_id ASC);
CREATE INDEX IF NOT EXISTS idx_drive_queue_file_id ON drive_video_queue(drive_file_id);
CREATE INDEX IF NOT EXISTS idx_drive_queue_pos ON drive_video_queue(position ASC);

CREATE TABLE IF NOT EXISTS video_ai_metadata (
    drive_file_id TEXT PRIMARY KEY REFERENCES drive_video_queue(drive_file_id) ON DELETE CASCADE,
    title TEXT NOT NULL,
    caption TEXT NOT NULL,
    description TEXT NOT NULL,
    hashtags_json TEXT NOT NULL,
    tags_json TEXT,
    original_caption TEXT,
    keywords_json TEXT,
    youtube_category TEXT,
    youtube_category_id TEXT,
    ai_model TEXT NOT NULL DEFAULT 'gemini-3.8-flash',
    generation_status TEXT NOT NULL DEFAULT 'COMPLETED',
    originality_status TEXT DEFAULT 'PENDING',
    originality_reason TEXT,
    similarity_score REAL,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS daily_publishing_quota (
    ist_date TEXT PRIMARY KEY,
    successful_uploads_count INTEGER NOT NULL DEFAULT 0,
    max_limit INTEGER NOT NULL DEFAULT 2,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS drive_upload_records (
    id TEXT PRIMARY KEY,
    drive_file_id TEXT NOT NULL REFERENCES drive_video_queue(drive_file_id),
    youtube_video_id TEXT NOT NULL,
    youtube_video_url TEXT NOT NULL,
    privacy_status TEXT NOT NULL DEFAULT 'private',
    ist_date TEXT NOT NULL,
    slot_time_ist TEXT,
    published_at TEXT NOT NULL DEFAULT (datetime('now')),
    receipt_signature TEXT
);

CREATE INDEX IF NOT EXISTS idx_drive_upload_records_date ON drive_upload_records(ist_date);
CREATE INDEX IF NOT EXISTS idx_drive_upload_records_file_id ON drive_upload_records(drive_file_id);

-- ============================================================================
-- 12. Apify Multi-Account Integration, Master Reels Pipeline & Old Videos Manager (Migration 0014)
-- ============================================================================

CREATE TABLE IF NOT EXISTS apify_accounts (
    id TEXT PRIMARY KEY,
    account_name TEXT NOT NULL,
    user_id TEXT,
    username TEXT,
    encrypted_api_token TEXT NOT NULL,
    plan_type TEXT NOT NULL DEFAULT 'FREE',
    monthly_budget_usd REAL NOT NULL DEFAULT 5.0,
    current_month_usage_usd REAL NOT NULL DEFAULT 0.0,
    is_default INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1,
    connection_status TEXT NOT NULL DEFAULT 'CONNECTED' CHECK (connection_status IN (
        'CONNECTED', 'INVALID', 'DISCONNECTED', 'RATE_LIMITED', 'ERROR'
    )),
    last_validated_at TEXT,
    last_successful_run_at TEXT,
    last_error TEXT,
    actor_permissions_json TEXT DEFAULT '[]',
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_apify_accounts_status ON apify_accounts(is_active, connection_status);
CREATE INDEX IF NOT EXISTS idx_apify_accounts_default ON apify_accounts(is_default);

CREATE TABLE IF NOT EXISTS instagram_sources (
    id TEXT PRIMARY KEY,
    profile_url TEXT NOT NULL UNIQUE,
    username TEXT NOT NULL,
    display_name TEXT,
    avatar_url TEXT,
    assigned_apify_account_id TEXT REFERENCES apify_accounts(id) ON DELETE SET NULL,
    scraper_actor_id TEXT NOT NULL DEFAULT 'apify/instagram-scraper',
    scraper_task_id TEXT,
    monitoring_frequency_hours INTEGER NOT NULL DEFAULT 6,
    max_batch_size INTEGER NOT NULL DEFAULT 100,
    is_monitoring_enabled INTEGER NOT NULL DEFAULT 1,
    is_backfill_enabled INTEGER NOT NULL DEFAULT 0,
    total_reels_discovered INTEGER NOT NULL DEFAULT 0,
    last_monitored_at TEXT,
    last_error TEXT,
    monitored_profile_id TEXT,
    account_privacy TEXT NOT NULL DEFAULT 'UNKNOWN',
    provider_access_status TEXT NOT NULL DEFAULT 'ACCESSIBLE',
    privacy_source TEXT,
    last_attempted_at TEXT,
    last_successful_at TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    next_retry_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_instagram_sources_username ON instagram_sources(username);
CREATE INDEX IF NOT EXISTS idx_instagram_sources_active ON instagram_sources(is_monitoring_enabled);

CREATE TABLE IF NOT EXISTS master_reels (
    id TEXT PRIMARY KEY,
    shortcode TEXT NOT NULL UNIQUE,
    media_id TEXT,
    source_id TEXT REFERENCES instagram_sources(id) ON DELETE CASCADE,
    source_username TEXT NOT NULL,
    canonical_url TEXT NOT NULL,
    video_url TEXT,
    thumbnail_url TEXT,
    caption TEXT,
    duration_seconds REAL,
    original_published_at TEXT,
    views_count INTEGER DEFAULT 0,
    likes_count INTEGER DEFAULT 0,
    comments_count INTEGER DEFAULT 0,
    discovery_workflow TEXT NOT NULL CHECK (discovery_workflow IN (
        'NEW_REEL_MONITOR', 'HISTORICAL_BACKFILL', 'MANUAL_SUBMISSION'
    )),
    apify_account_id TEXT REFERENCES apify_accounts(id) ON DELETE SET NULL,
    apify_run_id TEXT,
    apify_dataset_id TEXT,
    acquisition_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (acquisition_status IN (
        'PENDING', 'STREAMING', 'ARCHIVED', 'URL_EXPIRED', 'FAILED', 'SKIPPED'
    )),
    drive_file_id TEXT,
    drive_file_url TEXT,
    drive_folder_id TEXT,
    drive_md5_checksum TEXT,
    publishing_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (publishing_status IN (
        'PENDING', 'QUEUED', 'PROCESSING', 'PUBLISHED', 'FAILED', 'BLOCKED'
    )),
    youtube_video_id TEXT,
    youtube_video_url TEXT,
    youtube_privacy_status TEXT DEFAULT 'private',
    rights_confirmed INTEGER NOT NULL DEFAULT 0,
    rights_status TEXT NOT NULL DEFAULT 'PENDING_RIGHTS_REVIEW' CHECK (rights_status IN (
        'PENDING_RIGHTS_REVIEW', 'RIGHTS_CONFIRMED', 'RIGHTS_REJECTED'
    )),
    rights_decided_at TEXT,
    rights_operator_identity TEXT,
    rights_evidence TEXT,
    source_authorization_id TEXT,
    retry_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    lease_token TEXT,
    lease_expires_at INTEGER,
    last_error TEXT,
    archived_at TEXT,
    published_at TEXT,
    ai_youtube_title TEXT,
    ai_youtube_description TEXT,
    ai_hashtags_json TEXT,
    ai_keywords_json TEXT,
    ai_youtube_category TEXT,
    ai_model TEXT,
    ai_generated_at TEXT,
    ai_generation_status TEXT,
    ai_originality_status TEXT,
    publishing_mode TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_master_reels_shortcode ON master_reels(shortcode);
CREATE INDEX IF NOT EXISTS idx_master_reels_source ON master_reels(source_id);
CREATE INDEX IF NOT EXISTS idx_master_reels_acq_status ON master_reels(acquisition_status);
CREATE INDEX IF NOT EXISTS idx_master_reels_pub_status ON master_reels(publishing_status);
CREATE INDEX IF NOT EXISTS idx_master_reels_published_at ON master_reels(original_published_at ASC);
CREATE INDEX IF NOT EXISTS idx_master_reels_rights_status ON master_reels(rights_status);
CREATE INDEX IF NOT EXISTS idx_master_reels_drive_file_id ON master_reels(drive_file_id) WHERE drive_file_id IS NOT NULL AND TRIM(drive_file_id) != '';
CREATE INDEX IF NOT EXISTS idx_master_reels_drive_md5 ON master_reels(drive_md5_checksum) WHERE drive_md5_checksum IS NOT NULL AND TRIM(drive_md5_checksum) != '';

CREATE TABLE IF NOT EXISTS historical_backfill_cursor (
    source_id TEXT PRIMARY KEY REFERENCES instagram_sources(id) ON DELETE CASCADE,
    cursor_position TEXT,
    last_scraped_timestamp TEXT,
    oldest_timestamp_reached TEXT,
    status TEXT NOT NULL DEFAULT 'IDLE' CHECK (status IN (
        'IDLE', 'RUNNING', 'PAUSED', 'COMPLETED', 'FAILED'
    )),
    batch_size INTEGER NOT NULL DEFAULT 100,
    total_discovered_count INTEGER NOT NULL DEFAULT 0,
    total_archived_count INTEGER NOT NULL DEFAULT 0,
    current_batch_count INTEGER NOT NULL DEFAULT 0,
    max_cost_limit_usd REAL NOT NULL DEFAULT 5.0,
    accumulated_cost_usd REAL NOT NULL DEFAULT 0.0,
    last_error TEXT,
    last_run_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS apify_webhook_events (
    id TEXT PRIMARY KEY,
    event_id TEXT UNIQUE,
    apify_account_id TEXT REFERENCES apify_accounts(id) ON DELETE SET NULL,
    event_type TEXT NOT NULL,
    run_id TEXT,
    actor_id TEXT,
    dataset_id TEXT,
    payload_json TEXT,
    processing_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (processing_status IN (
        'PENDING', 'PROCESSED', 'FAILED', 'IGNORED'
    )),
    reels_discovered_count INTEGER DEFAULT 0,
    error_details TEXT,
    received_at TEXT NOT NULL DEFAULT (datetime('now')),
    processed_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_apify_webhooks_run ON apify_webhook_events(run_id);
CREATE INDEX IF NOT EXISTS idx_apify_webhooks_status ON apify_webhook_events(processing_status);

CREATE TABLE IF NOT EXISTS apify_usage_records (
    id TEXT PRIMARY KEY,
    apify_account_id TEXT NOT NULL REFERENCES apify_accounts(id) ON DELETE CASCADE,
    run_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    workflow_type TEXT CHECK (workflow_type IN (
        'NEW_REEL_MONITOR', 'HISTORICAL_BACKFILL', 'EXPIRED_URL_RECOVERY', 'TEST'
    )),
    charge_usd REAL NOT NULL DEFAULT 0.0,
    dataset_items_count INTEGER NOT NULL DEFAULT 0,
    duration_seconds REAL,
    recorded_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_apify_usage_account ON apify_usage_records(apify_account_id, recorded_at);

CREATE TABLE IF NOT EXISTS old_videos_publishing_settings (
    id TEXT PRIMARY KEY DEFAULT 'default',
    is_historical_publishing_enabled INTEGER NOT NULL DEFAULT 0,
    is_historical_archiving_enabled INTEGER NOT NULL DEFAULT 1,
    publishing_strategy TEXT NOT NULL DEFAULT 'OLDEST_FIRST' CHECK (publishing_strategy IN (
        'OLDEST_FIRST', 'NEWEST_FIRST', 'MIXED_RATIO'
    )),
    max_historical_per_day INTEGER NOT NULL DEFAULT 2,
    date_range_start TEXT,
    date_range_end TEXT,
    mix_ratio_historical INTEGER DEFAULT 1,
    mix_ratio_new INTEGER DEFAULT 1,
    scheduled_activation_time TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

INSERT OR IGNORE INTO old_videos_publishing_settings (
    id, is_historical_publishing_enabled, is_historical_archiving_enabled,
    publishing_strategy, max_historical_per_day
) VALUES (
    'default', 0, 1, 'OLDEST_FIRST', 2
);

-- ============================================================================
-- 15. Configurable Publishing Schedule Settings & Master Upload Registry (Migration 0015)
-- ============================================================================

CREATE TABLE IF NOT EXISTS publishing_schedule_settings (
    id TEXT PRIMARY KEY DEFAULT 'default',
    is_enabled INTEGER NOT NULL DEFAULT 0,
    daily_target INTEGER NOT NULL DEFAULT 2,
    timezone TEXT NOT NULL DEFAULT 'Asia/Kolkata',
    slots_json TEXT NOT NULL DEFAULT '["12:00","18:30"]',
    min_interval_hours REAL NOT NULL DEFAULT 6.0,
    weekly_target INTEGER NOT NULL DEFAULT 14,
    apply_to_historical INTEGER NOT NULL DEFAULT 1,
    apply_to_new INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

INSERT OR IGNORE INTO publishing_schedule_settings (
    id, is_enabled, daily_target, timezone, slots_json, min_interval_hours, weekly_target, apply_to_historical, apply_to_new
) VALUES (
    'default', 0, 2, 'Asia/Kolkata', '["12:00","18:30"]', 6.0, 14, 1, 1
);

CREATE TABLE IF NOT EXISTS upload_registry (
    id TEXT PRIMARY KEY,
    shortcode TEXT NOT NULL UNIQUE,
    instagram_media_id TEXT,
    reel_id TEXT NOT NULL UNIQUE,
    content_fingerprint TEXT,
    drive_file_id TEXT,
    drive_md5_checksum TEXT,
    youtube_video_id TEXT,
    youtube_video_url TEXT,
    acquisition_source TEXT NOT NULL,
    publishing_status TEXT NOT NULL CHECK (publishing_status IN (
        'PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED', 'RECONCILIATION_REQUIRED', 'DUPLICATE_ALREADY_PUBLISHED', 'EXISTING_JOB_IN_PROGRESS', 'BLOCKED'
    )),
    target_youtube_channel TEXT,
    job_id TEXT,
    upload_timestamp TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_upload_reg_shortcode ON upload_registry(shortcode);
CREATE UNIQUE INDEX IF NOT EXISTS idx_upload_reg_reel_id ON upload_registry(reel_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_upload_reg_drive_file_id ON upload_registry(drive_file_id) WHERE drive_file_id IS NOT NULL AND TRIM(drive_file_id) != '';
CREATE UNIQUE INDEX IF NOT EXISTS idx_upload_reg_drive_md5 ON upload_registry(drive_md5_checksum) WHERE drive_md5_checksum IS NOT NULL AND TRIM(drive_md5_checksum) != '';
CREATE INDEX IF NOT EXISTS idx_upload_reg_yt_id ON upload_registry(youtube_video_id);
CREATE INDEX IF NOT EXISTS idx_upload_reg_channel ON upload_registry(target_youtube_channel, publishing_status);
CREATE INDEX IF NOT EXISTS idx_upload_reg_source ON upload_registry(acquisition_source);

-- ============================================================================
-- 16. Global Publishing Quota Reservations & Canonical Quota Receipts (Migration 0017)
-- ============================================================================

CREATE TABLE IF NOT EXISTS global_publishing_slot_reservations (
    reservation_id TEXT PRIMARY KEY,
    ist_date TEXT NOT NULL,
    slot_index INTEGER NOT NULL,
    slot_time TEXT NOT NULL,
    source TEXT NOT NULL,
    reel_key TEXT,
    youtube_video_id TEXT,
    status TEXT NOT NULL DEFAULT 'RESERVED' CHECK (status IN ('RESERVED', 'CONFIRMED', 'AMBIGUOUS')),
    lease_expires_at INTEGER NOT NULL,
    reserved_at_ms INTEGER NOT NULL,
    confirmed_at_ms INTEGER,
    reason TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_global_res_date_slot
    ON global_publishing_slot_reservations(ist_date, slot_index);

CREATE UNIQUE INDEX IF NOT EXISTS idx_global_res_reel_key
    ON global_publishing_slot_reservations(reel_key) WHERE reel_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_global_res_status_time
    ON global_publishing_slot_reservations(status, ist_date, reserved_at_ms);

CREATE TABLE IF NOT EXISTS global_publishing_quota_receipts (
    canonical_key TEXT PRIMARY KEY,
    root_key TEXT NOT NULL,
    ist_date TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_global_quota_receipts_root
    ON global_publishing_quota_receipts(root_key);

CREATE INDEX IF NOT EXISTS idx_global_quota_receipts_date
    ON global_publishing_quota_receipts(ist_date);

-- ============================================================================
-- 17. Durable Cross-Isolate Provider Circuit Breakers (Migration 0020)
-- ============================================================================

CREATE TABLE IF NOT EXISTS provider_circuit_breakers (
    provider_name TEXT PRIMARY KEY,
    state TEXT NOT NULL DEFAULT 'CLOSED' CHECK (state IN ('CLOSED', 'HALF_OPEN', 'OPEN')),
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    open_until_at TEXT,
    last_failure_type TEXT,
    last_reason TEXT,
    half_open_probe_token TEXT,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- ============================================================================
-- 18. Scoped Source Authorizations (Migration 0023 — Phase 11I.2)
-- ============================================================================

CREATE TABLE IF NOT EXISTS source_authorizations (
    id TEXT PRIMARY KEY,
    source_handle TEXT NOT NULL,
    source_id TEXT,
    profile_url TEXT NOT NULL,
    authorization_scope TEXT NOT NULL CHECK (authorization_scope IN (
        'CREATOR_CATALOG', 'EXPLICIT_SOURCE_HANDLE', 'LICENSED_CATALOG'
    )),
    authorization_method TEXT NOT NULL CHECK (authorization_method IN (
        'CREATOR_OWNED_CHANNEL', 'WRITTEN_CREATOR_AGREEMENT', 'LICENSE_CONTRACT', 'OPERATOR_ATTESTED_CATALOG_SCOPE'
    )),
    operator_identity TEXT NOT NULL,
    audit_evidence TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'REVOKED')),
    expires_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    revoked_at TEXT,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_source_auth_handle ON source_authorizations(source_handle, status);
CREATE INDEX IF NOT EXISTS idx_source_auth_source_id ON source_authorizations(source_id, status);



