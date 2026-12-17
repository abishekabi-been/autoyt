-- Migration 0025: Hard-Pause Publishing Kill-Switch & Private Default Visibility
-- 1. Adds persistent `publishing_paused` kill-switch column on automation_settings.
-- 2. Disables all automated publishing, manual immediate publish, schedule slots, historical publishing,
--    monitored profiles, and Apify source monitoring/backfill.
-- 3. Cancels/pauses non-completed queued/retrying upload jobs, drive queue items, and master_reels.
-- 4. Switches default_visibility in D1 from 'public' to 'private'.

ALTER TABLE automation_settings ADD COLUMN publishing_paused INTEGER NOT NULL DEFAULT 1;

UPDATE automation_settings
SET is_enabled = 0,
    manual_publish_enabled = 0,
    is_running = 0,
    publishing_paused = 1,
    default_visibility = 'private',
    updated_at = datetime('now');

UPDATE publishing_schedule_settings
SET is_enabled = 0,
    updated_at = datetime('now');

UPDATE old_videos_publishing_settings
SET is_historical_publishing_enabled = 0,
    updated_at = datetime('now');

UPDATE monitored_profiles
SET status = 'PAUSED',
    status_reason = 'Monitoring paused by operator hard-pause.',
    next_retry_at = NULL,
    updated_at = datetime('now');

UPDATE instagram_sources
SET is_monitoring_enabled = 0,
    is_backfill_enabled = 0,
    next_retry_at = NULL,
    updated_at = datetime('now');

UPDATE upload_jobs
SET status = 'FAILED',
    error_details = 'Paused/cancelled by operator hard-pause.',
    last_error_code = 'PUBLISHING_PAUSED',
    last_error_message = 'Paused/cancelled by operator hard-pause.',
    next_retry_at = NULL,
    processing_lease_token = NULL,
    processing_lease_expires_at = NULL,
    updated_at = datetime('now')
WHERE status NOT IN ('COMPLETED', 'PERMANENTLY_FAILED', 'FAILED');

UPDATE drive_video_queue
SET queue_status = 'SKIPPED',
    error_details = 'Paused/cancelled by operator hard-pause.',
    lease_token = NULL,
    lease_expires_at = NULL,
    updated_at = datetime('now')
WHERE queue_status IN ('PENDING', 'PROCESSING');

UPDATE master_reels
SET publishing_status = 'BLOCKED',
    acquisition_status = CASE
        WHEN acquisition_status IN ('PENDING', 'STREAMING') THEN 'SKIPPED'
        ELSE acquisition_status
    END,
    updated_at = datetime('now')
WHERE publishing_status IN ('QUEUED', 'PROCESSING')
   OR acquisition_status IN ('PENDING', 'STREAMING');
