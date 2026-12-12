-- Migration 0024: Phase 11L.12 Drive Reserve Fallback & Multi-Key Anti-Duplication
-- Adds drive_md5_checksum across upload_registry, upload_jobs, and master_reels
-- plus partial unique indexes preventing duplicate publishing by drive_file_id or MD5.

ALTER TABLE upload_registry ADD COLUMN drive_md5_checksum TEXT;
ALTER TABLE upload_jobs ADD COLUMN drive_md5_checksum TEXT;
ALTER TABLE master_reels ADD COLUMN drive_md5_checksum TEXT;

CREATE UNIQUE INDEX IF NOT EXISTS idx_upload_reg_drive_file_id
    ON upload_registry(drive_file_id)
    WHERE drive_file_id IS NOT NULL AND TRIM(drive_file_id) != '';

CREATE UNIQUE INDEX IF NOT EXISTS idx_upload_reg_drive_md5
    ON upload_registry(drive_md5_checksum)
    WHERE drive_md5_checksum IS NOT NULL AND TRIM(drive_md5_checksum) != '';

CREATE INDEX IF NOT EXISTS idx_upload_jobs_drive_file_id
    ON upload_jobs(drive_file_id)
    WHERE drive_file_id IS NOT NULL AND TRIM(drive_file_id) != '';

CREATE INDEX IF NOT EXISTS idx_upload_jobs_drive_md5
    ON upload_jobs(drive_md5_checksum)
    WHERE drive_md5_checksum IS NOT NULL AND TRIM(drive_md5_checksum) != '';

CREATE INDEX IF NOT EXISTS idx_master_reels_drive_file_id
    ON master_reels(drive_file_id)
    WHERE drive_file_id IS NOT NULL AND TRIM(drive_file_id) != '';

CREATE INDEX IF NOT EXISTS idx_master_reels_drive_md5
    ON master_reels(drive_md5_checksum)
    WHERE drive_md5_checksum IS NOT NULL AND TRIM(drive_md5_checksum) != '';
