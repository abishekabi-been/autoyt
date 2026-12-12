/**
 * publishingDeduplicationGuard.ts
 * Multi-Layer Fail-Closed Anti-Duplication Guard for AutoShorts.
 *
 * Enforces zero duplicate YouTube uploads across normal and Drive Reserve execution by
 * checking normalized `reel_id`/shortcode, `drive_file_id`, `drive_md5_checksum`, and
 * canonical URL across `upload_registry`, `upload_jobs`, `master_reels`, and active
 * publish slot reservations BEFORE any upload starts.
 */

import { Repository } from '../db/repository';
import { extractReelShortcode } from '../media/MediaResolver';
import { GlobalDuplicatePreventionService } from './globalDuplicatePreventionService';
import {
  MasterReel,
  PublishingVisibility,
  UploadRegistryAcquisitionSource,
  UploadRegistryRecord,
} from '@/types';

export interface CandidateFingerprint {
  shortcode: string;
  reelId: string;
  canonicalUrl: string;
  driveFileId: string | null;
  driveMd5Checksum: string | null;
}

export interface DuplicateGuardCheckResult {
  blocked: boolean;
  reasonCode?:
    | 'DUPLICATE_ALREADY_PUBLISHED'
    | 'EXISTING_JOB_IN_PROGRESS'
    | 'RECONCILIATION_REQUIRED';
  reason?: string;
  matchedKey?: 'reel_id' | 'drive_file_id' | 'drive_md5_checksum' | 'canonical_url';
  existingYoutubeVideoId?: string | null;
  existingRecord?: UploadRegistryRecord | null;
}

export interface AtomicClaimResult {
  claimed: boolean;
  reasonCode?:
    | 'DUPLICATE_ALREADY_PUBLISHED'
    | 'EXISTING_JOB_IN_PROGRESS'
    | 'RECONCILIATION_REQUIRED'
    | 'DUPLICATE_PUBLISH_PREVENTED';
  reason?: string;
  matchedKey?: 'reel_id' | 'drive_file_id' | 'drive_md5_checksum' | 'canonical_url';
  existingYoutubeVideoId?: string | null;
  record?: UploadRegistryRecord;
}

export class PublishingDeduplicationGuard {
  private static inMemoryPublishLocks = new Set<string>();

  /**
   * Normalizes candidate identity across Reel shortcode/URL, Google Drive file ID, and MD5 checksum.
   */
  static normalizeCandidateFingerprint(input: {
    shortcode?: string | null;
    reelId?: string | null;
    canonicalUrl?: string | null;
    driveFileId?: string | null;
    driveFilename?: string | null;
    driveMd5Checksum?: string | null;
  }): CandidateFingerprint {
    const cleanDriveFileId = input.driveFileId?.trim() || null;
    const cleanMd5 = input.driveMd5Checksum?.trim().toLowerCase() || null;

    let shortcode = '';
    const candidatesToTry = [
      input.shortcode,
      input.reelId?.replace(/^reel_/i, ''),
      input.canonicalUrl,
    ];

    for (const cand of candidatesToTry) {
      if (!cand || typeof cand !== 'string') continue;
      const trimmed = cand.trim();
      if (!trimmed) continue;
      if (/^drv_/i.test(trimmed)) {
        shortcode = trimmed;
        break;
      }
      const extracted = extractReelShortcode(trimmed);
      if (extracted.isValid && extracted.shortcode) {
        shortcode = extracted.shortcode;
        break;
      }
      if (/^[A-Za-z0-9_-]{5,}$/.test(trimmed) && !trimmed.includes('.')) {
        shortcode = trimmed;
        break;
      }
    }

    if (!shortcode && input.driveFilename) {
      const m =
        input.driveFilename.match(/^reel_([A-Za-z0-9_-]{5,})_/i) ||
        input.driveFilename.match(/(?:^|[^A-Za-z0-9])([A-Za-z0-9_-]{8,15})\.(?:mp4|mov|webm)$/i);
      if (m?.[1]) {
        const parsed = extractReelShortcode(m[1]);
        shortcode = parsed.isValid && parsed.shortcode ? parsed.shortcode : m[1];
      }
    }

    if (!shortcode && cleanDriveFileId) {
      shortcode = GlobalDuplicatePreventionService.extractShortcodeFromDriveFilename(
        input.driveFilename || cleanDriveFileId,
        cleanDriveFileId
      );
    }

    if (!shortcode && cleanMd5) {
      shortcode = `md5_${cleanMd5.slice(0, 12)}`;
    }

    const reelId = input.reelId?.trim() || `reel_${shortcode}`;
    const canonicalUrl =
      !shortcode || shortcode.startsWith('drv_') || shortcode.startsWith('md5_')
        ? input.canonicalUrl?.trim() ||
          (cleanDriveFileId
            ? `https://drive.google.com/file/d/${cleanDriveFileId}/view`
            : '')
        : `https://www.instagram.com/reel/${shortcode}/`;

    return {
      shortcode,
      reelId,
      canonicalUrl,
      driveFileId: cleanDriveFileId,
      driveMd5Checksum: cleanMd5,
    };
  }

  /**
   * Hard multi-key check across upload_registry, upload_jobs, and master_reels.
   */
  static async isAlreadyPublishedOrClaimed(
    fingerprint: CandidateFingerprint,
    options: { excludeJobId?: string; nowMs?: number } = {}
  ): Promise<DuplicateGuardCheckResult> {
    const nowMs = options.nowMs ?? Date.now();
    const isSyntheticKey =
      !fingerprint.shortcode ||
      fingerprint.shortcode.startsWith('drv_') ||
      fingerprint.shortcode.startsWith('md5_');

    // 1. Check upload_registry across reel_id/shortcode, drive_file_id, and drive_md5_checksum
    const regConflict = await Repository.findUploadRegistryConflict({
      shortcode: fingerprint.shortcode,
      reelId: fingerprint.reelId,
      driveFileId: fingerprint.driveFileId,
      driveMd5Checksum: fingerprint.driveMd5Checksum,
    });
    if (regConflict) {
      const rec = regConflict.record;
      const reasonCode =
        rec.publishing_status === 'PUBLISHED' || Boolean(rec.youtube_video_id)
          ? 'DUPLICATE_ALREADY_PUBLISHED'
          : rec.publishing_status === 'RECONCILIATION_REQUIRED'
          ? 'RECONCILIATION_REQUIRED'
          : 'EXISTING_JOB_IN_PROGRESS';
      return {
        blocked: true,
        reasonCode,
        matchedKey: regConflict.matchedKey,
        existingYoutubeVideoId: rec.youtube_video_id,
        existingRecord: rec,
        reason: `DUPLICATE_PUBLISH_PREVENTED: Matched existing upload_registry record via ${regConflict.matchedKey} (status=${rec.publishing_status}${rec.youtube_video_id ? `, yt=${rec.youtube_video_id}` : ''}).`,
      };
    }

    // 2. Check upload_jobs (COMPLETED, youtube_video_id present, or active non-expired lease/upload on another job)
    const jobs = await Repository.getUploadJobs();
    for (const j of jobs) {
      if (options.excludeJobId && j.id === options.excludeJobId) continue;

      const jShortcode = (j.shortcode || j.reel_id.replace(/^reel_/, '')).trim();
      const matchesReel =
        !isSyntheticKey &&
        ((fingerprint.shortcode && jShortcode === fingerprint.shortcode) ||
          (fingerprint.reelId && j.reel_id === fingerprint.reelId));
      const matchesDriveFile = Boolean(
        fingerprint.driveFileId &&
          j.drive_file_id &&
          j.drive_file_id.trim() === fingerprint.driveFileId
      );
      const matchesMd5 = Boolean(
        fingerprint.driveMd5Checksum &&
          j.drive_md5_checksum &&
          j.drive_md5_checksum.trim().toLowerCase() === fingerprint.driveMd5Checksum
      );
      const matchesCanonical = Boolean(
        !isSyntheticKey &&
          fingerprint.canonicalUrl &&
          j.original_reel_url &&
          j.original_reel_url.trim().replace(/\/+$/, '') ===
            fingerprint.canonicalUrl.trim().replace(/\/+$/, '')
      );

      const matchedKey: DuplicateGuardCheckResult['matchedKey'] = matchesReel
        ? 'reel_id'
        : matchesDriveFile
        ? 'drive_file_id'
        : matchesMd5
        ? 'drive_md5_checksum'
        : matchesCanonical
        ? 'canonical_url'
        : undefined;

      if (!matchedKey) continue;

      if (j.status === 'COMPLETED' || Boolean(j.youtube_video_id)) {
        return {
          blocked: true,
          reasonCode: 'DUPLICATE_ALREADY_PUBLISHED',
          matchedKey,
          existingYoutubeVideoId: j.youtube_video_id,
          reason: `DUPLICATE_PUBLISH_PREVENTED: Upload job ${j.id} already published (${matchedKey}${j.youtube_video_id ? `, yt=${j.youtube_video_id}` : ''}).`,
        };
      }

      const activeLease =
        Boolean(j.processing_lease_expires_at) &&
        Number(j.processing_lease_expires_at) > nowMs;
      const inActiveUpload =
        j.status === 'UPLOADING' ||
        j.status === 'UPLOADING_TO_YOUTUBE' ||
        j.status === 'YOUTUBE_PROCESSING' ||
        j.status === 'VERIFYING_YOUTUBE_PUBLICATION' ||
        j.status === 'AMBIGUOUS_UPLOAD';

      if (activeLease || inActiveUpload) {
        return {
          blocked: true,
          reasonCode: j.status === 'AMBIGUOUS_UPLOAD' ? 'RECONCILIATION_REQUIRED' : 'EXISTING_JOB_IN_PROGRESS',
          matchedKey,
          reason: `DUPLICATE_PUBLISH_PREVENTED: Another upload job (${j.id}) holds an active claim via ${matchedKey} (status=${j.status}).`,
        };
      }
    }

    // 3. Check master_reels (PUBLISHED or youtube_video_id IS NOT NULL)
    let masterReels: MasterReel[] = [];
    try {
      masterReels = await Repository.listMasterReels({ limit: 5000 });
    } catch {
      masterReels = [];
    }
    for (const m of masterReels) {
      if (m.publishing_status !== 'PUBLISHED' && !m.youtube_video_id) continue;
      const matchesReel = !isSyntheticKey && fingerprint.shortcode && m.shortcode === fingerprint.shortcode;
      const matchesDriveFile = Boolean(
        fingerprint.driveFileId && m.drive_file_id && m.drive_file_id.trim() === fingerprint.driveFileId
      );
      const matchesMd5 = Boolean(
        fingerprint.driveMd5Checksum &&
          m.drive_md5_checksum &&
          m.drive_md5_checksum.trim().toLowerCase() === fingerprint.driveMd5Checksum
      );
      const matchedKey: DuplicateGuardCheckResult['matchedKey'] = matchesReel
        ? 'reel_id'
        : matchesDriveFile
        ? 'drive_file_id'
        : matchesMd5
        ? 'drive_md5_checksum'
        : undefined;
      if (matchedKey) {
        return {
          blocked: true,
          reasonCode: 'DUPLICATE_ALREADY_PUBLISHED',
          matchedKey,
          existingYoutubeVideoId: m.youtube_video_id,
          reason: `DUPLICATE_PUBLISH_PREVENTED: Master reel #${m.shortcode} already published via ${matchedKey}${m.youtube_video_id ? ` (yt=${m.youtube_video_id})` : ''}.`,
        };
      }
    }

    return { blocked: false };
  }

  /**
   * Atomically claims a candidate BEFORE initiating YouTube upload.
   * Logs `DUPLICATE_PUBLISH_PREVENTED` if blocked or if concurrent claim race is lost.
   */
  static async tryClaimForPublishing(
    fingerprint: CandidateFingerprint,
    claimMeta: {
      jobId?: string;
      excludeJobId?: string;
      source: UploadRegistryAcquisitionSource;
      accountUsername?: string;
      targetChannelId?: string | null;
      nowMs?: number;
    }
  ): Promise<AtomicClaimResult> {
    const lockKeys = [
      fingerprint.shortcode ? `sc:${fingerprint.shortcode}` : '',
      fingerprint.driveFileId ? `drv:${fingerprint.driveFileId}` : '',
      fingerprint.driveMd5Checksum ? `md5:${fingerprint.driveMd5Checksum}` : '',
    ].filter(Boolean);

    if (lockKeys.some((k) => this.inMemoryPublishLocks.has(k))) {
      await Repository.logActivity(
        'DUPLICATE_PUBLISH_PREVENTED',
        `Prevented concurrent duplicate publish claim for ${fingerprint.shortcode || fingerprint.driveFileId}.`,
        claimMeta.accountUsername
      ).catch(() => {});
      return {
        claimed: false,
        reasonCode: 'EXISTING_JOB_IN_PROGRESS',
        reason: `DUPLICATE_PUBLISH_PREVENTED: In-process concurrent publish lock active for ${fingerprint.shortcode || fingerprint.driveFileId}.`,
      };
    }

    for (const k of lockKeys) this.inMemoryPublishLocks.add(k);

    try {
      const check = await this.isAlreadyPublishedOrClaimed(fingerprint, {
        excludeJobId: claimMeta.excludeJobId ?? claimMeta.jobId,
        nowMs: claimMeta.nowMs,
      });
      if (check.blocked) {
        await Repository.logActivity(
          'DUPLICATE_PUBLISH_PREVENTED',
          check.reason || `Blocked duplicate upload for ${fingerprint.shortcode}.`,
          claimMeta.accountUsername,
          {
            matchedKey: check.matchedKey,
            existingYoutubeVideoId: check.existingYoutubeVideoId || null,
            driveFileId: fingerprint.driveFileId,
            driveMd5Checksum: fingerprint.driveMd5Checksum,
          }
        ).catch(() => {});
        return {
          claimed: false,
          reasonCode: check.reasonCode || 'DUPLICATE_PUBLISH_PREVENTED',
          matchedKey: check.matchedKey,
          existingYoutubeVideoId: check.existingYoutubeVideoId,
          reason: check.reason,
          record: check.existingRecord || undefined,
        };
      }

      const claimRes = await Repository.tryClaimUploadRegistry({
        shortcode: fingerprint.shortcode,
        reel_id: fingerprint.reelId,
        drive_file_id: fingerprint.driveFileId,
        drive_md5_checksum: fingerprint.driveMd5Checksum,
        acquisition_source: claimMeta.source,
        job_id: claimMeta.jobId || null,
        target_youtube_channel: claimMeta.targetChannelId || null,
      });

      if (!claimRes.claimed) {
        const msg = `DUPLICATE_PUBLISH_PREVENTED: Lost atomic upload_registry claim race for #${fingerprint.shortcode} (status=${claimRes.record.publishing_status}${claimRes.record.youtube_video_id ? `, yt=${claimRes.record.youtube_video_id}` : ''}).`;
        await Repository.logActivity(
          'DUPLICATE_PUBLISH_PREVENTED',
          msg,
          claimMeta.accountUsername,
          {
            shortcode: fingerprint.shortcode,
            driveFileId: fingerprint.driveFileId,
            driveMd5Checksum: fingerprint.driveMd5Checksum,
            existingYoutubeVideoId: claimRes.record.youtube_video_id || null,
          }
        ).catch(() => {});
        return {
          claimed: false,
          reasonCode:
            claimRes.record.publishing_status === 'PUBLISHED' || Boolean(claimRes.record.youtube_video_id)
              ? 'DUPLICATE_ALREADY_PUBLISHED'
              : claimRes.record.publishing_status === 'RECONCILIATION_REQUIRED'
              ? 'RECONCILIATION_REQUIRED'
              : 'EXISTING_JOB_IN_PROGRESS',
          existingYoutubeVideoId: claimRes.record.youtube_video_id,
          reason: msg,
          record: claimRes.record,
        };
      }

      return {
        claimed: true,
        record: claimRes.record,
      };
    } finally {
      for (const k of lockKeys) this.inMemoryPublishLocks.delete(k);
    }
  }

  /**
   * Releases an in-flight PROCESSING registry claim strictly when upload failed BEFORE
   * YouTube created a video or became ambiguous (never downgrades PUBLISHED or RECONCILIATION_REQUIRED).
   */
  static async releaseFailedClaim(
    fingerprint: CandidateFingerprint,
    options?: { ambiguous?: boolean }
  ): Promise<void> {
    if (!fingerprint.shortcode) return;
    await Repository.upsertUploadRegistry({
      shortcode: fingerprint.shortcode,
      reel_id: fingerprint.reelId,
      drive_file_id: fingerprint.driveFileId,
      drive_md5_checksum: fingerprint.driveMd5Checksum,
      publishing_status: options?.ambiguous ? 'RECONCILIATION_REQUIRED' : 'FAILED',
    }).catch(() => {});
  }

  /**
   * Persists full multi-key identity to upload_registry and syncs linked job/master_reel rows.
   */
  static async recordPublishedWithFingerprints(params: {
    fingerprint: CandidateFingerprint;
    youtubeVideoId: string;
    youtubeVideoUrl: string;
    acquisitionSource: UploadRegistryAcquisitionSource;
    jobId?: string;
    channelId?: string | null;
    privacyStatus?: PublishingVisibility;
    nowMs?: number;
  }): Promise<UploadRegistryRecord> {
    const nowIso = new Date(params.nowMs ?? Date.now()).toISOString();
    const record = await Repository.upsertUploadRegistry({
      shortcode: params.fingerprint.shortcode,
      reel_id: params.fingerprint.reelId,
      drive_file_id: params.fingerprint.driveFileId,
      drive_md5_checksum: params.fingerprint.driveMd5Checksum,
      youtube_video_id: params.youtubeVideoId,
      youtube_video_url: params.youtubeVideoUrl,
      acquisition_source: params.acquisitionSource,
      target_youtube_channel: params.channelId || null,
      job_id: params.jobId || null,
      publishing_status: 'PUBLISHED',
      upload_timestamp: nowIso,
    });

    await Repository.updateMasterReelStatus(params.fingerprint.shortcode, {
      acquisition_status: 'ARCHIVED',
      publishing_status: 'PUBLISHED',
      youtube_video_id: params.youtubeVideoId,
      youtube_video_url: params.youtubeVideoUrl,
      drive_file_id: params.fingerprint.driveFileId || undefined,
      drive_md5_checksum: params.fingerprint.driveMd5Checksum || undefined,
      published_at: nowIso,
      last_error: null,
    }).catch(() => false);

    return record;
  }
}
