/**
 * driveReserveFallbackService.ts
 * Automatic Google Drive Reserve Fallback Service (Phase 11L.12).
 *
 * When all enabled Apify accounts have exhausted their monthly credits/quota,
 * this service prevents unnecessary Apify scraping failures and seamlessly
 * selects the oldest verified, unpublished video from Google Drive (Priority 1:
 * D1 Drive-backed rows; Priority 2: direct Drive backup folder FIFO scan),
 * enforces strict multi-key anti-duplication via PublishingDeduplicationGuard,
 * and advances one candidate per cron tick through AutomaticPipelineService.
 */

import { Repository } from '../db/repository';
import { getValidDriveAccessToken, getValidYouTubeAccessToken } from './googleAuthService';
import { AutomaticPipelineService } from './automaticPipelineService';
import { DriveFileMetadata, GoogleDriveService } from './googleDriveService';
import { CandidateFingerprint, PublishingDeduplicationGuard } from './publishingDeduplicationGuard';
import { evaluateSourceAuthorizationMatch } from './rightsPolicyService';
import { DriveReserveStatus, UploadJob } from '@/types';

export interface DriveReserveTickOptions {
  nowMs?: number;
  fetchFn?: typeof fetch;
  driveAccessToken?: string;
  youtubeAccessToken?: string;
  geminiApiKey?: string;
  sandbox?: boolean;
  mockStream?: boolean;
  skipVerifyPollDelay?: boolean;
  ignoreScheduleGateForApprovedManualTest?: boolean;
}

export interface DriveReserveTickResult {
  status: 'PUBLISHED' | 'DEFERRED' | 'RESERVE_EMPTY' | 'BLOCKED' | 'SKIPPED' | 'FAILED';
  jobId?: string;
  driveFileId?: string;
  youtubeVideoId?: string;
  message: string;
  candidatesChecked: number;
  skippedUnavailableCount: number;
  duplicatesBlockedCount: number;
}

const LOG_THROTTLE_WINDOW_MS = 6 * 60 * 60 * 1000; // 6 hours

export class DriveReserveFallbackService {
  /**
   * Returns current Apify exhaustion and Drive Reserve readiness summary.
   */
  static async getStatus(nowMs: number = Date.now()): Promise<DriveReserveStatus> {
    return Repository.getDriveReserveSummary(nowMs);
  }

  /**
   * Logs low-noise reserve state transitions at most once per 6 hours to avoid activity log spam.
   */
  static async logThrottledEvent(
    eventType: 'APIFY_QUOTA_EXHAUSTED' | 'DRIVE_RESERVE_EMPTY',
    message: string,
    details: Record<string, unknown>,
    nowMs: number = Date.now()
  ): Promise<void> {
    try {
      const recent = await Repository.getActivityLogs(40);
      const alreadyLoggedRecently = recent.some(
        (entry) =>
          entry.event_type === eventType &&
          Number.isFinite(Date.parse(entry.created_at)) &&
          nowMs - Date.parse(entry.created_at) < LOG_THROTTLE_WINDOW_MS
      );
      if (!alreadyLoggedRecently) {
        await Repository.logActivity(eventType, message, undefined, details);
      }
    } catch {
      // Non-fatal logging guard
    }
  }

  private static async markCandidateUnavailable(params: {
    sourceTable: 'upload_jobs' | 'master_reels' | 'drive_video_queue' | 'drive_folder';
    jobId?: string;
    shortcode: string;
    driveFileId: string;
    reason: string;
  }): Promise<void> {
    if (params.sourceTable === 'upload_jobs' && params.jobId) {
      await Repository.updateUploadJob(params.jobId, {
        status: 'PERMANENTLY_FAILED',
        last_error_code: 'DRIVE_FILE_UNAVAILABLE',
        permanent_failure_reason: params.reason,
        error_details: params.reason,
        last_error_message: params.reason,
      }).catch(() => undefined);
    } else if (params.sourceTable === 'master_reels') {
      await Repository.updateMasterReelStatus(params.shortcode, {
        last_error: `DRIVE_FILE_UNAVAILABLE: ${params.reason}`,
      }).catch(() => undefined);
    } else if (params.sourceTable === 'drive_video_queue') {
      await Repository.skipDriveQueueItem(
        params.driveFileId,
        `DRIVE_FILE_UNAVAILABLE: ${params.reason}`
      ).catch(() => undefined);
    }
  }

  private static async processCandidate(params: {
    sourceTable: 'upload_jobs' | 'master_reels' | 'drive_video_queue' | 'drive_folder';
    jobId?: string;
    shortcode: string;
    reelId: string;
    driveFileId: string;
    driveFileUrl: string | null;
    driveMd5Checksum: string | null;
    caption: string;
    accountUsername: string;
    originalReelUrl: string;
    thumbnailUrl: string | null;
    rightsConfirmed: boolean;
    sourceAuthorizationId: string | null;
    needsAiRegeneration: boolean;
    driveToken: string;
    youtubeToken: string;
    nowMs: number;
    options: DriveReserveTickOptions;
    counters: {
      candidatesChecked: number;
      skippedUnavailableCount: number;
      duplicatesBlockedCount: number;
    };
  }): Promise<{ handled: boolean; result?: DriveReserveTickResult }> {
    const { counters, nowMs, options } = params;
    counters.candidatesChecked += 1;

    // 1. Live Google Drive check: verify file still exists, is not trashed, and has size > 0
    let liveMeta: DriveFileMetadata | null = null;
    try {
      liveMeta = await GoogleDriveService.getFileMetadata(
        params.driveFileId,
        params.driveToken,
        options.fetchFn
      );
    } catch {
      liveMeta = null;
    }

    if (!liveMeta || liveMeta.trashed || !liveMeta.sizeBytes || liveMeta.sizeBytes <= 0) {
      counters.skippedUnavailableCount += 1;
      await this.markCandidateUnavailable({
        sourceTable: params.sourceTable,
        jobId: params.jobId,
        shortcode: params.shortcode,
        driveFileId: params.driveFileId,
        reason: !liveMeta
          ? 'Drive file missing or inaccessible (404/permission).'
          : liveMeta.trashed
          ? 'Drive file is in Trash.'
          : 'Drive file has 0 bytes.',
      });
      return { handled: false };
    }

    const liveMd5 = liveMeta.md5Checksum?.trim().toLowerCase() || params.driveMd5Checksum || null;

    if (params.sourceTable === 'upload_jobs' && params.jobId && liveMd5 && liveMd5 !== params.driveMd5Checksum) {
      await Repository.updateUploadJob(params.jobId, {
        drive_md5_checksum: liveMd5,
      }).catch(() => undefined);
    }

    // 2. Multi-key anti-duplication guard (shortcode/reel_id, drive_file_id, drive_md5_checksum, canonical URL)
    const fp: CandidateFingerprint = PublishingDeduplicationGuard.normalizeCandidateFingerprint({
      shortcode: params.shortcode,
      reelId: params.reelId,
      canonicalUrl: params.originalReelUrl,
      driveFileId: params.driveFileId,
      driveFilename: liveMeta.name,
      driveMd5Checksum: liveMd5,
    });

    const dup = await PublishingDeduplicationGuard.isAlreadyPublishedOrClaimed(fp, {
      excludeJobId: params.jobId,
      nowMs,
    });

    if (dup.blocked) {
      counters.duplicatesBlockedCount += 1;
      await Repository.logActivity(
        'DUPLICATE_PUBLISH_PREVENTED',
        dup.reason ||
          `Drive Reserve blocked duplicate candidate ${fp.shortcode} (${params.driveFileId}).`,
        params.accountUsername,
        {
          driveReserve: true,
          matchedKey: dup.matchedKey,
          reasonCode: dup.reasonCode,
          driveFileId: params.driveFileId,
          driveMd5Checksum: liveMd5,
          existingYoutubeVideoId: dup.existingYoutubeVideoId ?? null,
        }
      ).catch(() => undefined);

      if (
        dup.reasonCode === 'DUPLICATE_ALREADY_PUBLISHED' &&
        params.sourceTable === 'upload_jobs' &&
        params.jobId &&
        dup.existingYoutubeVideoId
      ) {
        await Repository.updateUploadJob(params.jobId, {
          status: 'COMPLETED',
          youtube_video_id: dup.existingYoutubeVideoId,
          drive_md5_checksum: liveMd5 ?? undefined,
          error_details: null,
          last_error_code: undefined,
          last_error_message: undefined,
          permanent_failure_reason: undefined,
        }).catch(() => undefined);
      }

      return { handled: false };
    }

    // 3. Stage or recover target UploadJob in D1 as STORED_IN_DRIVE (DRIVE_RESERVE)
    const nowIso = new Date(nowMs).toISOString();
    let targetJobId = params.jobId;

    if (params.sourceTable === 'upload_jobs' && targetJobId) {
      const existingJob = await Repository.getUploadJobById(targetJobId);
      await Repository.updateUploadJob(targetJobId, {
        status: 'STORED_IN_DRIVE',
        publishing_mode: 'SCHEDULED',
        media_source_type: 'DRIVE_RESERVE',
        drive_file_id: params.driveFileId,
        drive_file_url: liveMeta.webViewLink || params.driveFileUrl || undefined,
        drive_md5_checksum: liveMd5 || undefined,
        rights_confirmed: true,
        rights_status: 'RIGHTS_CONFIRMED',
        rights_evidence:
          existingJob?.rights_evidence || 'Drive Reserve fallback verified active rights',
        source_authorization_id:
          params.sourceAuthorizationId ?? existingJob?.source_authorization_id ?? null,
        ai_generation_status:
          params.needsAiRegeneration || existingJob?.ai_generation_status === 'FAILED'
            ? 'PENDING'
            : existingJob?.ai_generation_status || 'PENDING',
        last_error_code: undefined,
        permanent_failure_reason: undefined,
        last_error_message: undefined,
        error_details: null,
        next_retry_at: undefined,
      });
    } else {
      targetJobId = `job_res_${crypto.randomUUID().slice(0, 12)}`;
      const profiles = await Repository.getMonitoredProfiles().catch(() => []);
      const cleanHandle = params.accountUsername.replace(/^@/, '').trim().toLowerCase();
      const matchedProfile = profiles.find(
        (p) => p.username.replace(/^@/, '').trim().toLowerCase() === cleanHandle
      );
      const newJob: UploadJob = {
        id: targetJobId,
        reel_id: fp.reelId,
        shortcode: fp.shortcode,
        instagram_account_id: matchedProfile?.id || '',
        account_username: params.accountUsername,
        original_reel_url: fp.canonicalUrl,
        thumbnail_url: params.thumbnailUrl || '',
        caption: params.caption || liveMeta.name || `Short #${fp.shortcode}`,
        original_caption: params.caption || liveMeta.name || `Short #${fp.shortcode}`,
        status: 'STORED_IN_DRIVE',
        drive_file_id: params.driveFileId,
        drive_file_url:
          liveMeta.webViewLink ||
          params.driveFileUrl ||
          `https://drive.google.com/file/d/${params.driveFileId}/view`,
        drive_md5_checksum: liveMd5 || undefined,
        youtube_video_id: null,
        youtube_video_url: null,
        error_details: null,
        publishing_mode: 'SCHEDULED',
        media_source_type: 'DRIVE_RESERVE',
        rights_confirmed: true,
        rights_status: 'RIGHTS_CONFIRMED',
        rights_evidence:
          params.sourceTable === 'master_reels'
            ? 'Authorized source master_reel (Drive Reserve)'
            : 'Drive Reserve backup folder video',
        source_authorization_id: params.sourceAuthorizationId,
        ai_generation_status: 'PENDING',
        retry_count: 0,
        max_retries: 3,
        detected_at: nowIso,
        completed_at: null,
        created_at: nowIso,
        updated_at: nowIso,
      };
      await Repository.addUploadJob(newJob);
    }

    await Repository.logActivity(
      'DRIVE_RESERVE_ACTIVATED',
      `[Drive Reserve Auto] Selected unpublished Drive video ${liveMeta.name || fp.shortcode} (${params.driveFileId}) while Apify credits are exhausted.`,
      params.accountUsername,
      {
        jobId: targetJobId,
        sourceTable: params.sourceTable,
        driveFileId: params.driveFileId,
        driveMd5Checksum: liveMd5,
      }
    ).catch(() => undefined);

    // 4. Execute single-job publish path via AutomaticPipelineService (Gemini metadata + Drive->YouTube stream)
    const outcome = await AutomaticPipelineService.advanceJob(targetJobId, {
      nowMs,
      geminiApiKey: options.geminiApiKey,
      sandbox: options.sandbox,
      mockStream: options.mockStream,
      skipVerifyPollDelay: options.skipVerifyPollDelay,
      ignoreScheduleGateForApprovedManualTest: options.ignoreScheduleGateForApprovedManualTest,
    });

    if (outcome.action === 'COMPLETED') {
      const ytId = outcome.job.youtube_video_id || undefined;
      if (params.sourceTable === 'master_reels' || params.sourceTable === 'upload_jobs') {
        await Repository.updateMasterReelStatus(fp.shortcode, {
          publishing_status: 'PUBLISHED',
          youtube_video_id: ytId ?? null,
          published_at: new Date(nowMs).toISOString(),
          last_error: null,
        }).catch(() => undefined);
      }
      if (params.sourceTable === 'drive_video_queue') {
        await Repository.releaseDriveQueueLease(params.driveFileId, '', true).catch(() => undefined);
      }
      await Repository.logActivity(
        'DRIVE_RESERVE_PUBLISHED',
        `[Drive Reserve Auto] Published Drive reserve video ${fp.shortcode} to YouTube (${ytId || 'OK'}).`,
        params.accountUsername,
        {
          jobId: targetJobId,
          driveFileId: params.driveFileId,
          youtubeVideoId: ytId ?? null,
        }
      ).catch(() => undefined);

      return {
        handled: true,
        result: {
          status: 'PUBLISHED',
          jobId: targetJobId,
          driveFileId: params.driveFileId,
          youtubeVideoId: ytId,
          message: outcome.message,
          ...counters,
        },
      };
    }

    if (
      outcome.action === 'RETRY_SCHEDULED' ||
      outcome.action === 'QUEUED' ||
      outcome.action === 'SKIPPED_LOCKED' ||
      outcome.action === 'HELD_GATE' ||
      outcome.action === 'HELD_AUTHORIZATION'
    ) {
      return {
        handled: true,
        result: {
          status: 'DEFERRED',
          jobId: targetJobId,
          driveFileId: params.driveFileId,
          message: outcome.message,
          ...counters,
        },
      };
    }

    return {
      handled: true,
      result: {
        status: 'FAILED',
        jobId: targetJobId,
        driveFileId: params.driveFileId,
        message: outcome.message,
        ...counters,
      },
    };
  }

  /**
   * Executes one Drive Reserve publish attempt when all enabled Apify accounts are exhausted.
   * Honors Priority 1 (D1 Drive-backed rows) before Priority 2 (direct Drive folder FIFO scan).
   */
  static async executeReservePublishTick(
    options: DriveReserveTickOptions = {}
  ): Promise<DriveReserveTickResult> {
    const nowMs = options.nowMs ?? Date.now();
    const counters = {
      candidatesChecked: 0,
      skippedUnavailableCount: 0,
      duplicatesBlockedCount: 0,
    };

    const automation = await Repository.getAutomationSettings();
    if (
      process.env.PUBLISHING_PAUSED === 'true' ||
      automation.publishing_paused ||
      !automation.is_enabled
    ) {
      return {
        status: 'SKIPPED',
        message: 'Publishing/automation is hard-paused; Drive Reserve skipped.',
        ...counters,
      };
    }

    const apifyState = await Repository.getApifyAvailabilityState(nowMs);
    if (!apifyState.exhausted) {
      return {
        status: 'SKIPPED',
        message: `Apify account(s) still funded (${apifyState.fundedAccounts}/${apifyState.enabledAccounts}); Drive Reserve stays on standby.`,
        ...counters,
      };
    }

    let driveToken: string | undefined = options.driveAccessToken;
    let youtubeToken: string | undefined = options.youtubeAccessToken;
    if (!driveToken) {
      try {
        driveToken = (await getValidDriveAccessToken()) || undefined;
      } catch (err) {
        return {
          status: 'BLOCKED',
          message: `Drive Reserve blocked: ${err instanceof Error ? err.message : 'Google Drive token error.'}`,
          ...counters,
        };
      }
    }
    if (!youtubeToken) {
      try {
        youtubeToken = (await getValidYouTubeAccessToken()) || undefined;
      } catch (err) {
        return {
          status: 'BLOCKED',
          message: `Drive Reserve blocked: ${err instanceof Error ? err.message : 'YouTube token error.'}`,
          ...counters,
        };
      }
    }
    if (!driveToken || !youtubeToken) {
      return {
        status: 'BLOCKED',
        message: !driveToken
          ? 'Drive Reserve blocked: Google Drive access token unavailable.'
          : 'Drive Reserve blocked: YouTube access token unavailable.',
        ...counters,
      };
    }

    // Priority 1: D1 Drive-backed records (oldest unpublished first)
    const d1Candidates = await Repository.getEligibleD1ReserveCandidates(nowMs);
    for (const cand of d1Candidates) {
      const step = await this.processCandidate({
        ...cand,
        driveToken,
        youtubeToken,
        nowMs,
        options,
        counters,
      });
      if (step.handled && step.result) {
        return step.result;
      }
    }

    // Priority 2: Direct Google Drive backup folder scan (FIFO oldest createdTime asc)
    try {
      const [automation, allJobs, allMasterReels, auths] = await Promise.all([
        Repository.getAutomationSettings(),
        Repository.getUploadJobs(),
        Repository.listMasterReels({ limit: 5000 }),
        Repository.listSourceAuthorizations(),
      ]);

      const folderName = automation.drive_folder_name || 'Instagram Reels Backup';
      const configuredFolderId =
        automation.drive_folder_id && automation.drive_folder_id !== 'root'
          ? automation.drive_folder_id
          : await GoogleDriveService.getOrCreateFolder(folderName, driveToken, options.fetchFn);

      const fifo = await GoogleDriveService.discoverEligibleFifoVideos(
        configuredFolderId,
        driveToken,
        {
          pageSize: 100,
          maxPages: 3,
          fetchFn: options.fetchFn,
        }
      );

      const rejectedShortcodes = new Set<string>();
      const rejectedDriveFileIds = new Set<string>();
      for (const j of allJobs) {
        if (j.rights_status === 'RIGHTS_REJECTED' || j.last_error_code === 'AUTHORIZATION_MISSING') {
          if (j.shortcode) rejectedShortcodes.add(j.shortcode.toLowerCase());
          if (j.drive_file_id) rejectedDriveFileIds.add(j.drive_file_id);
        }
      }
      for (const m of allMasterReels) {
        if (m.rights_status === 'RIGHTS_REJECTED') {
          rejectedShortcodes.add(m.shortcode.toLowerCase());
          if (m.drive_file_id) rejectedDriveFileIds.add(m.drive_file_id);
        }
      }

      const activeAuths = auths.filter(
        (a) => a.status === 'ACTIVE' && (!a.expires_at || Date.parse(a.expires_at) > nowMs)
      );
      const defaultActiveAuth = activeAuths.length === 1 ? activeAuths[0] : null;

      for (const file of fifo.files) {
        if (!file.id || file.trashed || (typeof file.sizeBytes === 'number' && file.sizeBytes <= 0)) {
          continue;
        }
        if (rejectedDriveFileIds.has(file.id)) continue;

        const fp = PublishingDeduplicationGuard.normalizeCandidateFingerprint({
          driveFileId: file.id,
          driveFilename: file.name,
          driveMd5Checksum: file.md5Checksum,
        });
        if (fp.shortcode && rejectedShortcodes.has(fp.shortcode.toLowerCase())) {
          continue;
        }

        const matchedMaster = fp.shortcode
          ? allMasterReels.find((m) => m.shortcode.toLowerCase() === fp.shortcode.toLowerCase())
          : undefined;
        const candidateUsername = matchedMaster?.source_username || defaultActiveAuth?.source_handle || 'drive_reserve';
        const authEval = evaluateSourceAuthorizationMatch({
          authorizations: auths,
          handle: matchedMaster?.source_username || defaultActiveAuth?.source_handle || undefined,
          nowMs,
        });
        if (authEval.code === 'AUTHORIZATION_REVOKED' || authEval.code === 'AUTHORIZATION_EXPIRED') {
          continue;
        }

        const step = await this.processCandidate({
          sourceTable: 'drive_folder',
          shortcode: fp.shortcode,
          reelId: fp.reelId,
          driveFileId: file.id,
          driveFileUrl: file.webViewLink || `https://drive.google.com/file/d/${file.id}/view`,
          driveMd5Checksum: fp.driveMd5Checksum,
          caption: matchedMaster?.caption || file.name.replace(/\.[^.]+$/, ''),
          accountUsername: candidateUsername,
          originalReelUrl: fp.canonicalUrl,
          thumbnailUrl: matchedMaster?.thumbnail_url || null,
          rightsConfirmed: true,
          sourceAuthorizationId: authEval.matchedAuthorization?.id || null,
          needsAiRegeneration: false,
          driveToken,
          youtubeToken,
          nowMs,
          options,
          counters,
        });
        if (step.handled && step.result) {
          return step.result;
        }
      }
    } catch (folderErr) {
      const errMsg = folderErr instanceof Error ? folderErr.message : String(folderErr);
      return {
        status: 'FAILED',
        message: `Drive Reserve folder fallback scan failed: ${errMsg}`,
        ...counters,
      };
    }

    await this.logThrottledEvent(
      'DRIVE_RESERVE_EMPTY',
      'Apify Exhausted • Drive Reserve Empty (0 unpublished videos remaining).',
      {
        apifyState,
        ...counters,
      },
      nowMs
    );

    return {
      status: 'RESERVE_EMPTY',
      message: 'Apify Exhausted • Drive Reserve Empty (0 unpublished videos remaining).',
      ...counters,
    };
  }
}
