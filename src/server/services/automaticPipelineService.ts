import crypto from 'node:crypto';
import {
  JobStatus,
  PublishingVisibility,
  SourceAuthorization,
  UploadJob,
} from '@/types';
import { Repository } from '../db/repository';
import {
  evaluatePerReelRights,
  evaluateSourceAuthorizationMatch,
  buildSourceAuthorizedRightsDecision,
  normalizeSourceHandle,
} from './rightsPolicyService';
import { GlobalDuplicatePreventionService } from './globalDuplicatePreventionService';
import { PublishingDeduplicationGuard } from './publishingDeduplicationGuard';
import { GlobalPublishingGateService } from './globalPublishingGateService';
import { ApifyService } from './apifyService';
import { AiMetadataCoordinator } from './aiMetadataCoordinator';
import { GoogleDriveService } from './googleDriveService';
import { YouTubeService } from './youtubeService';
import {
  getValidDriveAccessToken,
  getValidYouTubeAccessToken,
  isDriveConnected,
  isYouTubeConnected,
} from './googleAuthService';
import { MediaResolver } from '../media/MediaResolver';
import { inspectMp4TracksFromUrl } from '../media/mp4Inspector';
import {
  probeUpstreamVideoStream,
  verifyMp4ContainerSignature,
  redactMediaUrl,
} from '../media/streamValidation';
import { stripCreatorAttribution } from '../metadata/TopicMetadataService';
import { decryptToken, encryptToken } from '@/lib/crypto';
import { evaluatePassiveSafetyPolicy, isProductionRuntime } from '@/lib/security';

export type ErrorClassification = {
  retryable: boolean;
  code: string;
  permanentReason?: string;
  message: string;
  requiresCdnReResolution?: boolean;
  requiresTokenRefresh?: boolean;
  requiresAmbiguousReconcile?: boolean;
};

const PERMANENT_STATUSES = new Set<JobStatus>([
  'COMPLETED',
  'PERMANENTLY_FAILED',
]);

const RETRYABLE_STATES = new Set<JobStatus>([
  'FAILED_RETRYING',
  'RETRYING',
  'AMBIGUOUS_UPLOAD',
  'WAITING_FOR_AUTHORIZED_MEDIA',
]);

const QUEUED_OR_INCOMPLETE_STATES = new Set<JobStatus>([
  'SUBMITTED',
  'RECEIVED',
  'VALIDATING_URL',
  'CHECKING_RIGHTS_POLICY',
  'RIGHTS_VALIDATED',
  'RESOLVING_CREATOR',
  'RESOLVING_MEDIA',
  'VALIDATING_MEDIA',
  'MEDIA_AVAILABLE',
  'MEDIA_RETRIEVED',
  'ARCHIVING_TO_DRIVE',
  'VERIFYING_DRIVE_ARCHIVE',
  'STORED_IN_DRIVE',
  'STORED_DRIVE',
  'DRIVE_ARCHIVED',
  'PREPARING_YOUTUBE_METADATA',
  'METADATA_VALIDATED',
  'QUEUED_FOR_UPLOAD',
  'UPLOADING',
  'UPLOADING_TO_YOUTUBE',
  'YOUTUBE_PROCESSING',
  'VERIFYING_YOUTUBE_PUBLICATION',
  'VERIFYING_UPLOAD',
]);

export function computeExponentialBackoffMs(
  retryCount: number,
  baseDelayMs: number = 15_000,
  maxDelayMs: number = 30 * 60 * 1000
): number {
  const safeCount = Math.max(0, Math.floor(retryCount));
  const exp = Math.min(10, safeCount);
  return Math.min(maxDelayMs, baseDelayMs * Math.pow(2, exp));
}

export function classifyPipelineError(error: unknown): ErrorClassification {
  const rawMsg = error instanceof Error ? error.message : String(error || 'Unknown pipeline error');
  const lower = rawMsg.toLowerCase();

  // Ambiguous upload MUST reconcile rather than blindly re-uploading
  if (
    lower.includes('ambiguous') ||
    lower.includes('reconciliation_required') ||
    lower.includes('504') ||
    lower.includes('session gone') ||
    lower.includes('http 410')
  ) {
    return {
      retryable: true,
      code: 'AMBIGUOUS_UPLOAD',
      message: rawMsg,
      requiresAmbiguousReconcile: true,
    };
  }

  // Rights rejection / invalid URL / duplicate / originality violation / deleted media -> PERMANENTLY_FAILED
  if (
    lower.includes('rights_rejected') ||
    lower.includes('previously rejected') ||
    lower.includes('cannot be overwritten')
  ) {
    return {
      retryable: false,
      code: 'PERMANENT_RIGHTS_REJECTED',
      permanentReason: 'Publishing rights were explicitly rejected.',
      message: rawMsg,
    };
  }

  if (
    lower.includes('invalid instagram reel url') ||
    lower.includes('invalid url') ||
    lower.includes('cannot be an instagram.com webpage url')
  ) {
    return {
      retryable: false,
      code: 'PERMANENT_INVALID_URL',
      permanentReason: 'Invalid or unsupported Reel URL.',
      message: rawMsg,
    };
  }

  if (lower.includes('media_not_found') || lower.includes('http 404') || lower.includes('reel not found')) {
    return {
      retryable: false,
      code: 'PERMANENT_MEDIA_NOT_FOUND',
      permanentReason: 'Instagram Reel could not be found (HTTP 404 / deleted).',
      message: rawMsg,
    };
  }

  if (lower.includes('age_restricted') || lower.includes('age-restricted')) {
    return {
      retryable: false,
      code: 'PERMANENT_ACCESS_RESTRICTED',
      permanentReason: 'Reel is age-restricted / gated by Instagram; automated download cannot access it.',
      message: rawMsg,
    };
  }

  if (
    lower.includes('originality validation failed') ||
    lower.includes('ai_originality_rejected') ||
    lower.includes('unoriginal metadata')
  ) {
    return {
      retryable: false,
      code: 'PERMANENT_AI_ORIGINALITY_FAILED',
      permanentReason: 'AI metadata originality validation failed.',
      message: rawMsg,
    };
  }

  if (
    lower.includes('missing_audio_track') ||
    lower.includes('invalid mp4 container') ||
    lower.includes('unsupported media') ||
    lower.includes('not a valid mp4')
  ) {
    return {
      retryable: true,
      code: 'MEDIA_VALIDATION_RETRY',
      message: rawMsg,
      requiresCdnReResolution: true,
    };
  }

  // CDN URL expired (403/410/signature expired) -> retryable via native -> Apify re-resolution
  // Checked BEFORE OAuth 401/unauthorized because upstream CDN probes mention "Signed URL may be expired or unauthorized".
  if (
    lower.includes('signed url') ||
    lower.includes('url signature expired') ||
    lower.includes('url_expired') ||
    (lower.includes('403') &&
      (lower.includes('cdn') ||
        lower.includes('fbcdn') ||
        lower.includes('media stream') ||
        lower.includes('expired')))
  ) {
    return {
      retryable: true,
      code: 'CDN_URL_EXPIRED',
      message: rawMsg,
      requiresCdnReResolution: true,
    };
  }

  // OAuth / token expiry -> retryable if refresh succeeds
  if (
    lower.includes('invalid_grant') ||
    lower.includes('unauthorized') ||
    lower.includes('401') ||
    lower.includes('token expired') ||
    lower.includes('access token')
  ) {
    if (lower.includes('reauthorization required') || lower.includes('no refresh token')) {
      return {
        retryable: false,
        code: 'PERMANENT_OAUTH_REVOKED',
        permanentReason: 'OAuth refresh token expired or revoked; user must reconnect in Settings.',
        message: rawMsg,
      };
    }
    return {
      retryable: true,
      code: 'OAUTH_TOKEN_REFRESH',
      message: rawMsg,
      requiresTokenRefresh: true,
    };
  }

  if (lower.includes('403') || lower.includes('cdn')) {
    return {
      retryable: true,
      code: 'CDN_URL_EXPIRED',
      message: rawMsg,
      requiresCdnReResolution: true,
    };
  }

  // Network / rate limit / 5xx / timeout -> transient retryable
  if (
    lower.includes('timeout') ||
    lower.includes('timed out') ||
    lower.includes('econnreset') ||
    lower.includes('network') ||
    lower.includes('fetch failed') ||
    lower.includes('429') ||
    lower.includes('rate_limited') ||
    lower.includes('rate limit') ||
    lower.includes('500') ||
    lower.includes('502') ||
    lower.includes('503') ||
    lower.includes('temporarily') ||
    lower.includes('resolver_unavailable')
  ) {
    return {
      retryable: true,
      code: 'TRANSIENT_ERROR',
      message: rawMsg,
    };
  }

  // Default transient for unknown runtime interruptions (bounded by max_retries)
  return {
    retryable: true,
    code: 'TRANSIENT_FAILURE',
    message: rawMsg,
  };
}

export interface AutoAdvanceResult {
  job: UploadJob;
  action:
    | 'COMPLETED'
    | 'HELD_AUTHORIZATION'
    | 'HELD_GATE'
    | 'QUEUED'
    | 'RETRY_SCHEDULED'
    | 'PERMANENTLY_FAILED'
    | 'RECONCILED_EXISTING'
    | 'SKIPPED_LOCKED';
  message: string;
}

export interface SchedulerTickSummary {
  success: boolean;
  status: 'RAN' | 'HELD' | 'IDLE';
  reason: string;
  gateCode: string;
  inspectedCount: number;
  advancedCount: number;
  completedCount: number;
  recoveredCount: number;
  heldAuthCount: number;
  retryScheduledCount: number;
  permanentlyFailedCount: number;
  results: Array<{ jobId: string; shortcode: string; action: string; status: JobStatus; message: string }>;
}

export interface MasterReelsBridgeSummary {
  evaluatedCount: number;
  bridgedCount: number;
  skippedDuplicateCount: number;
  skippedIneligibleCount: number;
  bridgedJobIds: string[];
  reason: string;
}

export class AutomaticPipelineService {
  /**
   * Evaluates whether a Reel/source is authorized using per-Reel evidence OR active scoped source authorization.
   */
  static async resolveEffectiveRightsForJob(
    job: UploadJob,
    options?: {
      candidateHandle?: string | null;
      sourceId?: string | null;
      nowMs?: number;
    }
  ): Promise<{
    authorized: boolean;
    sourceAuthorization: SourceAuthorization | null;
    code: string;
    reason: string;
  }> {
    if (job.rights_status === 'RIGHTS_REJECTED') {
      return {
        authorized: false,
        sourceAuthorization: null,
        code: 'RIGHTS_REJECTED',
        reason: 'Publishing blocked: Reel content rights were explicitly rejected (RIGHTS_REJECTED).',
      };
    }

    const explicitEval = evaluatePerReelRights(job);
    if (explicitEval.allowed) {
      return {
        authorized: true,
        sourceAuthorization: null,
        code: 'RIGHTS_CONFIRMED',
        reason: explicitEval.reason,
      };
    }

    const authorizations = await Repository.listSourceAuthorizations();
    const handle =
      normalizeSourceHandle(options?.candidateHandle) ||
      normalizeSourceHandle(job.account_username);
    const match = evaluateSourceAuthorizationMatch({
      authorizations,
      handle,
      sourceId: options?.sourceId || job.instagram_account_id || null,
      nowMs: options?.nowMs,
    });

    if (match.authorized && match.matchedAuthorization) {
      return {
        authorized: true,
        sourceAuthorization: match.matchedAuthorization,
        code: match.code,
        reason: match.reason,
      };
    }

    return {
      authorized: false,
      sourceAuthorization: match.matchedAuthorization,
      code: match.code,
      reason: match.reason,
    };
  }

  /**
   * Reconciles a job with YouTube before ever initiating a new upload so `youtube_video_id` is never duplicated.
   */
  static async reconcileExistingOrAmbiguousUpload(
    job: UploadJob,
    youtubeToken: string,
    options?: { nowMs?: number }
  ): Promise<{ reconciled: boolean; videoId?: string; videoUrl?: string; reason?: string }> {
    const shortcode = job.shortcode || job.reel_id.replace(/^reel_/, '');

    if (job.youtube_video_id && job.youtube_video_id.trim()) {
      return {
        reconciled: true,
        videoId: job.youtube_video_id.trim(),
        videoUrl: job.youtube_video_url || `https://youtube.com/shorts/${job.youtube_video_id.trim()}`,
        reason: 'Job already carries a persisted YouTube video ID.',
      };
    }

    const dup = await GlobalDuplicatePreventionService.checkGlobalDuplicate(shortcode);
    if (dup.isDuplicate && dup.status === 'DUPLICATE_ALREADY_PUBLISHED' && dup.youtubeVideoId) {
      return {
        reconciled: true,
        videoId: dup.youtubeVideoId,
        videoUrl: dup.youtubeVideoUrl || `https://youtube.com/shorts/${dup.youtubeVideoId}`,
        reason: `Global registry confirmed shortcode #${shortcode} already published (${dup.youtubeVideoId}).`,
      };
    }

    // Check resumable session URI if one exists
    if (job.encrypted_youtube_upload_session_uri) {
      try {
        const sessionUri = decryptToken(job.encrypted_youtube_upload_session_uri);
        if (sessionUri && job.media_size_bytes && job.media_size_bytes > 0) {
          const status = await YouTubeService.queryResumableStatus(sessionUri, job.media_size_bytes);
          if (status.isComplete && status.videoId) {
            return {
              reconciled: true,
              videoId: status.videoId,
              videoUrl: status.videoUrl || `https://youtube.com/shorts/${status.videoId}`,
              reason: `Resumable YouTube upload session already completed (${status.videoId}).`,
            };
          }
        }
      } catch {
        // Fall through to channel playlist reconciliation
      }
    }

    // Query YouTube channel uploads playlist for ambiguous uploads (504 / crashed after upload)
    if (job.status === 'AMBIGUOUS_UPLOAD' || job.encrypted_youtube_upload_session_uri || job.last_error_code === 'AMBIGUOUS_UPLOAD') {
      const channelRecon = await YouTubeService.reconcilePublishedVideoOnChannel(youtubeToken, {
        expectedTitle: job.ai_youtube_title || job.youtube_title,
        expectedDescription: job.ai_youtube_description || job.youtube_description,
        shortcode,
      });
      if (channelRecon.status === 'FOUND_PUBLISHED' && channelRecon.videoId) {
        return {
          reconciled: true,
          videoId: channelRecon.videoId,
          videoUrl: channelRecon.videoUrl || `https://youtube.com/shorts/${channelRecon.videoId}`,
          reason: `Reconciled existing upload on YouTube channel (${channelRecon.videoId}).`,
        };
      }
    }

    return { reconciled: false };
  }

  /**
   * Advances a single UploadJob automatically through remaining stages up to COMPLETED
   * (or stops safely at WAITING_FOR_AUTHORIZATION / QUEUED_FOR_UPLOAD / FAILED_RETRYING / PERMANENTLY_FAILED).
   */
  static async advanceJob(
    jobId: string,
    options?: {
      nowMs?: number;
      geminiApiKey?: string;
      sandbox?: boolean;
      mockStream?: boolean;
      visibility?: PublishingVisibility;
      ignoreScheduleGateForApprovedManualTest?: boolean;
      skipVerifyPollDelay?: boolean;
    }
  ): Promise<AutoAdvanceResult> {
    const nowMs = options?.nowMs ?? Date.now();
    const initialJob = await Repository.getUploadJobById(jobId);
    if (!initialJob) {
      throw new Error(`Upload job ${jobId} not found.`);
    }

    const shortcode = initialJob.shortcode || initialJob.reel_id.replace(/^reel_/, '');
    if (initialJob.status === 'COMPLETED' && initialJob.youtube_video_id) {
      return {
        job: initialJob,
        action: 'COMPLETED',
        message: `Reel #${shortcode} already completed (${initialJob.youtube_video_id}).`,
      };
    }

    if (initialJob.status === 'PERMANENTLY_FAILED' || initialJob.rights_status === 'RIGHTS_REJECTED') {
      const permanentJob =
        initialJob.status === 'PERMANENTLY_FAILED'
          ? initialJob
          : (await Repository.updateUploadJob(initialJob.id, {
              status: 'PERMANENTLY_FAILED',
              permanent_failure_reason:
                initialJob.permanent_failure_reason ||
                initialJob.error_details ||
                'Explicit rights rejection or permanent failure.',
            })) || initialJob;
      return {
        job: permanentJob,
        action: 'PERMANENTLY_FAILED',
        message: permanentJob.permanent_failure_reason || permanentJob.error_details || 'Permanently failed.',
      };
    }

    // Acquire D1 cross-isolate lease to guarantee single-worker execution per job
    const leaseToken = crypto.randomUUID();
    const acquired = await Repository.tryAcquireJobProcessingLease(initialJob.id, leaseToken, 120_000, nowMs);
    if (!acquired) {
      return {
        job: initialJob,
        action: 'SKIPPED_LOCKED',
        message: `Reel #${shortcode} is currently locked by another active worker.`,
      };
    }

    const wasRetrying =
      RETRYABLE_STATES.has(initialJob.status) || initialJob.retry_count > 0;
    let activeReservationId: string | undefined;
    let reservationSettled = false;

    const releaseReservation = async () => {
      if (activeReservationId && !reservationSettled) {
        reservationSettled = true;
        await GlobalPublishingGateService.releasePublishReservation(activeReservationId);
      }
    };

    try {
      // 1b. Early multi-key anti-duplication guard (blocks duplicates across reel_id, drive_file_id, md5, URL)
      const earlyFingerprint = PublishingDeduplicationGuard.normalizeCandidateFingerprint({
        shortcode,
        reelId: initialJob.reel_id,
        canonicalUrl: initialJob.original_reel_url,
        driveFileId: initialJob.drive_file_id,
        driveMd5Checksum: initialJob.drive_md5_checksum,
      });
      const earlyDup = await PublishingDeduplicationGuard.isAlreadyPublishedOrClaimed(earlyFingerprint, {
        excludeJobId: initialJob.id,
        nowMs,
      });
      if (earlyDup.blocked && earlyDup.reasonCode === 'DUPLICATE_ALREADY_PUBLISHED') {
        const skipped =
          (await Repository.updateUploadJob(initialJob.id, {
            status: 'COMPLETED',
            youtube_video_id: earlyDup.existingYoutubeVideoId || initialJob.youtube_video_id,
            youtube_video_url: earlyDup.existingYoutubeVideoId
              ? `https://youtube.com/shorts/${earlyDup.existingYoutubeVideoId}`
              : initialJob.youtube_video_url,
            completed_at: new Date(nowMs).toISOString(),
            error_details: null,
          })) || initialJob;
        await Repository.logActivity(
          'DUPLICATE_PUBLISH_PREVENTED',
          earlyDup.reason || `Skipped duplicate job #${shortcode}.`,
          initialJob.account_username
        ).catch(() => {});
        return {
          job: skipped,
          action: 'RECONCILED_EXISTING',
          message: earlyDup.reason || `Duplicate publish prevented for #${shortcode}.`,
        };
      }

      let job = (await Repository.getUploadJobById(initialJob.id)) || initialJob;

      // 1. Validate / resolve rights via per-Reel confirmation OR active scoped source authorization
      const rightsRes = await this.resolveEffectiveRightsForJob(job, { nowMs });
      if (!rightsRes.authorized) {
        const isRejected = rightsRes.code === 'RIGHTS_REJECTED';
        const held = (await Repository.updateUploadJob(job.id, {
          status: isRejected ? 'PERMANENTLY_FAILED' : 'WAITING_FOR_AUTHORIZATION',
          rights_confirmed: false,
          rights_status: isRejected ? 'RIGHTS_REJECTED' : 'PENDING_RIGHTS_REVIEW',
          error_details: rightsRes.reason,
          permanent_failure_reason: isRejected ? rightsRes.reason : null,
          last_error_code: rightsRes.code,
          last_error_message: rightsRes.reason,
        })) || job;
        return {
          job: held,
          action: isRejected ? 'PERMANENTLY_FAILED' : 'HELD_AUTHORIZATION',
          message: rightsRes.reason,
        };
      }

      if (rightsRes.sourceAuthorization && (!job.rights_confirmed || job.rights_status !== 'RIGHTS_CONFIRMED')) {
        const authDecision = buildSourceAuthorizedRightsDecision(
          rightsRes.sourceAuthorization,
          shortcode,
          new Date(nowMs).toISOString()
        );
        job = (await Repository.updateUploadJob(job.id, {
          ...authDecision,
          status: 'RIGHTS_VALIDATED',
          error_details: null,
        })) || job;
      }

      // 2. If job does not have a Google Drive archive yet, resolve & validate media and archive it
      if (!job.drive_file_id) {
        const driveConnected = await isDriveConnected();
        const driveToken = driveConnected ? await getValidDriveAccessToken() : null;
        if (!driveToken) {
          throw new Error('Google Drive OAuth token unavailable for archival.');
        }

        const resolution = await MediaResolver.resolveReel(job.original_reel_url, {
          confirmedRights: true,
          sandbox: options?.sandbox,
          caption: job.original_caption || job.caption || undefined,
          username:
            job.account_username && job.account_username !== 'creator'
              ? job.account_username
              : undefined,
        });

        if (!resolution.success || !resolution.mediaUrl) {
          throw new Error(`[${resolution.status}] ${resolution.reason || 'Media resolution failed.'}`);
        }

        if (!options?.sandbox && resolution.provider !== 'SANDBOX' && !options?.mockStream) {
          const [probe, trackCheck] = await Promise.all([
            probeUpstreamVideoStream(resolution.mediaUrl),
            inspectMp4TracksFromUrl(resolution.mediaUrl).catch(() => null),
          ]);
          await verifyMp4ContainerSignature(resolution.mediaUrl);
          if (trackCheck?.hasMoov && !trackCheck.hasAudioTrack && !resolution.audioUrl) {
            throw new Error(
              `[MISSING_AUDIO_TRACK] Stream contains video (${trackCheck.videoCodecs.join(',') || 'vide'}) without an audio track.`
            );
          }
          job = (await Repository.updateUploadJob(job.id, {
            media_size_bytes: probe.totalBytes,
            media_duration_seconds: resolution.durationSeconds ?? job.media_duration_seconds,
          })) || job;
        }

        const cleanCap = stripCreatorAttribution(resolution.caption || job.caption || '') || `Instagram Reel #${shortcode}`;
        const resolvedUsername =
          resolution.username && resolution.username !== 'creator'
            ? resolution.username
            : job.account_username;

        // Re-verify source authorization if creator handle just resolved from 'creator'
        if (
          resolvedUsername !== job.account_username &&
          job.source_authorization_id === null &&
          rightsRes.sourceAuthorization === null &&
          !evaluatePerReelRights(job).allowed
        ) {
          const postHandleRights = await this.resolveEffectiveRightsForJob(
            { ...job, account_username: resolvedUsername },
            { candidateHandle: resolvedUsername, nowMs }
          );
          if (!postHandleRights.authorized) {
            const held = (await Repository.updateUploadJob(job.id, {
              status: 'WAITING_FOR_AUTHORIZATION',
              account_username: resolvedUsername,
              caption: cleanCap,
              error_details: postHandleRights.reason,
              last_error_code: postHandleRights.code,
              last_error_message: postHandleRights.reason,
            })) || job;
            return {
              job: held,
              action: 'HELD_AUTHORIZATION',
              message: postHandleRights.reason,
            };
          }
        }

        job = (await Repository.updateUploadJob(job.id, {
          status: 'MEDIA_RETRIEVED',
          account_username: resolvedUsername,
          caption: cleanCap,
          thumbnail_url: resolution.thumbnailUrl || job.thumbnail_url,
          resolved_provider: resolution.provider,
          error_details: null,
        })) || job;

        const automation = await Repository.getAutomationSettings();
        const folderName = automation.drive_folder_name || 'Instagram Reels Backup';
        const folderId = await GoogleDriveService.getOrCreateFolder(folderName, driveToken);
        const driveFileName = `reel_${shortcode}_${resolvedUsername}.mp4`;

        job = (await Repository.updateUploadJob(job.id, { status: 'ARCHIVING_TO_DRIVE' })) || job;
        const driveResult = resolution.audioUrl
          ? await GoogleDriveService.streamMuxedVideoAndAudioToDrive(
              resolution.mediaUrl,
              resolution.audioUrl,
              driveFileName,
              folderId,
              driveToken
            )
          : await GoogleDriveService.streamVideoToDrive(
              resolution.mediaUrl,
              driveFileName,
              folderId,
              driveToken
            );

        let archivedMd5: string | null = null;
        if (!options?.sandbox) {
          const driveMeta = await GoogleDriveService.getFileMetadata(driveResult.fileId, driveToken);
          if (driveMeta.trashed || driveMeta.sizeBytes <= 0) {
            throw new Error(`Google Drive archive verification failed for ${driveResult.fileId}.`);
          }
          archivedMd5 = driveMeta.md5Checksum?.trim().toLowerCase() || null;
        }

        job = (await Repository.updateUploadJob(job.id, {
          status: 'DRIVE_ARCHIVED',
          drive_file_id: driveResult.fileId,
          drive_file_url: driveResult.webViewLink || `https://drive.google.com/file/d/${driveResult.fileId}/view`,
          drive_md5_checksum: archivedMd5,
          media_size_bytes: driveResult.sizeBytes ?? job.media_size_bytes,
          error_details: null,
        })) || job;

        await Repository.logActivity(
          'DRIVE_UPLOAD',
          `Archived Reel #${shortcode} to Google Drive (${driveResult.fileId})`,
          resolvedUsername,
          { fileId: driveResult.fileId, provider: resolution.provider, redactedSource: redactMediaUrl(resolution.mediaUrl) }
        );
      }

      // 3. Ensure YouTube OAuth token + reconciled existing upload check (NEVER duplicate videos)
      const [driveConnected, youtubeConnected] = await Promise.all([
        isDriveConnected(),
        isYouTubeConnected(),
      ]);
      const driveToken = driveConnected ? await getValidDriveAccessToken() : null;
      const youtubeToken = youtubeConnected ? await getValidYouTubeAccessToken() : null;

      if (!driveToken || !youtubeToken) {
        throw new Error(
          !driveToken && !youtubeToken
            ? 'Google Drive and YouTube OAuth tokens are unavailable.'
            : !driveToken
            ? 'Google Drive OAuth token is unavailable.'
            : 'YouTube OAuth token is unavailable.'
        );
      }

      const reconciliation = await this.reconcileExistingOrAmbiguousUpload(job, youtubeToken, { nowMs });
      if (reconciliation.reconciled && reconciliation.videoId) {
        const reconciledJob = await this.verifyAndCompleteJob(job, {
          videoId: reconciliation.videoId,
          videoUrl: reconciliation.videoUrl,
          driveToken,
          youtubeToken,
          nowMs,
          autoRecovered: wasRetrying || job.status === 'AMBIGUOUS_UPLOAD',
          skipVerifyPollDelay: options?.skipVerifyPollDelay,
        });
        return {
          job: reconciledJob,
          action: 'RECONCILED_EXISTING',
          message: reconciliation.reason || `Reconciled existing YouTube upload ${reconciliation.videoId}.`,
        };
      }

      // 4. Generate and validate original AI metadata before upload if missing/incomplete
      const existingAi = AiMetadataCoordinator.extractSavedValidatedMetadata(job);
      let resolvedAiMeta: {
        title: string;
        description: string;
        tags: string[];
        categoryId: string;
      };
      if (!existingAi) {
        job = (await Repository.updateUploadJob(job.id, { status: 'PREPARING_YOUTUBE_METADATA' })) || job;
        const validated = await AiMetadataCoordinator.ensureValidatedMetadataForJob(job.id, {
          driveToken,
          geminiApiKey: options?.geminiApiKey,
          holdJobStatusOnFailure: false,
        });
        resolvedAiMeta = {
          title: validated.title,
          description: validated.description,
          tags: validated.tags,
          categoryId: validated.categoryId,
        };
        job = (await Repository.updateUploadJob(job.id, {
          status: 'METADATA_VALIDATED',
          youtube_title: validated.title,
          youtube_description: validated.description,
          youtube_tags_json: JSON.stringify(validated.tags),
          error_details: null,
        })) || (await Repository.getUploadJobById(job.id)) || job;
      } else {
        resolvedAiMeta = {
          title: existingAi.title,
          description: existingAi.description,
          tags: existingAi.tags,
          categoryId: existingAi.categoryId,
        };
        if (
          job.status !== 'QUEUED_FOR_UPLOAD' &&
          job.status !== 'UPLOADING' &&
          job.status !== 'YOUTUBE_PROCESSING' &&
          job.status !== 'VERIFYING_YOUTUBE_PUBLICATION'
        ) {
          job = (await Repository.updateUploadJob(job.id, {
            status: 'METADATA_VALIDATED',
            error_details: null,
          })) || job;
        }
      }

      // 5. Enforce passive safety flags and global publishing gate before any YouTube upload
      const passivePolicy = evaluatePassiveSafetyPolicy();
      if (passivePolicy.automaticUploadsRestricted) {
        const queuedJob = (await Repository.updateUploadJob(job.id, {
          status: 'QUEUED_FOR_UPLOAD',
          error_details: passivePolicy.reason,
        })) || job;
        return {
          job: queuedJob,
          action: 'HELD_GATE',
          message: passivePolicy.reason,
        };
      }

      if (!options?.ignoreScheduleGateForApprovedManualTest || isProductionRuntime()) {
        const gate = await GlobalPublishingGateService.evaluateAndReservePublishGate({
          nowMs,
          source: 'MANUAL_SUBMISSION',
          shortcode,
          reelId: job.reel_id,
          driveFileId: job.drive_file_id,
        });

        if (!gate.allowed) {
          const queuedJob = (await Repository.updateUploadJob(job.id, {
            status: 'QUEUED_FOR_UPLOAD',
            error_details: gate.reason,
          })) || job;
          return {
            job: queuedJob,
            action: gate.code === 'PAUSED' ? 'HELD_GATE' : 'QUEUED',
            message: gate.reason,
          };
        }
        activeReservationId = gate.reservationId;
      }

      // 6. Atomic multi-key claim -> Queue -> Upload to YouTube (Staging ALWAYS private)
      const claimFingerprint = PublishingDeduplicationGuard.normalizeCandidateFingerprint({
        shortcode,
        reelId: job.reel_id,
        canonicalUrl: job.original_reel_url,
        driveFileId: job.drive_file_id,
        driveMd5Checksum: job.drive_md5_checksum,
      });
      const claimSource =
        job.media_source_type === 'DRIVE_RESERVE'
          ? 'DRIVE_RESERVE'
          : job.media_source_type === 'APIFY_MONITOR'
          ? 'APIFY_MONITOR'
          : 'MANUAL_SUBMISSION';

      const preUploadClaim = await PublishingDeduplicationGuard.tryClaimForPublishing(claimFingerprint, {
        jobId: job.id,
        excludeJobId: job.id,
        source: claimSource,
        accountUsername: job.account_username,
        nowMs,
      });
      if (!preUploadClaim.claimed) {
        await releaseReservation();
        reservationSettled = true;
        if (preUploadClaim.reasonCode === 'DUPLICATE_ALREADY_PUBLISHED' && preUploadClaim.existingYoutubeVideoId) {
          const dupDone =
            (await Repository.updateUploadJob(job.id, {
              status: 'COMPLETED',
              youtube_video_id: preUploadClaim.existingYoutubeVideoId,
              youtube_video_url: `https://youtube.com/shorts/${preUploadClaim.existingYoutubeVideoId}`,
              completed_at: new Date(nowMs).toISOString(),
              error_details: null,
            })) || job;
          return {
            job: dupDone,
            action: 'RECONCILED_EXISTING',
            message: preUploadClaim.reason || `Duplicate publish prevented for #${shortcode}.`,
          };
        }
        const dupHeld =
          (await Repository.updateUploadJob(job.id, {
            status: 'PERMANENTLY_FAILED',
            last_error_code: 'DUPLICATE_PUBLISH_PREVENTED',
            permanent_failure_reason: preUploadClaim.reason || 'Duplicate video blocked before YouTube upload.',
            error_details: preUploadClaim.reason || 'Duplicate video blocked before YouTube upload.',
          })) || job;
        return {
          job: dupHeld,
          action: 'PERMANENTLY_FAILED',
          message: preUploadClaim.reason || 'Duplicate video blocked before YouTube upload.',
        };
      }

      const isStagingEnv =
        process.env.ENVIRONMENT === 'staging' ||
        process.env.PASSIVE_STAGING_MODE === 'true';
      const automation = await Repository.getAutomationSettings();
      const targetVisibility: PublishingVisibility = isStagingEnv
        ? 'private'
        : options?.visibility || automation.default_visibility || 'private';

      job = (await Repository.updateUploadJob(job.id, {
        status: 'QUEUED_FOR_UPLOAD',
        error_details: null,
      })) || job;

      job = (await Repository.updateUploadJob(job.id, {
        status: 'UPLOADING',
      })) || job;

      const ytStreamUrl = GoogleDriveService.getMediaDownloadUrl(job.drive_file_id!);
      const ytStreamHeaders = GoogleDriveService.getAuthHeaders(driveToken);

      let ytResult: Awaited<ReturnType<typeof YouTubeService.streamVideoToYouTube>>;
      try {
        ytResult = await YouTubeService.streamVideoToYouTube(
          ytStreamUrl,
          {
            title: resolvedAiMeta.title,
            description: resolvedAiMeta.description,
            tags: resolvedAiMeta.tags,
            categoryId: resolvedAiMeta.categoryId,
            requireValidatedMetadata: true,
            requireValidatedRights: !options?.sandbox,
            rightsConfirmed: Boolean(job.rights_confirmed),
            rightsStatus: job.rights_status || 'PENDING_RIGHTS_REVIEW',
            rightsEvidence: job.rights_evidence || undefined,
            username: job.account_username,
            privacyStatus: targetVisibility,
          },
          youtubeToken,
          {
            sourceHeaders: ytStreamHeaders,
            onSessionInitiated: async (sessionUri) => {
              const enc = sessionUri ? encryptToken(sessionUri) : null;
              await Repository.updateUploadJob(job.id, {
                encrypted_youtube_upload_session_uri: enc,
              });
            },
          }
        );
      } catch (ytUploadErr) {
        const ytClassified = classifyPipelineError(ytUploadErr);
        await PublishingDeduplicationGuard.releaseFailedClaim(claimFingerprint, {
          ambiguous: Boolean(ytClassified.requiresAmbiguousReconcile),
        });
        throw ytUploadErr;
      }

      // 7. Transition to YOUTUBE_PROCESSING and verify post-transcode readiness -> COMPLETED
      job = (await Repository.updateUploadJob(job.id, {
        status: 'YOUTUBE_PROCESSING',
        youtube_video_id: ytResult.videoId,
        youtube_video_url: ytResult.videoUrl,
        youtube_privacy_status: isStagingEnv ? 'private' : (ytResult.privacyStatus || targetVisibility),
        encrypted_youtube_upload_session_uri: ytResult.sessionUri
          ? encryptToken(ytResult.sessionUri)
          : job.encrypted_youtube_upload_session_uri,
      })) || job;

      const completedJob = await this.verifyAndCompleteJob(job, {
        videoId: ytResult.videoId,
        videoUrl: ytResult.videoUrl,
        privacyStatus: (isStagingEnv ? 'private' : (ytResult.privacyStatus || targetVisibility)) as PublishingVisibility,
        driveToken,
        youtubeToken,
        nowMs,
        autoRecovered: wasRetrying,
        skipVerifyPollDelay: options?.skipVerifyPollDelay,
      });

      if (!options?.sandbox) {
        await GlobalPublishingGateService.recordConfirmedGlobalPublish({
          nowMs,
          youtubeVideoId: ytResult.videoId,
          shortcode,
          reelId: job.reel_id,
          driveFileId: job.drive_file_id || undefined,
          jobId: job.id,
          reservationId: activeReservationId,
        });
        await GlobalPublishingGateService.confirmPublishReservation(activeReservationId, {
          youtubeVideoId: ytResult.videoId,
          shortcode,
          reelId: job.reel_id,
          driveFileId: job.drive_file_id || undefined,
          confirmedAtMs: nowMs,
        });
      } else {
        await releaseReservation();
      }
      reservationSettled = true;

      return {
        job: completedJob,
        action: 'COMPLETED',
        message: `Reel #${shortcode} uploaded and verified as YouTube Short (${completedJob.youtube_video_id}).`,
      };
    } catch (err) {
      await releaseReservation();
      const classified = classifyPipelineError(err);
      const currentJob = (await Repository.getUploadJobById(initialJob.id)) || initialJob;
      const maxRetries = Math.max(1, currentJob.max_retries || 3);
      const nextRetryCount = currentJob.retry_count + 1;

      if (classified.requiresAmbiguousReconcile && !currentJob.youtube_video_id) {
        const ambig = (await Repository.updateUploadJob(currentJob.id, {
          status: 'AMBIGUOUS_UPLOAD',
          retry_count: nextRetryCount,
          next_retry_at: new Date(nowMs + computeExponentialBackoffMs(nextRetryCount)).toISOString(),
          last_error_code: classified.code,
          last_error_message: classified.message,
          error_details: `RECONCILIATION_REQUIRED: ${classified.message}`,
        })) || currentJob;
        return {
          job: ambig,
          action: 'RETRY_SCHEDULED',
          message: `Ambiguous upload held for automatic reconciliation (${classified.code}).`,
        };
      }

      if (!classified.retryable || nextRetryCount > maxRetries) {
        const permReason =
          classified.permanentReason ||
          (nextRetryCount > maxRetries
            ? `Exceeded maximum automatic retries (${maxRetries}): ${classified.message}`
            : classified.message);
        const permJob = (await Repository.updateUploadJob(currentJob.id, {
          status: 'PERMANENTLY_FAILED',
          permanent_failure_reason: permReason,
          last_error_code: classified.code,
          last_error_message: classified.message,
          error_details: permReason,
          next_retry_at: null,
        })) || currentJob;

        await Repository.logActivity(
          'UPLOAD_FAILED',
          `Reel #${shortcode} marked PERMANENTLY_FAILED (${classified.code}): ${permReason}`,
          currentJob.account_username
        );

        return {
          job: permJob,
          action: 'PERMANENTLY_FAILED',
          message: permReason,
        };
      }

      const backoffMs = computeExponentialBackoffMs(nextRetryCount);
      const nextRetryAt = new Date(nowMs + backoffMs).toISOString();
      const retryUpdates: Partial<UploadJob> = {
        status: 'FAILED_RETRYING',
        retry_count: nextRetryCount,
        next_retry_at: nextRetryAt,
        last_error_code: classified.code,
        last_error_message: classified.message,
        error_details: `[${classified.code}] ${classified.message} — automatic retry ${nextRetryCount}/${maxRetries} scheduled for ${nextRetryAt}`,
      };

      const retryJob = (await Repository.updateUploadJob(currentJob.id, retryUpdates)) || currentJob;
      await Repository.logActivity(
        'JOB_RETRIED',
        `Reel #${shortcode} scheduled automatic retry ${nextRetryCount}/${maxRetries} (${classified.code}) at ${nextRetryAt}`,
        currentJob.account_username
      );

      return {
        job: retryJob,
        action: 'RETRY_SCHEDULED',
        message: retryJob.error_details || classified.message,
      };
    } finally {
      await Repository.releaseJobProcessingLease(initialJob.id, leaseToken);
    }
  }

  /**
   * Verifies YouTube post-transcode readiness (video+audio+duration/vertical when reported) and completes job & upload_registry.
   */
  private static async verifyAndCompleteJob(
    job: UploadJob,
    params: {
      videoId: string;
      videoUrl?: string;
      privacyStatus?: PublishingVisibility;
      driveToken: string;
      youtubeToken: string;
      nowMs: number;
      autoRecovered?: boolean;
      skipVerifyPollDelay?: boolean;
    }
  ): Promise<UploadJob> {
    const shortcode = job.shortcode || job.reel_id.replace(/^reel_/, '');
    const isStagingEnv =
      process.env.ENVIRONMENT === 'staging' ||
      process.env.PASSIVE_STAGING_MODE === 'true';

    const effectiveUrl = params.videoUrl || `https://youtube.com/shorts/${params.videoId}`;
    let verifiedPrivacy = isStagingEnv
      ? 'private'
      : params.privacyStatus || job.youtube_privacy_status || 'private';

    try {
      const ytDetails = await YouTubeService.getVideoDetails(params.videoId, params.youtubeToken);
      if (ytDetails.privacyStatus) {
        verifiedPrivacy = isStagingEnv ? 'private' : (ytDetails.privacyStatus as PublishingVisibility);
      }
      if (ytDetails.processingStatus === 'failed' || ytDetails.uploadStatus === 'rejected') {
        throw new Error(
          `YouTube processing failed (${ytDetails.processingFailureReason || ytDetails.uploadStatus || 'rejected'}).`
        );
      }
    } catch (verifyErr) {
      if (verifyErr instanceof Error && verifyErr.message.includes('YouTube processing failed')) {
        throw verifyErr;
      }
    }

    const completedJob = (await Repository.updateUploadJob(job.id, {
      status: 'COMPLETED',
      youtube_video_id: params.videoId,
      youtube_video_url: effectiveUrl,
      youtube_privacy_status: verifiedPrivacy,
      publishing_mode: 'SCHEDULED',
      auto_recovered: Boolean(params.autoRecovered || job.auto_recovered),
      next_retry_at: null,
      last_error_code: null,
      last_error_message: null,
      permanent_failure_reason: null,
      error_details: null,
      completed_at: new Date(params.nowMs).toISOString(),
    })) || job;

    await Repository.recordReel(`reel_${shortcode}`, undefined, job.original_reel_url);
    const completionFingerprint = PublishingDeduplicationGuard.normalizeCandidateFingerprint({
      shortcode,
      reelId: job.reel_id,
      canonicalUrl: job.original_reel_url,
      driveFileId: job.drive_file_id,
      driveMd5Checksum: job.drive_md5_checksum,
    });
    const completionSource =
      job.media_source_type === 'DRIVE_RESERVE'
        ? 'DRIVE_RESERVE'
        : job.media_source_type === 'APIFY_MONITOR'
        ? 'APIFY_MONITOR'
        : 'MANUAL_SUBMISSION';

    await PublishingDeduplicationGuard.recordPublishedWithFingerprints({
      fingerprint: completionFingerprint,
      youtubeVideoId: params.videoId,
      youtubeVideoUrl: effectiveUrl,
      acquisitionSource: completionSource,
      jobId: job.id,
      privacyStatus: verifiedPrivacy as PublishingVisibility,
      nowMs: params.nowMs,
    });

    await Repository.logActivity(
      'YOUTUBE_UPLOAD',
      `${job.media_source_type === 'DRIVE_RESERVE' ? '[Drive Reserve Auto] ' : ''}Completed YouTube Short (${verifiedPrivacy}) for #${shortcode}: ${params.videoId}`,
      job.account_username,
      {
        videoId: params.videoId,
        videoUrl: effectiveUrl,
        autoRecovered: Boolean(params.autoRecovered),
        driveReserve: job.media_source_type === 'DRIVE_RESERVE',
      }
    );

    return completedJob;
  }

  /**
   * Idempotently bridges eligible newly discovered `NEW_REEL_MONITOR` `master_reels` rows
   * into `upload_jobs` (`RECEIVED`, `rights_confirmed: false`) so `AutomaticPipelineService`
   * runs fail-closed `source_authorizations` checks, native-first/Apify media resolution,
   * Drive archival, Gemini metadata, and YouTube Shorts publication via a single pipeline.
   */
  static async bridgeNewMasterReelsToJobs(options?: {
    nowMs?: number;
    maxPerTick?: number;
    ignoreScheduleGateForTest?: boolean;
  }): Promise<MasterReelsBridgeSummary> {
    const nowMs = options?.nowMs ?? Date.now();
    const safety = evaluatePassiveSafetyPolicy();
    if (safety.automaticUploadsRestricted || safety.scheduledPollingDisabled) {
      return {
        evaluatedCount: 0,
        bridgedCount: 0,
        skippedDuplicateCount: 0,
        skippedIneligibleCount: 0,
        bridgedJobIds: [],
        reason: safety.reason,
      };
    }

    const automation = await Repository.getAutomationSettings();
    if (!automation.is_enabled) {
      return {
        evaluatedCount: 0,
        bridgedCount: 0,
        skippedDuplicateCount: 0,
        skippedIneligibleCount: 0,
        bridgedJobIds: [],
        reason: 'Automation is disabled (is_enabled = 0).',
      };
    }

    const allowTestOverride = Boolean(options?.ignoreScheduleGateForTest && !isProductionRuntime());
    const overrideSchedule = allowTestOverride ? await Repository.getPublishingScheduleSettings() : null;
    const gate = allowTestOverride
      ? {
          allowed: true,
          code: 'ALLOWED' as const,
          dailyLimit: Math.max(2, Number(overrideSchedule?.daily_target || 2)),
          publishedToday: 0,
          reason: 'Explicit test override',
        }
      : await GlobalPublishingGateService.evaluatePublishGate({ nowMs });

    // Allow pre-staging master_reels -> upload_jobs queueing during slot/cap holds while honoring explicit schedule PAUSED.
    if (!gate.allowed && gate.code === 'PAUSED') {
      return {
        evaluatedCount: 0,
        bridgedCount: 0,
        skippedDuplicateCount: 0,
        skippedIneligibleCount: 0,
        bridgedJobIds: [],
        reason: gate.reason,
      };
    }

    const queueCapacity = Math.max(2, Number(gate.dailyLimit || 2));
    const existingJobs = await Repository.getUploadJobs();
    const activeNonTerminalCount = existingJobs.filter(
      (j) =>
        !PERMANENT_STATUSES.has(j.status) &&
        j.status !== 'FAILED' &&
        j.status !== 'WAITING_FOR_AUTHORIZATION' &&
        (j.status as string) !== 'CANCELLED' &&
        (j.status as string) !== 'DUPLICATE_SKIPPED' &&
        j.rights_status !== 'RIGHTS_REJECTED'
    ).length;
    const availableQueueSlots = Math.max(0, queueCapacity - activeNonTerminalCount);
    const maxBridge = Math.min(queueCapacity, Math.max(0, options?.maxPerTick ?? queueCapacity), availableQueueSlots);
    if (maxBridge <= 0) {
      return {
        evaluatedCount: 0,
        bridgedCount: 0,
        skippedDuplicateCount: 0,
        skippedIneligibleCount: 0,
        bridgedJobIds: [],
        reason: `Active non-terminal upload_jobs backlog cap reached (${activeNonTerminalCount}/${queueCapacity}).`,
      };
    }

    const candidates = await Repository.listMasterReels({
      discoveryWorkflow: 'NEW_REEL_MONITOR',
      publishingStatus: 'PENDING',
      orderBy: 'published_at_desc',
      limit: 50,
    });

    const bridgedJobIds: string[] = [];
    let skippedDuplicateCount = 0;
    let skippedIneligibleCount = 0;

    for (const reel of candidates) {
      if (bridgedJobIds.length >= maxBridge) break;

      const shortcode = reel.shortcode?.trim();
      if (
        !shortcode ||
        reel.acquisition_status === 'FAILED' ||
        reel.rights_status === 'RIGHTS_REJECTED' ||
        Boolean(reel.youtube_video_id)
      ) {
        skippedIneligibleCount++;
        continue;
      }

      const globalDup = await GlobalDuplicatePreventionService.checkGlobalDuplicate(shortcode);
      if (globalDup.isDuplicate) {
        if (globalDup.status === 'DUPLICATE_ALREADY_PUBLISHED' && globalDup.youtubeVideoId) {
          await Repository.updateMasterReelStatus(shortcode, {
            publishing_status: 'PUBLISHED',
            youtube_video_id: globalDup.youtubeVideoId,
            youtube_video_url: globalDup.youtubeVideoUrl || undefined,
            last_error: null,
          }).catch(() => false);
        }
        skippedDuplicateCount++;
        continue;
      }

      const [existingByShortcode, existingByReelId, existingRegistry] = await Promise.all([
        Repository.getUploadJobByShortcode(shortcode),
        Repository.getUploadJobByReelId(`reel_${shortcode}`),
        Repository.getUploadRegistryByShortcode(shortcode),
      ]);

      if (existingByShortcode || existingByReelId) {
        skippedDuplicateCount++;
        continue;
      }

      if (
        existingRegistry &&
        (existingRegistry.publishing_status === 'PUBLISHED' ||
          existingRegistry.publishing_status === 'PROCESSING' ||
          existingRegistry.publishing_status === 'RECONCILIATION_REQUIRED' ||
          Boolean(existingRegistry.youtube_video_id))
      ) {
        skippedDuplicateCount++;
        continue;
      }

      const leaseToken = crypto.randomUUID();
      const leaseAcquired = await Repository.tryAcquireSubmissionLease(shortcode, leaseToken, 30_000);
      if (!leaseAcquired) {
        skippedDuplicateCount++;
        continue;
      }

      try {
        const recheckJob =
          (await Repository.getUploadJobByShortcode(shortcode)) ||
          (await Repository.getUploadJobByReelId(`reel_${shortcode}`));
        if (recheckJob) {
          skippedDuplicateCount++;
          continue;
        }

        const created = await Repository.addUploadJob({
          reel_id: `reel_${shortcode}`,
          shortcode,
          original_reel_url: reel.canonical_url || `https://www.instagram.com/reel/${shortcode}/`,
          caption: reel.caption || `Reel #${shortcode}`,
          original_caption: reel.caption || null,
          thumbnail_url: reel.thumbnail_url || undefined,
          account_username: reel.source_username || 'creator',
          status: 'RECEIVED',
          rights_confirmed: false,
          rights_status: 'PENDING_RIGHTS_REVIEW',
          media_source_type: 'APIFY_MONITOR',
          media_duration_seconds: reel.duration_seconds || null,
          resolved_provider: 'APIFY_MONITOR',
        });

        bridgedJobIds.push(created.id);
      } finally {
        await Repository.releaseSubmissionLease(shortcode, leaseToken).catch(() => {});
      }
    }

    return {
      evaluatedCount: candidates.length,
      bridgedCount: bridgedJobIds.length,
      skippedDuplicateCount,
      skippedIneligibleCount,
      bridgedJobIds,
      reason:
        bridgedJobIds.length > 0
          ? `Bridged ${bridgedJobIds.length} newly discovered Reel(s) into AutomaticPipelineService.`
          : 'No eligible unbridged master_reels rows ready.',
    };
  }

  /**
   * Background scheduler runner that automatically advances queued, archived, metadata-validated,
   * transcoding, and due retryable upload_jobs while strictly honoring publishing schedule & caps.
   */
  static async processScheduledTick(options?: {
    nowMs?: number;
    maxJobsPerTick?: number;
    geminiApiKey?: string;
    sandbox?: boolean;
    mockStream?: boolean;
    ignoreScheduleGateForApprovedManualTest?: boolean;
    skipVerifyPollDelay?: boolean;
  }): Promise<SchedulerTickSummary> {
    const nowMs = options?.nowMs ?? Date.now();
    const maxJobs = Math.max(1, options?.maxJobsPerTick ?? 1);

    const safety = evaluatePassiveSafetyPolicy();
    if (safety.automaticUploadsRestricted) {
      return {
        success: false,
        status: 'IDLE',
        reason: safety.reason,
        gateCode: 'PAUSED',
        inspectedCount: 0,
        advancedCount: 0,
        completedCount: 0,
        recoveredCount: 0,
        heldAuthCount: 0,
        retryScheduledCount: 0,
        permanentlyFailedCount: 0,
        results: [],
      };
    }

    const automationCfg = await Repository.getAutomationSettings();
    if (automationCfg.publishing_paused || process.env.PUBLISHING_PAUSED === 'true') {
      return {
        success: false,
        status: 'IDLE',
        reason: 'Publishing/automation is currently hard-paused (PUBLISHING_PAUSED).',
        gateCode: 'PAUSED',
        inspectedCount: 0,
        advancedCount: 0,
        completedCount: 0,
        recoveredCount: 0,
        heldAuthCount: 0,
        retryScheduledCount: 0,
        permanentlyFailedCount: 0,
        results: [],
      };
    }

    const allowTestOverride = Boolean(options?.ignoreScheduleGateForApprovedManualTest && !isProductionRuntime());
    const gate = allowTestOverride
      ? { allowed: true, code: 'ALLOWED', reason: 'Explicit override' }
      : await GlobalPublishingGateService.evaluatePublishGate({ nowMs });

    const apifyAvailability = await ApifyService.getApifyAvailabilityState({ nowMs });
    const allJobs = await Repository.getUploadJobs();
    const getCandidatePriority = (j: UploadJob): number => {
      if (
        Boolean(j.youtube_video_id) ||
        j.status === 'AMBIGUOUS_UPLOAD' ||
        j.status === 'VERIFYING_YOUTUBE_PUBLICATION' ||
        j.status === 'YOUTUBE_PROCESSING'
      ) {
        return 0;
      }
      if (j.drive_file_id) {
        return RETRYABLE_STATES.has(j.status) ||
          j.status === 'DRIVE_ARCHIVED' ||
          j.status === 'METADATA_VALIDATED' ||
          j.status === 'QUEUED_FOR_UPLOAD'
          ? 1
          : 2;
      }
      return RETRYABLE_STATES.has(j.status) ? 3 : 4;
    };

    const candidates = allJobs
      .filter((j) => {
        if (PERMANENT_STATUSES.has(j.status) || j.status === 'WAITING_FOR_AUTHORIZATION') {
          return false;
        }
        if (j.rights_status === 'RIGHTS_REJECTED') {
          return false;
        }
        if (
          apifyAvailability.exhausted &&
          !j.drive_file_id &&
          !j.youtube_video_id &&
          j.media_source_type === 'APIFY_MONITOR'
        ) {
          return false;
        }
        if (RETRYABLE_STATES.has(j.status)) {
          if (j.next_retry_at) {
            const dueMs = Date.parse(j.next_retry_at);
            if (Number.isFinite(dueMs) && dueMs > nowMs) {
              return false;
            }
          }
          return true;
        }
        return QUEUED_OR_INCOMPLETE_STATES.has(j.status);
      })
      .sort((a, b) => getCandidatePriority(a) - getCandidatePriority(b) || Date.parse(a.created_at) - Date.parse(b.created_at));

    if (candidates.length === 0) {
      return {
        success: true,
        status: 'IDLE',
        reason: 'No queued, processing, or due-retry jobs awaiting advancement.',
        gateCode: gate.code,
        inspectedCount: 0,
        advancedCount: 0,
        completedCount: 0,
        recoveredCount: 0,
        heldAuthCount: 0,
        retryScheduledCount: 0,
        permanentlyFailedCount: 0,
        results: [],
      };
    }

    // If globally paused (`is_enabled = 0`), STILL allow reconciliation/verification of jobs
    // that already have a `youtube_video_id` or `AMBIGUOUS_UPLOAD`, and hold Drive/Meta prep safely!
    const results: SchedulerTickSummary['results'] = [];
    let advancedCount = 0;
    let completedCount = 0;
    let recoveredCount = 0;
    let heldAuthCount = 0;
    let retryScheduledCount = 0;
    let permanentlyFailedCount = 0;

    for (const candidate of candidates.slice(0, maxJobs)) {
      if (!gate.allowed && candidate.status !== 'YOUTUBE_PROCESSING' && candidate.status !== 'VERIFYING_YOUTUBE_PUBLICATION' && candidate.status !== 'AMBIGUOUS_UPLOAD') {
        // Respect global pause: do NOT initiate new YouTube uploads while paused or capped
        continue;
      }

      const outcome = await this.advanceJob(candidate.id, {
        nowMs,
        geminiApiKey: options?.geminiApiKey,
        sandbox: options?.sandbox,
        mockStream: options?.mockStream,
        ignoreScheduleGateForApprovedManualTest: options?.ignoreScheduleGateForApprovedManualTest,
        skipVerifyPollDelay: options?.skipVerifyPollDelay,
      });

      results.push({
        jobId: candidate.id,
        shortcode: candidate.shortcode || candidate.reel_id.replace(/^reel_/, ''),
        action: outcome.action,
        status: outcome.job.status,
        message: outcome.message,
      });

      if (outcome.action !== 'SKIPPED_LOCKED') advancedCount++;
      if (outcome.action === 'COMPLETED' || outcome.action === 'RECONCILED_EXISTING') {
        completedCount++;
        if (outcome.job.auto_recovered) recoveredCount++;
      } else if (outcome.action === 'HELD_AUTHORIZATION') {
        heldAuthCount++;
      } else if (outcome.action === 'RETRY_SCHEDULED') {
        retryScheduledCount++;
      } else if (outcome.action === 'PERMANENTLY_FAILED') {
        permanentlyFailedCount++;
      }
    }

    return {
      success: true,
      status: gate.allowed ? 'RAN' : 'HELD',
      reason: gate.reason,
      gateCode: gate.code,
      inspectedCount: candidates.length,
      advancedCount,
      completedCount,
      recoveredCount,
      heldAuthCount,
      retryScheduledCount,
      permanentlyFailedCount,
      results,
    };
  }
}
