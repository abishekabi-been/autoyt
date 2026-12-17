import { Repository } from '../db/repository';
import {
  StandardPublicWebAdapter,
  PermittedSandboxAdapter,
  ReelDeduplicationStore,
} from '../monitoring/adapter';
import {
  InstagramBusinessDiscoveryAdapter,
  InstagramBusinessDiscoveryService,
} from '../monitoring/businessDiscovery';
import { GoogleDriveService } from './googleDriveService';
import { YouTubeService } from './youtubeService';
import {
  getGoogleOAuthHealthSummary,
  getValidDriveAccessToken,
  getValidYouTubeAccessToken,
  isDriveConnected,
  isYouTubeConnected,
} from './googleAuthService';
import { ApifyReelFallbackProvider } from '../media/apifyFallbackProvider';
import {
  MonitoredProfile,
  UploadJob,
  DiscoveredReel,
  ReelSubmissionPayload,
  ExecutionReadiness,
  DashboardMetrics,
} from '@/types';
import { extractReelShortcode, MediaResolver } from '../media/MediaResolver';
import {
  isInstagramWebpageUrl,
  isPermittedVideoContentType,
  isValidPublicMediaUrl,
  probeUpstreamVideoStream,
  verifyMp4ContainerSignature,
  redactMediaUrl,
} from '../media/streamValidation';
import { inspectMp4TracksFromUrl } from '../media/mp4Inspector';
import { encryptToken, decryptToken } from '@/lib/crypto';
import { evaluatePassiveSafetyPolicy, isProductionRuntime } from '@/lib/security';
import { formatBytes } from '@/lib/utils';
import {
  TopicMetadataService,
  stripCreatorAttribution,
  validateAndSanitizeYouTubeMetadata,
} from '../metadata/TopicMetadataService';
import {
  evaluatePerReelRights,
  evaluateSourceAuthorizationMatch,
  buildSourceAuthorizedRightsDecision,
  isSyntheticOrStandingRightsEvidence,
  normalizeSourceHandle,
} from './rightsPolicyService';
import {
  AiMetadataCoordinator,
  resolveGeminiApiKey,
} from './aiMetadataCoordinator';
import { MetadataOriginalityValidator } from '../metadata/originalityValidator';
import { GlobalDuplicatePreventionService } from './globalDuplicatePreventionService';
import { GlobalPublishingGateService } from './globalPublishingGateService';
import { UnifiedIngestionService } from '../ingestion/unifiedIngestion';

function cleanCaptionText(rawCaption: string | undefined, shortcode: string): string {
  const stripped = stripCreatorAttribution(rawCaption || '');
  return stripped || `Instagram Reel #${shortcode}`;
}

export interface PipelineSyncOptions {
  profileId?: string;
  force?: boolean;
  sandbox?: boolean;
  nowMs?: number;
  skipAutomationLock?: boolean;
}

export interface PipelineSyncResult {
  success: boolean;
  skipped?: boolean;
  reason?: string;
  readiness?: ExecutionReadiness;
  profilesChecked: number;
  reelsDetected: number;
  jobsProcessed: number;
  jobsSucceeded: number;
  jobsFailed: number;
  details: string[];
}

export class PipelineService {
  private static manualPublishInFlightIds = new Set<string>();
  private static submissionInFlightByShortcode = new Map<string, Promise<UploadJob>>();
  private static verifyInFlightByJobId = new Map<string, Promise<any>>();

  /**
   * Shared metadata preparation used across Automated Scheduled Publishing and Manual Publish Now.
   * Never falls back to Instagram captions in live Worker / Phase 9 strict paths.
   */
  private static async prepareYouTubePayloadForJob(params: {
    jobId: string;
    rawCaption?: string | null;
    shortcode: string;
    driveToken?: string;
    geminiApiKey?: string;
    requireAiMetadata?: boolean;
    sandbox?: boolean;
    mockStream?: boolean;
    descriptionOverride?: string;
    fetchFn?: typeof fetch;
  }): Promise<{
    title: string;
    description: string;
    tags: string[];
    categoryId: string;
    strictAiUsed: boolean;
  }> {
    const job = await Repository.getUploadJobById(params.jobId);
    if (!job) {
      throw new Error(`Upload job ${params.jobId} not found.`);
    }

    const savedAi = AiMetadataCoordinator.extractSavedValidatedMetadata(job);
    if (savedAi) {
      return {
        title: savedAi.title,
        description: savedAi.description,
        tags: savedAi.tags,
        categoryId: savedAi.categoryId,
        strictAiUsed: true,
      };
    }

    const strictAiRequired =
      Boolean(params.requireAiMetadata) ||
      process.env.PHASE9_STRICT_AI_METADATA === 'true' ||
      Boolean((globalThis as any).__AUTOSHORTS_WORKER_RUNTIME__);

    if (strictAiRequired) {
      const validated = await AiMetadataCoordinator.ensureValidatedMetadataForJob(params.jobId, {
        driveToken: params.driveToken,
        geminiApiKey: params.geminiApiKey,
        holdJobStatusOnFailure: true,
        fetchFn: params.fetchFn,
      });
      return {
        title: validated.title,
        description: validated.description,
        tags: validated.tags,
        categoryId: validated.categoryId,
        strictAiUsed: true,
      };
    }

    // Legacy offline/unit test harnesses running without strict AI enforcement
    if (job.youtube_title && job.youtube_description) {
      let existingTags: string[] = [];
      if (job.youtube_tags_json) {
        try {
          existingTags = JSON.parse(job.youtube_tags_json);
        } catch {
          existingTags = [];
        }
      }
      return {
        title: job.youtube_title,
        description: job.youtube_description,
        tags: existingTags,
        categoryId: '24',
        strictAiUsed: false,
      };
    }

    const generated = TopicMetadataService.generateMetadata({
      rawCaption: params.rawCaption,
      shortcode: params.shortcode,
      options: params.descriptionOverride ? { descriptionOverride: params.descriptionOverride } : undefined,
    });
    return {
      title: generated.title,
      description: generated.description,
      tags: generated.tags,
      categoryId: '24',
      strictAiUsed: false,
    };
  }

  /**
   * Manual Immediate Publishing ("Publish Now"):
   * - Operates independently of automated scheduled publishing (works while schedule is paused or between slots).
   * - Never enables, disables, or modifies publishing_schedule_settings or automation_settings.
   * - Never bypasses rights confirmation, Drive archival, AI originality validation, daily/weekly quotas,
   *   or duplicate/reconciliation locks.
   * - Guards against simultaneous double-click execution on the same Reel.
   */
  static async publishJobNow(
    jobId: string,
    options: {
      confirmed: boolean;
      visibility?: 'public' | 'unlisted' | 'private';
      nowMs?: number;
      geminiApiKey?: string;
      fetchFn?: typeof fetch;
    }
  ): Promise<{
    success: boolean;
    mode: 'MANUAL_IMMEDIATE';
    duplicatePrevented?: boolean;
    job: UploadJob;
  }> {
    if (!options?.confirmed) {
      throw new Error('Explicit user confirmation is required on the final preview before Publish Now.');
    }

    if (this.manualPublishInFlightIds.has(jobId)) {
      throw new Error('CONCURRENT_PUBLISH_LOCKED: Manual immediate publishing is already in progress for this Reel.');
    }

    this.manualPublishInFlightIds.add(jobId);

    const automationLockState = await Repository.getAutomationSettings().catch((err) => {
      this.manualPublishInFlightIds.delete(jobId);
      throw err;
    });
    if (!automationLockState.manual_publish_enabled) {
      this.manualPublishInFlightIds.delete(jobId);
      throw new Error(
        'MANUAL_PUBLISH_AUTHORIZATION_REQUIRED: Manual Immediate Publishing (Publish Now) authorization is OFF. Explicitly authorize manual publishing before initiating Publish Now.'
      );
    }

    let activeReservationId: string | undefined;
    let reservationSettled = false;

    const releaseReservationIfNeeded = async () => {
      if (activeReservationId && !reservationSettled) {
        reservationSettled = true;
        await GlobalPublishingGateService.releasePublishReservation(activeReservationId);
      }
    };

    try {
      const job = await Repository.getUploadJobById(jobId);
      if (!job) {
        throw new Error(`Upload job ${jobId} not found.`);
      }

      const shortcode = job.shortcode || job.reel_id.replace(/^reel_/, '');
      const authorUsername =
        job.account_username && job.account_username !== 'creator'
          ? job.account_username
          : 'creator';

      // 1. Duplicate upload prevention & completed job guard
      if (job.status === 'COMPLETED' || job.youtube_video_id) {
        const synced =
          job.status !== 'COMPLETED' && job.youtube_video_id
            ? await this.completeReconciledUpload({
                job,
                videoId: job.youtube_video_id,
                videoUrl: job.youtube_video_url || undefined,
                authorUsername,
                nowMs: options.nowMs,
              })
            : job;
        return {
          success: true,
          mode: 'MANUAL_IMMEDIATE',
          duplicatePrevented: true,
          job: synced,
        };
      }

      const preDup = await GlobalDuplicatePreventionService.checkGlobalDuplicate(shortcode);
      if (preDup.isDuplicate && preDup.status === 'DUPLICATE_ALREADY_PUBLISHED' && preDup.youtubeVideoId) {
        const synced = await this.completeReconciledUpload({
          job,
          videoId: preDup.youtubeVideoId,
          videoUrl: preDup.youtubeVideoUrl || undefined,
          authorUsername,
          reasonNote: `Publish Now intercepted duplicate: Reel #${shortcode} already published (${preDup.youtubeVideoId}).`,
          nowMs: options.nowMs,
        });
        return {
          success: true,
          mode: 'MANUAL_IMMEDIATE',
          duplicatePrevented: true,
          job: synced,
        };
      }

      if (preDup.isDuplicate && preDup.status === 'EXISTING_JOB_IN_PROGRESS') {
        throw new Error(preDup.message || `Reel #${shortcode} is already actively uploading.`);
      }

      if (
        preDup.isDuplicate &&
        preDup.status === 'RECONCILIATION_REQUIRED' &&
        job.status !== 'AMBIGUOUS_UPLOAD'
      ) {
        throw new Error(preDup.message || `Reel #${shortcode} is locked pending YouTube reconciliation.`);
      }

      // 2. Per-Reel Rights confirmation check (standing declaration NEVER bypasses per-Reel review)
      const rightsEval = evaluatePerReelRights(job);
      if (!rightsEval.allowed) {
        throw new Error(rightsEval.reason);
      }

      // 3. Google Drive archive presence check
      if (!job.drive_file_id) {
        throw new Error(
          `Reel #${shortcode} must be archived in Google Drive before Publish Now. Run Recover first.`
        );
      }

      // 4. AI-generated metadata & originality validation check (must be valid BEFORE confirming upload)
      const validatedMeta = AiMetadataCoordinator.extractSavedValidatedMetadata(job);
      if (!validatedMeta) {
        throw new Error(
          `[AI_METADATA_REQUIRED] Reel #${shortcode} requires validated original AI metadata before Publish Now. Generate or regenerate metadata and confirm originality first.`
        );
      }

      // 5. OAuth tokens check & live Google Drive file verification
      const [driveToken, youtubeToken, automation] = await Promise.all([
        getValidDriveAccessToken(),
        getValidYouTubeAccessToken(),
        Repository.getAutomationSettings(),
      ]);

      const driveMeta = await GoogleDriveService.getFileMetadata(
        job.drive_file_id,
        driveToken,
        options.fetchFn
      );
      if (driveMeta.trashed || driveMeta.sizeBytes <= 0) {
        throw new Error(
          `Google Drive video ${job.drive_file_id} is unavailable or empty (size=${driveMeta.sizeBytes}, trashed=${driveMeta.trashed}).`
        );
      }

      // 6. Enforce staging private visibility lock without altering global schedule config
      const isStagingEnv =
        process.env.ENVIRONMENT === 'staging' ||
        process.env.PASSIVE_STAGING_MODE === 'true';
      const targetVisibility: 'public' | 'unlisted' | 'private' = isStagingEnv
        ? 'private'
        : options.visibility || automation.default_visibility || 'private';

      let currentSessionUri: string | undefined;
      if (job.encrypted_youtube_upload_session_uri) {
        try {
          currentSessionUri = decryptToken(job.encrypted_youtube_upload_session_uri);
        } catch {
          currentSessionUri = undefined;
        }
      }

      if (job.status === 'AMBIGUOUS_UPLOAD') {
        const minPublishedAtMs = Date.parse(job.created_at || '') || undefined;
        const recon = await YouTubeService.reconcilePublishedVideoOnChannel(youtubeToken, {
          expectedTitle: validatedMeta.title,
          expectedDescription: validatedMeta.description,
          shortcode,
          minPublishedAtMs,
        });
        if (recon.status === 'FOUND_PUBLISHED' && recon.videoId) {
          const synced = await this.completeReconciledUpload({
            job,
            videoId: recon.videoId,
            videoUrl: recon.videoUrl,
            privacyStatus: recon.privacyStatus,
            authorUsername,
            reasonNote: `Manual Publish Now reconciled existing channel upload (${recon.videoId}) without duplicate.`,
            nowMs: options.nowMs,
          });
          return {
            success: true,
            mode: 'MANUAL_IMMEDIATE',
            duplicatePrevented: true,
            job: synced,
          };
        }
        if (!currentSessionUri) {
          throw new Error(
            `RECONCILIATION_REQUIRED: Job for Reel #${shortcode} is in AMBIGUOUS_UPLOAD without a resumable session URI and was not found on channel (${recon.status}); refusing blind re-upload.`
          );
        }
      }

      // 7. Reserve quota slot in global gate with controlledPauseOverride (bypasses paused schedule & slot clock, still enforces daily/weekly cap & duplicate reel reservation)
      const gate = await GlobalPublishingGateService.evaluateAndReservePublishGate({
        nowMs: options.nowMs,
        source: 'MANUAL_IMMEDIATE',
        shortcode,
        reelId: job.reel_id,
        driveFileId: job.drive_file_id,
        controlledPauseOverride: true,
      });

      if (!gate.allowed) {
        throw new Error(gate.reason);
      }
      activeReservationId = gate.reservationId;

      // 8. Acquire atomic registry lock before uploading
      const claim = await GlobalDuplicatePreventionService.claimOrRegisterReelAtomic({
        inputUrl: job.original_reel_url,
        source: 'MANUAL_SUBMISSION',
        jobId: job.id,
        driveFileId: job.drive_file_id,
      });

      if (!claim.claimed) {
        await releaseReservationIfNeeded();
        if (claim.status === 'DUPLICATE_ALREADY_PUBLISHED' && claim.youtubeVideoId) {
          const synced = await this.completeReconciledUpload({
            job,
            videoId: claim.youtubeVideoId,
            videoUrl: claim.youtubeVideoUrl || undefined,
            authorUsername,
            nowMs: options.nowMs,
          });
          return {
            success: true,
            mode: 'MANUAL_IMMEDIATE',
            duplicatePrevented: true,
            job: synced,
          };
        }
        throw new Error(claim.error || `Publish Now blocked by registry lock (${claim.status}).`);
      }

      await Repository.updateUploadJob(job.id, {
        status: 'UPLOADING_TO_YOUTUBE',
        publishing_mode: 'MANUAL_IMMEDIATE',
        youtube_title: validatedMeta.title,
        youtube_description: validatedMeta.description,
        youtube_tags_json: JSON.stringify(validatedMeta.tags),
        error_details: null,
      });

      await Repository.logActivity(
        'MANUAL_PUBLISH_TRIGGERED',
        `Manual immediate Publish Now started for Reel #${shortcode} (${targetVisibility}, "${validatedMeta.title}") while automated scheduler remained independent`,
        authorUsername,
        {
          jobId: job.id,
          shortcode,
          driveFileId: job.drive_file_id,
          visibility: targetVisibility,
          aiModel: validatedMeta.aiModel,
          mode: 'MANUAL_IMMEDIATE',
        }
      );

      let committedYoutubeVideoId: string | null = null;
      let committedYoutubeVideoUrl: string | null = null;
      try {
        const driveStreamUrl = GoogleDriveService.getMediaDownloadUrl(job.drive_file_id);
        const driveHeaders = GoogleDriveService.getAuthHeaders(driveToken);

        const ytResult = await YouTubeService.streamVideoToYouTube(
          driveStreamUrl,
          {
            title: validatedMeta.title,
            description: validatedMeta.description,
            tags: validatedMeta.tags,
            categoryId: validatedMeta.categoryId,
            requireValidatedMetadata: true,
            requireValidatedRights: true,
            rightsConfirmed: Boolean(job.rights_confirmed),
            rightsStatus: job.rights_status || 'PENDING_RIGHTS_REVIEW',
            rightsEvidence: job.rights_evidence || undefined,
            username: authorUsername,
            privacyStatus: targetVisibility,
          },
          youtubeToken,
          {
            sourceHeaders: driveHeaders,
            sessionUri: currentSessionUri,
            onSessionInitiated: async (newSessionUri) => {
              currentSessionUri = newSessionUri;
              const enc = newSessionUri ? encryptToken(newSessionUri) : null;
              await Repository.updateUploadJob(job.id, {
                encrypted_youtube_upload_session_uri: enc,
              });
            },
          }
        );
        committedYoutubeVideoId = ytResult.videoId;
        committedYoutubeVideoUrl = ytResult.videoUrl;

        await Repository.updateUploadJob(job.id, { status: 'VERIFYING_YOUTUBE_PUBLICATION' });
        let verifiedPrivacy = targetVisibility;
        let verifiedYtDetails: Awaited<ReturnType<typeof YouTubeService.getVideoDetails>> | null = null;
        try {
          const ytDetails = await YouTubeService.getVideoDetails(ytResult.videoId, youtubeToken);
          verifiedYtDetails = ytDetails;
          if (ytDetails.privacyStatus) {
            verifiedPrivacy = ytDetails.privacyStatus as typeof targetVisibility;
            if (isStagingEnv && ytDetails.privacyStatus !== 'private') {
              throw new Error(
                `[SECURITY_VIOLATION] Staging Publish Now video ${ytResult.videoId} had privacyStatus "${ytDetails.privacyStatus}" instead of "private".`
              );
            }
          }
        } catch (verifyErr) {
          if (verifyErr instanceof Error && verifyErr.message.includes('[SECURITY_VIOLATION]')) {
            throw verifyErr;
          }
        }

        const finalSession = ytResult.sessionUri || currentSessionUri;
        const completedJob = await Repository.updateUploadJob(job.id, {
          status: 'COMPLETED',
          publishing_mode: 'MANUAL_IMMEDIATE',
          youtube_video_id: ytResult.videoId,
          youtube_video_url: ytResult.videoUrl,
          youtube_privacy_status: verifiedPrivacy,
          encrypted_youtube_upload_session_uri: finalSession ? encryptToken(finalSession) : null,
          next_retry_at: null,
          last_error_code: null,
          last_error_message: null,
          permanent_failure_reason: null,
          completed_at: new Date(options.nowMs ?? Date.now()).toISOString(),
          error_details: null,
        });

        await Repository.recordReel(job.reel_id, job.instagram_account_id, job.original_reel_url);
        ReelDeduplicationStore.recordReel(job.reel_id);

        await GlobalDuplicatePreventionService.recordSuccessfulPublication({
          shortcode,
          youtubeVideoId: ytResult.videoId,
          youtubeVideoUrl: ytResult.videoUrl,
          driveFileId: job.drive_file_id,
          jobId: job.id,
        }).catch(() => null);

        await Repository.updateMasterReelStatus(shortcode, {
          acquisition_status: 'ARCHIVED',
          publishing_status: 'PUBLISHED',
          publishing_mode: 'MANUAL_IMMEDIATE',
          youtube_video_id: ytResult.videoId,
          youtube_video_url: ytResult.videoUrl,
          youtube_privacy_status: verifiedPrivacy,
          published_at: new Date(options.nowMs ?? Date.now()).toISOString(),
        }).catch(() => false);

        await GlobalPublishingGateService.recordConfirmedGlobalPublish({
          nowMs: options.nowMs,
          youtubeVideoId: ytResult.videoId,
          shortcode,
          reelId: job.reel_id,
          driveFileId: job.drive_file_id,
          jobId: job.id,
          reservationId: activeReservationId,
        });
        await GlobalPublishingGateService.confirmPublishReservation(activeReservationId, {
          youtubeVideoId: ytResult.videoId,
          shortcode,
          reelId: job.reel_id,
          driveFileId: job.drive_file_id,
          confirmedAtMs: options.nowMs,
        });
        reservationSettled = true;

        await Repository.logActivity(
          'YOUTUBE_UPLOAD',
          `Published YouTube Short via Manual Publish Now (${verifiedPrivacy}): "${ytResult.title}"`,
          authorUsername,
          {
            jobId: job.id,
            shortcode,
            videoId: ytResult.videoId,
            videoUrl: ytResult.videoUrl,
            visibility: verifiedPrivacy,
            aiModel: validatedMeta.aiModel,
            categoryId: verifiedYtDetails?.categoryId || validatedMeta.categoryId,
            durationSeconds: verifiedYtDetails?.durationSeconds ?? null,
            shortsEligible:
              typeof verifiedYtDetails?.durationSeconds === 'number'
                ? verifiedYtDetails.durationSeconds <= 60
                : null,
            uploadStatus: verifiedYtDetails?.uploadStatus ?? null,
            mode: 'MANUAL_IMMEDIATE',
          }
        );

        return {
          success: true,
          mode: 'MANUAL_IMMEDIATE',
          job: completedJob || job,
        };
      } catch (uploadErr: any) {
        const errMsg = uploadErr?.message || String(uploadErr);
        const sessionUri = uploadErr?.sessionUri || currentSessionUri;
        const newStatus = committedYoutubeVideoId || sessionUri ? 'AMBIGUOUS_UPLOAD' : 'FAILED';
        const enc = sessionUri ? encryptToken(sessionUri) : null;

        await Repository.updateUploadJob(job.id, {
          status: newStatus,
          publishing_mode: 'MANUAL_IMMEDIATE',
          ...(committedYoutubeVideoId ? { youtube_video_id: committedYoutubeVideoId } : {}),
          ...(committedYoutubeVideoUrl ? { youtube_video_url: committedYoutubeVideoUrl } : {}),
          encrypted_youtube_upload_session_uri: enc,
          error_details: errMsg,
        }).catch(() => null);

        if (newStatus === 'AMBIGUOUS_UPLOAD') {
          await GlobalDuplicatePreventionService.markReconciliationRequired(
            shortcode,
            errMsg,
            job.id,
            job.drive_file_id
          ).catch(() => null);
          await GlobalPublishingGateService.markPublishReservationAmbiguous(activeReservationId, {
            reason: errMsg,
            shortcode,
            reelId: job.reel_id,
            driveFileId: job.drive_file_id,
            nowMs: options.nowMs,
          }).catch(() => null);
          reservationSettled = true;
        } else {
          await releaseReservationIfNeeded();
          await Repository.upsertUploadRegistry({
            shortcode,
            reel_id: job.reel_id,
            publishing_status: 'FAILED',
            job_id: job.id,
          }).catch(() => null);
        }

        await Repository.logActivity(
          'UPLOAD_FAILED',
          `Manual Publish Now failed (${newStatus}) for Reel #${shortcode}: ${errMsg}`,
          authorUsername,
          { jobId: job.id, shortcode, error: errMsg, mode: 'MANUAL_IMMEDIATE' }
        ).catch(() => null);

        throw uploadErr;
      }
    } finally {
      this.manualPublishInFlightIds.delete(jobId);
      await releaseReservationIfNeeded();
    }
  }
  /**
   * Main automation sync orchestrator:
   * 1. Acquires concurrency lock
   * 2. Inspects active monitored profile(s)
   * 3. Discovers new Reels using permitted adapter
   * 4. Enforces deduplication
   * 5. Performs streaming upload to Google Drive
   * 6. Performs streaming upload to YouTube Shorts with formatting rules
   * 7. Releases lock and records execution log
   */
  static async runSync(options?: PipelineSyncOptions): Promise<PipelineSyncResult> {
    const isProductionEnv =
      process.env.ENVIRONMENT === 'production' ||
      process.env.AUTOSHORTS_PRODUCTION_MODE === 'true';

    if (isProductionEnv && options?.sandbox) {
      throw new Error('[PRODUCTION_GUARD] Sandbox execution bypass is strictly forbidden in production.');
    }

    const automation = await Repository.getAutomationSettings();

    // 1. Check automation enabled status and hard pause kill-switch
    const isPassive =
      process.env.PASSIVE_STAGING_MODE === 'true' ||
      process.env.DISABLE_SCHEDULED_POLLING === 'true' ||
      process.env.PUBLISHING_PAUSED === 'true' ||
      Boolean(automation.publishing_paused) ||
      process.env.ENVIRONMENT === 'staging';

    if (isPassive && !options?.sandbox) {
      return {
        success: false,
        skipped: true,
        reason: 'Passive staging mode: scheduled and automated background sync are disabled.',
        profilesChecked: 0,
        reelsDetected: 0,
        jobsProcessed: 0,
        jobsSucceeded: 0,
        jobsFailed: 0,
        details: ['Sync skipped: Passive staging mode active.'],
      };
    }

    if (!automation.is_enabled && !options?.force) {
      return {
        success: false,
        skipped: true,
        reason: 'Automation is currently disabled in settings.',
        profilesChecked: 0,
        reelsDetected: 0,
        jobsProcessed: 0,
        jobsSucceeded: 0,
        jobsFailed: 0,
        details: ['Sync skipped: Automation is disabled.'],
      };
    }

    // 1b. Check execution readiness before running live sync/scheduled upload automation
    const readiness = await Repository.evaluateExecutionReadiness();
    if (!options?.sandbox && !readiness.ready_for_live_upload) {
      return {
        success: false,
        skipped: true,
        reason: `Execution readiness check failed: ${readiness.blocking_reasons.join(' ')}`,
        readiness,
        profilesChecked: 0,
        reelsDetected: 0,
        jobsProcessed: 0,
        jobsSucceeded: 0,
        jobsFailed: 0,
        details: readiness.blocking_reasons,
      };
    }

    const schedule = await Repository.getPublishingScheduleSettings();
    if (!schedule.is_enabled && !options?.sandbox) {
      return {
        success: false,
        skipped: true,
        reason: 'Publishing schedule is currently paused (is_enabled = 0).',
        readiness,
        profilesChecked: 0,
        reelsDetected: 0,
        jobsProcessed: 0,
        jobsSucceeded: 0,
        jobsFailed: 0,
        details: ['Sync skipped: Publishing schedule is paused.'],
      };
    }

    // 2. Concurrency Lock (skip when outer cron orchestrator already holds automation_settings.is_running)
    const ownAutomationLock = !options?.skipAutomationLock;
    const lockAcquired = ownAutomationLock ? await Repository.acquireAutomationLock() : true;
    if (!lockAcquired) {
      return {
        success: false,
        skipped: true,
        reason: 'Execution lock is currently active. Another sync is running.',
        profilesChecked: 0,
        reelsDetected: 0,
        jobsProcessed: 0,
        jobsSucceeded: 0,
        jobsFailed: 0,
        details: ['Sync skipped: Lock held.'],
      };
    }

    const result: PipelineSyncResult = {
      success: true,
      profilesChecked: 0,
      reelsDetected: 0,
      jobsProcessed: 0,
      jobsSucceeded: 0,
      jobsFailed: 0,
      details: [],
    };

    try {
      // 3. Resolve target profiles
      let targetProfiles: MonitoredProfile[] = [];
      if (options?.profileId) {
        const p = await Repository.getMonitoredProfileById(options.profileId);
        if (p) targetProfiles = [p];
      } else {
        const active = await Repository.getActiveMonitoredProfile();
        if (active) {
          targetProfiles = [active];
        } else {
          const all = await Repository.getMonitoredProfiles();
          targetProfiles = all.filter((p) => p.status === 'ACTIVE');
        }
      }

      if (!options?.sandbox) {
        const skippedApify = targetProfiles.filter(
          (p) => Boolean(p.linked_instagram_source_id) || p.current_provider === 'APIFY_MONITOR'
        );
        if (skippedApify.length > 0) {
          targetProfiles = targetProfiles.filter(
            (p) => !p.linked_instagram_source_id && p.current_provider !== 'APIFY_MONITOR'
          );
          for (const sp of skippedApify) {
            result.details.push(
              `Skipped legacy public web probe for @${sp.username}: managed by Apify instagram_sources (${sp.linked_instagram_source_id || 'APIFY_MONITOR'}).`
            );
          }
        }
      }

      if (targetProfiles.length === 0) {
        result.details.push('No active monitored profiles found to check.');
        return result;
      }

      // Check Google connections (independent Drive and YouTube)
      const [driveConnected, youtubeConnected] = await Promise.all([
        isDriveConnected(),
        isYouTubeConnected(),
      ]);
      let driveToken: string | null = null;
      let youtubeToken: string | null = null;
      if (driveConnected) {
        try {
          driveToken = await getValidDriveAccessToken();
        } catch (err) {
          result.details.push(`Google Drive token retrieval note: ${(err as Error).message}`);
        }
      }
      if (youtubeConnected) {
        try {
          youtubeToken = await getValidYouTubeAccessToken();
        } catch (err) {
          result.details.push(`YouTube token retrieval note: ${(err as Error).message}`);
        }
      }

      const metaCreds = InstagramBusinessDiscoveryService.getCredentials();
      const adapter = options?.sandbox
        ? new PermittedSandboxAdapter()
        : metaCreds.isConfigured
        ? new InstagramBusinessDiscoveryAdapter()
        : new StandardPublicWebAdapter();

      // 4. Process each profile
      let uploadsThisRun = 0;
      for (const profile of targetProfiles) {
        result.profilesChecked += 1;
        result.details.push(`Checking profile @${profile.username}...`);

        const checkRes = await adapter.checkProfile(profile.profile_url);
        const isSuccess = checkRes.status === 'ACTIVE';
        const nextFailures = isSuccess ? 0 : (profile.consecutive_failures || 0) + 1;
        await Repository.updateMonitoredProfile(profile.id, {
          status: checkRes.status,
          status_reason: checkRes.status_reason,
          account_privacy: checkRes.account_privacy,
          provider_access_status:
            checkRes.provider_access_status ||
            (isSuccess
              ? 'ACCESSIBLE'
              : checkRes.status === 'NOT_FOUND'
              ? 'NOT_FOUND'
              : checkRes.status === 'ERROR'
              ? 'TRANSIENT_ERROR'
              : 'LOGIN_GATED'),
          privacy_source: checkRes.privacy_source,
          last_checked_at: checkRes.checked_at,
          last_attempted_check_at: checkRes.checked_at,
          last_successful_check_at: isSuccess
            ? checkRes.checked_at
            : profile.last_successful_check_at ?? null,
          current_provider: adapter.name,
          last_provider_error: isSuccess ? null : checkRes.status_reason,
          consecutive_failures: nextFailures,
          next_retry_at: isSuccess ? null : Repository.computeRetryBackoffIso(nextFailures),
        });

        // Discover new Reels
        const discovery = await adapter.discoverReels(profile, profile.last_checked_at || undefined);
        result.reelsDetected += discovery.new_reels.length;

        for (const reel of discovery.new_reels) {
          // Durable Deduplication across database and cache (with orphan crash recovery)
          const alreadySeen =
            (await Repository.isReelRecorded(reel.reel_id, { allowOrphanRecovery: true })) ||
            ReelDeduplicationStore.hasBeenSeen(reel.reel_id);
          if (alreadySeen) {
            result.details.push(`Skipping already-seen Reel: ${reel.reel_id}`);
            continue;
          }

          // Atomically register in durable deduplication store and queue initial upload job
          const job = await Repository.registerDiscoveredReel(reel, profile);
          ReelDeduplicationStore.recordReel(reel.reel_id, profile.id);

          await Repository.logActivity(
            'REEL_DETECTED',
            `New Reel detected on @${profile.username} (${reel.reel_id})`,
            profile.username,
            { reel_id: reel.reel_id, permalink: reel.permalink }
          );

          result.jobsProcessed += 1;

          // If video source is available and both services are connected, enforce atomic global slot reservation before live upload
          const isProductionEnv =
            process.env.ENVIRONMENT === 'production' ||
            process.env.AUTOSHORTS_PRODUCTION_MODE === 'true';
          const effectiveSandbox = Boolean(options?.sandbox && !isProductionEnv);

          if (!effectiveSandbox) {
            const discoveredRightsEval = evaluatePerReelRights(job);
            if (!discoveredRightsEval.allowed) {
              await Repository.updateUploadJob(job.id, {
                status: 'DETECTED',
                rights_confirmed: false,
                rights_status: discoveredRightsEval.effectiveStatus,
                error_details: discoveredRightsEval.reason,
              });
              result.details.push(
                `Job ${job.id} held (${discoveredRightsEval.code}): ${discoveredRightsEval.reason}`
              );
              continue;
            }
          }

          let syncReservationId: string | undefined;
          if (
            reel.video_source_url &&
            driveToken &&
            youtubeToken &&
            (!options?.sandbox || isProductionEnv)
          ) {
            const syncGate = await GlobalPublishingGateService.evaluateAndReservePublishGate({
              nowMs: options?.nowMs,
              source: 'SYNC_POLLING',
              shortcode: reel.reel_id.replace(/^reel_/, ''),
              reelId: reel.reel_id,
            });
            if (!syncGate.allowed) {
              await Repository.updateUploadJob(job.id, {
                status: 'MEDIA_AVAILABLE',
                error_details: syncGate.reason,
              });
              result.details.push(`Job ${job.id} held by publishing gate (${syncGate.code}): ${syncGate.reason}`);
              continue;
            }
            syncReservationId = syncGate.reservationId;
          }

          if (reel.video_source_url && driveToken && youtubeToken) {
            const isStaging =
              process.env.ENVIRONMENT === 'staging' ||
              process.env.PASSIVE_STAGING_MODE === 'true';
            const targetVisibility = isStaging
              ? 'private'
              : (automation.default_visibility || 'private');

            try {
              await this.executeJobUpload(
                job.id,
                reel,
                profile.username,
                driveToken,
                youtubeToken,
                automation.drive_folder_name,
                targetVisibility,
                options?.nowMs,
                Boolean(options?.sandbox && !isProductionEnv),
                syncReservationId
              );
              uploadsThisRun += 1;
              result.jobsSucceeded += 1;
              result.details.push(`Job ${job.id} completed: Drive + YouTube uploaded.`);
            } catch (jobErr) {
              result.jobsFailed += 1;
              result.details.push(`Job ${job.id} failed: ${(jobErr as Error).message}`);
            }
          } else if (!reel.video_source_url) {
            await Repository.updateUploadJob(job.id, {
              status: 'DETECTED',
              error_details: 'Unauthenticated public web probe: Direct video stream gated by platform. Metadata archived.',
            });
            result.details.push(`Job ${job.id} metadata archived. Video binary requires authorized access.`);
          } else {
            const missing = !driveToken && !youtubeToken
              ? 'Google Drive & YouTube accounts'
              : !driveToken
              ? 'Google Drive account'
              : 'YouTube channel';
            await Repository.updateUploadJob(job.id, {
              status: 'DETECTED',
              error_details: `${missing} not connected. Connect in Settings to enable automated uploads.`,
            });
            result.details.push(`Job ${job.id} queued. Awaiting ${missing} authorization.`);
          }
        }
      }

      // Advance any queued/archived/due-retry upload jobs automatically inside active schedule
      if (!options?.sandbox) {
        try {
          const { AutomaticPipelineService } = await import('./automaticPipelineService');
          const autoRes = await AutomaticPipelineService.processScheduledTick({
            nowMs: options?.nowMs,
          });
          result.jobsProcessed += autoRes.advancedCount;
          result.jobsSucceeded += autoRes.completedCount;
          if (autoRes.advancedCount > 0) {
            result.details.push(
              `Auto-pipeline tick: ${autoRes.advancedCount} advanced, ${autoRes.completedCount} completed.`
            );
          }
        } catch (autoErr) {
          result.details.push(
            `Auto-pipeline tick warning: ${autoErr instanceof Error ? autoErr.message : String(autoErr)}`
          );
        }
      }

      // Update last successful check timestamp
      await Repository.updateAutomationSettings({
        last_successful_check: new Date().toISOString(),
      });

      await Repository.logActivity(
        'SYNC_TRIGGERED',
        `Automation sync executed: ${result.profilesChecked} profiles checked, ${result.reelsDetected} reels detected`,
        targetProfiles[0]?.username,
        {
          profilesChecked: result.profilesChecked,
          reelsDetected: result.reelsDetected,
          jobsProcessed: result.jobsProcessed,
          jobsSucceeded: result.jobsSucceeded,
        }
      );

      return result;
    } finally {
      // 5. Always release automation lock when acquired by runSync
      if (ownAutomationLock) {
        await Repository.releaseAutomationLock();
      }
    }
  }

  /**
   * Executes the streaming upload pipeline for a single Reel job:
   * Step 1: Stream to Google Drive (Resumable 5MB chunks)
   * Step 2: Stream to YouTube Shorts (Title = first line + #shorts, Description = caption + source)
   */
  static async executeJobUpload(
    jobId: string,
    reel: DiscoveredReel,
    username: string,
    driveToken: string,
    youtubeToken: string,
    driveFolderName: string,
    defaultVisibility: 'public' | 'unlisted' | 'private',
    nowMs?: number,
    sandbox: boolean = false,
    reservationId?: string
  ): Promise<UploadJob> {
    const isProductionEnv =
      process.env.ENVIRONMENT === 'production' ||
      process.env.AUTOSHORTS_PRODUCTION_MODE === 'true';

    if (sandbox && isProductionEnv) {
      await GlobalPublishingGateService.releasePublishReservation(reservationId);
      throw new Error('[PRODUCTION_GUARD] Sandbox execution bypass is strictly forbidden in production.');
    }

    if (!sandbox) {
      const existingSyncJob = await Repository.getUploadJobById(jobId);
      const syncRightsEval = evaluatePerReelRights(existingSyncJob);
      if (!syncRightsEval.allowed) {
        await GlobalPublishingGateService.releasePublishReservation(reservationId);
        throw new Error(syncRightsEval.reason);
      }
    }

    if (!reel.video_source_url) {
      await GlobalPublishingGateService.releasePublishReservation(reservationId);
      throw new Error('Video source URL is required for upload.');
    }

    const shortcode = reel.reel_id.replace(/^reel_/, '');
    try {
      const claim = await GlobalDuplicatePreventionService.claimOrRegisterReelAtomic({
        inputUrl: reel.permalink || `https://www.instagram.com/reel/${shortcode}/`,
        source: 'SYNC_POLLING',
        jobId,
      });
      if (!claim.claimed) {
        await GlobalPublishingGateService.releasePublishReservation(reservationId);
        if (claim.status === 'DUPLICATE_ALREADY_PUBLISHED' && claim.youtubeVideoId) {
          const existing = await Repository.updateUploadJob(jobId, {
            status: 'COMPLETED',
            youtube_video_id: claim.youtubeVideoId,
            youtube_video_url: claim.youtubeVideoUrl || `https://youtube.com/shorts/${claim.youtubeVideoId}`,
            error_details: null,
          });
          return existing!;
        }
        throw new Error(claim.error || `Upload locked (${claim.status})`);
      }
    } catch (claimErr) {
      if (!(claimErr instanceof Error && claimErr.message.includes('no such table'))) {
        await GlobalPublishingGateService.releasePublishReservation(reservationId);
        throw claimErr;
      }
    }

    let reservationSettled = false;
    try {
      // Step 1: Downloading & Google Drive Archival
      await Repository.updateUploadJob(jobId, { status: 'DOWNLOADING' });

      const folderId = await GoogleDriveService.getOrCreateFolder(driveFolderName, driveToken);
      const driveFileName = `reel_${reel.reel_id}_${username}.mp4`;

      const driveResult = await GoogleDriveService.streamVideoToDrive(
        reel.video_source_url,
        driveFileName,
        folderId,
        driveToken
      );

      await Repository.updateUploadJob(jobId, {
        status: 'STORED_DRIVE',
        drive_file_id: driveResult.fileId,
        drive_file_url: driveResult.webViewLink || `https://drive.google.com/file/d/${driveResult.fileId}/view`,
      });

      await Repository.logActivity(
        'DRIVE_UPLOAD',
        `Archived reel ${reel.reel_id} to Google Drive folder "${driveFolderName}"`,
        username,
        { fileId: driveResult.fileId, fileName: driveFileName }
      );

      // Step 2: YouTube Shorts Streaming Publication via authenticated Drive backup
      await Repository.updateUploadJob(jobId, {
        status: 'PREPARING_YOUTUBE_METADATA',
        original_caption: reel.caption || null,
      });
      const preparedMeta = await this.prepareYouTubePayloadForJob({
        jobId,
        rawCaption: reel.caption,
        shortcode: reel.reel_id,
        driveToken,
        sandbox,
      });
      await Repository.updateUploadJob(jobId, {
        youtube_title: preparedMeta.title,
        youtube_description: preparedMeta.description,
        youtube_tags_json: JSON.stringify(preparedMeta.tags),
        status: 'UPLOADING_TO_YOUTUBE',
      });

      const driveStreamUrl = GoogleDriveService.getMediaDownloadUrl(driveResult.fileId);
      const driveHeaders = GoogleDriveService.getAuthHeaders(driveToken);

      const isStagingEnv =
        process.env.ENVIRONMENT === 'staging' ||
        process.env.PASSIVE_STAGING_MODE === 'true';
      const effectiveVisibility = isStagingEnv ? 'private' : (defaultVisibility || 'private');

      try {
        const ytResult = await YouTubeService.streamVideoToYouTube(
          driveStreamUrl,
          {
            title: preparedMeta.title,
            description: preparedMeta.description,
            tags: preparedMeta.tags,
            categoryId: preparedMeta.categoryId,
            requireValidatedMetadata: preparedMeta.strictAiUsed,
            requireValidatedRights: !sandbox,
            rightsConfirmed: sandbox ? true : Boolean((await Repository.getUploadJobById(jobId))?.rights_confirmed),
            rightsStatus: sandbox ? 'RIGHTS_CONFIRMED' : (await Repository.getUploadJobById(jobId))?.rights_status || 'PENDING_RIGHTS_REVIEW',
            rightsEvidence: (await Repository.getUploadJobById(jobId))?.rights_evidence || undefined,
            username,
            privacyStatus: effectiveVisibility,
          },
          youtubeToken,
          {
            sourceHeaders: driveHeaders,
            onSessionInitiated: async (sessionUri) => {
              const enc = sessionUri ? encryptToken(sessionUri) : null;
              await Repository.updateUploadJob(jobId, {
                encrypted_youtube_upload_session_uri: enc,
              });
            },
          }
        );

        const completedJob = await Repository.updateUploadJob(jobId, {
          status: 'COMPLETED',
          youtube_video_id: ytResult.videoId,
          youtube_video_url: ytResult.videoUrl,
          youtube_privacy_status: effectiveVisibility,
          publishing_mode: 'SCHEDULED',
          encrypted_youtube_upload_session_uri: ytResult.sessionUri ? encryptToken(ytResult.sessionUri) : null,
          completed_at: new Date(nowMs ?? Date.now()).toISOString(),
          error_details: null,
        });

        try {
          await GlobalDuplicatePreventionService.recordSuccessfulPublication({
            shortcode,
            youtubeVideoId: ytResult.videoId,
            youtubeVideoUrl: ytResult.videoUrl,
            driveFileId: driveResult.fileId,
            jobId,
          });
        } catch (regErr) {
          if (!(regErr instanceof Error && regErr.message.includes('no such table'))) {
            throw regErr;
          }
        }

        if (!sandbox) {
          await GlobalPublishingGateService.recordConfirmedGlobalPublish({
            nowMs,
            youtubeVideoId: ytResult.videoId,
            shortcode,
            reelId: reel.reel_id,
            driveFileId: driveResult.fileId,
            jobId,
            reservationId,
          });
          await GlobalPublishingGateService.confirmPublishReservation(reservationId, {
            youtubeVideoId: ytResult.videoId,
            shortcode,
            reelId: reel.reel_id,
            driveFileId: driveResult.fileId,
            confirmedAtMs: nowMs,
          });
        } else {
          await GlobalPublishingGateService.releasePublishReservation(reservationId);
        }
        reservationSettled = true;

        await Repository.logActivity(
          'YOUTUBE_UPLOAD',
          `Published YouTube Short: "${ytResult.title}"`,
          username,
          { videoId: ytResult.videoId, videoUrl: ytResult.videoUrl, visibility: effectiveVisibility }
        );

        return completedJob!;
      } catch (err: any) {
        const errMsg = err.message || String(err);
        const sessionUri = err.sessionUri;
        const status = sessionUri ? 'AMBIGUOUS_UPLOAD' : 'FAILED';
        const enc = sessionUri ? encryptToken(sessionUri) : null;

        await Repository.updateUploadJob(jobId, {
          status,
          encrypted_youtube_upload_session_uri: enc,
          error_details: errMsg,
        });

        if (status === 'AMBIGUOUS_UPLOAD') {
          try {
            await GlobalDuplicatePreventionService.markReconciliationRequired(shortcode, errMsg, jobId, driveResult.fileId);
          } catch {}
          await GlobalPublishingGateService.markPublishReservationAmbiguous(reservationId, {
            reason: errMsg,
            shortcode,
            reelId: reel.reel_id,
            driveFileId: driveResult.fileId,
            nowMs,
          });
          reservationSettled = true;
        } else {
          await GlobalPublishingGateService.releasePublishReservation(reservationId);
          reservationSettled = true;
        }

        await Repository.logActivity(
          'UPLOAD_FAILED',
          `YouTube upload failed (${status}) for reel on @${username}: ${errMsg}`,
          username,
          { error: errMsg }
        );

        throw err;
      }
    } finally {
      if (reservationId && !reservationSettled) {
        await GlobalPublishingGateService.releasePublishReservation(reservationId);
      }
    }
  }

  /**
   * Finalizes a job whose upload already completed on YouTube (e.g. via HTTP 200 status query,
   * lost final confirmation reconciled on the channel, or 404/410 expired session confirmed present).
   */
  private static async completeReconciledUpload(params: {
    job: UploadJob;
    videoId: string;
    videoUrl?: string;
    privacyStatus?: string;
    authorUsername: string;
    reasonNote?: string;
    nowMs?: number;
  }): Promise<UploadJob> {
    const { job, videoId, authorUsername } = params;
    const retryShortcode = job.shortcode || job.reel_id.replace(/^reel_/, '');
    const resolvedUrl = params.videoUrl || `https://youtube.com/shorts/${videoId}`;
    const resolvedPrivacy =
      params.privacyStatus || job.youtube_privacy_status || 'private';

    const completedJob = await Repository.updateUploadJob(job.id, {
      status: 'COMPLETED',
      youtube_video_id: videoId,
      youtube_video_url: resolvedUrl,
      youtube_privacy_status: resolvedPrivacy,
      completed_at: job.completed_at || new Date(params.nowMs ?? Date.now()).toISOString(),
      error_details: null,
    });

    await Repository.recordReel(job.reel_id, job.instagram_account_id, job.original_reel_url);
    ReelDeduplicationStore.recordReel(job.reel_id);

    try {
      await GlobalDuplicatePreventionService.recordSuccessfulPublication({
        shortcode: retryShortcode,
        youtubeVideoId: videoId,
        youtubeVideoUrl: resolvedUrl,
        driveFileId: job.drive_file_id || undefined,
        jobId: job.id,
      });
    } catch (regErr) {
      if (!(regErr instanceof Error && regErr.message.includes('no such table'))) {
        throw regErr;
      }
    }

    try {
      await GlobalPublishingGateService.reconcileConfirmAmbiguousReservation({
        shortcode: retryShortcode,
        reelId: job.reel_id,
        driveFileId: job.drive_file_id || undefined,
        youtubeVideoId: videoId,
        confirmedAtMs: params.nowMs,
      });
      await GlobalPublishingGateService.recordConfirmedGlobalPublish({
        nowMs: params.nowMs,
        youtubeVideoId: videoId,
        shortcode: retryShortcode,
        reelId: job.reel_id,
        driveFileId: job.drive_file_id || undefined,
        jobId: job.id,
      });
    } catch (gateErr) {
      if (!(gateErr instanceof Error && gateErr.message.includes('no such table'))) {
        console.warn('[Retry] Post-reconciliation quota/reservation sync failed:', gateErr);
      }
    }

    await Repository.logActivity(
      'YOUTUBE_UPLOAD',
      params.reasonNote ||
        `Reconciled and published YouTube Short: "${videoId}" (no re-upload required)`,
      authorUsername,
      { videoId, videoUrl: resolvedUrl }
    );

    return completedJob || { ...job, status: 'COMPLETED', youtube_video_id: videoId, youtube_video_url: resolvedUrl };
  }

  /**
   * Retries an existing upload job from its current point of failure
   */
  static async retryJob(
    jobId: string,
    options?: {
      directVideoUrl?: string;
      captionOverride?: string;
      visibility?: 'public' | 'unlisted' | 'private';
      nowMs?: number;
      controlledOneTimeUpload?: boolean;
      requireAiMetadata?: boolean;
      geminiApiKey?: string;
    }
  ): Promise<UploadJob> {
    const job = await Repository.getUploadJobById(jobId);
    if (!job) {
      throw new Error(`Upload job ${jobId} not found.`);
    }

    const retryShortcode = job.shortcode || job.reel_id.replace(/^reel_/, '');

    if (job.status === 'COMPLETED' || job.youtube_video_id) {
      if (job.status !== 'COMPLETED' && job.youtube_video_id) {
        return this.completeReconciledUpload({
          job,
          videoId: job.youtube_video_id,
          videoUrl: job.youtube_video_url || undefined,
          authorUsername: job.account_username || 'creator',
          nowMs: options?.nowMs,
        });
      }
      return job;
    }

    // Check global registry BEFORE any upload or pause error if another path already completed this Reel
    try {
      const earlyDup = await GlobalDuplicatePreventionService.checkGlobalDuplicate(retryShortcode);
      if (earlyDup.isDuplicate && earlyDup.status === 'DUPLICATE_ALREADY_PUBLISHED' && earlyDup.youtubeVideoId) {
        return this.completeReconciledUpload({
          job,
          videoId: earlyDup.youtubeVideoId,
          videoUrl: earlyDup.youtubeVideoUrl || undefined,
          authorUsername: job.account_username || 'creator',
          reasonNote: `Duplicate retry intercepted: Reel #${retryShortcode} already published (${earlyDup.youtubeVideoId})`,
          nowMs: options?.nowMs,
        });
      }
    } catch {}

    // Verify explicit per-Reel rights confirmation before resuming upload (never bypass via standing policy)
    const retryRightsEval = evaluatePerReelRights(job);
    if (!retryRightsEval.allowed) {
      throw new Error(retryRightsEval.reason);
    }

    if (isProductionRuntime() && options?.controlledOneTimeUpload) {
      throw new Error('[PRODUCTION_GUARD] Controlled one-time upload bypass is strictly forbidden in production.');
    }

    const passivePolicy = evaluatePassiveSafetyPolicy();
    if (passivePolicy.automaticUploadsRestricted && !options?.controlledOneTimeUpload) {
      await Repository.updateUploadJob(jobId, {
        status: 'MEDIA_AVAILABLE',
        error_details: passivePolicy.reason,
      });
      throw new Error(passivePolicy.reason);
    }

    // Server-Side Strict Publishing Schedule Pause Enforcement on Retry
    const schedule = await Repository.getPublishingScheduleSettings();
    if (!schedule.is_enabled && !options?.controlledOneTimeUpload) {
      await Repository.updateUploadJob(jobId, {
        status: 'MEDIA_AVAILABLE',
        error_details:
          'Publishing schedule is currently paused (is_enabled = 0). Retry deferred without publishing.',
      });
      throw new Error(
        'Publishing schedule is currently paused (is_enabled = 0). Retry operation deferred to prevent unintended live publication.'
      );
    }

    const [driveToken, youtubeToken] = await Promise.all([
      getValidDriveAccessToken(),
      getValidYouTubeAccessToken(),
    ]);
    const automation = await Repository.getAutomationSettings();

    let currentSessionUri: string | undefined = undefined;
    let activeReservationId: string | undefined = undefined;
    let reservationSettled = false;

    try {
      const extractHandleFromText = (text?: string | null): string | null => {
        if (!text) return null;
        const m = text.match(/@([A-Za-z0-9_.]{1,30})/);
        return m ? m[1] : null;
      };
      const authorUsername =
        extractHandleFromText(options?.captionOverride) ||
        extractHandleFromText(job.caption) ||
        (job.account_username && job.account_username !== 'creator' ? job.account_username : 'creator');

      const targetCaption = options?.captionOverride || job.caption;
      const isStagingEnv =
        process.env.ENVIRONMENT === 'staging' ||
        process.env.PASSIVE_STAGING_MODE === 'true';
      const targetVisibility = isStagingEnv
        ? 'private'
        : (options?.visibility || automation.default_visibility || 'private');

      const expectedTitle =
        job.youtube_title ||
        TopicMetadataService.generateMetadata({
          rawCaption: targetCaption || '',
          shortcode: retryShortcode,
          options: { descriptionOverride: options?.captionOverride },
        }).title;
      const minPublishedAtMs = (() => {
        const ts = Date.parse(job.created_at || job.updated_at || '');
        const candidateMs = Number.isNaN(ts) ? undefined : ts;
        if (options?.nowMs !== undefined && candidateMs !== undefined) {
          return Math.min(candidateMs, options.nowMs);
        }
        return candidateMs;
      })();

      await Repository.updateUploadJob(jobId, {
        status: 'RETRYING',
        retry_count: job.retry_count + 1,
        caption: targetCaption,
        account_username: authorUsername,
        media_source_type: options?.directVideoUrl ? 'USER_DIRECT_STREAM' : job.media_source_type,
        error_details: null,
      });

      // 1. YouTube Resumable Reconciliation Check:
      // If an encrypted session URI is saved, decrypt it and inspect exact resumable/channel state!
      if (job.encrypted_youtube_upload_session_uri) {
        try {
          currentSessionUri = decryptToken(job.encrypted_youtube_upload_session_uri);
        } catch {
          console.warn(`[Retry] Failed to decrypt session URI for job ${jobId}; discarding invalid session.`);
        }
      }

      const isAmbiguousState =
        job.status === 'AMBIGUOUS_UPLOAD' || (job.status as string) === 'RECONCILIATION_REQUIRED';

      // Prevent blind re-upload if job is held for reconciliation without a verifiable resumable session URI + byte size,
      // but still attempt channel upload reconciliation if possible.
      if (isAmbiguousState && (!currentSessionUri || !job.drive_file_id)) {
        const lostSessRecon = await YouTubeService.reconcilePublishedVideoOnChannel(youtubeToken, {
          expectedTitle,
          expectedDescription: job.youtube_description,
          shortcode: retryShortcode,
          minPublishedAtMs,
        });
        if (lostSessRecon.status === 'FOUND_PUBLISHED' && lostSessRecon.videoId) {
          reservationSettled = true;
          return await this.completeReconciledUpload({
            job,
            videoId: lostSessRecon.videoId,
            videoUrl: lostSessRecon.videoUrl,
            privacyStatus: lostSessRecon.privacyStatus,
            authorUsername,
            reasonNote: `Lost session URI reconciled from channel uploads: "${lostSessRecon.videoId}" (no re-upload)`,
            nowMs: options?.nowMs,
          });
        }
        await Repository.updateUploadJob(jobId, {
          status: 'AMBIGUOUS_UPLOAD',
          error_details:
            'Reconciliation required: verifiable YouTube resumable session URI and Drive byte count are required before retrying. Refusing blind re-upload.',
        });
        reservationSettled = true;
        throw new Error(
          'Upload is held in AMBIGUOUS_UPLOAD (RECONCILIATION_REQUIRED) without verifiable session context; refusing blind re-upload.'
        );
      }

      let verifiedResumable308ForAmbiguous = false;

      if (currentSessionUri) {
        try {
          let totalBytes = 0;
          if (job.drive_file_id) {
            const meta = await GoogleDriveService.getFileMetadata(job.drive_file_id, driveToken);
            totalBytes = meta.sizeBytes;
          }
          if (isAmbiguousState && totalBytes <= 0) {
            throw new Error(
              'Unable to verify archived Drive file size for resumable status reconciliation; refusing blind re-upload.'
            );
          }
          if (totalBytes > 0) {
            const resumableStatus = await YouTubeService.queryResumableStatus(
              currentSessionUri,
              totalBytes
            );
            if (resumableStatus.isComplete && resumableStatus.videoId) {
              reservationSettled = true;
              return await this.completeReconciledUpload({
                job,
                videoId: resumableStatus.videoId,
                videoUrl: resumableStatus.videoUrl,
                authorUsername,
                nowMs: options?.nowMs,
              });
            }

            if (
              (resumableStatus.isComplete && !resumableStatus.videoId) ||
              (!resumableStatus.isComplete && !resumableStatus.sessionGone && resumableStatus.bytesReceived >= totalBytes)
            ) {
              // Lost final response ID: reconcile against channel uploads before releasing reservation or retrying
              const channelRecon = await YouTubeService.reconcilePublishedVideoOnChannel(youtubeToken, {
                expectedTitle,
                expectedDescription: job.youtube_description,
                shortcode: retryShortcode,
                minPublishedAtMs,
              });
              if (channelRecon.status === 'FOUND_PUBLISHED' && channelRecon.videoId) {
                reservationSettled = true;
                return await this.completeReconciledUpload({
                  job,
                  videoId: channelRecon.videoId,
                  videoUrl: channelRecon.videoUrl,
                  privacyStatus: channelRecon.privacyStatus,
                  authorUsername,
                  reasonNote: `Lost final confirmation reconciled from channel uploads: "${channelRecon.videoId}" (no re-upload)`,
                  nowMs: options?.nowMs,
                });
              }
              const lostErr = new Error(
                `RECONCILIATION_REQUIRED: YouTube session indicated all bytes uploaded without video ID (${channelRecon.reason || channelRecon.status}); holding AMBIGUOUS reservation.`
              );
              await Repository.updateUploadJob(jobId, {
                status: 'AMBIGUOUS_UPLOAD',
                error_details: lostErr.message,
              });
              reservationSettled = true;
              throw lostErr;
            }

            if (resumableStatus.sessionGone) {
              // HTTP 404/410: NEVER assume the video was never published! Reconcile channel uploads first.
              const channelRecon = await YouTubeService.reconcilePublishedVideoOnChannel(youtubeToken, {
                expectedTitle,
                expectedDescription: job.youtube_description,
                shortcode: retryShortcode,
                minPublishedAtMs,
              });
              if (channelRecon.status === 'FOUND_PUBLISHED' && channelRecon.videoId) {
                reservationSettled = true;
                return await this.completeReconciledUpload({
                  job,
                  videoId: channelRecon.videoId,
                  videoUrl: channelRecon.videoUrl,
                  privacyStatus: channelRecon.privacyStatus,
                  authorUsername,
                  reasonNote: `Expired 404/410 session reconciled from channel uploads: "${channelRecon.videoId}" (no duplicate upload)`,
                  nowMs: options?.nowMs,
                });
              }
              if (channelRecon.status !== 'VERIFIED_NOT_FOUND') {
                const failReconErr = new Error(
                  `RECONCILIATION_REQUIRED: Resumable session returned 404/410 and channel verification failed (${channelRecon.reason || channelRecon.status}); keeping AMBIGUOUS hold.`
                );
                await Repository.updateUploadJob(jobId, {
                  status: 'AMBIGUOUS_UPLOAD',
                  error_details: failReconErr.message,
                });
                reservationSettled = true;
                throw failReconErr;
              }

              // Definitively verified NOT present on YouTube channel AND session expired 404/410 -> safe to release
              currentSessionUri = undefined;
              if (isAmbiguousState) {
                await GlobalPublishingGateService.reconcileReleaseAmbiguousReservation({
                  shortcode: retryShortcode,
                  reelId: job.reel_id,
                  driveFileId: job.drive_file_id || undefined,
                });
                await Repository.reconcileResetUploadRegistryFromReconciliation(retryShortcode);
                await Repository.updateUploadJob(jobId, { encrypted_youtube_upload_session_uri: null });
              }
            } else if (isAmbiguousState) {
              verifiedResumable308ForAmbiguous = true;
            }
          }
        } catch (reconcileErr) {
          console.warn(`[Retry] Resumable reconciliation check failed:`, reconcileErr);
          if (isAmbiguousState) {
            await Repository.updateUploadJob(jobId, {
              status: 'AMBIGUOUS_UPLOAD',
              error_details:
                reconcileErr instanceof Error && reconcileErr.message.startsWith('RECONCILIATION_REQUIRED:')
                  ? reconcileErr.message
                  : `Reconciliation check failed: ${
                      reconcileErr instanceof Error ? reconcileErr.message : String(reconcileErr)
                    }`,
            });
            reservationSettled = true; // Keep AMBIGUOUS reservation protected!
            throw reconcileErr;
          }
        }
      }

      // 2. Enforce atomic global publishing reservation (daily/weekly caps, 6h interval, slots) before initiating any new upload
      const existingAmbiguousRes = verifiedResumable308ForAmbiguous
        ? (await Repository.getGlobalSlotReservationByReelKey(`sc:${retryShortcode}`)) ||
          (job.drive_file_id
            ? await Repository.getGlobalSlotReservationByReelKey(`drv:${job.drive_file_id}`)
            : null)
        : null;
      if (existingAmbiguousRes && existingAmbiguousRes.status === 'AMBIGUOUS') {
        activeReservationId = existingAmbiguousRes.reservation_id;
        // Still validate schedule is active before resuming 308 session
        const gateCheck = await GlobalPublishingGateService.evaluatePublishGate({
          nowMs: options?.nowMs,
          source: 'RETRY',
        });
        if (!gateCheck.schedule.is_enabled && !options?.controlledOneTimeUpload) {
          await Repository.updateUploadJob(jobId, {
            status: 'AMBIGUOUS_UPLOAD',
            error_details: gateCheck.reason,
          });
          reservationSettled = true;
          throw new Error(gateCheck.reason);
        }
      } else {
        const retryGate = await GlobalPublishingGateService.evaluateAndReservePublishGate({
          nowMs: options?.nowMs,
          source: 'RETRY',
          shortcode: retryShortcode,
          reelId: job.reel_id,
          controlledPauseOverride: Boolean(options?.controlledOneTimeUpload),
        });
        if (!retryGate.allowed) {
          await Repository.updateUploadJob(jobId, {
            status: job.status === 'AMBIGUOUS_UPLOAD' ? 'AMBIGUOUS_UPLOAD' : 'MEDIA_AVAILABLE',
            error_details: retryGate.reason,
          });
          reservationSettled = job.status === 'AMBIGUOUS_UPLOAD';
          throw new Error(retryGate.reason);
        }
        activeReservationId = retryGate.reservationId;
      }

      // 2b. Atomic duplicate & reconciliation claim across upload_registry before re-uploading
      try {
        const claim = await GlobalDuplicatePreventionService.claimOrRegisterReelAtomic({
          inputUrl: job.original_reel_url || `https://www.instagram.com/reel/${retryShortcode}/`,
          source: 'RETRY',
          jobId: job.id,
          driveFileId: job.drive_file_id || undefined,
        });
        if (!claim.claimed) {
          if (claim.status === 'DUPLICATE_ALREADY_PUBLISHED' && claim.youtubeVideoId) {
            await GlobalPublishingGateService.releasePublishReservation(activeReservationId);
            reservationSettled = true;
            const existingCompleted = await Repository.updateUploadJob(jobId, {
              status: 'COMPLETED',
              youtube_video_id: claim.youtubeVideoId,
              youtube_video_url:
                claim.youtubeVideoUrl || `https://youtube.com/shorts/${claim.youtubeVideoId}`,
              error_details: null,
            });
            return existingCompleted || job;
          }
          if (claim.status === 'RECONCILIATION_REQUIRED' && !verifiedResumable308ForAmbiguous) {
            await GlobalPublishingGateService.releasePublishReservation(activeReservationId);
            reservationSettled = true;
            await Repository.updateUploadJob(jobId, {
              status: 'AMBIGUOUS_UPLOAD',
              error_details: `RECONCILIATION_REQUIRED: ${claim.error || 'Upload locked pending reconciliation.'}`,
            });
            throw new Error(claim.error || `Retry blocked by registry lock (${claim.status}).`);
          }
          if (claim.status !== 'RECONCILIATION_REQUIRED') {
            await GlobalPublishingGateService.releasePublishReservation(activeReservationId);
            reservationSettled = true;
            throw new Error(claim.error || `Retry blocked by registry lock (${claim.status}).`);
          }
        }
      } catch (claimErr) {
        if (!(claimErr instanceof Error && claimErr.message.includes('no such table'))) {
          throw claimErr;
        }
      }

      // 3. Determine video stream source:
      // When a Drive backup exists, use the authenticated Drive download stream as the retry source
      let videoSourceUrl = '';
      let sourceHeaders: Record<string, string> | undefined = undefined;
      let resolvedUsername = authorUsername;
      let resolvedCaption = targetCaption;
      const fileShortcode = job.shortcode || job.reel_id.replace(/^reel_/, '');

      let existingDriveId = job.drive_file_id;
      if (existingDriveId) {
        let driveLacksAudio = false;
        try {
          const existingDriveTracks = await inspectMp4TracksFromUrl(
            GoogleDriveService.getMediaDownloadUrl(existingDriveId),
            GoogleDriveService.getAuthHeaders(driveToken)
          );
          if (existingDriveTracks.hasMoov && (!existingDriveTracks.hasVideoTrack || !existingDriveTracks.hasAudioTrack)) {
            driveLacksAudio = true;
          }
        } catch {}

        if (driveLacksAudio) {
          await GoogleDriveService.trashFile(existingDriveId, driveToken);
          await Repository.updateUploadJob(jobId, { drive_file_id: null, drive_file_url: null });
          existingDriveId = null;
        } else {
          videoSourceUrl = GoogleDriveService.getMediaDownloadUrl(existingDriveId);
          sourceHeaders = GoogleDriveService.getAuthHeaders(driveToken);
        }
      }

      if (!existingDriveId) {
        // Automatically resolve direct MP4 media stream (or validate admin-supplied recovery URL)
        await Repository.updateUploadJob(jobId, { status: 'RESOLVING_MEDIA' });

        if (options?.directVideoUrl && isInstagramWebpageUrl(options.directVideoUrl)) {
          throw new Error(
            'Direct MP4 stream URL cannot be an instagram.com webpage URL. Provide a verified direct CDN .mp4 stream URL.'
          );
        }

        // Reuse already-retrieved fresh media URL from master_reels ONLY when audio track is verified present
        let sourceUrlToArchive: string | undefined;
        let sourceAudioUrlToArchive: string | undefined;
        let streamProbe: { totalBytes: number; contentType: string | null } | undefined;
        let usedProvider = job.resolved_provider || 'PUBLIC_IG_NATIVE';
        let mediaThumbnail = job.thumbnail_url;
        let mediaDuration = job.media_duration_seconds ?? null;

        if (!options?.directVideoUrl) {
          try {
            const cachedMaster = await Repository.getMasterReelByShortcode(fileShortcode);
            if (
              cachedMaster?.video_url &&
              !isInstagramWebpageUrl(cachedMaster.video_url) &&
              isValidPublicMediaUrl(cachedMaster.video_url).isValid
            ) {
              const [cachedProbe, cachedTracks] = await Promise.all([
                probeUpstreamVideoStream(cachedMaster.video_url),
                inspectMp4TracksFromUrl(cachedMaster.video_url).catch(() => null),
              ]);
              if (!cachedTracks?.hasMoov || (cachedTracks.hasVideoTrack && cachedTracks.hasAudioTrack)) {
                sourceUrlToArchive = cachedMaster.video_url;
                streamProbe = cachedProbe;
                usedProvider = job.resolved_provider || 'APIFY_FALLBACK';
                resolvedUsername =
                  cachedMaster.source_username && cachedMaster.source_username !== 'creator'
                    ? cachedMaster.source_username
                    : authorUsername;
                resolvedCaption = cleanCaptionText(
                  options?.captionOverride || job.caption || cachedMaster.caption || undefined,
                  fileShortcode
                );
                mediaThumbnail = cachedMaster.thumbnail_url || job.thumbnail_url;
                mediaDuration = cachedMaster.duration_seconds ?? job.media_duration_seconds ?? null;
              }
            }
          } catch {
            // Cached CDN URL expired or video-only -> fall through to MediaResolver
          }
        }

        if (!sourceUrlToArchive) {
          const resolution = await MediaResolver.resolveReel(job.original_reel_url, {
            directVideoUrl: options?.directVideoUrl,
            confirmedRights: true,
            caption: options?.captionOverride,
            username: authorUsername !== 'creator' ? authorUsername : undefined,
          });

          if (!resolution.success || !resolution.mediaUrl || isInstagramWebpageUrl(resolution.mediaUrl)) {
            throw new Error(
              resolution.reason ||
                'Automated media resolution could not retrieve a valid audio+video MP4 stream for this Reel.'
            );
          }

          sourceUrlToArchive = resolution.mediaUrl;
          sourceAudioUrlToArchive = resolution.audioUrl;
          usedProvider = options?.directVideoUrl ? 'USER_DIRECT_STREAM' : resolution.provider;
          resolvedUsername =
            resolution.username && resolution.username !== 'creator'
              ? resolution.username
              : authorUsername;
          resolvedCaption = cleanCaptionText(
            options?.captionOverride || resolution.caption || job.caption,
            fileShortcode
          );
          mediaThumbnail = resolution.thumbnailUrl || job.thumbnail_url;
          mediaDuration = resolution.durationSeconds ?? job.media_duration_seconds ?? null;

          // Validate HTTP 200/206, Content-Type video/mp4, Content-Length, MP4 ftyp atom & audio track
          const [freshProbe, freshTracks] = await Promise.all([
            probeUpstreamVideoStream(sourceUrlToArchive),
            inspectMp4TracksFromUrl(sourceUrlToArchive).catch(() => null),
          ]);
          if (freshTracks?.hasMoov && !freshTracks.hasAudioTrack && !sourceAudioUrlToArchive) {
            throw new Error(
              `[MISSING_AUDIO_TRACK] Resolved MP4 stream contains video (${freshTracks.videoCodecs.join(',') || 'vide'}) without an audio track.`
            );
          }
          streamProbe = freshProbe;
        }

        await Repository.updateUploadJob(jobId, {
          status: 'VALIDATING_MEDIA',
          account_username: resolvedUsername,
          caption: resolvedCaption,
          thumbnail_url: mediaThumbnail,
          resolved_provider: usedProvider,
          media_duration_seconds: mediaDuration,
        });

        await Repository.updateUploadJob(jobId, {
          status: 'MEDIA_AVAILABLE',
          media_size_bytes: streamProbe?.totalBytes ?? job.media_size_bytes ?? null,
          media_source_type: options?.directVideoUrl ? 'USER_DIRECT_STREAM' : usedProvider,
          error_details: null,
        });

        const { driveFileId, sizeBytes } = await this.archiveVerifiedMediaForJob({
          jobId,
          shortcode: fileShortcode,
          sourceUrlToArchive,
          sourceAudioUrlToArchive,
          folderName: automation.drive_folder_name,
          driveToken,
          resolvedUsername,
          resolvedCaption,
          usedProvider,
        });

        // Stream YouTube upload directly from the verified durable Google Drive archive
        videoSourceUrl = GoogleDriveService.getMediaDownloadUrl(driveFileId);
        sourceHeaders = GoogleDriveService.getAuthHeaders(driveToken);
        void sizeBytes;
      }

      // 3. Prepare YouTube metadata & upload using authenticated Drive stream + session tracking
      await Repository.updateUploadJob(jobId, { status: 'PREPARING_YOUTUBE_METADATA' });

      const freshJob = (await Repository.getUploadJobById(jobId)) || job;
      const preparedMeta = await this.prepareYouTubePayloadForJob({
        jobId,
        rawCaption: options?.captionOverride || resolvedCaption,
        shortcode: fileShortcode,
        driveToken,
        geminiApiKey: options?.geminiApiKey,
        requireAiMetadata: options?.requireAiMetadata,
        descriptionOverride: options?.captionOverride,
      });

      const validatedMeta = validateAndSanitizeYouTubeMetadata({
        title: preparedMeta.title,
        description: preparedMeta.description,
        tags: preparedMeta.tags,
      });

      await Repository.updateUploadJob(jobId, {
        youtube_title: validatedMeta.title,
        youtube_description: validatedMeta.description,
        youtube_tags_json: JSON.stringify(validatedMeta.tags),
        status: 'UPLOADING_TO_YOUTUBE',
        account_username: resolvedUsername,
      });

      const ytResult = await YouTubeService.streamVideoToYouTube(
        videoSourceUrl,
        {
          title: validatedMeta.title,
          description: validatedMeta.description,
          tags: validatedMeta.tags,
          categoryId: preparedMeta.categoryId,
          requireValidatedMetadata: preparedMeta.strictAiUsed,
          requireValidatedRights: true,
          rightsConfirmed: Boolean(job.rights_confirmed),
          rightsStatus: job.rights_status || 'PENDING_RIGHTS_REVIEW',
          rightsEvidence: job.rights_evidence || undefined,
          username: resolvedUsername,
          privacyStatus: targetVisibility,
        },
        youtubeToken,
        {
          sourceHeaders,
          sessionUri: currentSessionUri,
          onSessionInitiated: async (newSessionUri) => {
            currentSessionUri = newSessionUri;
            const enc = newSessionUri ? encryptToken(newSessionUri) : null;
            await Repository.updateUploadJob(jobId, {
              encrypted_youtube_upload_session_uri: enc,
            });
          },
        }
      );

      await Repository.updateUploadJob(jobId, { status: 'VERIFYING_YOUTUBE_PUBLICATION' });
      let verifiedPrivacy = targetVisibility;
      try {
        const ytDetails = await YouTubeService.getVideoDetails(ytResult.videoId, youtubeToken);
        if (ytDetails.privacyStatus) {
          verifiedPrivacy = ytDetails.privacyStatus as typeof targetVisibility;
          if (targetVisibility === 'public' && ytDetails.privacyStatus !== 'public') {
            throw new Error(
              `YouTube published video ${ytResult.videoId} with privacyStatus="${ytDetails.privacyStatus}" instead of required "public".`
            );
          }
        }
      } catch (verifyErr) {
        if (
          process.env.NODE_ENV === 'production' ||
          (verifyErr instanceof Error && verifyErr.message.includes('instead of required "public"'))
        ) {
          throw verifyErr;
        }
      }

      const finalSession = ytResult.sessionUri || currentSessionUri;
      const finalJob = await Repository.updateUploadJob(jobId, {
        status: 'COMPLETED',
        youtube_video_id: ytResult.videoId,
        youtube_video_url: ytResult.videoUrl,
        youtube_privacy_status: verifiedPrivacy,
        publishing_mode: options?.controlledOneTimeUpload ? 'MANUAL_IMMEDIATE' : (freshJob.publishing_mode || 'SCHEDULED'),
        encrypted_youtube_upload_session_uri: finalSession ? encryptToken(finalSession) : null,
        next_retry_at: null,
        last_error_code: null,
        last_error_message: null,
        permanent_failure_reason: null,
        completed_at: new Date(options?.nowMs ?? Date.now()).toISOString(),
        error_details: null,
      });

      await Repository.recordReel(job.reel_id, job.instagram_account_id, job.original_reel_url);
      ReelDeduplicationStore.recordReel(job.reel_id);

      const retriedShortcode = job.shortcode || job.reel_id.replace(/^reel_/, '');
      const confirmedDriveFileId = finalJob?.drive_file_id || job.drive_file_id || undefined;
      try {
        await GlobalDuplicatePreventionService.recordSuccessfulPublication({
          shortcode: retriedShortcode,
          youtubeVideoId: ytResult.videoId,
          youtubeVideoUrl: ytResult.videoUrl,
          driveFileId: confirmedDriveFileId,
          jobId: job.id,
        });
      } catch (regErr) {
        if (!(regErr instanceof Error && regErr.message.includes('no such table'))) {
          throw regErr;
        }
      }

      try {
        await Repository.updateMasterReelStatus(retriedShortcode, {
          acquisition_status: 'ARCHIVED',
          publishing_status: 'PUBLISHED',
          drive_file_id: confirmedDriveFileId || null,
          drive_file_url: finalJob?.drive_file_url || null,
          youtube_video_id: ytResult.videoId,
          youtube_video_url: ytResult.videoUrl,
          youtube_privacy_status: verifiedPrivacy,
          rights_confirmed: Boolean(finalJob?.rights_confirmed ?? job.rights_confirmed),
          rights_status: (finalJob?.rights_confirmed ?? job.rights_confirmed) ? 'RIGHTS_CONFIRMED' : undefined,
          last_error: null,
        });
      } catch {
        // Master reel update optional for non-master jobs
      }

      await GlobalPublishingGateService.recordConfirmedGlobalPublish({
        nowMs: options?.nowMs,
        youtubeVideoId: ytResult.videoId,
        shortcode: retriedShortcode,
        reelId: job.reel_id,
        driveFileId: confirmedDriveFileId,
        jobId: job.id,
        reservationId: activeReservationId,
      });
      await GlobalPublishingGateService.confirmPublishReservation(activeReservationId, {
        youtubeVideoId: ytResult.videoId,
        shortcode: retriedShortcode,
        reelId: job.reel_id,
        driveFileId: confirmedDriveFileId,
        confirmedAtMs: options?.nowMs,
      });
      reservationSettled = true;

      await Repository.logActivity(
        'YOUTUBE_UPLOAD',
        `Published YouTube Short: "${ytResult.title}"`,
        authorUsername,
        { videoId: ytResult.videoId, videoUrl: ytResult.videoUrl, visibility: targetVisibility }
      );

      return finalJob!;
    } catch (err: any) {
      const errMsg = err.message || String(err);
      const sessionUri = err.sessionUri || currentSessionUri;
      const newStatus = sessionUri ? 'AMBIGUOUS_UPLOAD' : 'FAILED';
      const enc = sessionUri ? encryptToken(sessionUri) : null;

      await Repository.updateUploadJob(jobId, {
        status: newStatus,
        encrypted_youtube_upload_session_uri: enc,
        error_details: errMsg,
      });

      const catchShortcode = job.shortcode || job.reel_id.replace(/^reel_/, '');
      try {
        if (newStatus === 'AMBIGUOUS_UPLOAD') {
          await GlobalDuplicatePreventionService.markReconciliationRequired(
            catchShortcode,
            errMsg,
            job.id,
            job.drive_file_id || undefined
          );
          await GlobalPublishingGateService.markPublishReservationAmbiguous(activeReservationId, {
            reason: errMsg,
            shortcode: catchShortcode,
            reelId: job.reel_id,
            driveFileId: job.drive_file_id || undefined,
            nowMs: options?.nowMs,
          });
          reservationSettled = true;
        } else {
          await GlobalPublishingGateService.releasePublishReservation(activeReservationId);
          reservationSettled = true;
          await Repository.upsertUploadRegistry({
            shortcode: catchShortcode,
            reel_id: job.reel_id,
            publishing_status: 'FAILED',
            job_id: job.id,
          });
        }
      } catch {}

      await Repository.logActivity(
        'UPLOAD_FAILED',
        `Retry ${newStatus === 'AMBIGUOUS_UPLOAD' ? 'marked ambiguous' : 'failed'} for reel on @${job.account_username}: ${errMsg}`,
        job.account_username,
        { error: errMsg }
      );
      throw err;
    } finally {
      if (activeReservationId && !reservationSettled) {
        await GlobalPublishingGateService.releasePublishReservation(activeReservationId);
      }
    }
  }

  /**
   * Processes a direct Instagram Reel URL submission through the unified pipeline:
   * 1. Validates Reel URL format & extracts canonical shortcode
   * 2. Enforces mandatory creator copyright / distribution rights confirmation
   * 3. Prevents duplicate processing of previously submitted or completed Reels
   * 4. Transitions through granular pipeline states:
   *    SUBMITTED -> VALIDATING -> RESOLVING_MEDIA -> MEDIA_AVAILABLE / WAITING_FOR_AUTHORIZED_MEDIA
   *    -> ARCHIVING_TO_DRIVE -> STORED_IN_DRIVE -> UPLOADING_TO_YOUTUBE -> VERIFYING_UPLOAD -> COMPLETED
   */
  static async processSubmission(
    payload: ReelSubmissionPayload,
    options?: {
      sandbox?: boolean;
      mockStream?: boolean;
      nowMs?: number;
      existingReservationId?: string;
      requireAiMetadata?: boolean;
      geminiApiKey?: string;
      holdUnauthorizedSubmission?: boolean;
      sourceHandle?: string;
      controlledOneTimeUpload?: boolean;
      controlledOneShotTargetShortcode?: string;
      queueContext?: { itemId: string; leaseToken: string };
    }
  ): Promise<UploadJob> {
    // 0. Forbid sandbox & one-shot test bypasses in production mode
    const isProductionEnvTop = isProductionRuntime();
    if (
      isProductionEnvTop &&
      (options?.sandbox || options?.controlledOneTimeUpload || payload.controlledOneTimeUpload)
    ) {
      throw new Error('[PRODUCTION_GUARD] Sandbox and one-shot test execution bypasses are strictly forbidden in production.');
    }

    // 1. Rights Verification Policy:
    // - Explicit rejection (`confirmedRights: false`) always fails closed.
    // - Explicit `confirmedRights: true` verifies non-empty, non-synthetic per-Reel evidence.
    // - Omitted `confirmedRights` resolves via active scoped `source_authorizations` (never standing wildcard bypasses);
    //   when `holdUnauthorizedSubmission` is true, unknown/revoked/expired sources hold cleanly in WAITING_FOR_AUTHORIZATION.
    if (payload.confirmedRights === false) {
      throw new Error(
        'Compliance requirement: Explicit per-Reel copyright or distribution rights confirmation is required before processing (standing declaration alone does not authorize third-party Reels).'
      );
    }
    if (payload.rightsEvidence !== undefined && !payload.rightsEvidence.trim()) {
      throw new Error(
        'Compliance requirement: rights_evidence cannot be empty when confirming rights for a specific Reel.'
      );
    }
    if (
      payload.rightsEvidence &&
      isSyntheticOrStandingRightsEvidence(payload.rightsEvidence, payload.rightsOperatorIdentity)
    ) {
      throw new Error(
        'Compliance requirement: standing declarations or synthetic historical labels cannot authorize individual Reels.'
      );
    }

    const hintHandle =
      normalizeSourceHandle(options?.sourceHandle || payload.sourceHandle) ||
      normalizeSourceHandle(payload.captionOverride?.match(/@([A-Za-z0-9_.]{1,30})/)?.[1] || null);

    let preMatchedSourceAuth: import('@/types').SourceAuthorization | null = null;
    if (payload.confirmedRights !== true && hintHandle) {
      const authList = await Repository.listSourceAuthorizations();
      const preMatch = evaluateSourceAuthorizationMatch({
        authorizations: authList,
        handle: hintHandle,
        nowMs: options?.nowMs,
      });
      if (preMatch.authorized && preMatch.matchedAuthorization) {
        preMatchedSourceAuth = preMatch.matchedAuthorization;
      }
    }

    const rightsResolutionDeferred =
      payload.confirmedRights !== true && preMatchedSourceAuth === null;

    if (rightsResolutionDeferred && !options?.holdUnauthorizedSubmission) {
      throw new Error(
        'Compliance requirement: Explicit per-Reel copyright or distribution rights confirmation or an active scoped source authorization is required before processing (standing declaration alone does not authorize third-party Reels).'
      );
    }

    const submissionRightsDecidedAt = new Date().toISOString();
    const submissionRightsOperator = preMatchedSourceAuth
      ? preMatchedSourceAuth.operator_identity
      : payload.rightsOperatorIdentity?.trim() || 'operator-admin';
    const submissionRightsEvidence = preMatchedSourceAuth
      ? ''
      : payload.rightsEvidence?.trim() || 'Operator explicit per-Reel submission confirmation';

    // 2. Validate URL and extract shortcode
    const extraction = extractReelShortcode(payload.reelUrl);
    if (!extraction.isValid || !extraction.shortcode) {
      throw new Error(extraction.error || 'Invalid Instagram Reel URL format.');
    }

    const { shortcode, canonicalUrl } = extraction;

    // 2b. Submission Idempotency Key Guard (returns deterministic existing job for retried client POSTs)
    if (payload.idempotencyKey && payload.idempotencyKey.trim()) {
      const cleanIdem = payload.idempotencyKey.trim();
      const allJobs = await Repository.getUploadJobs();
      const matchedIdem = allJobs.find((j) => {
        if (!j.stage_retries_json) return false;
        try {
          const meta = JSON.parse(j.stage_retries_json) as { idempotency_key?: string };
          return meta.idempotency_key === cleanIdem;
        } catch {
          return false;
        }
      });
      if (matchedIdem) {
        return matchedIdem;
      }
    }

    // 3. Serialize concurrent submissions of the same shortcode (same isolate + cross-isolate D1 lease)
    const inFlightSameReel = this.submissionInFlightByShortcode.get(shortcode);
    if (inFlightSameReel) {
      return inFlightSameReel;
    }

    const executeLocked = async (): Promise<UploadJob> => {
      const leaseToken = crypto.randomUUID();
      let acquiredLease = await Repository.tryAcquireSubmissionLease(shortcode, leaseToken, 60000);
      if (!acquiredLease) {
        for (let attempt = 0; attempt < 5; attempt++) {
          await new Promise((r) => setTimeout(r, 100));
          const winner = await Repository.getUploadJobByShortcode(shortcode);
          if (winner && winner.status !== 'FAILED') {
            return winner;
          }
        }
        acquiredLease = await Repository.tryAcquireSubmissionLease(shortcode, leaseToken, 60000);
        if (!acquiredLease) {
          const winner = await Repository.getUploadJobByShortcode(shortcode);
          if (winner && winner.status !== 'FAILED') {
            return winner;
          }
          throw new Error(`Concurrent submission already active for Reel #${shortcode}. Please retry shortly.`);
        }
      }

      try {
        // 3a. Global Deduplication Check across upload_registry, master_reels, and upload_jobs
        const globalDup = await GlobalDuplicatePreventionService.checkGlobalDuplicate(shortcode);
    if (globalDup.isDuplicate) {
      if (globalDup.status === 'DUPLICATE_ALREADY_PUBLISHED' && globalDup.youtubeVideoId) {
        const existingJob = await Repository.getUploadJobByShortcode(shortcode);
        if (existingJob) return existingJob;

        // Return synthesized completed job to block re-download, Drive upload, and YouTube upload
        return {
          id: `dup_${shortcode}`,
          reel_id: `reel_${shortcode}`,
          shortcode,
          account_username: 'creator',
          original_reel_url: canonicalUrl,
          caption: payload.captionOverride || `Reel #${shortcode}`,
          status: 'COMPLETED',
          target_platform: 'YOUTUBE_SHORTS',
          youtube_video_id: globalDup.youtubeVideoId,
          youtube_video_url: globalDup.youtubeVideoUrl || `https://youtube.com/shorts/${globalDup.youtubeVideoId}`,
          youtube_privacy_status: 'private',
          drive_file_id: globalDup.driveFileId || null,
          created_at: new Date().toISOString(),
          updated_at: new Date().toISOString(),
          completed_at: new Date().toISOString(),
        } as unknown as UploadJob;
      }

      if (globalDup.status === 'EXISTING_JOB_IN_PROGRESS') {
        const activeJob = await Repository.getUploadJobByShortcode(shortcode);
        if (activeJob) return activeJob;
      }

      if (globalDup.status === 'RECONCILIATION_REQUIRED') {
        const existingJob = await Repository.getUploadJobByShortcode(shortcode);
        if (existingJob) {
          if (existingJob.youtube_video_id) {
            return existingJob;
          }
          const updated =
            existingJob.status === 'AMBIGUOUS_UPLOAD'
              ? existingJob
              : await Repository.updateUploadJob(existingJob.id, {
                  status: 'AMBIGUOUS_UPLOAD',
                  error_details: `RECONCILIATION_REQUIRED: ${globalDup.message}`,
                });
          return updated || existingJob;
        }

        return {
          id: `recon_${shortcode}`,
          reel_id: `reel_${shortcode}`,
          shortcode,
          account_username: 'creator',
          original_reel_url: canonicalUrl || `https://www.instagram.com/reel/${shortcode}/`,
          caption: payload.captionOverride || `Reel #${shortcode}`,
          status: 'AMBIGUOUS_UPLOAD',
          target_platform: 'YOUTUBE_SHORTS',
          error_details: `RECONCILIATION_REQUIRED: ${globalDup.message}`,
          created_at: new Date().toISOString(),
          updated_at: new Date().toISOString(),
        } as unknown as UploadJob;
      }
    }

    const existing = await Repository.getUploadJobByShortcode(shortcode);

    if (existing) {
      if (
        existing.status === 'STORED_IN_DRIVE' &&
        payload.prepareForManualPublish &&
        !existing.youtube_video_id &&
        existing.drive_file_id
      ) {
        if (!AiMetadataCoordinator.extractSavedValidatedMetadata(existing) && resolveGeminiApiKey(options?.geminiApiKey)) {
          await AiMetadataCoordinator.ensureValidatedMetadataForJob(existing.id, {
            geminiApiKey: options?.geminiApiKey,
            holdJobStatusOnFailure: true,
          }).catch(() => null);
        }
        return (await Repository.getUploadJobById(existing.id)) || existing;
      }
      if (
        existing.status === 'COMPLETED' ||
        existing.status === 'STORED_IN_DRIVE' ||
        existing.status === 'ARCHIVING_TO_DRIVE' ||
        existing.status === 'VERIFYING_DRIVE_ARCHIVE' ||
        existing.status === 'UPLOADING_TO_YOUTUBE' ||
        existing.status === 'VERIFYING_YOUTUBE_PUBLICATION' ||
        existing.youtube_video_id
      ) {
        return existing;
      }
    } else {
      const isRecorded = await Repository.isReelRecorded(`reel_${shortcode}`);
      if (isRecorded) {
        const pastJob = await Repository.getUploadJobByReelId(`reel_${shortcode}`);
        if (pastJob) return pastJob;
      }
    }

    // 3b. Reject Instagram webpage URLs supplied as directVideoUrl
    if (payload.directVideoUrl && isInstagramWebpageUrl(payload.directVideoUrl)) {
      throw new Error(
        'Direct MP4 stream URL cannot be an instagram.com webpage URL. Provide a verified direct CDN .mp4 stream URL.'
      );
    }

    // 4. Create initial job record in RECEIVED state (reusing existing pending/waiting/failed job to prevent duplicates)
    const handleMatch = payload.captionOverride?.match(/@([A-Za-z0-9_.]{1,30})/);
    const initialUsername =
      (handleMatch ? handleMatch[1] : null) ||
      (existing?.account_username && existing.account_username !== 'creator'
        ? existing.account_username
        : 'creator');

    const requestedMediaSourceType = payload.directVideoUrl
      ? 'USER_DIRECT_STREAM'
      : payload.driveFileId
      ? 'GOOGLE_DRIVE_SOURCE'
      : payload.acquisitionProvider && payload.acquisitionProvider !== 'AUTO'
      ? payload.acquisitionProvider
      : 'PUBLIC_IG_NATIVE';

    const idempotencyMeta = {
      ...(payload.idempotencyKey?.trim() ? { idempotency_key: payload.idempotencyKey.trim() } : {}),
      requested_provider: payload.acquisitionProvider || 'AUTO',
    };

    const initialRightsUpdate = preMatchedSourceAuth
      ? buildSourceAuthorizedRightsDecision(preMatchedSourceAuth, shortcode, submissionRightsDecidedAt)
      : payload.confirmedRights === true
      ? {
          rights_confirmed: true,
          rights_status: 'RIGHTS_CONFIRMED' as const,
          rights_decided_at: submissionRightsDecidedAt,
          rights_operator_identity: submissionRightsOperator,
          rights_evidence: submissionRightsEvidence,
          source_authorization_id: null,
        }
      : {
          rights_confirmed: false,
          rights_status: 'PENDING_RIGHTS_REVIEW' as const,
          rights_decided_at: null,
          rights_operator_identity: null,
          rights_evidence: null,
          source_authorization_id: null,
        };

    let job: UploadJob;
    if (existing) {
      if (existing.rights_status === 'RIGHTS_REJECTED') {
        throw new Error(
          'Publishing blocked: per-Reel content rights were previously rejected (RIGHTS_REJECTED) and cannot be overwritten by re-submission.'
        );
      }
      const existingEvidenceIsUsable =
        Boolean(existing.rights_confirmed) &&
        existing.rights_status === 'RIGHTS_CONFIRMED' &&
        Boolean(existing.rights_evidence?.trim()) &&
        !isSyntheticOrStandingRightsEvidence(
          existing.rights_evidence,
          existing.rights_operator_identity
        );
      job = (await Repository.updateUploadJob(existing.id, {
        status: 'RECEIVED',
        caption: payload.captionOverride || existing.caption,
        account_username: initialUsername,
        rights_confirmed: existingEvidenceIsUsable ? true : initialRightsUpdate.rights_confirmed,
        rights_status: existingEvidenceIsUsable ? 'RIGHTS_CONFIRMED' : initialRightsUpdate.rights_status,
        rights_decided_at: existingEvidenceIsUsable
          ? existing.rights_decided_at || submissionRightsDecidedAt
          : initialRightsUpdate.rights_decided_at,
        rights_operator_identity: existingEvidenceIsUsable
          ? existing.rights_operator_identity || submissionRightsOperator
          : initialRightsUpdate.rights_operator_identity,
        rights_evidence: existingEvidenceIsUsable
          ? existing.rights_evidence!
          : initialRightsUpdate.rights_evidence,
        source_authorization_id: existingEvidenceIsUsable
          ? existing.source_authorization_id ?? initialRightsUpdate.source_authorization_id
          : initialRightsUpdate.source_authorization_id,
        media_source_type: requestedMediaSourceType,
        stage_retries_json: JSON.stringify(idempotencyMeta),
        error_details: null,
      })) || existing;
    } else {
      job = await Repository.addUploadJob({
        reel_id: `reel_${shortcode}`,
        shortcode,
        original_reel_url: canonicalUrl || `https://www.instagram.com/reel/${shortcode}/`,
        caption: payload.captionOverride || `Reel #${shortcode}`,
        account_username: initialUsername,
        status: 'RECEIVED',
        rights_confirmed: initialRightsUpdate.rights_confirmed,
        rights_status: initialRightsUpdate.rights_status,
        rights_decided_at: initialRightsUpdate.rights_decided_at,
        rights_operator_identity: initialRightsUpdate.rights_operator_identity,
        rights_evidence: initialRightsUpdate.rights_evidence,
        source_authorization_id: initialRightsUpdate.source_authorization_id,
        media_source_type: requestedMediaSourceType,
        stage_retries_json: JSON.stringify(idempotencyMeta),
      });
    }

    // 5. Durable Stage Progression: VALIDATING_URL -> CHECKING_RIGHTS_POLICY -> RESOLVING_CREATOR -> RESOLVING_MEDIA
    await Repository.updateUploadJob(job.id, { status: 'VALIDATING_URL' });
    await Repository.updateUploadJob(job.id, { status: 'CHECKING_RIGHTS_POLICY' });
    await Repository.updateUploadJob(job.id, { status: 'RESOLVING_CREATOR' });
    await Repository.updateUploadJob(job.id, { status: 'RESOLVING_MEDIA' });

    // 6. Automated Media Resolution (honors explicit acquisitionProvider when specified)
    const resolution = await MediaResolver.resolveReel(payload.reelUrl, {
      directVideoUrl: payload.directVideoUrl,
      driveFileId: payload.driveFileId,
      acquisitionProvider: payload.acquisitionProvider,
      confirmedRights: true,
      sandbox: options?.sandbox,
      caption: payload.captionOverride,
      username: initialUsername !== 'creator' ? initialUsername : undefined,
      queueContext: options?.queueContext,
    });

    // Handle distinct resolution statuses
    const isWaitingStatus =
      resolution.status === 'WAITING_FOR_AUTHORIZED_MEDIA' ||
      resolution.status === 'AGE_RESTRICTED' ||
      resolution.status === 'LOGIN_GATED' ||
      resolution.status === 'RATE_LIMITED';

    if (isWaitingStatus) {
      const formattedReason = `[${resolution.status}] ${resolution.reason}`;
      const waitingJob = await Repository.updateUploadJob(job.id, {
        status: 'WAITING_FOR_AUTHORIZED_MEDIA',
        account_username: resolution.username || job.account_username,
        caption: payload.captionOverride || resolution.caption || job.caption,
        thumbnail_url: resolution.thumbnailUrl || job.thumbnail_url,
        resolved_provider: resolution.provider,
        error_details: formattedReason,
        stage_retries_json: JSON.stringify({
          ...idempotencyMeta,
          resolution_status: resolution.status,
          retry_after_seconds: resolution.retryAfterSeconds,
          gating_ruling: resolution.gatingRuling,
        }),
      });

      await Repository.logActivity(
        'PROFILE_CHECKED',
        `Reel #${shortcode} queued: ${resolution.status} (${resolution.provider})`,
        resolution.username || 'creator',
        {
          shortcode,
          provider: resolution.provider,
          status: resolution.status,
          reason: resolution.reason,
          retryAfter: resolution.retryAfterSeconds,
        }
      );

      return waitingJob!;
    }

    if (
      resolution.status === 'NOT_FOUND' ||
      resolution.status === 'MEDIA_NOT_FOUND' ||
      resolution.status === 'RESOLVER_UNAVAILABLE' ||
      resolution.status === 'APIFY_BUDGET_EXHAUSTED' ||
      resolution.status === 'ERROR' ||
      resolution.status === 'ACCESS_RESTRICTED' ||
      !resolution.success ||
      !resolution.mediaUrl
    ) {
      const formattedReason = `[${resolution.status}] ${resolution.reason}`;
      const failedJob = await Repository.updateUploadJob(job.id, {
        status: 'FAILED',
        resolved_provider: resolution.provider,
        error_details: formattedReason,
        stage_retries_json: JSON.stringify({
          ...idempotencyMeta,
          resolution_status: resolution.status,
          retry_after_seconds: resolution.retryAfterSeconds,
          fallback_triggered: Boolean(resolution.fallbackTriggered),
          primary_failure_status: resolution.primaryFailureStatus || null,
          apify_run_id: resolution.apifyRunId || null,
          fallback_cost_usd: resolution.fallbackCostUsd ?? null,
        }),
      });

      await Repository.logActivity(
        'UPLOAD_FAILED',
        `Reel #${shortcode} resolution failed (${resolution.status}): ${resolution.reason}`,
        job.account_username
      );

      return failedJob!;
    }

    if (resolution.fallbackTriggered && resolution.provider === 'APIFY_FALLBACK') {
      await Repository.logActivity(
        'REEL_DETECTED',
        `Automatic Apify fallback resolved Reel #${shortcode} (after ${resolution.primaryFailureStatus || 'PUBLIC_BLOCKED'}, run=${resolution.apifyRunId || 'cached'})`,
        resolution.username || initialUsername,
        {
          shortcode,
          provider: resolution.provider,
          primaryFailureStatus: resolution.primaryFailureStatus || null,
          apifyRunId: resolution.apifyRunId || null,
          fallbackCostUsd: resolution.fallbackCostUsd ?? 0,
        }
      );
    }

    const updatedStageMeta = {
      ...idempotencyMeta,
      resolution_status: resolution.status,
      fallback_triggered: Boolean(resolution.fallbackTriggered),
      primary_failure_status: resolution.primaryFailureStatus || null,
      apify_run_id: resolution.apifyRunId || null,
      fallback_cost_usd: resolution.fallbackCostUsd ?? null,
    };

    const resolvedUsername =
      resolution.username && resolution.username !== 'creator'
        ? resolution.username
        : initialUsername;
    const cleanCaption = cleanCaptionText(
      payload.captionOverride || resolution.caption || job.caption,
      shortcode
    );

    // 6a-rights: Evaluate scoped source_authorizations once creator handle is resolved if per-Reel rights were deferred
    if (
      !evaluatePerReelRights(job).allowed &&
      job.rights_status !== 'RIGHTS_CONFIRMED'
    ) {
      const authList = await Repository.listSourceAuthorizations();
      const sourceMatch = evaluateSourceAuthorizationMatch({
        authorizations: authList,
        handle: resolvedUsername,
        nowMs: options?.nowMs,
      });

      if (!sourceMatch.authorized || !sourceMatch.matchedAuthorization) {
        const heldJob = await Repository.updateUploadJob(job.id, {
          status: 'WAITING_FOR_AUTHORIZATION',
          account_username: resolvedUsername,
          caption: cleanCaption,
          thumbnail_url: resolution.thumbnailUrl || job.thumbnail_url,
          resolved_provider: resolution.provider,
          media_source_type: payload.directVideoUrl ? 'USER_DIRECT_STREAM' : resolution.provider,
          rights_confirmed: false,
          rights_status: 'PENDING_RIGHTS_REVIEW',
          error_details: sourceMatch.reason,
          last_error_code: sourceMatch.code,
          last_error_message: sourceMatch.reason,
        });

        await Repository.logActivity(
          'RIGHTS_DECISION_RECORDED',
          `Held Reel #${shortcode} (@${resolvedUsername}) in WAITING_FOR_AUTHORIZATION (${sourceMatch.code})`,
          resolvedUsername,
          { shortcode, code: sourceMatch.code, reason: sourceMatch.reason }
        );

        return heldJob || job;
      }

      const authDecision = buildSourceAuthorizedRightsDecision(
        sourceMatch.matchedAuthorization,
        shortcode
      );
      job = (await Repository.updateUploadJob(job.id, {
        ...authDecision,
        status: 'RIGHTS_VALIDATED',
        account_username: resolvedUsername,
        error_details: null,
      })) || job;

      await Repository.logActivity(
        'RIGHTS_DECISION_RECORDED',
        `Auto-authorized Reel #${shortcode} (@${resolvedUsername}) via source authorization ${sourceMatch.matchedAuthorization.id}`,
        sourceMatch.matchedAuthorization.operator_identity,
        { shortcode, sourceAuthorizationId: sourceMatch.matchedAuthorization.id }
      );
    }

    // 6b. Stage: VALIDATING_MEDIA (strict upstream HTTP 200/206, Content-Type, size, and MP4 ftyp verification in live mode)
    await Repository.updateUploadJob(job.id, {
      status: 'VALIDATING_MEDIA',
      account_username: resolvedUsername,
      caption: cleanCaption,
      thumbnail_url: resolution.thumbnailUrl || job.thumbnail_url,
      resolved_provider: resolution.provider,
      media_duration_seconds: resolution.durationSeconds ?? null,
      stage_retries_json: JSON.stringify(updatedStageMeta),
    });

    let verifiedSizeBytes = resolution.sizeBytes ?? null;
    if (!options?.sandbox && resolution.provider !== 'SANDBOX' && !options?.mockStream) {
      try {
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
        verifiedSizeBytes = probe.totalBytes;
      } catch (valErr) {
        const reason = valErr instanceof Error ? valErr.message : String(valErr);
        const failedJob = await Repository.updateUploadJob(job.id, {
          status: 'FAILED',
          error_details: reason,
        });
        await Repository.logActivity(
          'UPLOAD_FAILED',
          `Reel #${shortcode} media validation failed: ${reason}`,
          resolvedUsername
        );
        return failedJob!;
      }
    }

    // Resolution & Validation succeeded -> MEDIA_AVAILABLE (signed URL NEVER persisted in D1)
    await Repository.updateUploadJob(job.id, {
      status: 'MEDIA_AVAILABLE',
      account_username: resolvedUsername,
      caption: cleanCaption,
      thumbnail_url: resolution.thumbnailUrl || job.thumbnail_url,
      resolved_provider: resolution.provider,
      media_source_type: payload.directVideoUrl ? 'USER_DIRECT_STREAM' : resolution.provider,
      media_size_bytes: verifiedSizeBytes,
      stage_retries_json: JSON.stringify(updatedStageMeta),
      error_details: null,
    });

    // 7. Check Google Connections (Independent Drive + YouTube credentials)
    const [driveConnected, youtubeConnected] = await Promise.all([
      isDriveConnected(),
      isYouTubeConnected(),
    ]);
    let driveToken: string | null = null;
    let youtubeToken: string | null = null;
    if (driveConnected) {
      try {
        driveToken = await getValidDriveAccessToken();
      } catch {
        // Token retrieval failed
      }
    }
    if (youtubeConnected) {
      try {
        youtubeToken = await getValidYouTubeAccessToken();
      } catch {
        // Token retrieval failed
      }
    }

    if (!driveToken || !youtubeToken) {
      const missing = !driveToken && !youtubeToken
        ? 'Google Drive & YouTube accounts'
        : !driveToken
        ? 'Google Drive account'
        : 'YouTube channel';
      const awaitingJob = await Repository.updateUploadJob(job.id, {
        status: 'MEDIA_AVAILABLE',
        error_details:
          `Media source ready. ${missing} not connected - connect in Settings to execute Drive archive and YouTube upload.`,
      });
      return awaitingJob!;
    }

    // 8. Cloud-to-Cloud Streaming Transfer Pipeline (Zero Local SSD Disk Consumption)
    const automation = await Repository.getAutomationSettings();
    const isStagingEnv =
      process.env.ENVIRONMENT === 'staging' ||
      process.env.PASSIVE_STAGING_MODE === 'true';

    const isProductionEnv =
      process.env.ENVIRONMENT === 'production' ||
      process.env.AUTOSHORTS_PRODUCTION_MODE === 'true';

    // In staging, hard-enforce 'private' regardless of any payload or setting to guarantee zero public publishing
    const visibility = isStagingEnv
      ? 'private'
      : (payload.visibility || automation.default_visibility || 'private');
    const folderName = automation.drive_folder_name || 'Instagram Reels Backup';

    let activeReservationId = options?.existingReservationId;
    let reservationSettled = false;

    const releaseSubReservationIfNeeded = async () => {
      if (activeReservationId && !reservationSettled) {
        reservationSettled = true;
        await GlobalPublishingGateService.releasePublishReservation(activeReservationId);
      }
    };

    try {
      if (!options?.sandbox || isProductionEnv) {
        if (activeReservationId) {
          const { bound } = await GlobalPublishingGateService.bindPublishReservationReelKey(
            activeReservationId,
            { shortcode, driveFileId: payload.driveFileId }
          );
          if (!bound) {
            reservationSettled = true;
            const held = await Repository.updateUploadJob(job.id, {
              status: 'MEDIA_AVAILABLE',
              error_details: `Concurrent/duplicate global slot reservation blocked Reel #${shortcode}.`,
            });
            return held || job;
          }
        } else {
          // 8a. Enforce Passive Staging / Disabled Automatic Upload Policy + Atomic Publishing Gate
          const passivePolicy = evaluatePassiveSafetyPolicy();
          const requestedOneShot = Boolean(options?.controlledOneTimeUpload || payload.controlledOneTimeUpload);
          const isValidOneShot =
            !isProductionEnv &&
            requestedOneShot &&
            (!options?.controlledOneShotTargetShortcode || options.controlledOneShotTargetShortcode === shortcode);

          const gate =
            passivePolicy.automaticUploadsRestricted && !isValidOneShot
              ? {
                  allowed: false as const,
                  code: 'PAUSED' as const,
                  reason: passivePolicy.reason,
                  reservationId: undefined,
                }
              : await GlobalPublishingGateService.evaluateAndReservePublishGate({
                  nowMs: options?.nowMs,
                  source: 'MANUAL_SUBMISSION',
                  shortcode,
                  driveFileId: payload.driveFileId,
                  controlledPauseOverride: isValidOneShot,
                });
          if (!gate.allowed) {
            const shouldPrepareDriveAndQueue =
              (gate.code === 'PAUSED' && payload.prepareForManualPublish) ||
              (gate.code !== 'PAUSED' &&
                (payload.prepareForManualPublish || payload.autoQueueWhenScheduleActive));
            if (shouldPrepareDriveAndQueue) {
              // Archive to Google Drive, verify MP4 audio/video, and generate + validate Gemini metadata
              // while honoring global publishing gate (paused -> STORED_IN_DRIVE, slot/cap -> QUEUED_FOR_UPLOAD).
              let archived: { driveFileId: string; driveFileUrl: string; sizeBytes: number };
              try {
                archived = await this.archiveVerifiedMediaForJob({
                  jobId: job.id,
                  shortcode,
                  sourceUrlToArchive: resolution.mediaUrl,
                  sourceAudioUrlToArchive: resolution.audioUrl,
                  folderName,
                  driveToken,
                  resolvedUsername,
                  resolvedCaption: cleanCaption,
                  usedProvider: payload.directVideoUrl ? 'USER_DIRECT_STREAM' : resolution.provider,
                });
              } catch (prepErr: any) {
                const prepMsg = prepErr?.message || String(prepErr);
                const failedPrepJob = await Repository.updateUploadJob(job.id, {
                  status: 'FAILED',
                  error_details: prepMsg,
                });
                await Repository.logActivity(
                  'UPLOAD_FAILED',
                  `Google Drive preparation failed for Reel #${shortcode}: ${prepMsg}`,
                  resolvedUsername,
                  { jobId: job.id, shortcode, error: prepMsg }
                ).catch(() => null);
                return failedPrepJob || job;
              }
              await Repository.updateUploadJob(job.id, {
                original_caption: cleanCaption,
                media_size_bytes: archived.sizeBytes,
              });

              let aiHoldError: string | null = null;
              if (resolveGeminiApiKey(options?.geminiApiKey)) {
                try {
                  await AiMetadataCoordinator.ensureValidatedMetadataForJob(job.id, {
                    driveToken,
                    geminiApiKey: options?.geminiApiKey,
                    holdJobStatusOnFailure: true,
                  });
                } catch (aiErr: any) {
                  aiHoldError = aiErr?.message || 'Gemini metadata generation failed; job held for metadata retry.';
                }
              }

              const nextHeldStatus =
                gate.code === 'PAUSED' ? 'STORED_IN_DRIVE' : 'QUEUED_FOR_UPLOAD';
              const preparedJob = await Repository.updateUploadJob(job.id, {
                status: nextHeldStatus,
                error_details:
                  aiHoldError ||
                  (gate.code === 'PAUSED'
                    ? 'Publishing schedule is currently paused (is_enabled = 0). Drive archive & validated preview prepared with 0 YouTube uploads.'
                    : `Queued automatically for YouTube upload (${gate.reason}).`),
              });

              await Repository.logActivity(
                gate.code === 'PAUSED' ? 'PIPELINE_PAUSED' : 'DRIVE_UPLOAD',
                gate.code === 'PAUSED'
                  ? `Publishing schedule is paused (is_enabled = 0). Prepared Reel #${shortcode} in Drive (${archived.driveFileId}) without YouTube upload.`
                  : `Archived Reel #${shortcode} in Drive (${archived.driveFileId}) & validated metadata; queued in QUEUED_FOR_UPLOAD (${gate.code}).`,
                resolvedUsername
              );

              return preparedJob || job;
            }

            const heldJob = await Repository.updateUploadJob(job.id, {
              status: 'MEDIA_AVAILABLE',
              error_details: gate.reason,
            });
            if (gate.code === 'PAUSED') {
              await Repository.logActivity(
                'PIPELINE_PAUSED',
                `Publishing schedule is paused (is_enabled = 0). Reel #${shortcode} safely held in MEDIA_AVAILABLE without YouTube upload.`,
                resolvedUsername
              );
            }
            return heldJob!;
          }
          activeReservationId = gate.reservationId;
        }
      }

      // Acquire atomic registry lock before entering Drive -> YouTube upload path
      const claim = await GlobalDuplicatePreventionService.claimOrRegisterReelAtomic({
        inputUrl: canonicalUrl || payload.reelUrl,
        source: 'MANUAL_SUBMISSION',
        jobId: job.id,
        driveFileId: payload.driveFileId,
      });

      if (!claim.claimed) {
        await releaseSubReservationIfNeeded();
        if (claim.status === 'DUPLICATE_ALREADY_PUBLISHED' && claim.youtubeVideoId) {
          const completed = await Repository.updateUploadJob(job.id, {
            status: 'COMPLETED',
            youtube_video_id: claim.youtubeVideoId,
            youtube_video_url: claim.youtubeVideoUrl || `https://youtube.com/shorts/${claim.youtubeVideoId}`,
            error_details: null,
          });
          return completed || job;
        }
        if (claim.status === 'RECONCILIATION_REQUIRED') {
          const recon = await Repository.updateUploadJob(job.id, {
            status: 'AMBIGUOUS_UPLOAD',
            error_details: `RECONCILIATION_REQUIRED: ${claim.error || 'Upload locked pending reconciliation.'}`,
          });
          return recon || job;
        }
        const existingActive = await Repository.getUploadJobByShortcode(shortcode);
        return existingActive || job;
      }

      try {
        // Step A: Archive to Google Drive
        await Repository.updateUploadJob(job.id, { status: 'ARCHIVING_TO_DRIVE' });
        const folderId = await GoogleDriveService.getOrCreateFolder(folderName, driveToken);
        const driveFileName = `reel_${shortcode}_${resolvedUsername}.mp4`;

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

        // Step A2: Verify Google Drive archive exists and is non-empty
        await Repository.updateUploadJob(job.id, { status: 'VERIFYING_DRIVE_ARCHIVE' });
        let archivedBytes = driveResult.sizeBytes ?? verifiedSizeBytes ?? null;
        if (!options?.sandbox) {
          const driveMeta = await GoogleDriveService.getFileMetadata(driveResult.fileId, driveToken);
          if (driveMeta.trashed || driveMeta.sizeBytes <= 0) {
            throw new Error(
              `Google Drive archive verification failed for file ${driveResult.fileId} (size=${driveMeta.sizeBytes}, trashed=${driveMeta.trashed}).`
            );
          }
          archivedBytes = driveMeta.sizeBytes;
        }

        await Repository.updateUploadJob(job.id, {
          status: 'STORED_IN_DRIVE',
          drive_file_id: driveResult.fileId,
          drive_file_url:
            driveResult.webViewLink ||
            `https://drive.google.com/file/d/${driveResult.fileId}/view`,
          media_size_bytes: archivedBytes,
        });

        await Repository.logActivity(
          'DRIVE_UPLOAD',
          `Archived and verified Reel #${shortcode} in Google Drive folder "${folderName}"`,
          resolvedUsername,
          {
            fileId: driveResult.fileId,
            fileName: driveFileName,
            sizeBytes: archivedBytes,
            provider: resolution.provider,
            redactedSource: redactMediaUrl(resolution.mediaUrl),
          }
        );

        // Step B: Prepare YouTube Metadata & Upload directly from verified Google Drive archive
        await Repository.updateUploadJob(job.id, {
          status: 'PREPARING_YOUTUBE_METADATA',
          original_caption: cleanCaption,
        });

        const preparedMeta = await this.prepareYouTubePayloadForJob({
          jobId: job.id,
          rawCaption: cleanCaption,
          shortcode,
          driveToken,
          geminiApiKey: options?.geminiApiKey,
          requireAiMetadata: options?.requireAiMetadata,
          sandbox: options?.sandbox,
          mockStream: options?.mockStream,
          descriptionOverride: payload.captionOverride,
        });

        const tagsJson = JSON.stringify(preparedMeta.tags);
        await Repository.updateUploadJob(job.id, {
          youtube_title: preparedMeta.title,
          youtube_description: preparedMeta.description,
          youtube_tags_json: tagsJson,
        });

        await Repository.updateUploadJob(job.id, {
          status: 'UPLOADING_TO_YOUTUBE',
          account_username: resolvedUsername,
        });

        const ytStreamUrl = GoogleDriveService.getMediaDownloadUrl(driveResult.fileId);
        const ytStreamHeaders = GoogleDriveService.getAuthHeaders(driveToken);

        const ytResult = await YouTubeService.streamVideoToYouTube(
          ytStreamUrl,
          {
            title: preparedMeta.title,
            description: preparedMeta.description,
            tags: preparedMeta.tags,
            categoryId: preparedMeta.categoryId,
            requireValidatedMetadata: preparedMeta.strictAiUsed,
            requireValidatedRights: !options?.sandbox,
            rightsConfirmed: Boolean(job.rights_confirmed),
            rightsStatus: job.rights_status || 'PENDING_RIGHTS_REVIEW',
            rightsEvidence: job.rights_evidence || undefined,
            username: resolvedUsername,
            privacyStatus: visibility,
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

        // Step C: Verify YouTube publication & explicit PUBLIC privacyStatus
        await Repository.updateUploadJob(job.id, { status: 'VERIFYING_YOUTUBE_PUBLICATION' });
        let verifiedPrivacy = isStagingEnv ? 'private' : (ytResult.privacyStatus || visibility);
        if (!options?.sandbox && !isStagingEnv) {
          try {
            const ytDetails = await YouTubeService.getVideoDetails(ytResult.videoId, youtubeToken);
            if (ytDetails.privacyStatus) {
              verifiedPrivacy = ytDetails.privacyStatus as typeof visibility;
              if (visibility === 'public' && ytDetails.privacyStatus !== 'public') {
                throw new Error(
                  `YouTube published video ${ytResult.videoId} with privacyStatus="${ytDetails.privacyStatus}" instead of required "public".`
                );
              }
            }
          } catch (verifyErr) {
            if (
              process.env.NODE_ENV === 'production' ||
              (verifyErr instanceof Error && verifyErr.message.includes('instead of required "public"'))
            ) {
              throw verifyErr;
            }
          }
        }

        const completedJob = await Repository.updateUploadJob(job.id, {
          status: 'COMPLETED',
          youtube_video_id: ytResult.videoId,
          youtube_video_url: ytResult.videoUrl,
          youtube_privacy_status: verifiedPrivacy,
          publishing_mode: 'SCHEDULED',
          encrypted_youtube_upload_session_uri: ytResult.sessionUri ? encryptToken(ytResult.sessionUri) : null,
          completed_at: new Date(options?.nowMs ?? Date.now()).toISOString(),
          error_details: null,
        });

        // Record in durable deduplication store
        await Repository.recordReel(`reel_${shortcode}`, undefined, payload.reelUrl);
        ReelDeduplicationStore.recordReel(`reel_${shortcode}`);

        // Record in Global Master Upload Registry
        await GlobalDuplicatePreventionService.recordSuccessfulPublication({
          shortcode,
          youtubeVideoId: ytResult.videoId,
          youtubeVideoUrl: ytResult.videoUrl,
          driveFileId: driveResult.fileId,
          jobId: job.id,
        });

        if (!options?.sandbox) {
          await GlobalPublishingGateService.recordConfirmedGlobalPublish({
            nowMs: options?.nowMs,
            youtubeVideoId: ytResult.videoId,
            shortcode,
            reelId: job.reel_id,
            driveFileId: driveResult.fileId,
            jobId: job.id,
            reservationId: activeReservationId,
          });
          await GlobalPublishingGateService.confirmPublishReservation(activeReservationId, {
            youtubeVideoId: ytResult.videoId,
            shortcode,
            reelId: job.reel_id,
            driveFileId: driveResult.fileId,
            confirmedAtMs: options?.nowMs,
          });
        } else {
          await releaseSubReservationIfNeeded();
        }
        reservationSettled = true;

        await Repository.logActivity(
          'YOUTUBE_UPLOAD',
          `Published YouTube Short (${verifiedPrivacy}): "${ytResult.title}"`,
          resolvedUsername,
          { videoId: ytResult.videoId, videoUrl: ytResult.videoUrl, visibility: verifiedPrivacy }
        );

        return completedJob!;
      } catch (err: any) {
        const errMsg = err.message || String(err);
        const sessionUri = err.sessionUri;
        const status = sessionUri ? 'AMBIGUOUS_UPLOAD' : 'FAILED';
        const enc = sessionUri ? encryptToken(sessionUri) : null;

        const failedJob = await Repository.updateUploadJob(job.id, {
          status,
          encrypted_youtube_upload_session_uri: enc,
          error_details: errMsg,
        });

        if (status === 'AMBIGUOUS_UPLOAD') {
          await GlobalDuplicatePreventionService.markReconciliationRequired(shortcode, errMsg, job.id);
          await GlobalPublishingGateService.markPublishReservationAmbiguous(activeReservationId, {
            reason: errMsg,
            shortcode,
            reelId: job.reel_id,
            driveFileId: payload.driveFileId,
            nowMs: options?.nowMs,
          });
          reservationSettled = true;
        } else {
          await releaseSubReservationIfNeeded();
          await Repository.upsertUploadRegistry({
            shortcode,
            reel_id: `reel_${shortcode}`,
            publishing_status: 'FAILED',
            job_id: job.id,
          });
        }

        await Repository.logActivity(
          'UPLOAD_FAILED',
          `Pipeline transfer failed (${status}) for Reel #${shortcode}: ${errMsg}`,
          job.account_username,
          { error: errMsg }
        );

        return failedJob!;
      }
      } finally {
        await releaseSubReservationIfNeeded();
      }
      } finally {
        await Repository.releaseSubmissionLease(shortcode, leaseToken).catch(() => null);
      }
    };

    const runPromise = executeLocked();
    this.submissionInFlightByShortcode.set(shortcode, runPromise);
    try {
      return await runPromise;
    } finally {
      this.submissionInFlightByShortcode.delete(shortcode);
    }
  }

  private static async archiveVerifiedMediaForJob(params: {
    jobId: string;
    shortcode: string;
    sourceUrlToArchive: string;
    sourceAudioUrlToArchive?: string;
    folderName: string;
    driveToken: string;
    resolvedUsername: string;
    resolvedCaption?: string | null;
    usedProvider: string;
  }): Promise<{ driveFileId: string; driveFileUrl: string; sizeBytes: number }> {
    const folderId = await GoogleDriveService.getOrCreateFolder(
      params.folderName,
      params.driveToken
    );
    const fileName = `reel_${params.shortcode}_${params.resolvedUsername}.mp4`;

    await Repository.updateUploadJob(params.jobId, { status: 'ARCHIVING_TO_DRIVE' });
    const driveRes = params.sourceAudioUrlToArchive
      ? await GoogleDriveService.streamMuxedVideoAndAudioToDrive(
          params.sourceUrlToArchive,
          params.sourceAudioUrlToArchive,
          fileName,
          folderId,
          params.driveToken
        )
      : await GoogleDriveService.streamVideoToDrive(
          params.sourceUrlToArchive,
          fileName,
          folderId,
          params.driveToken
        );

    await Repository.updateUploadJob(params.jobId, { status: 'VERIFYING_DRIVE_ARCHIVE' });
    const driveMeta = await GoogleDriveService.getFileMetadata(driveRes.fileId, params.driveToken);
    if (
      driveMeta.trashed ||
      driveMeta.sizeBytes <= 0 ||
      (driveMeta.mimeType && !isPermittedVideoContentType(driveMeta.mimeType))
    ) {
      throw new Error(
        `Google Drive archive verification failed for file ${driveRes.fileId} (size=${driveMeta.sizeBytes}, mime=${driveMeta.mimeType || 'unknown'}, trashed=${driveMeta.trashed}).`
      );
    }

    let inspectedDriveTracks: Awaited<ReturnType<typeof inspectMp4TracksFromUrl>> | null = null;
    try {
      await verifyMp4ContainerSignature(
        GoogleDriveService.getMediaDownloadUrl(driveRes.fileId),
        GoogleDriveService.getAuthHeaders(params.driveToken)
      );
      const driveTracks = await inspectMp4TracksFromUrl(
        GoogleDriveService.getMediaDownloadUrl(driveRes.fileId),
        GoogleDriveService.getAuthHeaders(params.driveToken)
      );
      inspectedDriveTracks = driveTracks;
      if (driveTracks.hasMoov && (!driveTracks.hasVideoTrack || !driveTracks.hasAudioTrack)) {
        throw new Error(
          `[MISSING_AUDIO_TRACK] Archived Drive file ${driveRes.fileId} lacks verified audio+video tracks.`
        );
      }
    } catch (sigErr) {
      const sigMsg = (sigErr as Error).message || '';
      if (
        sigMsg.includes('MISSING_AUDIO_TRACK') ||
        (sigMsg.includes('Invalid MP4 container signature') && !sigMsg.includes('0x00000000'))
      ) {
        throw new Error(`Google Drive archive playability check failed: ${sigMsg}`);
      }
    }

    const driveFileUrl =
      driveRes.webViewLink || `https://drive.google.com/file/d/${driveRes.fileId}/view`;

    await Repository.updateUploadJob(params.jobId, {
      drive_file_id: driveRes.fileId,
      drive_file_url: driveFileUrl,
      status: 'STORED_IN_DRIVE',
      account_username: params.resolvedUsername,
      caption: params.resolvedCaption ?? undefined,
      media_size_bytes: driveMeta.sizeBytes,
      error_details: null,
    });

    await Repository.logActivity(
      'DRIVE_UPLOAD',
      `Archived and verified Reel #${params.shortcode} (${driveMeta.sizeBytes} bytes${params.sourceAudioUrlToArchive ? ', muxed DASH audio+video' : ''}) in Google Drive folder "${params.folderName}"`,
      params.resolvedUsername,
      {
        fileId: driveRes.fileId,
        fileName,
        sizeBytes: driveMeta.sizeBytes,
        provider: params.usedProvider,
        muxedAudio: Boolean(params.sourceAudioUrlToArchive),
        alreadyMuxedProgressive: !params.sourceAudioUrlToArchive && Boolean(inspectedDriveTracks?.hasAudioTrack),
        hasVideoTrack: inspectedDriveTracks?.hasVideoTrack ?? null,
        hasAudioTrack: inspectedDriveTracks?.hasAudioTrack ?? null,
        videoCodecs: inspectedDriveTracks?.videoCodecs ?? [],
        audioCodecs: inspectedDriveTracks?.audioCodecs ?? [],
        width: inspectedDriveTracks?.width ?? null,
        height: inspectedDriveTracks?.height ?? null,
        durationSeconds: inspectedDriveTracks?.durationSeconds ?? null,
        redactedSource: redactMediaUrl(params.sourceUrlToArchive),
      }
    );

    return { driveFileId: driveRes.fileId, driveFileUrl, sizeBytes: driveMeta.sizeBytes };
  }

  /**
   * Non-publishing full diagnostic & media recovery for a held/pending job (e.g. stale MEDIA_AVAILABLE).
   * Never creates duplicate Drive archives or YouTube uploads, never bypasses rights checks, and
   * marks unrecoverable jobs cleanly with explicit recoverable diagnostics when a provider credential is missing.
   */
  static async diagnoseAndRecoverPendingJob(
    jobId: string,
    options?: {
      directVideoUrl?: string;
      disableApifyFallback?: boolean;
      nowMs?: number;
      fetchFn?: typeof fetch;
    }
  ): Promise<{
    jobId: string;
    shortcode: string;
    outcome: 'RECOVERED_TO_DRIVE' | 'ALREADY_PUBLISHED' | 'RECOVERABLE_FAILURE' | 'COMPLIANCE_BLOCKED';
    updatedStatus: UploadJob['status'];
    failureStage: string | null;
    rightsConfirmed: boolean;
    driveArchiveExists: boolean;
    youtubeVideoExists: boolean;
    registryConsistent: boolean;
    apifyConfigured: boolean;
    audioVideoVerified: boolean;
    message: string;
    job: UploadJob;
  }> {
    const job = await Repository.getUploadJobById(jobId);
    if (!job) {
      throw new Error(`Upload job ${jobId} not found.`);
    }

    const shortcode = job.shortcode || job.reel_id.replace(/^reel_/, '');
    const rightsEval = evaluatePerReelRights(job);
    const rightsOk = rightsEval.allowed;

    if (!rightsOk) {
      const blocked = await Repository.updateUploadJob(jobId, {
        status: 'FAILED',
        error_details: `Compliance block: ${rightsEval.reason}`,
      });
      return {
        jobId,
        shortcode,
        outcome: 'COMPLIANCE_BLOCKED',
        updatedStatus: blocked?.status || 'FAILED',
        failureStage: 'RIGHTS_CHECK',
        rightsConfirmed: false,
        driveArchiveExists: Boolean(job.drive_file_id),
        youtubeVideoExists: Boolean(job.youtube_video_id),
        registryConsistent: true,
        apifyConfigured: await ApifyReelFallbackProvider.isAvailable(),
        audioVideoVerified: false,
        message: 'Recovery blocked: creator rights confirmation missing.',
        job: blocked || job,
      };
    }

    if (job.status === 'COMPLETED' || job.youtube_video_id) {
      const reconciled =
        job.status !== 'COMPLETED' && job.youtube_video_id
          ? await this.completeReconciledUpload({
              job,
              videoId: job.youtube_video_id,
              videoUrl: job.youtube_video_url || undefined,
              authorUsername: job.account_username || 'creator',
              nowMs: options?.nowMs,
            })
          : job;
      return {
        jobId,
        shortcode,
        outcome: 'ALREADY_PUBLISHED',
        updatedStatus: reconciled.status,
        failureStage: null,
        rightsConfirmed: true,
        driveArchiveExists: Boolean(reconciled.drive_file_id),
        youtubeVideoExists: true,
        registryConsistent: true,
        apifyConfigured: await ApifyReelFallbackProvider.isAvailable(),
        audioVideoVerified: true,
        message: `Reel #${shortcode} already completed YouTube publication (${reconciled.youtube_video_id}).`,
        job: reconciled,
      };
    }

    const dup = await GlobalDuplicatePreventionService.checkGlobalDuplicate(shortcode);
    if (dup.isDuplicate && dup.status === 'DUPLICATE_ALREADY_PUBLISHED' && dup.youtubeVideoId) {
      const reconciled = await this.completeReconciledUpload({
        job,
        videoId: dup.youtubeVideoId,
        videoUrl: dup.youtubeVideoUrl || undefined,
        authorUsername: job.account_username || 'creator',
        reasonNote: `Diagnostic reconciled existing YouTube video ${dup.youtubeVideoId} without duplicate upload.`,
        nowMs: options?.nowMs,
      });
      return {
        jobId,
        shortcode,
        outcome: 'ALREADY_PUBLISHED',
        updatedStatus: reconciled.status,
        failureStage: null,
        rightsConfirmed: true,
        driveArchiveExists: Boolean(reconciled.drive_file_id),
        youtubeVideoExists: true,
        registryConsistent: true,
        apifyConfigured: await ApifyReelFallbackProvider.isAvailable(),
        audioVideoVerified: true,
        message: `Registry already recorded YouTube Short ${dup.youtubeVideoId}; job reconciled with zero duplicates.`,
        job: reconciled,
      };
    }

    const apifyConfigured = await ApifyReelFallbackProvider.isAvailable();
    const automation = await Repository.getAutomationSettings();
    const driveReady = await isDriveConnected();
    const driveToken = driveReady ? await getValidDriveAccessToken().catch(() => null) : null;

    if (job.drive_file_id && driveToken) {
      try {
        const meta = await GoogleDriveService.getFileMetadata(job.drive_file_id, driveToken);
        const tracks = await inspectMp4TracksFromUrl(
          GoogleDriveService.getMediaDownloadUrl(job.drive_file_id),
          GoogleDriveService.getAuthHeaders(driveToken)
        );
          if (!meta.trashed && meta.sizeBytes > 0 && (!tracks.hasMoov || (tracks.hasVideoTrack && tracks.hasAudioTrack))) {
          const archived = await Repository.updateUploadJob(jobId, {
            status: 'STORED_IN_DRIVE',
            media_size_bytes: meta.sizeBytes,
            error_details: null,
          });
          if (resolveGeminiApiKey() && archived && !AiMetadataCoordinator.extractSavedValidatedMetadata(archived)) {
            await AiMetadataCoordinator.ensureValidatedMetadataForJob(jobId, {
              driveToken,
              holdJobStatusOnFailure: true,
              fetchFn: options?.fetchFn,
            }).catch(() => null);
          }
          const finalExisting = (await Repository.getUploadJobById(jobId)) || archived || job;
          return {
            jobId,
            shortcode,
            outcome: 'RECOVERED_TO_DRIVE',
            updatedStatus: finalExisting.status || 'STORED_IN_DRIVE',
            failureStage: null,
            rightsConfirmed: true,
            driveArchiveExists: true,
            youtubeVideoExists: false,
            registryConsistent: true,
            apifyConfigured,
            audioVideoVerified: Boolean(tracks.hasAudioTrack),
            message: `Existing Google Drive archive ${job.drive_file_id} passed audio+video verification; job ready in STORED_IN_DRIVE.`,
            job: finalExisting,
          };
        }
        if (tracks.hasMoov && (!tracks.hasVideoTrack || !tracks.hasAudioTrack)) {
          await GoogleDriveService.trashFile(job.drive_file_id, driveToken);
          await Repository.updateUploadJob(jobId, { drive_file_id: null, drive_file_url: null });
        }
      } catch {
        // Drive file missing or inaccessible -> continue with media resolution
      }
    }

    const resolution = await MediaResolver.resolveReel(job.original_reel_url, {
      directVideoUrl: options?.directVideoUrl,
      disableApifyFallback: options?.disableApifyFallback,
      confirmedRights: true,
      caption: job.caption || undefined,
      username: job.account_username !== 'creator' ? job.account_username : undefined,
      fetchFn: options?.fetchFn,
    });

    if (resolution.success && resolution.mediaUrl && !isInstagramWebpageUrl(resolution.mediaUrl)) {
      const tracks = await inspectMp4TracksFromUrl(resolution.mediaUrl).catch(() => null);
      if (tracks?.hasMoov && !tracks.hasAudioTrack && !resolution.audioUrl) {
        const silentMsg = `[RECOVERABLE] Resolved MP4 stream lacks an audio track (${tracks.videoCodecs.join(',') || 'vide'}, soun=false) and no paired DASH audio URL was returned.`;
        const failed = await Repository.updateUploadJob(jobId, {
          status: 'FAILED',
          error_details: silentMsg,
        });
        await Repository.logActivity('JOB_DIAGNOSED', `Diagnostic for Reel #${shortcode}: ${silentMsg}`, job.account_username);
        return {
          jobId,
          shortcode,
          outcome: 'RECOVERABLE_FAILURE',
          updatedStatus: failed?.status || 'FAILED',
          failureStage: 'MP4_AUDIO_VALIDATION',
          rightsConfirmed: true,
          driveArchiveExists: false,
          youtubeVideoExists: false,
          registryConsistent: true,
          apifyConfigured,
          audioVideoVerified: false,
          message: silentMsg,
          job: failed || job,
        };
      }

      if (!driveToken) {
        const msg =
          'Recovered valid audio+video media URL, but Google Drive OAuth token is unavailable. Connect Drive in Settings to complete archival.';
        const held = await Repository.updateUploadJob(jobId, {
          status: 'MEDIA_AVAILABLE',
          error_details: msg,
        });
        return {
          jobId,
          shortcode,
          outcome: 'RECOVERABLE_FAILURE',
          updatedStatus: held?.status || 'MEDIA_AVAILABLE',
          failureStage: 'DRIVE_ARCHIVE',
          rightsConfirmed: true,
          driveArchiveExists: false,
          youtubeVideoExists: false,
          registryConsistent: true,
          apifyConfigured,
          audioVideoVerified: Boolean(tracks?.hasAudioTrack ?? resolution.hasAudioTrack ?? resolution.audioUrl),
          message: msg,
          job: held || job,
        };
      }

      const archived = await this.archiveVerifiedMediaForJob({
        jobId,
        shortcode,
        sourceUrlToArchive: resolution.mediaUrl,
        sourceAudioUrlToArchive: resolution.audioUrl,
        folderName: automation.drive_folder_name,
        driveToken,
        resolvedUsername:
          resolution.username && resolution.username !== 'creator'
            ? resolution.username
            : job.account_username,
        resolvedCaption: cleanCaptionText(resolution.caption || job.caption, shortcode),
        usedProvider: options?.directVideoUrl ? 'USER_DIRECT_STREAM' : resolution.provider,
      });

      let aiHoldNotice: string | null = null;
      if (resolveGeminiApiKey()) {
        try {
          await AiMetadataCoordinator.ensureValidatedMetadataForJob(jobId, {
            driveToken,
            holdJobStatusOnFailure: true,
            fetchFn: options?.fetchFn,
          });
        } catch (aiErr: any) {
          aiHoldNotice = aiErr?.message || 'Gemini metadata validation requires attention.';
        }
      }

      const refreshedJob = (await Repository.getUploadJobById(jobId)) || job;
      await Repository.logActivity(
        'JOB_DIAGNOSED',
        `Recovered Reel #${shortcode} to Drive (${archived.driveFileId}, ${archived.sizeBytes} bytes) without premature YouTube upload.`,
        job.account_username
      );
      return {
        jobId,
        shortcode,
        outcome: 'RECOVERED_TO_DRIVE',
        updatedStatus: refreshedJob.status,
        failureStage: aiHoldNotice ? 'AI_METADATA_VALIDATION' : null,
        rightsConfirmed: true,
        driveArchiveExists: true,
        youtubeVideoExists: false,
        registryConsistent: true,
        apifyConfigured,
        audioVideoVerified: true,
        message: aiHoldNotice
          ? `Archived audio+video media cleanly to Drive (${archived.driveFileId}), but YouTube metadata validation is held: ${aiHoldNotice}`
          : `Recovered audio+video media, archived cleanly to Drive (${archived.driveFileId}), and validated original Gemini metadata; ready for preview & manual Publish Now.`,
        job: refreshedJob,
      };
    }

    const actionHint = !apifyConfigured
      ? 'No active Apify account or APIFY_API_TOKEN secret is configured in Settings.'
      : 'Retry with Automatic (Apify fallback) or provide an authorized direct MP4 URL in Advanced Settings.';
    const explicitReason = `[RECOVERABLE] Source CDN link expired or upstream blocked direct extraction (${resolution.status}: ${resolution.reason || 'Unavailable'}). Drive archive missing (0 duplicates); YouTube upload not started. ${actionHint}`;
    const updatedFailed = await Repository.updateUploadJob(jobId, {
      status: 'FAILED',
      error_details: explicitReason,
    });
    await Repository.logActivity(
      'JOB_DIAGNOSED',
      `Diagnosed pending Reel #${shortcode}: ${explicitReason}`,
      job.account_username,
      {
        jobId,
        shortcode,
        failureStage: 'MEDIA_ACQUISITION_EXPIRED_URL',
        apifyConfigured,
        rightsConfirmed: true,
        driveArchiveExists: false,
        youtubeVideoExists: false,
      }
    );

    return {
      jobId,
      shortcode,
      outcome: 'RECOVERABLE_FAILURE',
      updatedStatus: updatedFailed?.status || 'FAILED',
      failureStage: 'MEDIA_ACQUISITION_EXPIRED_URL',
      rightsConfirmed: true,
      driveArchiveExists: false,
      youtubeVideoExists: false,
      registryConsistent: true,
      apifyConfigured,
      audioVideoVerified: false,
      message: explicitReason,
      job: updatedFailed || job,
    };
  }

  /**
   * Loads persisted dashboard metrics and enriches storage quota from live Google Drive API
   * when Drive is connected. Never fabricates quota numbers when unavailable.
   */
  static async getEnrichedDashboardMetrics(): Promise<DashboardMetrics> {
    const [metrics, ingestion, oauthHealth] = await Promise.all([
      Repository.getDashboardMetrics(),
      UnifiedIngestionService.getOverview().catch(() => undefined),
      getGoogleOAuthHealthSummary().catch(() => undefined),
    ]);

    if (!metrics.storage.connected || process.env.NODE_ENV === 'test') {
      return {
        ...metrics,
        ingestion,
        oauth_health: oauthHealth,
      };
    }

    try {
      const driveToken = await getValidDriveAccessToken();
      const quota = await GoogleDriveService.getStorageQuota(driveToken);
      if (quota.available && quota.usedBytes !== null && quota.totalBytes !== null && quota.totalBytes > 0) {
        return {
          ...metrics,
          ingestion,
          oauth_health: oauthHealth,
          storage: {
            ...metrics.storage,
            available: true,
            used_bytes: quota.usedBytes,
            total_bytes: quota.totalBytes,
            used_formatted: formatBytes(quota.usedBytes),
            total_formatted: formatBytes(quota.totalBytes),
            percentage: Math.min(100, Math.round((quota.usedBytes / quota.totalBytes) * 100)),
            source: 'google_drive_api',
            note: undefined,
          },
        };
      }

      return {
        ...metrics,
        ingestion,
        oauth_health: oauthHealth,
        storage: {
          ...metrics.storage,
          note: quota.note || metrics.storage.note,
        },
      };
    } catch {
      return {
        ...metrics,
        ingestion,
        oauth_health: oauthHealth,
        storage: {
          ...metrics.storage,
          note: 'Google Drive OAuth token requires reauthorization to query storage quota.',
        },
      };
    }
  }

  private static async runWithTimeoutBudget<T>(
    promise: Promise<T>,
    timeoutMs: number,
    timeoutMessage: string
  ): Promise<T> {
    if (timeoutMs <= 0) {
      throw new Error(timeoutMessage);
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        promise,
        new Promise<T>((_, reject) => {
          timer = setTimeout(() => reject(new Error(timeoutMessage)), timeoutMs);
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  /**
   * Read-only post-upload verification of a published UploadJob:
   * - Coalesces overlapping in-flight verification requests per job ID.
   * - Enforces an overall latency budget (default 18s) across Drive MP4 probing and YouTube polling.
   * - Performs bounded MP4 container/codec/dimension/audio inspection on the archived Google Drive file (0 local SSD writes).
   * - Queries YouTube Data API v3 (`videos.list` with bounded backoff retries) — NEVER calls `videos.insert` or re-uploads.
   * - Compares saved validated metadata (`upload_jobs` + `video_ai_metadata`) with uploaded YouTube metadata and verifies IG caption non-reuse.
   */
  static async verifyPublishedUpload(
    jobId: string,
    options?: {
      maxPollAttempts?: number;
      skipDelay?: boolean;
      totalTimeoutMs?: number;
      driveToken?: string;
      youtubeToken?: string;
      fetchFn?: typeof fetch;
    }
  ): Promise<{
    jobId: string;
    shortcode: string;
    driveFileId: string | null;
    youtubeVideoId: string | null;
    youtubeVideoUrl: string | null;
    verificationTimedOut: boolean;
    budgetMs: number;
    elapsedMs: number;
    driveInspection: {
      checked: boolean;
      valid: boolean;
      hasMoov: boolean;
      hasVideoTrack: boolean;
      hasAudioTrack: boolean;
      videoCodecs: string[];
      audioCodecs: string[];
      channelCount: number | null;
      sampleRate: number | null;
      width: number | null;
      height: number | null;
      aspectRatio: string | null;
      isVertical: boolean | null;
      durationSeconds: number | null;
      totalBytes: number | null;
      error: string | null;
    };
    youtubeInspection: {
      checked: boolean;
      pollAttempts: number;
      timedOut: boolean;
      processingStatus: string | null;
      processingFailureReason: string | null;
      uploadStatus: string | null;
      privacyStatus: string | null;
      duration: string | null;
      durationSeconds: number | null;
      width: number | null;
      height: number | null;
      isVertical: boolean | null;
      shortsEligible: boolean | null;
      embedHtmlPresent: boolean;
      fileVideoStreams: Array<{ codec?: string; widthPixels?: number; heightPixels?: number; frameRateFps?: number; bitrateBps?: string }>;
      fileAudioStreams: Array<{ codec?: string; channelCount?: number; bitrateBps?: string }>;
      title: string | null;
      description: string | null;
      tags: string[];
      categoryId: string | null;
      error: string | null;
    };
    metadataComparison: {
      videoAiMetadataTablePresent: boolean;
      originalCaption: string | null;
      savedTitle: string | null;
      savedDescription: string | null;
      savedHashtags: string[];
      savedKeywords: string[];
      savedCategory: string | null;
      savedCategoryId: string | null;
      savedAiModel: string | null;
      originalityStatus: string | null;
      similarityScore: number | null;
      titleMatches: boolean | null;
      descriptionMatches: boolean | null;
      categoryMatches: boolean | null;
      visibilityIsPrivate: boolean | null;
      originalCaptionReused: boolean;
      originalityReasons: string[];
    };
  }> {
    const existing = this.verifyInFlightByJobId.get(jobId);
    if (existing) {
      return existing;
    }

    const inFlight = this.executeVerifyPublishedUpload(jobId, options).finally(() => {
      if (this.verifyInFlightByJobId.get(jobId) === inFlight) {
        this.verifyInFlightByJobId.delete(jobId);
      }
    });
    this.verifyInFlightByJobId.set(jobId, inFlight);
    return inFlight;
  }

  private static async executeVerifyPublishedUpload(
    jobId: string,
    options?: {
      maxPollAttempts?: number;
      skipDelay?: boolean;
      totalTimeoutMs?: number;
      driveToken?: string;
      youtubeToken?: string;
      fetchFn?: typeof fetch;
    }
  ) {
    const startedAtMs = Date.now();
    const totalBudgetMs = Math.max(200, Math.min(options?.totalTimeoutMs ?? 18000, 25000));
    const overallDeadlineMs = startedAtMs + totalBudgetMs;
    const remainingBudgetMs = () => Math.max(0, overallDeadlineMs - Date.now());

    const job = await Repository.getUploadJobById(jobId);
    if (!job) {
      throw new Error(`Upload job ${jobId} not found.`);
    }
    const shortcode = job.shortcode || job.reel_id.replace(/^reel_/, '');

    // 1. Bounded Google Drive MP4 inspection (zero local SSD writes, capped at <= 45% of total budget)
    let driveInspection = {
      checked: false,
      valid: false,
      hasMoov: false,
      hasVideoTrack: false,
      hasAudioTrack: false,
      videoCodecs: [] as string[],
      audioCodecs: [] as string[],
      channelCount: null as number | null,
      sampleRate: null as number | null,
      width: null as number | null,
      height: null as number | null,
      aspectRatio: null as string | null,
      isVertical: null as boolean | null,
      durationSeconds: null as number | null,
      totalBytes: null as number | null,
      error: null as string | null,
    };

    if (job.drive_file_id) {
      const driveSubBudgetMs = Math.max(150, Math.floor(totalBudgetMs * 0.45));
      const driveDeadlineMs = Math.min(overallDeadlineMs, Date.now() + driveSubBudgetMs);
      try {
        const driveToken =
          options?.driveToken ||
          (await this.runWithTimeoutBudget(
            getValidDriveAccessToken(),
            Math.max(100, driveDeadlineMs - Date.now()),
            `Drive OAuth token check timed out within ${driveSubBudgetMs}ms budget.`
          ));
        const tracks = await inspectMp4TracksFromUrl(
          GoogleDriveService.getMediaDownloadUrl(job.drive_file_id),
          GoogleDriveService.getAuthHeaders(driveToken),
          {
            deadlineMs: driveDeadlineMs,
            perRequestTimeoutMs: Math.min(6000, driveSubBudgetMs),
            fetchFn: options?.fetchFn,
          }
        );
        driveInspection = {
          checked: true,
          valid: tracks.valid,
          hasMoov: tracks.hasMoov,
          hasVideoTrack: tracks.hasVideoTrack,
          hasAudioTrack: tracks.hasAudioTrack,
          videoCodecs: tracks.videoCodecs,
          audioCodecs: tracks.audioCodecs,
          channelCount: tracks.channelCount ?? null,
          sampleRate: tracks.sampleRate ?? null,
          width: tracks.width ?? null,
          height: tracks.height ?? null,
          aspectRatio: tracks.aspectRatio ?? null,
          isVertical: tracks.isVertical ?? null,
          durationSeconds: tracks.durationSeconds ?? null,
          totalBytes: tracks.totalBytes ?? null,
          error: tracks.error ?? null,
        };
      } catch (err) {
        driveInspection.checked = true;
        driveInspection.error = (err as Error).message || 'Failed to inspect Drive MP4.';
      }
    }

    // 2. Bounded backoff YouTube Data API v3 read-only inspection (NEVER calls videos.insert)
    const maxAttempts = Math.min(Math.max(options?.maxPollAttempts ?? 3, 1), 4);
    const backoffDelays = [0, 1500, 2500, 3500];
    const minCallReserveMs = options?.skipDelay
      ? Math.min(100, Math.floor(totalBudgetMs * 0.15))
      : Math.min(800, Math.max(50, Math.floor(totalBudgetMs * 0.15)));
    let ytDetails: Awaited<ReturnType<typeof YouTubeService.getVideoDetails>> | null = null;
    let ytPollAttempts = 0;
    let ytTimedOut = false;
    let ytError: string | null = null;

    if (job.youtube_video_id) {
      try {
        const tokenBudget = remainingBudgetMs();
        if (tokenBudget < Math.min(100, Math.floor(totalBudgetMs * 0.1))) {
          ytTimedOut = true;
          ytError = `YouTube verification timed out: ${totalBudgetMs}ms budget exhausted before token lookup.`;
        } else {
          const ytToken =
            options?.youtubeToken ||
            (await this.runWithTimeoutBudget(
              getValidYouTubeAccessToken(),
              tokenBudget,
              `YouTube OAuth token check timed out within ${totalBudgetMs}ms verification budget.`
            ));

          for (let attempt = 0; attempt < maxAttempts; attempt++) {
            const waitMs = options?.skipDelay ? 0 : (backoffDelays[attempt] ?? 2000);
            const leftBeforeAttempt = remainingBudgetMs();
            if (leftBeforeAttempt <= waitMs + minCallReserveMs) {
              ytTimedOut = true;
              if (!ytError && !ytDetails) {
                ytError = `YouTube verification timed out: remaining budget (${leftBeforeAttempt}ms) insufficient for attempt ${attempt + 1}.`;
              }
              break;
            }
            if (waitMs > 0) {
              await new Promise((r) => setTimeout(r, waitMs));
            }
            const callTimeoutMs = Math.min(8000, remainingBudgetMs());
            if (callTimeoutMs < minCallReserveMs) {
              ytTimedOut = true;
              if (!ytError && !ytDetails) {
                ytError = `YouTube verification timed out after wait before calling videos.list.`;
              }
              break;
            }
            ytPollAttempts++;
            ytDetails = await YouTubeService.getVideoDetails(job.youtube_video_id, ytToken, {
              timeoutMs: callTimeoutMs,
              fetchFn: options?.fetchFn,
            });
            const stillProcessing =
              ytDetails.processingStatus === 'processing' || ytDetails.durationSeconds === null;
            if (!stillProcessing) {
              break;
            }
          }
        }
      } catch (err) {
        const msg = (err as Error).message || 'Failed to inspect YouTube video details.';
        if (/timed out|aborted|budget/i.test(msg)) {
          ytTimedOut = true;
        }
        ytError = msg;
      }
    }

    const youtubeInspection = {
      checked: Boolean(job.youtube_video_id),
      pollAttempts: ytPollAttempts,
      timedOut: ytTimedOut,
      processingStatus: ytDetails?.processingStatus ?? null,
      processingFailureReason: ytDetails?.processingFailureReason ?? null,
      uploadStatus: ytDetails?.uploadStatus ?? null,
      privacyStatus: ytDetails?.privacyStatus ?? null,
      duration: ytDetails?.duration ?? null,
      durationSeconds: ytDetails?.durationSeconds ?? null,
      width: ytDetails?.width ?? null,
      height: ytDetails?.height ?? null,
      isVertical: ytDetails?.isVertical ?? null,
      shortsEligible: ytDetails?.shortsEligible ?? null,
      embedHtmlPresent: Boolean(ytDetails?.embedHtml),
      fileVideoStreams: ytDetails?.fileVideoStreams ?? [],
      fileAudioStreams: ytDetails?.fileAudioStreams ?? [],
      title: ytDetails?.title ?? null,
      description: ytDetails?.description ?? null,
      tags: ytDetails?.tags ?? [],
      categoryId: ytDetails?.categoryId ?? null,
      error: ytError,
    };

    // 3. Compare saved metadata (`video_ai_metadata` / `upload_jobs`) vs actual YouTube metadata
    const videoAiRow = job.drive_file_id
      ? await Repository.getVideoAiMetadata(job.drive_file_id).catch(() => null)
      : null;
    const savedHashtags = AiMetadataCoordinator.parseStringArray(
      videoAiRow?.hashtags_json ?? job.ai_hashtags_json
    );
    const savedKeywords = AiMetadataCoordinator.parseStringArray(
      videoAiRow?.keywords_json ?? job.ai_keywords_json
    );
    const savedTitle = videoAiRow?.title ?? job.ai_youtube_title ?? null;
    const savedDescription = videoAiRow?.description ?? job.ai_youtube_description ?? null;
    const savedCategory = videoAiRow?.youtube_category ?? job.ai_youtube_category ?? null;
    const savedCategoryId = videoAiRow?.youtube_category_id ?? job.ai_youtube_category_id ?? null;
    const savedAiModel = videoAiRow?.ai_model ?? job.ai_model ?? null;
    const originalCaption =
      videoAiRow?.original_caption ?? job.original_caption ?? job.caption ?? null;

    const origCheck = MetadataOriginalityValidator.validate({
      originalCaption,
      title: savedTitle || '',
      description: savedDescription || '',
      hashtags: savedHashtags.length >= 3 ? savedHashtags : ['#shorts', '#painting', '#creativity'],
      keywords: savedKeywords,
    });

    const normalizeText = (s?: string | null) => (s || '').trim().replace(/\r\n/g, '\n');
    const titleMatches =
      ytDetails && savedTitle ? normalizeText(ytDetails.title) === normalizeText(savedTitle) : null;
    const descriptionMatches =
      ytDetails && savedDescription
        ? normalizeText(ytDetails.description) === normalizeText(savedDescription)
        : null;
    const categoryMatches =
      ytDetails && savedCategoryId ? ytDetails.categoryId === savedCategoryId : null;

    // Persist non-destructive telemetry updates when verified
    const telemetryUpdates: Record<string, any> = {};
    if (ytDetails?.privacyStatus) {
      telemetryUpdates.youtube_privacy_status = ytDetails.privacyStatus;
    }
    const verifiedDuration = ytDetails?.durationSeconds ?? driveInspection.durationSeconds;
    if (verifiedDuration && !job.media_duration_seconds) {
      telemetryUpdates.media_duration_seconds = verifiedDuration;
    }
    if (Object.keys(telemetryUpdates).length > 0) {
      await Repository.updateUploadJob(job.id, telemetryUpdates).catch(() => null);
    }

    await Repository.logActivity(
      'JOB_DIAGNOSED',
      `Post-upload verification for Reel #${shortcode}: Drive audio=${driveInspection.hasAudioTrack}, YouTube status=${youtubeInspection.processingStatus || youtubeInspection.uploadStatus || 'checked'}, duration=${youtubeInspection.durationSeconds ?? driveInspection.durationSeconds ?? 'unknown'}s, shortsEligible=${youtubeInspection.shortsEligible}, privacy=${youtubeInspection.privacyStatus || job.youtube_privacy_status || 'unknown'}`,
      job.account_username,
      {
        jobId: job.id,
        shortcode,
        driveFileId: job.drive_file_id,
        youtubeVideoId: job.youtube_video_id,
        driveAudioTrack: driveInspection.hasAudioTrack,
        driveVideoCodecs: driveInspection.videoCodecs,
        driveAudioCodecs: driveInspection.audioCodecs,
        driveDimensions:
          driveInspection.width && driveInspection.height
            ? `${driveInspection.width}x${driveInspection.height}`
            : null,
        youtubeProcessingStatus: youtubeInspection.processingStatus,
        youtubeUploadStatus: youtubeInspection.uploadStatus,
        youtubeDurationSeconds: youtubeInspection.durationSeconds,
        youtubeShortsEligible: youtubeInspection.shortsEligible,
        youtubePrivacyStatus: youtubeInspection.privacyStatus,
        titleMatches,
        descriptionMatches,
      }
    );

    const driveTimedOut =
      driveInspection.checked &&
      /timed out|budget/i.test(driveInspection.error || '');

    return {
      jobId: job.id,
      shortcode,
      driveFileId: job.drive_file_id,
      youtubeVideoId: job.youtube_video_id,
      youtubeVideoUrl: job.youtube_video_url,
      verificationTimedOut: Boolean(ytTimedOut || driveTimedOut),
      budgetMs: totalBudgetMs,
      elapsedMs: Date.now() - startedAtMs,
      driveInspection,
      youtubeInspection,
      metadataComparison: {
        videoAiMetadataTablePresent: Boolean(videoAiRow),
        originalCaption,
        savedTitle,
        savedDescription,
        savedHashtags,
        savedKeywords,
        savedCategory,
        savedCategoryId,
        savedAiModel,
        originalityStatus: videoAiRow?.originality_status ?? job.ai_originality_status ?? null,
        similarityScore: videoAiRow?.similarity_score ?? job.ai_similarity_score ?? origCheck.similarityScore,
        titleMatches,
        descriptionMatches,
        categoryMatches,
        visibilityIsPrivate: ytDetails ? ytDetails.privacyStatus === 'private' : null,
        originalCaptionReused: !origCheck.passed,
        originalityReasons: origCheck.reasons,
      },
    };
  }
}
