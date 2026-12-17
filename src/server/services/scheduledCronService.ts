import { Repository } from '../db/repository';
import { PipelineService } from './pipelineService';
import { runScheduledOAuthRenewalCheck } from './googleAuthService';
import { SequentialSchedulerService } from '../queue/SequentialSchedulerService';
import { DriveShortsSchedulerService } from '../queue/DriveShortsSchedulerService';
import { NewReelMonitorService } from './newReelMonitorService';
import { GlobalPublishingGateService } from './globalPublishingGateService';
import {
  AutomaticPipelineService,
  MasterReelsBridgeSummary,
  SchedulerTickSummary,
} from './automaticPipelineService';
import { DriveReserveFallbackService, DriveReserveTickResult } from './driveReserveFallbackService';

export interface WorkerScheduledEvent {
  cron: string;
  type: string;
  scheduledTime: number;
}

export interface WorkerCronEnv {
  ENVIRONMENT?: string;
  PUBLISHING_PAUSED?: string;
  PASSIVE_STAGING_MODE?: string;
  DISABLE_SCHEDULED_POLLING?: string;
  DISABLE_AUTOMATIC_UPLOADS?: string;
  ENABLE_STAGING_SCHEDULER_CRON?: string;
  ENABLE_DRIVE_SHORTS_SCHEDULER?: string;
  ENABLE_APIFY_MONITOR_CRON?: string;
  NEXT_PUBLIC_APP_URL?: string;
}

export interface ScheduledCronExecutionResult {
  executed: boolean;
  mode: 'HELD_GATE' | 'STAGING_PASSIVE' | 'PRODUCTION_ACTIVE';
  gateCode: string;
  bridgeSummary?: MasterReelsBridgeSummary;
  autoTick?: SchedulerTickSummary;
  apifyPollSummary?: Awaited<ReturnType<typeof NewReelMonitorService.runDueMonitoringPolls>>;
  driveReserveResult?: DriveReserveTickResult;
}

/**
 * Orchestrates Cloudflare Worker `scheduled()` cron execution across OAuth renewal checks,
 * global publishing gates, passive Staging guards, master_reels -> upload_jobs bridging,
 * automatic pipeline advancement, and due Apify source monitoring polls.
 */
export class ScheduledCronService {
  static async executeScheduledEvent(
    event: WorkerScheduledEvent,
    env: WorkerCronEnv = {},
    options?: {
      fetchFn?: typeof fetch;
    }
  ): Promise<ScheduledCronExecutionResult> {
    const isStagingPassive =
      env.ENVIRONMENT === 'staging' ||
      process.env.ENVIRONMENT === 'staging' ||
      env.PASSIVE_STAGING_MODE === 'true' ||
      process.env.PASSIVE_STAGING_MODE === 'true' ||
      env.DISABLE_SCHEDULED_POLLING === 'true' ||
      process.env.DISABLE_SCHEDULED_POLLING === 'true';

    const enableStagingScheduler =
      env.ENABLE_STAGING_SCHEDULER_CRON === 'true' ||
      process.env.ENABLE_STAGING_SCHEDULER_CRON === 'true';

    const enableDriveShortsScheduler =
      env.ENABLE_DRIVE_SHORTS_SCHEDULER === 'true' ||
      process.env.ENABLE_DRIVE_SHORTS_SCHEDULER === 'true';

    const enableApifyMonitorCron =
      env.ENABLE_APIFY_MONITOR_CRON === 'true' ||
      process.env.ENABLE_APIFY_MONITOR_CRON === 'true';

    const nowMs = event.scheduledTime || Date.now();
    const cronExpr = event.cron || '';

    // Monitor Google OAuth Testing-mode grants independently of publishing gate so
    // renewal warnings and monitor failures alert operators even while publishing is paused.
    try {
      await runScheduledOAuthRenewalCheck({ nowMs });
    } catch (oauthMonitorErr) {
      console.warn(
        `[Cloudflare Cron] OAuth renewal monitor check error:`,
        oauthMonitorErr instanceof Error ? oauthMonitorErr.message : String(oauthMonitorErr)
      );
    }

    const publishingPausedByEnv =
      env.PUBLISHING_PAUSED === 'true' || process.env.PUBLISHING_PAUSED === 'true';

    // Hard operator kill-switch: check PUBLISHING_PAUSED env or D1 publishing_paused before any cron work
    const automation = await Repository.getAutomationSettings();
    if (publishingPausedByEnv || automation.publishing_paused) {
      console.log(
        `[Cloudflare Cron] Publishing hard-paused (PUBLISHING_PAUSED=true); skipping all discovery, bridging, Drive reserve, and uploads for "${cronExpr}".`
      );
      return {
        executed: false,
        mode: 'HELD_GATE',
        gateCode: 'PAUSED',
      };
    }

    const gate = await GlobalPublishingGateService.evaluatePublishGate({ nowMs });

    if (isStagingPassive) {
      const disableAutoUploads =
        env.DISABLE_AUTOMATIC_UPLOADS === 'true' ||
        process.env.DISABLE_AUTOMATIC_UPLOADS === 'true';

      if (!gate.allowed) {
        console.log(
          `[Cloudflare Cron] Staging cron "${cronExpr}" held at ${gate.timeStr} (${gate.timezone}) [code=${gate.code}]: ${gate.reason}`
        );
        return {
          executed: false,
          mode: 'STAGING_PASSIVE',
          gateCode: gate.code,
        };
      }

      let autoTick: SchedulerTickSummary | undefined;
      if (!disableAutoUploads) {
        autoTick = await AutomaticPipelineService.processScheduledTick({ nowMs });
        console.log(
          `[Cloudflare Cron] Staging auto-pipeline tick (${cronExpr}): ${autoTick.status} (${autoTick.advancedCount} advanced, ${autoTick.completedCount} completed)`
        );
      }

      if (enableDriveShortsScheduler && !disableAutoUploads) {
        const driveResult = await DriveShortsSchedulerService.processSchedulerTick({ nowMs });
        console.log(
          `[Cloudflare Cron] Staging Drive Shorts tick (${cronExpr}): ${driveResult.status} (${driveResult.message})`
        );
        return {
          executed: true,
          mode: 'STAGING_PASSIVE',
          gateCode: gate.code,
          autoTick,
        };
      }

      if (enableStagingScheduler && cronExpr !== '*/30 * * * *' && !disableAutoUploads) {
        const schedulerResult = await SequentialSchedulerService.processBatchTick(undefined, { nowMs });
        console.log(
          `[Cloudflare Cron] Staging sequential tick (${cronExpr}): ${schedulerResult.status} (${schedulerResult.message})`
        );
        return {
          executed: true,
          mode: 'STAGING_PASSIVE',
          gateCode: gate.code,
          autoTick,
        };
      }

      console.log(
        `[Cloudflare Cron] Staging passive/safe-hold mode active; skipping live upload cron "${cronExpr}".`
      );
      return {
        executed: false,
        mode: 'STAGING_PASSIVE',
        gateCode: gate.code,
        autoTick,
      };
    }

    // Production / Active Environment scheduled execution:
    if (!automation.is_enabled) {
      console.log(
        `[Cloudflare Cron] Automation disabled (is_enabled = 0); skipping discovery, bridging, and publishing for "${cronExpr}".`
      );
      return {
        executed: false,
        mode: 'HELD_GATE',
        gateCode: gate.code,
      };
    }

    // Acquire atomic D1 concurrency lock so overlapping cron triggers can never execute simultaneously.
    const lockAcquired = await Repository.acquireAutomationLock();
    if (!lockAcquired) {
      console.log(
        `[Cloudflare Cron] Skipping "${cronExpr}" because another Worker invocation already holds automation_settings.is_running.`
      );
      return {
        executed: false,
        mode: 'HELD_GATE',
        gateCode: 'LOCKED',
      };
    }

    let lockSuccess = false;
    try {
      const apifyState = await Repository.getApifyAvailabilityState(nowMs);
      if (apifyState.exhausted) {
        await DriveReserveFallbackService.logThrottledEvent(
          'APIFY_QUOTA_EXHAUSTED',
          apifyState.reason ||
            'All enabled Apify accounts have reached their monthly budget/quota; live Apify scraping skipped and Drive Reserve Mode engaged.',
          { apifyState },
          nowMs
        );
      }

      // 1. Execute due Apify Instagram source monitoring polls independently of publish-slot timing
      // (Automatically bypassed cleanly without errors when Apify is exhausted.)
      let apifyPollSummary: Awaited<ReturnType<typeof NewReelMonitorService.runDueMonitoringPolls>> | undefined;
      if (enableApifyMonitorCron) {
        if (apifyState.exhausted) {
          apifyPollSummary = {
            sourcesEvaluated: 0,
            triggered: 0,
            skippedPausedOrRecent: 0,
            failed: 0,
            skippedDueToApifyExhaustion: true,
            results: [],
          };
          console.log(
            `[Cloudflare Cron] Apify quota exhausted (${apifyState.totalMonthlyUsageUsd.toFixed(2)}/${apifyState.totalMonthlyBudgetUsd.toFixed(2)} USD); bypassing live Apify polling and enabling Drive Reserve fallback.`
          );
        } else {
          try {
            console.log(`[Cloudflare Cron] Checking due Apify Instagram Sources monitoring polls...`);
            apifyPollSummary = await NewReelMonitorService.runDueMonitoringPolls({
              webhookBaseUrl: env.NEXT_PUBLIC_APP_URL || process.env.NEXT_PUBLIC_APP_URL,
              fetchFn: options?.fetchFn,
              nowMs,
            });
            console.log(
              `[Cloudflare Cron] Apify due-poll summary: evaluated=${apifyPollSummary.sourcesEvaluated}, triggered=${apifyPollSummary.triggered}, skipped=${apifyPollSummary.skippedPausedOrRecent}, failed=${apifyPollSummary.failed}`
            );
          } catch (pollErr) {
            console.warn(
              `[Cloudflare Cron] Apify due-poll error:`,
              pollErr instanceof Error ? pollErr.message : String(pollErr)
            );
          }
        }
      }

      // 2. Bridge eligible NEW_REEL_MONITOR master_reels rows -> upload_jobs (bounded <= 2/tick, fail-closed rights)
      let bridgeSummary: MasterReelsBridgeSummary | undefined;
      try {
        bridgeSummary = await AutomaticPipelineService.bridgeNewMasterReelsToJobs({ nowMs });
        if (bridgeSummary.bridgedCount > 0) {
          console.log(
            `[Cloudflare Cron] Bridged ${bridgeSummary.bridgedCount} master_reels row(s) into upload_jobs.`
          );
        }
      } catch (bridgeErr) {
        console.warn(
          `[Cloudflare Cron] Master reels bridge error:`,
          bridgeErr instanceof Error ? bridgeErr.message : String(bridgeErr)
        );
      }

      // 3. Enforce strict YouTube/Drive publishing gate across slot boundaries, intervals, and daily/weekly caps
      if (!gate.allowed) {
        console.log(
          `[Cloudflare Cron] Publishing HELD_GATE for "${cronExpr}" at ${gate.timeStr} (${gate.timezone}) [code=${gate.code}, published=${gate.publishedToday}/${gate.dailyLimit}, week=${gate.publishedThisWeek}/${gate.weeklyLimit}]; discovery/bridge phase ran (apifyTriggered=${apifyPollSummary?.triggered ?? 0}, bridged=${bridgeSummary?.bridgedCount ?? 0}): ${gate.reason}`
        );
        lockSuccess = true;
        return {
          executed: false,
          mode: 'HELD_GATE',
          gateCode: gate.code,
          bridgeSummary,
          apifyPollSummary,
        };
      }

      // 4. Advance at most 1 queued/bridged/retryable upload_job per Worker invocation via single AutomaticPipelineService path
      const autoTick = await AutomaticPipelineService.processScheduledTick({ nowMs, maxJobsPerTick: 1 });
      console.log(
        `[Cloudflare Cron] Auto-pipeline tick (${cronExpr}): ${autoTick.status} (${autoTick.advancedCount} advanced, ${autoTick.completedCount} completed, ${autoTick.recoveredCount} auto-recovered)`
      );

      // 4B. Drive Reserve Fallback when Apify is exhausted and primary pipeline advanced 0 jobs this tick
      let driveReserveResult: DriveReserveTickResult | undefined;
      if (autoTick.advancedCount === 0 && apifyState.exhausted) {
        driveReserveResult = await DriveReserveFallbackService.executeReservePublishTick({
          nowMs,
          fetchFn: options?.fetchFn,
        });
        console.log(
          `[Cloudflare Cron] Drive Reserve tick (${cronExpr}): ${driveReserveResult.status} (${driveReserveResult.message})`
        );
      }

      // Preserve Cloudflare Worker subrequest budget: skip stacked secondary scans whenever a publish job ran this tick.
      const reserveAttemptedPublish =
        driveReserveResult &&
        driveReserveResult.status !== 'SKIPPED';
      if (autoTick.advancedCount === 0 && !reserveAttemptedPublish) {
        if (enableDriveShortsScheduler) {
          const driveResult = await DriveShortsSchedulerService.processSchedulerTick({ nowMs });
          console.log(
            `[Cloudflare Cron] Drive Shorts scheduler tick (${cronExpr}): ${driveResult.status} (${driveResult.message})`
          );
        }

        // 5. Restrict legacy batch/profile sync publishing strictly to dedicated slot triggers (never */30 * * * *)
        if (cronExpr !== '*/30 * * * *' && !apifyState.exhausted) {
          const result = await PipelineService.runSync({ force: false, skipAutomationLock: true });
          console.log(
            `[Cloudflare Cron] Slot profile check (${cronExpr}): Profiles: ${result.profilesChecked}, Detected: ${result.reelsDetected}`
          );

          const schedulerResult = await SequentialSchedulerService.processBatchTick(undefined, { nowMs });
          console.log(
            `[Cloudflare Cron] Sequential scheduler tick (${cronExpr}): ${schedulerResult.status} (${schedulerResult.message})`
          );
        }
      }

      lockSuccess = true;
      return {
        executed: true,
        mode: 'PRODUCTION_ACTIVE',
        gateCode: gate.code,
        bridgeSummary,
        autoTick,
        apifyPollSummary,
        driveReserveResult,
      };
    } finally {
      await Repository.releaseAutomationLock(lockSuccess).catch(() => {});
    }
  }
}
