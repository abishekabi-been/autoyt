import { Repository } from '../db/repository';
import { DriveShortsSchedulerService, PublishingSlot } from '../queue/DriveShortsSchedulerService';
import { GlobalDuplicatePreventionService } from './globalDuplicatePreventionService';
import { AutomationSettings, DailyPublishingQuota, PublishingScheduleSettings } from '../../types';
import { getEffectiveDailyLimitFromSettings } from '../../lib/publishingSchedule';

export type PublishingSource =
  | 'DRIVE_SCHEDULER'
  | 'OLD_VIDEOS'
  | 'BACKFILL'
  | 'MANUAL_SUBMISSION'
  | 'MANUAL_IMMEDIATE'
  | 'RETRY'
  | 'BULK_QUEUE'
  | 'SEQUENTIAL_BATCH'
  | 'SYNC_POLLING';

export type PublishingGateBlockCode =
  | 'ALLOWED'
  | 'PAUSED'
  | 'DAILY_CAP_REACHED'
  | 'WEEKLY_CAP_REACHED'
  | 'MIN_INTERVAL_NOT_ELAPSED'
  | 'BEFORE_FIRST_SLOT'
  | 'WAITING_FOR_NEXT_SLOT'
  | 'DUPLICATE_REEL_RESERVATION';

export interface GlobalPublishingGateDecision {
  allowed: boolean;
  code: PublishingGateBlockCode;
  reason: string;
  timezone: string;
  dateStr: string;
  timeStr: string;
  dailyLimit: number;
  publishedToday: number;
  weeklyLimit: number;
  publishedThisWeek: number;
  minIntervalHours: number;
  lastPublishedAt: string | null;
  nextAllowedAt: string | null;
  currentDueSlot: PublishingSlot | null;
  nextSlotTime: string | null;
  reservationId?: string;
  reservedSlotIndex?: number;
  schedule: PublishingScheduleSettings;
  automation: AutomationSettings;
}

export interface CombinedPublishingUsage {
  dateStr: string;
  timeStr: string;
  timezone: string;
  publishedToday: number;
  publishedThisWeek: number;
  lastPublishedAt: string | null;
  reservationTodayCount: number;
  reservationWeekCount: number;
  unmatchedExternalToday: number;
  unmatchedExternalWeek: number;
  occupiedSlotIndices: Set<number>;
}

/**
 * Single authoritative publishing gatekeeper shared by EVERY YouTube upload path:
 * Drive FIFO Scheduler, Old Videos Manager, Instagram Backfill, Sequential Batch Scheduler,
 * Bulk Queue, Manual Reel Submission, Retry, Automation Sync, and Worker Cron triggers.
 *
 * Enforces:
 * - Global pause switch (`publishing_schedule_settings.is_enabled`)
 * - Combined daily cap (`min(schedule.daily_target, automation.max_uploads_per_day[, override])`, default 2)
 * - Combined weekly cap (`schedule.weekly_target`, default 14 over trailing 7 days)
 * - Cross-pipeline minimum interval (`schedule.min_interval_hours`, default 6.0 hours)
 * - Configured publishing slot windows (`schedule.slots` in `schedule.timezone`, default 12:00 & 18:30 Asia/Kolkata)
 */
export class GlobalPublishingGateService {
  static getTrailingDates(endDateStr: string, days: number = 7): Set<string> {
    const endDate = new Date(`${endDateStr}T00:00:00.000Z`);
    const out = new Set<string>();
    if (Number.isNaN(endDate.getTime())) {
      out.add(endDateStr);
      return out;
    }
    for (let i = 0; i < days; i++) {
      const d = new Date(endDate.getTime() - i * 86_400_000);
      out.add(d.toISOString().slice(0, 10));
    }
    return out;
  }

  /**
   * Computes unified daily/weekly publish counts and most recent upload timestamp across
   * daily_publishing_quota, drive_upload_records, upload_jobs, ig_backfill_reels,
   * ig_backfill_daily_usage, upload_registry, and drive_video_queue using canonical
   * equivalence deduplication across shortcode, reel_id, youtube_video_id, drive_file_id, and job_id.
   */
  static async getCombinedPublishingUsage(options?: {
    nowMs?: number;
    timezone?: string;
    dateStrOverride?: string;
  }): Promise<CombinedPublishingUsage> {
    const nowMs = options?.nowMs ?? Date.now();
    const timezone = options?.timezone || 'Asia/Kolkata';
    const ctx = DriveShortsSchedulerService.getTimeContext(nowMs, timezone);
    const dateStr = options?.dateStrOverride || ctx.istDate;
    const weeklyDates = this.getTrailingDates(dateStr, 7);

    let latestMs: number | null = null;

    const considerTimestamp = (iso: string | null | undefined): string | null => {
      if (!iso) return null;
      const ms = new Date(iso).getTime();
      if (Number.isNaN(ms)) return null;
      if (ms <= nowMs && (latestMs === null || ms > latestMs)) {
        latestMs = ms;
      }
      return DriveShortsSchedulerService.getTimeContext(ms, timezone).istDate;
    };

    const normalizeSc = (raw?: string | null): string | null => {
      if (!raw || !raw.trim()) return null;
      const stripped = raw.trim().replace(/^reel_/, '');
      const parsed = GlobalDuplicatePreventionService.normalizeReel(stripped);
      return parsed.isValid ? parsed.shortcode : stripped;
    };

    // Disjoint-set equivalence mapper to unify all aliases of a single publication
    const parent = new Map<string, string>();
    const find = (x: string): string => {
      let cur = x;
      while (parent.has(cur) && parent.get(cur) !== cur) {
        const p = parent.get(cur)!;
        parent.set(cur, parent.get(p) ?? p);
        cur = p;
      }
      if (!parent.has(cur)) parent.set(cur, cur);
      return cur;
    };
    const unionAll = (tokens: string[]): string => {
      const clean = tokens.filter(Boolean);
      const firstRoot = find(clean[0]);
      for (let i = 1; i < clean.length; i++) {
        const r = find(clean[i]);
        if (r !== firstRoot) parent.set(r, firstRoot);
      }
      return firstRoot;
    };

    const buildTokens = (fields: {
      yt?: string | null;
      shortcode?: string | null;
      reelId?: string | null;
      driveFileId?: string | null;
      jobId?: string | null;
      fallbackKey: string;
    }): string[] => {
      const tokens: string[] = [];
      const yt = fields.yt?.trim();
      const sc = normalizeSc(fields.shortcode) || normalizeSc(fields.reelId);
      const reel = fields.reelId?.trim() || (sc ? `reel_${sc}` : '');
      const drv = fields.driveFileId?.trim();
      const job = fields.jobId?.trim();
      if (yt) tokens.push(`yt:${yt}`);
      if (sc) tokens.push(`sc:${sc}`);
      if (reel) tokens.push(`reel:${reel}`);
      if (drv) tokens.push(`drv:${drv}`);
      if (job) tokens.push(`job:${job}`);
      if (tokens.length === 0) tokens.push(fields.fallbackKey);
      return tokens;
    };

    const [quotaRow, quotaWeekCount, jobs, backfillSnapshot, registryRows, driveQueueItems, lastDriveIso, reservations] =
      await Promise.all([
        Repository.getDailyPublishingQuota(dateStr),
        Repository.getWeeklyPublishingCount(dateStr),
        Repository.getUploadJobs(),
        Repository.getBackfillPublishingStats(dateStr, Array.from(weeklyDates)),
        Repository.getUploadRegistryBridgeRecords(),
        Repository.getDriveQueueItems(),
        Repository.getLastDriveUploadTimestamp(),
        Repository.getGlobalSlotReservations({ istDates: Array.from(weeklyDates), nowMs }),
      ]);

    const quotaTodayCount = quotaRow?.successful_uploads_count || 0;

    // Map drive_file_id -> filename shortcode for bridging partial drive_upload_records
    const driveShortcodeByFileId = new Map<string, string>();
    for (const dq of driveQueueItems) {
      if (dq.drive_file_id && dq.drive_filename) {
        const derived = GlobalDuplicatePreventionService.extractShortcodeFromDriveFilename(
          dq.drive_filename,
          dq.drive_file_id
        );
        if (derived && !derived.startsWith('drv_')) {
          driveShortcodeByFileId.set(dq.drive_file_id, derived);
        }
      }
    }

    // Bridge aliases from PUBLISHED rows in upload_registry
    for (const reg of registryRows) {
      if (reg.publishing_status !== 'PUBLISHED') continue;
      const tokens = buildTokens({
        yt: reg.youtube_video_id,
        shortcode: reg.shortcode,
        reelId: reg.reel_id,
        driveFileId: reg.drive_file_id,
        jobId: reg.job_id,
        fallbackKey: `reg:${reg.shortcode}`,
      });
      unionAll(tokens);
    }

    const todayPrimaryTokens: string[] = [];
    const weekPrimaryTokens: string[] = [];
    const resTodayTokens: string[] = [];
    const resWeekTokens: string[] = [];
    const occupiedSlotIndices = new Set<number>();

    // 0. Active RESERVED, AMBIGUOUS, and CONFIRMED slot reservations across trailing 7 days
    for (const res of reservations) {
      const tsMs = res.confirmed_at_ms ?? res.reserved_at_ms;
      if (tsMs <= nowMs && (latestMs === null || tsMs > latestMs)) {
        latestMs = tsMs;
      }
      const rk = res.reel_key?.trim() || '';
      const scFromKey = rk.startsWith('sc:') ? rk.slice(3) : undefined;
      const drvFromKey = rk.startsWith('drv:') ? rk.slice(4) : undefined;
      const tokens = buildTokens({
        yt: res.youtube_video_id,
        shortcode: scFromKey,
        driveFileId: drvFromKey,
        fallbackKey: `res:${res.reservation_id}`,
      });
      const rep = unionAll(tokens);
      if (weeklyDates.has(res.ist_date)) {
        weekPrimaryTokens.push(rep);
        resWeekTokens.push(rep);
      }
      if (res.ist_date === dateStr) {
        todayPrimaryTokens.push(rep);
        resTodayTokens.push(rep);
        occupiedSlotIndices.add(res.slot_index);
      }
    }

    // 1. Drive upload records across trailing 7 days
    for (const d of weeklyDates) {
      const recs = await Repository.getDriveUploadRecords(d);
      for (const r of recs) {
        considerTimestamp(r.published_at);
        const derivedSc = r.drive_file_id ? driveShortcodeByFileId.get(r.drive_file_id) : null;
        const tokens = buildTokens({
          yt: r.youtube_video_id,
          shortcode: derivedSc,
          driveFileId: r.drive_file_id,
          fallbackKey: `drvrcpt:${r.id}`,
        });
        const rep = unionAll(tokens);
        weekPrimaryTokens.push(rep);
        if (d === dateStr) todayPrimaryTokens.push(rep);
      }
    }

    // 2. Fallback check against last Drive upload timestamp (for custom date tests)
    considerTimestamp(lastDriveIso);

    // 3. Strictly COMPLETED upload_jobs (never count FAILED or AMBIGUOUS_UPLOAD)
    for (const job of jobs) {
      if (job.status !== 'COMPLETED') continue;
      const jobDate = considerTimestamp(job.completed_at || job.updated_at);
      if (!jobDate) continue;
      const tokens = buildTokens({
        yt: job.youtube_video_id,
        shortcode: job.shortcode,
        reelId: job.reel_id,
        driveFileId: job.drive_file_id,
        jobId: job.id,
        fallbackKey: `job:${job.id}`,
      });
      const rep = unionAll(tokens);
      if (weeklyDates.has(jobDate)) weekPrimaryTokens.push(rep);
      if (jobDate === dateStr) todayPrimaryTokens.push(rep);
    }

    // 4. Strictly COMPLETED ig_backfill_reels (never count FAILED/PENDING/PROCESSING)
    for (const item of backfillSnapshot.completedReels) {
      const reelDate = considerTimestamp(item.processed_at || item.updated_at);
      const effectiveDate = reelDate || dateStr;
      const tokens = buildTokens({
        yt: item.youtube_video_id,
        shortcode: item.shortcode,
        reelId: item.shortcode ? `reel_${item.shortcode}` : null,
        driveFileId: item.drive_file_id,
        fallbackKey: `bf:${item.id}`,
      });
      const rep = unionAll(tokens);
      if (weeklyDates.has(effectiveDate)) weekPrimaryTokens.push(rep);
      if (effectiveDate === dateStr) todayPrimaryTokens.push(rep);
    }

    const todayRoots = new Set(todayPrimaryTokens.map((t) => find(t)));
    const weekRoots = new Set(weekPrimaryTokens.map((t) => find(t)));
    const todayResRoots = new Set(resTodayTokens.map((t) => find(t)));
    const weekResRoots = new Set(resWeekTokens.map((t) => find(t)));

    // Take max so test-seeded quota rows AND real upload rows across any table are always honored,
    // while identical Reel representations across tables (including active/confirmed reservations) collapse into 1 canonical root.
    const publishedToday = Math.max(quotaTodayCount, todayRoots.size, backfillSnapshot.todayUsageCount);
    const publishedThisWeek = Math.max(quotaWeekCount, weekRoots.size, backfillSnapshot.weeklyUsageCount);

    const reservationTodayCount = todayResRoots.size;
    const reservationWeekCount = weekResRoots.size;
    const unmatchedExternalToday = Math.max(0, publishedToday - reservationTodayCount);
    const unmatchedExternalWeek = Math.max(0, publishedThisWeek - reservationWeekCount);

    return {
      dateStr,
      timeStr: ctx.istTime,
      timezone,
      publishedToday,
      publishedThisWeek,
      lastPublishedAt: latestMs !== null ? new Date(latestMs).toISOString() : null,
      reservationTodayCount,
      reservationWeekCount,
      unmatchedExternalToday,
      unmatchedExternalWeek,
      occupiedSlotIndices,
    };
  }

  /**
   * Resolves the effective daily limit capped across schedule.daily_target, automation.max_uploads_per_day,
   * and any path-specific cap (such as historical max_historical_per_day).
   */
  static async getEffectiveDailyLimit(maxDailyOverride?: number): Promise<{
    dailyLimit: number;
    schedule: PublishingScheduleSettings;
    automation: AutomationSettings;
  }> {
    const [schedule, automation] = await Promise.all([
      Repository.getPublishingScheduleSettings(),
      Repository.getAutomationSettings(),
    ]);

    let dailyLimit = getEffectiveDailyLimitFromSettings(schedule, automation);

    if (typeof maxDailyOverride === 'number' && maxDailyOverride > 0) {
      dailyLimit = Math.min(dailyLimit, Math.floor(maxDailyOverride));
    }

    return { dailyLimit, schedule, automation };
  }

  static normalizeReservationReelKey(options: {
    shortcode?: string | null;
    reelId?: string | null;
    driveFileId?: string | null;
    reelKey?: string | null;
  }): string | null {
    const explicit = options.reelKey?.trim();
    if (explicit) {
      if (explicit.startsWith('sc:') || explicit.startsWith('drv:')) return explicit;
      return `sc:${explicit.replace(/^reel_/, '')}`;
    }
    const rawSc = options.shortcode?.trim();
    if (rawSc) return `sc:${rawSc.replace(/^reel_/, '')}`;
    const rawReel = options.reelId?.trim();
    if (rawReel) return `sc:${rawReel.replace(/^reel_/, '')}`;
    const drv = options.driveFileId?.trim();
    if (drv) return `drv:${drv}`;
    return null;
  }

  /**
   * Read-only evaluation of whether a new YouTube publication is permitted right now under the global schedule.
   * For actual uploads, call `evaluateAndReservePublishGate()` (or pass `{ reserve: true }`) so quota checking
   * and slot reservation are performed atomically in D1 across concurrent Worker isolates.
   */
  static async evaluatePublishGate(options?: {
    nowMs?: number;
    source?: PublishingSource;
    maxDailyOverride?: number;
    dateStrOverride?: string;
    reserve?: boolean;
    shortcode?: string | null;
    reelId?: string | null;
    driveFileId?: string | null;
    reelKey?: string | null;
    leaseTtlMs?: number;
  }): Promise<GlobalPublishingGateDecision> {
    if (options?.reserve) {
      return this.evaluateAndReservePublishGate(options);
    }

    const nowMs = options?.nowMs ?? Date.now();
    const { dailyLimit, schedule, automation } = await this.getEffectiveDailyLimit(options?.maxDailyOverride);
    const timezone = schedule.timezone || 'Asia/Kolkata';
    const weeklyLimit = Math.max(dailyLimit, Number(schedule.weekly_target || dailyLimit * 7 || 14));
    const minIntervalHours = Math.max(0, Number(schedule.min_interval_hours ?? 6.0));

    const usage = await this.getCombinedPublishingUsage({
      nowMs,
      timezone,
      dateStrOverride: options?.dateStrOverride,
    });

    return this.buildGateDecision(nowMs, usage, schedule, automation, dailyLimit, weeklyLimit, minIntervalHours, timezone);
  }

  private static buildGateDecision(
    nowMs: number,
    usage: CombinedPublishingUsage,
    schedule: PublishingScheduleSettings,
    automation: AutomationSettings,
    dailyLimit: number,
    weeklyLimit: number,
    minIntervalHours: number,
    timezone: string,
    options?: { controlledPauseOverride?: boolean }
  ): GlobalPublishingGateDecision {
    const effectiveSchedule: PublishingScheduleSettings = {
      ...schedule,
      daily_target: dailyLimit,
      weekly_target: weeklyLimit,
      min_interval_hours: minIntervalHours,
      timezone,
    };

    const slotEval = DriveShortsSchedulerService.evaluateSlotDue(nowMs, usage.publishedToday, effectiveSchedule);
    const controlledOverride = Boolean(options?.controlledPauseOverride);

    // 0. Hard Publishing Kill-Switch (cannot be overridden while active)
    if (automation.publishing_paused || process.env.PUBLISHING_PAUSED === 'true') {
      return {
        allowed: false,
        code: 'PAUSED',
        reason: `Global publishing kill-switch is active (PUBLISHING_PAUSED). All YouTube uploads and scheduled runs are halted.`,
        timezone,
        dateStr: usage.dateStr,
        timeStr: usage.timeStr,
        dailyLimit,
        publishedToday: usage.publishedToday,
        weeklyLimit,
        publishedThisWeek: usage.publishedThisWeek,
        minIntervalHours,
        lastPublishedAt: usage.lastPublishedAt,
        nextAllowedAt: null,
        currentDueSlot: null,
        nextSlotTime: slotEval.nextSlotTime,
        schedule: effectiveSchedule,
        automation,
      };
    }

    // 1. Global Pause Gate (bypassed ONLY for explicit operator controlled one-time upload)
    if (!effectiveSchedule.is_enabled && !controlledOverride) {
      return {
        allowed: false,
        code: 'PAUSED',
        reason: `Publishing schedule is currently paused (is_enabled = 0). Held (${usage.publishedToday}/${dailyLimit} published today).`,
        timezone,
        dateStr: usage.dateStr,
        timeStr: usage.timeStr,
        dailyLimit,
        publishedToday: usage.publishedToday,
        weeklyLimit,
        publishedThisWeek: usage.publishedThisWeek,
        minIntervalHours,
        lastPublishedAt: usage.lastPublishedAt,
        nextAllowedAt: null,
        currentDueSlot: null,
        nextSlotTime: slotEval.nextSlotTime,
        schedule: effectiveSchedule,
        automation,
      };
    }

    // 2. Daily Limit Gate
    if (usage.publishedToday >= dailyLimit || (!controlledOverride && slotEval.reason === 'DAILY_CAP_REACHED')) {
      return {
        allowed: false,
        code: 'DAILY_CAP_REACHED',
        reason: `Daily publishing limit reached (${usage.publishedToday}/${dailyLimit} for ${usage.dateStr} ${timezone}). Next slot: ${slotEval.nextSlotTime}.`,
        timezone,
        dateStr: usage.dateStr,
        timeStr: usage.timeStr,
        dailyLimit,
        publishedToday: usage.publishedToday,
        weeklyLimit,
        publishedThisWeek: usage.publishedThisWeek,
        minIntervalHours,
        lastPublishedAt: usage.lastPublishedAt,
        nextAllowedAt: null,
        currentDueSlot: null,
        nextSlotTime: slotEval.nextSlotTime,
        schedule: effectiveSchedule,
        automation,
      };
    }

    // 3. Weekly Limit Gate
    if (usage.publishedThisWeek >= weeklyLimit) {
      return {
        allowed: false,
        code: 'WEEKLY_CAP_REACHED',
        reason: `Weekly publishing limit reached (${usage.publishedThisWeek}/${weeklyLimit} over trailing 7 days). Holding until weekly quota opens.`,
        timezone,
        dateStr: usage.dateStr,
        timeStr: usage.timeStr,
        dailyLimit,
        publishedToday: usage.publishedToday,
        weeklyLimit,
        publishedThisWeek: usage.publishedThisWeek,
        minIntervalHours,
        lastPublishedAt: usage.lastPublishedAt,
        nextAllowedAt: null,
        currentDueSlot: null,
        nextSlotTime: slotEval.nextSlotTime,
        schedule: effectiveSchedule,
        automation,
      };
    }

    // 4. Approved Slot Window Gate (e.g. 12:00 & 18:30 Asia/Kolkata)
    if (!slotEval.isDue && !controlledOverride) {
      const code: PublishingGateBlockCode =
        slotEval.reason === 'BEFORE_FIRST_SLOT' ? 'BEFORE_FIRST_SLOT' : 'WAITING_FOR_NEXT_SLOT';
      return {
        allowed: false,
        code,
        reason: `No publishing slot due at ${usage.timeStr} (${timezone}). Reason: ${slotEval.reason}. Next slot: ${slotEval.nextSlotTime}.`,
        timezone,
        dateStr: usage.dateStr,
        timeStr: usage.timeStr,
        dailyLimit,
        publishedToday: usage.publishedToday,
        weeklyLimit,
        publishedThisWeek: usage.publishedThisWeek,
        minIntervalHours,
        lastPublishedAt: usage.lastPublishedAt,
        nextAllowedAt: null,
        currentDueSlot: null,
        nextSlotTime: slotEval.nextSlotTime,
        schedule: effectiveSchedule,
        automation,
      };
    }

    // 5. Cross-Pipeline Minimum Interval Gate (when a slot is due)
    if (!controlledOverride && minIntervalHours > 0 && usage.lastPublishedAt) {
      const lastMs = new Date(usage.lastPublishedAt).getTime();
      const elapsedMs = nowMs - lastMs;
      const requiredMs = minIntervalHours * 3_600_000;
      if (!Number.isNaN(lastMs) && elapsedMs >= 0 && elapsedMs < requiredMs) {
        const remainingMins = Math.ceil((requiredMs - elapsedMs) / 60_000);
        return {
          allowed: false,
          code: 'MIN_INTERVAL_NOT_ELAPSED',
          reason: `Minimum publishing interval (${minIntervalHours}h) has not elapsed since last upload (${remainingMins} minute(s) remaining).`,
          timezone,
          dateStr: usage.dateStr,
          timeStr: usage.timeStr,
          dailyLimit,
          publishedToday: usage.publishedToday,
          weeklyLimit,
          publishedThisWeek: usage.publishedThisWeek,
          minIntervalHours,
          lastPublishedAt: usage.lastPublishedAt,
          nextAllowedAt: new Date(lastMs + requiredMs).toISOString(),
          currentDueSlot: null,
          nextSlotTime: slotEval.nextSlotTime,
          schedule: effectiveSchedule,
          automation,
        };
      }
    }

    return {
      allowed: true,
      code: 'ALLOWED',
      reason: `Publishing permitted for slot ${slotEval.currentDueSlot || 'DUE'} (${usage.publishedToday}/${dailyLimit} today, ${usage.publishedThisWeek}/${weeklyLimit} week).`,
      timezone,
      dateStr: usage.dateStr,
      timeStr: usage.timeStr,
      dailyLimit,
      publishedToday: usage.publishedToday,
      weeklyLimit,
      publishedThisWeek: usage.publishedThisWeek,
      minIntervalHours,
      lastPublishedAt: usage.lastPublishedAt,
      nextAllowedAt: null,
      currentDueSlot: slotEval.currentDueSlot,
      nextSlotTime: slotEval.nextSlotTime,
      schedule: effectiveSchedule,
      automation,
    };
  }

  /**
   * Atomically evaluates global publishing policy AND acquires a cross-isolate D1 publishing slot
   * reservation before any upload begins. Prevents two concurrent Reels/isolates from oversubscribing
   * remaining daily/weekly slots or violating the minimum cross-pipeline interval.
   */
  static async evaluateAndReservePublishGate(options?: {
    nowMs?: number;
    source?: PublishingSource;
    maxDailyOverride?: number;
    dateStrOverride?: string;
    shortcode?: string | null;
    reelId?: string | null;
    driveFileId?: string | null;
    reelKey?: string | null;
    leaseTtlMs?: number;
    controlledPauseOverride?: boolean;
  }): Promise<GlobalPublishingGateDecision> {
    const nowMs = options?.nowMs ?? Date.now();
    const controlledOverride = Boolean(options?.controlledPauseOverride);
    const { dailyLimit, schedule, automation } = await this.getEffectiveDailyLimit(options?.maxDailyOverride);
    const timezone = schedule.timezone || 'Asia/Kolkata';
    const weeklyLimit = Math.max(dailyLimit, Number(schedule.weekly_target || dailyLimit * 7 || 14));
    const minIntervalHours = Math.max(0, Number(schedule.min_interval_hours ?? 6.0));
    const minIntervalMs = controlledOverride ? 0 : minIntervalHours * 3_600_000;

    const usage = await this.getCombinedPublishingUsage({
      nowMs,
      timezone,
      dateStrOverride: options?.dateStrOverride,
    });

    const preflight = this.buildGateDecision(
      nowMs,
      usage,
      schedule,
      automation,
      dailyLimit,
      weeklyLimit,
      minIntervalHours,
      timezone,
      { controlledPauseOverride: controlledOverride }
    );
    if (!preflight.allowed) {
      return preflight;
    }

    const slots = preflight.schedule.slots && preflight.schedule.slots.length > 0
      ? preflight.schedule.slots
      : ['12:00', '18:30'];
    const ctx = DriveShortsSchedulerService.getTimeContext(nowMs, timezone);
    const eligibleSlots = DriveShortsSchedulerService.getEligibleSlots(ctx.timeInMinutes, slots);
    const maxAllowedSlotIndex = controlledOverride
      ? Math.max(dailyLimit, eligibleSlots.length)
      : Math.min(dailyLimit, eligibleSlots.length);

    // Build unoccupied slot candidates (skipping slots already consumed by unreserved external records)
    const unoccupied: Array<{ slotIndex: number; slotTime: string }> = [];
    for (let idx = 0; idx < maxAllowedSlotIndex; idx++) {
      if (!usage.occupiedSlotIndices.has(idx)) {
        unoccupied.push({ slotIndex: idx, slotTime: eligibleSlots[idx] || slots[idx] || '12:00' });
      }
    }
    const candidateSlots = unoccupied.slice(usage.unmatchedExternalToday);
    if (candidateSlots.length === 0) {
      return {
        ...preflight,
        allowed: false,
        code: 'DAILY_CAP_REACHED',
        reason: `All eligible daily publishing slots for ${usage.dateStr} (${timezone}) are reserved or consumed (${usage.publishedToday}/${dailyLimit}).`,
        currentDueSlot: null,
      };
    }

    const weeklyDates = Array.from(this.getTrailingDates(usage.dateStr, 7));
    const normalizedReelKey = this.normalizeReservationReelKey({
      shortcode: options?.shortcode,
      reelId: options?.reelId,
      driveFileId: options?.driveFileId,
      reelKey: options?.reelKey,
    });

    const reserveRes = await Repository.tryReserveGlobalPublishingSlot({
      istDate: usage.dateStr,
      weeklyDates,
      nowMs,
      dailyLimit,
      weeklyLimit,
      minIntervalMs,
      unmatchedExternalToday: usage.unmatchedExternalToday,
      unmatchedExternalWeek: usage.unmatchedExternalWeek,
      candidateSlots,
      source: options?.source || 'MANUAL_SUBMISSION',
      reelKey: normalizedReelKey,
      leaseTtlMs: options?.leaseTtlMs,
    });

    if (!reserveRes.acquired || !reserveRes.reservation) {
      const code =
        reserveRes.code === 'DUPLICATE_REEL_RESERVATION'
          ? 'DUPLICATE_REEL_RESERVATION'
          : reserveRes.code === 'MIN_INTERVAL_NOT_ELAPSED'
          ? 'MIN_INTERVAL_NOT_ELAPSED'
          : reserveRes.code === 'WEEKLY_CAP_REACHED'
          ? 'WEEKLY_CAP_REACHED'
          : 'DAILY_CAP_REACHED';
      const nextAllowedAt =
        reserveRes.retryAfterMs !== undefined ? new Date(nowMs + reserveRes.retryAfterMs).toISOString() : null;
      const reason =
        code === 'DUPLICATE_REEL_RESERVATION'
          ? `Reel reservation blocked: ${normalizedReelKey} is already reserved, uploaded, or pending reconciliation (${reserveRes.existing?.status || 'ACTIVE'}).`
          : code === 'MIN_INTERVAL_NOT_ELAPSED'
          ? `Minimum publishing interval (${minIntervalHours}h) held by concurrent/recent reservation or upload.`
          : code === 'WEEKLY_CAP_REACHED'
          ? `Weekly publishing limit (${weeklyLimit}) reached under concurrent reservations.`
          : `Daily publishing slot limit (${dailyLimit}) reached or claimed by a concurrent upload.`;
      return {
        ...preflight,
        allowed: false,
        code,
        reason,
        nextAllowedAt,
        currentDueSlot: null,
      };
    }

    return {
      ...preflight,
      allowed: true,
      code: 'ALLOWED',
      reservationId: reserveRes.reservation.reservation_id,
      reservedSlotIndex: reserveRes.reservation.slot_index,
      currentDueSlot: reserveRes.reservation.slot_time,
    };
  }

  static async bindPublishReservationReelKey(
    reservationId: string | undefined,
    params: {
      shortcode?: string | null;
      reelId?: string | null;
      driveFileId?: string | null;
      reelKey?: string | null;
    }
  ): Promise<{ bound: boolean }> {
    if (!reservationId) return { bound: false };
    const reelKey = this.normalizeReservationReelKey(params);
    if (!reelKey) return { bound: true };
    const res = await Repository.bindGlobalPublishingSlotReelKey(reservationId, reelKey);
    if (!res.bound) {
      await Repository.releaseGlobalPublishingSlotReservation(reservationId);
    }
    return { bound: res.bound };
  }

  static async releasePublishReservation(reservationId?: string): Promise<boolean> {
    if (!reservationId) return false;
    return Repository.releaseGlobalPublishingSlotReservation(reservationId);
  }

  static async markPublishReservationAmbiguous(
    reservationId: string | undefined,
    params?: {
      reason?: string | null;
      shortcode?: string | null;
      reelId?: string | null;
      driveFileId?: string | null;
      nowMs?: number;
    }
  ): Promise<boolean> {
    if (!reservationId) return false;
    const reelKey = this.normalizeReservationReelKey({
      shortcode: params?.shortcode,
      reelId: params?.reelId,
      driveFileId: params?.driveFileId,
    });
    return Repository.markGlobalPublishingSlotAmbiguous(reservationId, {
      reason: params?.reason,
      reelKey,
      nowMs: params?.nowMs,
    });
  }

  static async confirmPublishReservation(
    reservationId: string | undefined,
    params?: {
      youtubeVideoId?: string | null;
      shortcode?: string | null;
      reelId?: string | null;
      driveFileId?: string | null;
      confirmedAtMs?: number;
    }
  ): Promise<boolean> {
    if (!reservationId) return false;
    const reelKey = this.normalizeReservationReelKey({
      shortcode: params?.shortcode,
      reelId: params?.reelId,
      driveFileId: params?.driveFileId,
    });
    return Repository.confirmGlobalPublishingSlotReservation(reservationId, {
      youtubeVideoId: params?.youtubeVideoId,
      reelKey,
      confirmedAtMs: params?.confirmedAtMs,
    });
  }

  static async reconcileConfirmAmbiguousReservation(params: {
    shortcode?: string | null;
    reelId?: string | null;
    driveFileId?: string | null;
    youtubeVideoId?: string | null;
    confirmedAtMs?: number;
  }): Promise<boolean> {
    const keys: string[] = [];
    if (params.shortcode) keys.push(`sc:${params.shortcode.trim().replace(/^reel_/, '')}`);
    if (params.reelId) keys.push(`sc:${params.reelId.trim().replace(/^reel_/, '')}`);
    if (params.driveFileId) keys.push(`drv:${params.driveFileId.trim()}`);
    if (keys.length === 0) return false;
    return Repository.reconcileConfirmAmbiguousSlotReservation({
      reelKeys: keys,
      youtubeVideoId: params.youtubeVideoId,
      confirmedAtMs: params.confirmedAtMs,
    });
  }

  static async reconcileReleaseAmbiguousReservation(params: {
    reservationId?: string;
    shortcode?: string | null;
    reelId?: string | null;
    driveFileId?: string | null;
  }): Promise<boolean> {
    const keys: string[] = [];
    if (params.shortcode) keys.push(`sc:${params.shortcode.trim().replace(/^reel_/, '')}`);
    if (params.reelId) keys.push(`sc:${params.reelId.trim().replace(/^reel_/, '')}`);
    if (params.driveFileId) keys.push(`drv:${params.driveFileId.trim()}`);
    return Repository.reconcileReleaseAmbiguousSlotReservation({
      reservationId: params.reservationId,
      reelKeys: keys,
    });
  }

  /**
   * Synchronizes confirmed YouTube uploads idempotently into the shared daily_publishing_quota table.
   * Deduplicates across YouTube video ID, shortcode, reel ID, Drive file ID, and job ID across Worker isolates.
   */
  static async recordConfirmedGlobalPublish(options?: {
    nowMs?: number;
    dateStrOverride?: string;
    dailyLimit?: number;
    youtubeVideoId?: string | null;
    shortcode?: string | null;
    reelId?: string | null;
    driveFileId?: string | null;
    jobId?: string | null;
    reservationId?: string | null;
  }): Promise<{ credited: boolean; quota: DailyPublishingQuota }> {
    const nowMs = options?.nowMs ?? Date.now();
    const { dailyLimit, schedule } = await this.getEffectiveDailyLimit();
    const timezone = schedule.timezone || 'Asia/Kolkata';
    const ctx = DriveShortsSchedulerService.getTimeContext(nowMs, timezone);
    const dateStr = options?.dateStrOverride || ctx.istDate;
    return Repository.recordConfirmedQuotaPublication({
      istDate: dateStr,
      maxLimit: options?.dailyLimit ?? dailyLimit,
      youtubeVideoId: options?.youtubeVideoId,
      shortcode: options?.shortcode,
      reelId: options?.reelId,
      driveFileId: options?.driveFileId,
      jobId: options?.jobId,
      reservationId: options?.reservationId,
      nowMs,
    });
  }
}
