
export interface SlotReservationResult {
  success: boolean;
  reservationToken?: string;
  reservedSlotMs?: number;
  waitedMs?: number;
  error?: string;
  source: 'D1_ATOMIC' | 'IN_MEMORY_FALLBACK';
}

export interface GlobalSlotReservationRecord {
  reservation_id: string;
  ist_date: string;
  slot_index: number;
  slot_time: string;
  source: string;
  reel_key: string | null;
  youtube_video_id: string | null;
  status: 'RESERVED' | 'CONFIRMED' | 'AMBIGUOUS';
  lease_expires_at: number;
  reserved_at_ms: number;
  confirmed_at_ms: number | null;
  reason: string | null;
  created_at: string;
  updated_at: string;
}

export interface TryReserveSlotResult {
  acquired: boolean;
  code:
    | 'RESERVED'
    | 'DAILY_CAP_REACHED'
    | 'WEEKLY_CAP_REACHED'
    | 'MIN_INTERVAL_NOT_ELAPSED'
    | 'DUPLICATE_REEL_RESERVATION'
    | 'NO_ELIGIBLE_SLOT';
  reservation?: GlobalSlotReservationRecord;
  existing?: GlobalSlotReservationRecord | null;
  retryAfterMs?: number;
}

export interface DispatchGateResult {
  acquired: boolean;
  actualDispatchMs?: number;
  nextAllowedMs?: number;
  waitMs?: number;
  error?: string;
  source: 'D1_ATOMIC' | 'IN_MEMORY_FALLBACK';
}
import {
  MonitoredProfile,
  InstagramAccount,
  AutomationSettings,
  UploadJob,
  ActivityLog,
  IntegrationStatus,
  DashboardMetrics,
  ExecutionReadiness,
  JobStatus,
  ActivityEventType,
  GoogleOAuthService,
  StoredGoogleServiceCredentials,
  OperatorRightsDeclaration,
  BulkBatch,
  BulkQueueItem,
  BulkBatchStatus,
  BulkQueueItemStatus,
  AutomationBatch,
  AutomationBatchItem,
  AutomationBatchStatus,
  AutomationBatchItemStatus,
  DriveQueueItem,
  DriveQueueStatus,
  VideoAiMetadata,
  DailyPublishingQuota,
  DriveReserveStatus,
  DriveUploadRecord,
  ApifyAccount,
  ApifyAccountPublicDto,
  InstagramSource,
  MasterReel,
  HistoricalBackfillCursor,
  ApifyWebhookEvent,
  ApifyUsageRecord,
  OldVideosPublishingSettings,
  ReelAcquisitionStatus,
  MasterReelPublishingStatus,
  PublishingScheduleSettings,
  UploadRegistryRecord,
  AccountPrivacyStatus,
  ProviderAccessStatus,
  PerReelRightsStatus,
  SourceAuthorization,
  SourceAuthorizationScope,
  SourceAuthorizationMethod,
} from '@/types';
import {
  buildPerReelRightsDecisionUpdate,
  validateSourceAuthorizationInput,
  normalizeSourceHandle,
} from '../services/rightsPolicyService';
import {
  createInitialMonitoredProfiles,
  createInitialMockAccounts,
  createInitialAutomationSettings,
  createInitialUploadJobs,
  createInitialActivityLogs,
  createInitialIntegrations,
} from './mockData';
import {
  normalizeProfileUrl,
  validateInstagramDestinationUrl,
  StandardPublicWebAdapter,
} from '../monitoring/adapter';
import crypto from 'node:crypto';
import { getEffectiveDailyLimitFromSettings } from '@/lib/publishingSchedule';
import { getD1Database, setD1Database, isD1Connected, D1Database } from './d1Client';

export interface StoredGoogleCredentials {
  encryptedAccessToken: string;
  encryptedRefreshToken?: string;
  expiresAt: number;
  email: string;
  channelId?: string;
  channelTitle?: string;
  updatedAt: string;
}

export interface OAuthStateRecord {
  state: string;
  provider: string;
  redirect_uri: string;
  created_at: string;
  expires_at: number;
}

const REQUIRED_DRIVE_SCOPE = 'https://www.googleapis.com/auth/drive.file';

/**
 * Validates whether the granted OAuth scope string includes the necessary Google Drive permissions.
 */
function hasRequiredDriveScope(scope?: string): boolean {
  if (!scope || typeof scope !== 'string') return false;
  const parts = scope.split(/[\s,]+/);
  return parts.some(
    (s) =>
      s === REQUIRED_DRIVE_SCOPE ||
      s === 'drive.file'
  );
}

/**
 * In-memory fallback DataStore.
 * STRICT INVARIANT: Permitted ONLY during tests and non-production development.
 * In production (NODE_ENV === 'production'), any access without D1 throws a fatal exception.
 */
class DataStore {
  profiles: MonitoredProfile[] = createInitialMonitoredProfiles();
  accounts: InstagramAccount[] = createInitialMockAccounts();
  automation: AutomationSettings = createInitialAutomationSettings();
  uploadJobs: UploadJob[] = createInitialUploadJobs();
  activityLogs: ActivityLog[] = createInitialActivityLogs();
  integrations: IntegrationStatus = createInitialIntegrations();
  googleCredentials: StoredGoogleCredentials | null = null;
  googleServiceCredentials: Map<'drive' | 'youtube', StoredGoogleServiceCredentials> = new Map();
  oauthStates: Map<string, OAuthStateRecord> = new Map();
  recordedReels: Set<string> = new Set();
  rightsDeclaration: OperatorRightsDeclaration | null = null;
  sourceAuthorizations: SourceAuthorization[] = [];
  bulkBatches: BulkBatch[] = [];
  bulkQueueItems: BulkQueueItem[] = [];
  automationBatches: AutomationBatch[] = [];
  automationBatchItems: AutomationBatchItem[] = [];
  driveVideoQueue: DriveQueueItem[] = [];
  videoAiMetadata: Map<string, VideoAiMetadata> = new Map();
  dailyPublishingQuota: Map<string, DailyPublishingQuota> = new Map();
  driveUploadRecords: DriveUploadRecord[] = [];
  apifyAccounts: ApifyAccount[] = [];
  instagramSources: InstagramSource[] = [];
  masterReels: MasterReel[] = [];
  historicalBackfillCursors: Map<string, HistoricalBackfillCursor> = new Map();
  apifyWebhookEvents: ApifyWebhookEvent[] = [];
  apifyUsageRecords: ApifyUsageRecord[] = [];
  oldVideosPublishingSettings: OldVideosPublishingSettings = {
    id: 'default',
    is_historical_publishing_enabled: false,
    is_historical_archiving_enabled: true,
    publishing_strategy: 'OLDEST_FIRST',
    max_historical_per_day: 2,
    mix_ratio_historical: 1,
    mix_ratio_new: 1,
    created_at: new Date().toISOString(),
    updated_at: new Date().toISOString(),
  };
  publishingScheduleSettings: PublishingScheduleSettings = {
    id: 'default',
    is_enabled: false,
    daily_target: 2,
    timezone: 'Asia/Kolkata',
    slots: ['12:00', '18:30'],
    min_interval_hours: 6.0,
    weekly_target: 14,
    apply_to_historical: true,
    apply_to_new: true,
    created_at: new Date().toISOString(),
    updated_at: new Date().toISOString(),
  };
  uploadRegistry: Map<string, UploadRegistryRecord> = new Map();
  globalQuotaClaimedKeys: Map<string, string> = new Map();
  globalSlotReservations: Map<string, GlobalSlotReservationRecord> = new Map();
  memoryGlobalSlotMs: number = 0;
  memoryDispatchGate: {
    activeToken: string | null;
    expiresAt: number;
    lastActualMs: number;
    nextAllowedMs: number;
  } | null = null;
  providerCircuitBreakers: Map<
    string,
    {
      provider_name: string;
      state: 'CLOSED' | 'HALF_OPEN' | 'OPEN';
      consecutive_failures: number;
      open_until_at: string | null;
      last_failure_type: string | null;
      last_reason: string | null;
      half_open_probe_token: string | null;
      updated_at: string;
    }
  > = new Map();

  reset() {
    this.profiles = createInitialMonitoredProfiles();
    this.accounts = createInitialMockAccounts();
    this.automation = createInitialAutomationSettings();
    this.uploadJobs = createInitialUploadJobs();
    this.activityLogs = createInitialActivityLogs();
    this.integrations = createInitialIntegrations();
    this.googleCredentials = null;
    this.googleServiceCredentials.clear();
    this.oauthStates.clear();
    this.recordedReels.clear();
    this.rightsDeclaration = null;
    this.sourceAuthorizations = [];
    this.bulkBatches = [];
    this.bulkQueueItems = [];
    this.automationBatches = [];
    this.automationBatchItems = [];
    this.driveVideoQueue = [];
    this.videoAiMetadata.clear();
    this.dailyPublishingQuota.clear();
    this.driveUploadRecords = [];
    this.apifyAccounts = [];
    this.instagramSources = [];
    this.masterReels = [];
    this.historicalBackfillCursors.clear();
    this.apifyWebhookEvents = [];
    this.apifyUsageRecords = [];
    this.oldVideosPublishingSettings = {
      id: 'default',
      is_historical_publishing_enabled: false,
      is_historical_archiving_enabled: true,
      publishing_strategy: 'OLDEST_FIRST',
      max_historical_per_day: 2,
      mix_ratio_historical: 1,
      mix_ratio_new: 1,
      created_at: new Date().toISOString(),
      updated_at: new Date().toISOString(),
    };
    this.publishingScheduleSettings = {
      id: 'default',
      is_enabled: false,
      daily_target: 2,
      timezone: 'Asia/Kolkata',
      slots: ['12:00', '18:30'],
      min_interval_hours: 6.0,
      weekly_target: 14,
      apply_to_historical: true,
      apply_to_new: true,
      created_at: new Date().toISOString(),
      updated_at: new Date().toISOString(),
    };
    this.uploadRegistry.clear();
    this.globalQuotaClaimedKeys.clear();
    this.globalSlotReservations.clear();
    this.memoryGlobalSlotMs = 0;
    this.memoryDispatchGate = null;
    this.providerCircuitBreakers.clear();
  }
}

const globalStore = global as unknown as { __store?: DataStore };
if (!globalStore.__store) {
  globalStore.__store = new DataStore();
}
const store = globalStore.__store;

/**
 * Sanitizes any JavaScript value for safe Cloudflare D1 .bind() execution.
 * Cloudflare D1 strictly supports only: string, number, null, ArrayBuffer.
 * Passing plain JavaScript objects throws:
 * D1_TYPE_ERROR: Type 'object' not supported for value '[object Object]'
 */
export function sanitizeD1Value(val: any, columnName?: string): string | number | null {
  if (val === undefined || val === null) {
    return null;
  }
  if (typeof val === 'boolean') {
    return val ? 1 : 0;
  }
  if (typeof val === 'number') {
    return Number.isFinite(val) ? val : null;
  }
  if (typeof val === 'bigint') {
    return Number(val);
  }
  if (typeof val === 'object') {
    // If it's a known plan object from Apify (/v2/users/me returns { id: 'Free', description: '...', isEnabled: true })
    if (columnName === 'plan_type' || (val && typeof (val as any).id === 'string' && (val as any).isEnabled !== undefined)) {
      return String((val as any).id || (val as any).name || (val as any).type || 'FREE');
    }
    // If it's an array or structured object intended for a JSON column
    return JSON.stringify(val);
  }
  return String(val);
}

export class Repository {
  /**
   * Configures or overrides the active Cloudflare D1 database.
   */
  static setD1Database(db: D1Database | null): void {
    setD1Database(db);
  }

  /**
   * Resets the demo in-memory datastore (testing/demo only).
   */
  static resetDemo(): void {
    store.reset();
  }

  /**
   * Reports whether D1 is currently active.
   */
  static isD1Active(): boolean {
    return isD1Connected();
  }

  // ==========================================
  // Public Monitored Profiles
  // ==========================================

  private static mapRowToMonitoredProfile(r: any, forceActive?: boolean): MonitoredProfile {
    const rawStatus = r.status;
    const rawReason = r.status_reason || '';
    const inferredAccess: ProviderAccessStatus =
      r.provider_access_status ||
      (rawStatus === 'ACTIVE'
        ? 'ACCESSIBLE'
        : rawStatus === 'NOT_FOUND'
        ? 'NOT_FOUND'
        : rawStatus === 'ERROR'
        ? 'TRANSIENT_ERROR'
        : rawStatus === 'RESTRICTED' && /429|rate limit/i.test(rawReason)
        ? 'RATE_LIMITED'
        : rawStatus === 'RESTRICTED'
        ? 'LOGIN_GATED'
        : 'ACCESSIBLE');

    return {
      id: r.id,
      profile_url: r.profile_url,
      username: r.username,
      display_name: r.display_name,
      avatar_url: r.avatar_url,
      status: r.status,
      status_reason: r.status_reason,
      account_privacy: (r.account_privacy as AccountPrivacyStatus) || 'UNKNOWN',
      provider_access_status: inferredAccess,
      privacy_source: r.privacy_source ?? null,
      last_attempted_check_at: r.last_attempted_check_at ?? r.last_checked_at ?? null,
      last_successful_check_at: r.last_successful_check_at ?? (r.status === 'ACTIVE' ? r.last_checked_at : null),
      current_provider: r.current_provider ?? null,
      last_provider_error: r.last_provider_error ?? (r.status !== 'ACTIVE' && r.status !== 'PAUSED' ? r.status_reason : null),
      consecutive_failures: Number(r.consecutive_failures || 0),
      next_retry_at: r.next_retry_at ?? null,
      linked_instagram_source_id: r.linked_instagram_source_id ?? null,
      is_active_source: forceActive ?? Boolean(r.is_active_source),
      last_checked_at: r.last_checked_at,
      reels_detected_count: Number(r.reels_detected_count || 0),
      created_at: r.created_at,
      updated_at: r.updated_at,
    };
  }

  static computeRetryBackoffIso(
    consecutiveFailures: number,
    nowMs: number = Date.now(),
    jitterSeed: number = Math.random()
  ): string {
    const scheduleMinutes = [15, 60, 360, 1440];
    const idx = Math.min(scheduleMinutes.length - 1, Math.max(0, consecutiveFailures - 1));
    const baseMs = scheduleMinutes[idx] * 60 * 1000;
    const clampedSeed = Math.max(0, Math.min(1, jitterSeed));
    const jitterMultiplier = 0.85 + clampedSeed * 0.3; // +/-15% jitter
    return new Date(nowMs + Math.round(baseMs * jitterMultiplier)).toISOString();
  }

  private static pickLatestIsoTimestamp(
    ...candidates: Array<string | null | undefined>
  ): string | null {
    let bestIso: string | null = null;
    let bestMs = -Infinity;
    for (const raw of candidates) {
      if (!raw || typeof raw !== 'string') continue;
      const ms = Date.parse(raw);
      if (Number.isFinite(ms) && ms > bestMs) {
        bestMs = ms;
        bestIso = raw;
      }
    }
    return bestIso;
  }

  private static reconcileProfileWithSources(
    profile: MonitoredProfile,
    sources: InstagramSource[]
  ): MonitoredProfile {
    const cleanUser = profile.username.toLowerCase();
    const linkedSource =
      sources.find((s) => profile.linked_instagram_source_id && s.id === profile.linked_instagram_source_id) ||
      sources.find((s) => s.monitored_profile_id && s.monitored_profile_id === profile.id) ||
      sources.find((s) => s.username.toLowerCase() === cleanUser);

    if (!linkedSource) {
      return profile;
    }

    const lastAttempted = this.pickLatestIsoTimestamp(
      profile.last_attempted_check_at,
      profile.last_checked_at,
      linkedSource.last_attempted_at,
      linkedSource.last_monitored_at
    );
    const lastSuccessful = this.pickLatestIsoTimestamp(
      profile.last_successful_check_at,
      linkedSource.last_successful_at
    );
    const lastChecked =
      this.pickLatestIsoTimestamp(
        profile.last_checked_at,
        linkedSource.last_monitored_at,
        linkedSource.last_successful_at,
        linkedSource.last_attempted_at
      ) ?? profile.last_checked_at;
    const reelsCount =
      linkedSource.total_reels_discovered > 0
        ? linkedSource.total_reels_discovered
        : profile.reels_detected_count || 0;

    const linkedPatch: MonitoredProfile = {
      ...profile,
      linked_instagram_source_id: profile.linked_instagram_source_id || linkedSource.id,
      current_provider: profile.current_provider || 'APIFY_MONITOR',
      account_privacy:
        linkedSource.account_privacy && linkedSource.account_privacy !== 'UNKNOWN'
          ? linkedSource.account_privacy
          : profile.account_privacy,
      privacy_source: linkedSource.privacy_source ?? profile.privacy_source,
      last_attempted_check_at: lastAttempted,
      last_successful_check_at: lastSuccessful,
      last_checked_at: lastChecked,
      reels_detected_count: reelsCount,
    };

    if (profile.status !== 'PAUSED' && linkedSource.is_monitoring_enabled) {
      const hasRepeatedFailure =
        (linkedSource.consecutive_failures || 0) >= 5 && Boolean(linkedSource.last_error);
      const isAccessible = linkedSource.provider_access_status === 'ACCESSIBLE';
      return {
        ...linkedPatch,
        status: hasRepeatedFailure ? 'ERROR' : 'ACTIVE',
        current_provider: 'APIFY_MONITOR',
        provider_access_status: hasRepeatedFailure
          ? 'TRANSIENT_ERROR'
          : isAccessible
          ? 'ACCESSIBLE'
          : 'APIFY_FALLBACK_ACTIVE',
        last_provider_error: linkedSource.last_error || null,
        status_reason: linkedSource.last_error
          ? `Apify monitoring alert: ${linkedSource.last_error}`
          : isAccessible
          ? `Actively monitored via linked Apify source (@${linkedSource.username}).`
          : `Apify fallback active via linked source (@${linkedSource.username}).`,
        consecutive_failures: linkedSource.consecutive_failures || 0,
        next_retry_at: linkedSource.next_retry_at ?? null,
      };
    }

    return {
      ...linkedPatch,
      provider_access_status:
        linkedPatch.provider_access_status === 'LOGIN_GATED'
          ? 'APIFY_FALLBACK_ACTIVE'
          : linkedPatch.provider_access_status,
    };
  }

  static async getMonitoredProfiles(): Promise<MonitoredProfile[]> {
    const d1 = getD1Database();
    const sources = await this.listInstagramSources().catch(() => [] as InstagramSource[]);
    if (d1) {
      const res = await d1
        .prepare(
          'SELECT * FROM monitored_profiles ORDER BY is_active_source DESC, created_at DESC'
        )
        .all<any>();
      return res.results.map((r) =>
        this.reconcileProfileWithSources(this.mapRowToMonitoredProfile(r), sources)
      );
    }

    return [...store.profiles]
      .sort((a, b) => {
        if (a.is_active_source && !b.is_active_source) return -1;
        if (!a.is_active_source && b.is_active_source) return 1;
        return new Date(b.created_at).getTime() - new Date(a.created_at).getTime();
      })
      .map((p) => this.reconcileProfileWithSources({ ...p }, sources));
  }

  private static async getRawMonitoredProfileById(id: string): Promise<MonitoredProfile | null> {
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM monitored_profiles WHERE id = ?')
        .bind(id)
        .first<any>();
      return r ? this.mapRowToMonitoredProfile(r) : null;
    }

    return store.profiles.find((p) => p.id === id) || null;
  }

  static async getMonitoredProfileById(id: string): Promise<MonitoredProfile | null> {
    const [rawProfile, sources] = await Promise.all([
      this.getRawMonitoredProfileById(id),
      this.listInstagramSources().catch(() => [] as InstagramSource[]),
    ]);
    if (!rawProfile) return null;
    return this.reconcileProfileWithSources({ ...rawProfile }, sources);
  }

  static async getActiveMonitoredProfile(): Promise<MonitoredProfile | null> {
    const d1 = getD1Database();
    const sources = await this.listInstagramSources().catch(() => [] as InstagramSource[]);
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM monitored_profiles WHERE is_active_source = 1 LIMIT 1')
        .first<any>();
      if (r) {
        return this.reconcileProfileWithSources(this.mapRowToMonitoredProfile(r, true), sources);
      }
      const first = await d1
        .prepare('SELECT * FROM monitored_profiles ORDER BY created_at ASC LIMIT 1')
        .first<any>();
      if (!first) return null;
      return this.reconcileProfileWithSources(this.mapRowToMonitoredProfile(first), sources);
    }

    const active = store.profiles.find((p) => p.is_active_source) || store.profiles[0] || null;
    return active ? this.reconcileProfileWithSources({ ...active }, sources) : null;
  }

  static async setActiveMonitoredProfile(profileId: string): Promise<MonitoredProfile | null> {
    const d1 = getD1Database();
    if (d1) {
      const target = await this.getMonitoredProfileById(profileId);
      if (!target) return null;

      const now = new Date().toISOString();
      await d1.prepare('UPDATE monitored_profiles SET is_active_source = 0, updated_at = ?').bind(now).run();
      await d1.prepare('UPDATE monitored_profiles SET is_active_source = 1, updated_at = ? WHERE id = ?').bind(now, profileId).run();
      await d1.prepare('UPDATE automation_settings SET active_profile_id = ?, updated_at = ? WHERE id = \'default\'').bind(profileId, now).run();

      await this.logActivity(
        'ACCOUNT_SWITCHED',
        `Active monitored source switched to @${target.username} (${target.profile_url})`,
        target.username
      );

      return { ...target, is_active_source: true, updated_at: now };
    }

    const target = store.profiles.find((p) => p.id === profileId);
    if (!target) return null;

    store.profiles.forEach((p) => {
      p.is_active_source = p.id === profileId;
      p.updated_at = new Date().toISOString();
    });

    store.automation.active_account_id = profileId;
    store.automation.updated_at = new Date().toISOString();

    await this.logActivity(
      'ACCOUNT_SWITCHED',
      `Active monitored source switched to @${target.username} (${target.profile_url})`,
      target.username
    );

    return target;
  }

  static async addMonitoredProfile(
    inputUrl: string,
    displayName?: string
  ): Promise<MonitoredProfile> {
    if (inputUrl && (inputUrl.includes('://') || inputUrl.startsWith('http:') || inputUrl.startsWith('https:'))) {
      const destCheck = validateInstagramDestinationUrl(inputUrl);
      if (!destCheck.isValid) {
        throw new Error(destCheck.error || 'Invalid destination URL. Only instagram.com domains are permitted.');
      }
    }

    const { username, cleanUrl } = normalizeProfileUrl(inputUrl);

    if (!username) {
      throw new Error('Invalid Instagram profile URL or username.');
    }

    const d1 = getD1Database();
    if (d1) {
      const existing = await d1
        .prepare('SELECT id FROM monitored_profiles WHERE username = ? OR profile_url = ?')
        .bind(username, cleanUrl)
        .first();
      if (existing) {
        throw new Error(`Profile @${username} is already in your monitored list.`);
      }

      const adapter = new StandardPublicWebAdapter();
      const checkResult = await adapter.checkProfile(cleanUrl);

      if (checkResult.status === 'ERROR') {
        throw new Error(checkResult.status_reason || `Failed to verify profile @${username} on Instagram.`);
      }
      if (checkResult.status === 'NOT_FOUND') {
        throw new Error(checkResult.status_reason || `Profile @${username} not found on Instagram (HTTP 404).`);
      }

      const countRow = await d1
        .prepare('SELECT COUNT(*) as cnt FROM monitored_profiles')
        .first<{ cnt: number }>();
      const isFirst = (countRow?.cnt || 0) === 0;

      const now = new Date().toISOString();
      const resolvedDisplayName = displayName || checkResult.display_name || `@${username}`;
      const accountPrivacy: AccountPrivacyStatus = checkResult.account_privacy || 'UNKNOWN';
      const rawCheckStatus: string = checkResult.status;
      const providerAccessStatus: ProviderAccessStatus =
        checkResult.provider_access_status ||
        (rawCheckStatus === 'ACTIVE'
          ? 'ACCESSIBLE'
          : rawCheckStatus === 'NOT_FOUND'
          ? 'NOT_FOUND'
          : rawCheckStatus === 'ERROR'
          ? 'TRANSIENT_ERROR'
          : 'LOGIN_GATED');
      const isFailure = checkResult.status !== 'ACTIVE';
      const consecutiveFailures = isFailure ? 1 : 0;
      const nextRetryAt = isFailure ? this.computeRetryBackoffIso(consecutiveFailures, Date.parse(now)) : null;

      const newProfile: MonitoredProfile = {
        id: `prof-${crypto.randomUUID()}`,
        profile_url: cleanUrl,
        username,
        display_name: resolvedDisplayName,
        avatar_url:
          checkResult.avatar_url ||
          'https://images.unsplash.com/photo-1618005182384-a83a8bd57fbe?w=150',
        status: checkResult.status,
        status_reason: checkResult.status_reason,
        account_privacy: accountPrivacy,
        provider_access_status: providerAccessStatus,
        privacy_source: checkResult.privacy_source || (accountPrivacy === 'UNKNOWN' ? 'UNVERIFIED' : 'PUBLIC_META'),
        last_attempted_check_at: now,
        last_successful_check_at: isFailure ? null : now,
        current_provider: 'PUBLIC_IG_NATIVE',
        last_provider_error: isFailure ? checkResult.status_reason : null,
        consecutive_failures: consecutiveFailures,
        next_retry_at: nextRetryAt,
        linked_instagram_source_id: null,
        is_active_source: isFirst,
        last_checked_at: now,
        reels_detected_count: 0,
        created_at: now,
        updated_at: now,
      };

      try {
        await d1
          .prepare(
            `INSERT INTO monitored_profiles (
              id, profile_url, username, display_name, avatar_url,
              status, status_reason, account_privacy, provider_access_status, privacy_source,
              last_attempted_check_at, last_successful_check_at, current_provider, last_provider_error,
              consecutive_failures, next_retry_at, linked_instagram_source_id,
              is_active_source, last_checked_at, reels_detected_count, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
          )
          .bind(
            newProfile.id,
            newProfile.profile_url,
            newProfile.username,
            newProfile.display_name,
            newProfile.avatar_url,
            newProfile.status,
            newProfile.status_reason,
            newProfile.account_privacy,
            newProfile.provider_access_status,
            newProfile.privacy_source || null,
            newProfile.last_attempted_check_at || now,
            newProfile.last_successful_check_at || null,
            newProfile.current_provider || 'PUBLIC_IG_NATIVE',
            newProfile.last_provider_error || null,
            newProfile.consecutive_failures || 0,
            newProfile.next_retry_at || null,
            null,
            newProfile.is_active_source ? 1 : 0,
            newProfile.last_checked_at,
            newProfile.reels_detected_count,
            newProfile.created_at,
            newProfile.updated_at
          )
          .run();
      } catch {
        await d1
          .prepare(
            `INSERT INTO monitored_profiles (
              id, profile_url, username, display_name, avatar_url,
              status, status_reason, is_active_source, last_checked_at,
              reels_detected_count, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
          )
          .bind(
            newProfile.id,
            newProfile.profile_url,
            newProfile.username,
            newProfile.display_name,
            newProfile.avatar_url,
            newProfile.status,
            newProfile.status_reason,
            newProfile.is_active_source ? 1 : 0,
            newProfile.last_checked_at,
            newProfile.reels_detected_count,
            newProfile.created_at,
            newProfile.updated_at
          )
          .run();
      }

      if (isFirst) {
        await d1
          .prepare('UPDATE automation_settings SET active_profile_id = ?, updated_at = ? WHERE id = \'default\'')
          .bind(newProfile.id, now)
          .run();
      }

      let finalProfile = newProfile;
      if (newProfile.status === 'RESTRICTED') {
        const avail = await this.getApifyAvailabilityState().catch(() => null);
        if (avail && !avail.exhausted && avail.fundedAccounts > 0) {
          const promoted = await this.ensureInstagramSourceForProfile(newProfile.id, {
            enableMonitoring: true,
          }).catch(() => null);
          if (promoted) {
            finalProfile =
              (await this.updateMonitoredProfile(newProfile.id, {
                status: 'ACTIVE',
                status_reason:
                  'Public web probe gated by Instagram login wall; automatically promoted to Apify Reels monitoring.',
                current_provider: 'APIFY_MONITOR',
                provider_access_status: 'APIFY_FALLBACK_ACTIVE',
                last_provider_error: null,
                consecutive_failures: 0,
                next_retry_at: null,
              })) || promoted.profile;
          }
        }
      }

      await this.logActivity(
        'PROFILE_ADDED',
        `Added public profile @${username} (${cleanUrl}). Initial status: ${finalProfile.status} (${finalProfile.current_provider || 'PUBLIC_IG_NATIVE'})`,
        username
      );

      return finalProfile;
    }

    // In-memory fallback (non-production only)
    const existing = store.profiles.find(
      (p) => p.username === username || p.profile_url === cleanUrl
    );
    if (existing) {
      throw new Error(`Profile @${username} is already in your monitored list.`);
    }

    const adapter = new StandardPublicWebAdapter();
    const checkResult = await adapter.checkProfile(cleanUrl);

    if (checkResult.status === 'ERROR') {
      throw new Error(checkResult.status_reason || `Failed to verify profile @${username} on Instagram.`);
    }
    if (checkResult.status === 'NOT_FOUND') {
      throw new Error(checkResult.status_reason || `Profile @${username} not found on Instagram (HTTP 404).`);
    }

    const now = new Date().toISOString();
    const resolvedDisplayName = displayName || checkResult.display_name || `@${username}`;
    const accountPrivacy: AccountPrivacyStatus = checkResult.account_privacy || 'UNKNOWN';
    const rawCheckStatus2: string = checkResult.status;
    const providerAccessStatus: ProviderAccessStatus =
      checkResult.provider_access_status ||
      (rawCheckStatus2 === 'ACTIVE'
        ? 'ACCESSIBLE'
        : rawCheckStatus2 === 'NOT_FOUND'
        ? 'NOT_FOUND'
        : rawCheckStatus2 === 'ERROR'
        ? 'TRANSIENT_ERROR'
        : 'LOGIN_GATED');
    const isFailure = checkResult.status !== 'ACTIVE';
    const consecutiveFailures = isFailure ? 1 : 0;
    const nextRetryAt = isFailure ? this.computeRetryBackoffIso(consecutiveFailures, Date.parse(now)) : null;

    const newProfile: MonitoredProfile = {
      id: `prof-${crypto.randomUUID()}`,
      profile_url: cleanUrl,
      username,
      display_name: resolvedDisplayName,
      avatar_url:
        checkResult.avatar_url ||
        'https://images.unsplash.com/photo-1618005182384-a83a8bd57fbe?w=150',
      status: checkResult.status,
      status_reason: checkResult.status_reason,
      account_privacy: accountPrivacy,
      provider_access_status: providerAccessStatus,
      privacy_source: checkResult.privacy_source || (accountPrivacy === 'UNKNOWN' ? 'UNVERIFIED' : 'PUBLIC_META'),
      last_attempted_check_at: now,
      last_successful_check_at: isFailure ? null : now,
      current_provider: 'PUBLIC_IG_NATIVE',
      last_provider_error: isFailure ? checkResult.status_reason : null,
      consecutive_failures: consecutiveFailures,
      next_retry_at: nextRetryAt,
      linked_instagram_source_id: null,
      is_active_source: store.profiles.length === 0,
      last_checked_at: now,
      reels_detected_count: 0,
      created_at: now,
      updated_at: now,
    };

    store.profiles.push(newProfile);
    if (newProfile.is_active_source) {
      store.automation.active_account_id = newProfile.id;
    }

    let finalInMemoryProfile = newProfile;
    if (newProfile.status === 'RESTRICTED') {
      const avail = await this.getApifyAvailabilityState().catch(() => null);
      if (avail && !avail.exhausted && avail.fundedAccounts > 0) {
        const promoted = await this.ensureInstagramSourceForProfile(newProfile.id, {
          enableMonitoring: true,
        }).catch(() => null);
        if (promoted) {
          finalInMemoryProfile =
            (await this.updateMonitoredProfile(newProfile.id, {
              status: 'ACTIVE',
              status_reason:
                'Public web probe gated by Instagram login wall; automatically promoted to Apify Reels monitoring.',
              current_provider: 'APIFY_MONITOR',
              provider_access_status: 'APIFY_FALLBACK_ACTIVE',
              last_provider_error: null,
              consecutive_failures: 0,
              next_retry_at: null,
            })) || promoted.profile;
        }
      }
    }

    await this.logActivity(
      'PROFILE_ADDED',
      `Added public profile @${username} (${cleanUrl}). Initial status: ${finalInMemoryProfile.status} (${finalInMemoryProfile.current_provider || 'PUBLIC_IG_NATIVE'})`,
      username
    );

    return finalInMemoryProfile;
  }

  static async toggleProfileMonitoring(
    id: string,
    pause: boolean
  ): Promise<MonitoredProfile | null> {
    const profile = await this.getMonitoredProfileById(id);
    if (!profile) return null;

    const status = pause ? 'PAUSED' : 'ACTIVE';
    const isApify = Boolean(profile.linked_instagram_source_id) || profile.current_provider === 'APIFY_MONITOR';
    const status_reason = pause
      ? 'Monitoring paused by user.'
      : isApify
      ? 'Monitoring active via linked Apify source. Scheduled for next cycle.'
      : 'Monitoring resumed. Scheduled for next cycle.';
    const now = new Date().toISOString();

    const d1 = getD1Database();
    if (d1) {
      if (pause) {
        await d1
          .prepare('UPDATE monitored_profiles SET status = ?, status_reason = ?, updated_at = ? WHERE id = ?')
          .bind(status, status_reason, now, id)
          .run();
      } else {
        await d1
          .prepare(
            `UPDATE monitored_profiles
             SET status = ?, status_reason = ?, last_provider_error = NULL,
                 consecutive_failures = 0, next_retry_at = NULL, updated_at = ?
             WHERE id = ?`
          )
          .bind(status, status_reason, now, id)
          .run();
      }

      // Sync linked instagram_sources monitoring state so Pause/Resume applies to Apify monitoring too
      const sources = await this.listInstagramSources().catch(() => [] as InstagramSource[]);
      const linkedSource =
        sources.find((s) => profile.linked_instagram_source_id && s.id === profile.linked_instagram_source_id) ||
        sources.find((s) => s.monitored_profile_id && s.monitored_profile_id === profile.id) ||
        sources.find((s) => s.username.toLowerCase() === profile.username.toLowerCase());
      if (linkedSource) {
        await this.updateInstagramSource(linkedSource.id, {
          is_monitoring_enabled: !pause,
          ...(!pause
            ? {
                consecutive_failures: 0,
                next_retry_at: null,
                last_error: null,
              }
            : {}),
        }).catch(() => undefined);
      }

      await this.logActivity(
        pause ? 'PROFILE_PAUSED' : 'PROFILE_RESUMED',
        `Monitoring ${pause ? 'paused' : 'resumed'} for @${profile.username}`,
        profile.username
      );

      return (await this.getMonitoredProfileById(id)) || { ...profile, status, status_reason, updated_at: now };
    }

    const memProfile = store.profiles.find((p) => p.id === id) || profile;
    memProfile.status = status;
    memProfile.status_reason = status_reason;
    if (!pause) {
      memProfile.last_provider_error = null;
      memProfile.consecutive_failures = 0;
      memProfile.next_retry_at = null;
    }
    memProfile.updated_at = now;

    const linkedMemSource = store.instagramSources.find(
      (s) =>
        (profile.linked_instagram_source_id && s.id === profile.linked_instagram_source_id) ||
        s.monitored_profile_id === profile.id ||
        s.username.toLowerCase() === profile.username.toLowerCase()
    );
    if (linkedMemSource) {
      linkedMemSource.is_monitoring_enabled = !pause;
      if (!pause) {
        linkedMemSource.consecutive_failures = 0;
        linkedMemSource.next_retry_at = null;
        linkedMemSource.last_error = null;
      }
      linkedMemSource.updated_at = now;
    }

    await this.logActivity(
      pause ? 'PROFILE_PAUSED' : 'PROFILE_RESUMED',
      `Monitoring ${pause ? 'paused' : 'resumed'} for @${profile.username}`,
      profile.username
    );

    return (await this.getMonitoredProfileById(id)) || memProfile;
  }

  static async checkProfileNow(
    id: string,
    options?: { respectCooldown?: boolean; nowMs?: number }
  ): Promise<MonitoredProfile | null> {
    const profile = await this.getMonitoredProfileById(id);
    if (!profile) return null;

    const nowMs = options?.nowMs ?? Date.now();
    const nowIso = new Date(nowMs).toISOString();

    const promoteToApifyMonitor = async (priorNativeReason?: string): Promise<MonitoredProfile | null> => {
      const avail = await this.getApifyAvailabilityState(nowMs);
      if (avail.enabledAccounts === 0) {
        return null;
      }

      const unpauseOnPromotion = profile.status !== 'PAUSED';
      const linked = await this.ensureInstagramSourceForProfile(id, {
        enableMonitoring: unpauseOnPromotion,
      });

      if (avail.exhausted) {
        const reserveSummary = await this.getDriveReserveSummary(nowMs).catch(() => null);
        const exhaustMsg =
          avail.reason ||
          'All enabled Apify accounts have reached their monthly budget/quota limit.';
        const statusReason =
          reserveSummary?.reason ||
          (priorNativeReason
            ? `${priorNativeReason} Apify fallback linked but budget-exhausted.`
            : exhaustMsg);

        await this.updateInstagramSource(linked.source.id, {
          last_attempted_at: nowIso,
          provider_access_status: 'RATE_LIMITED',
          last_error: exhaustMsg,
        }).catch(() => undefined);

        const updated = await this.updateMonitoredProfile(id, {
          status: profile.status === 'PAUSED' ? 'PAUSED' : 'ACTIVE',
          status_reason: statusReason,
          current_provider: 'APIFY_MONITOR',
          provider_access_status: 'RATE_LIMITED',
          last_checked_at: nowIso,
          last_attempted_check_at: nowIso,
          last_provider_error: exhaustMsg,
          consecutive_failures: 0,
          next_retry_at: null,
        });

        await this.logActivity(
          'PROFILE_CHECKED',
          `Check completed for @${profile.username} [APIFY_MONITOR / RATE_LIMITED]: ${statusReason}`,
          profile.username
        );

        return updated;
      }

      await this.updateInstagramSource(linked.source.id, {
        is_monitoring_enabled: unpauseOnPromotion ? true : linked.source.is_monitoring_enabled,
        last_attempted_at: nowIso,
        consecutive_failures: 0,
        next_retry_at: null,
        last_error: null,
        provider_access_status:
          linked.source.provider_access_status === 'ACCESSIBLE'
            ? 'ACCESSIBLE'
            : 'APIFY_FALLBACK_ACTIVE',
      }).catch(() => undefined);

      const isAccessible =
        linked.source.provider_access_status === 'ACCESSIBLE' ||
        (Boolean(linked.source.last_successful_at) && linked.source.total_reels_discovered > 0);
      const nextAccess: ProviderAccessStatus = isAccessible ? 'ACCESSIBLE' : 'APIFY_FALLBACK_ACTIVE';
      const statusReason = isAccessible
        ? `Actively monitored via Apify source (@${linked.source.username}, ${linked.source.total_reels_discovered} Reels discovered).`
        : priorNativeReason
        ? `Public probe login-gated; promoted to Apify Reels monitoring (@${linked.source.username}).`
        : `Apify monitoring active for @${linked.source.username}.`;

      const updated = await this.updateMonitoredProfile(id, {
        status: profile.status === 'PAUSED' ? 'PAUSED' : 'ACTIVE',
        status_reason: statusReason,
        current_provider: 'APIFY_MONITOR',
        provider_access_status: nextAccess,
        last_checked_at: nowIso,
        last_attempted_check_at: nowIso,
        last_successful_check_at: isAccessible
          ? linked.source.last_successful_at ?? nowIso
          : profile.last_successful_check_at ?? null,
        last_provider_error: null,
        consecutive_failures: 0,
        next_retry_at: null,
      });

      await this.logActivity(
        'PROFILE_CHECKED',
        `Check completed for @${profile.username} [${nextAccess}]: ${statusReason}`,
        profile.username
      );

      return updated;
    };

    // If profile already uses APIFY_MONITOR or is linked to an Apify source, never regress to PUBLIC_IG_NATIVE.
    if (profile.linked_instagram_source_id || profile.current_provider === 'APIFY_MONITOR') {
      const promoted = await promoteToApifyMonitor();
      if (promoted) return promoted;
    }

    if (options?.respectCooldown) {
      if (profile.next_retry_at && Date.parse(profile.next_retry_at) > nowMs) {
        return profile;
      }
      const circuit = await this.canExecuteProviderCircuit('PUBLIC_IG_NATIVE', nowMs);
      if (!circuit.allowed) {
        return profile;
      }
    }

    const adapter = new StandardPublicWebAdapter();
    const res = await adapter.checkProfile(profile.profile_url);
    const isSuccess = res.status === 'ACTIVE';
    const nextFailures = isSuccess ? 0 : (profile.consecutive_failures || 0) + 1;
    const providerAccessStatus: ProviderAccessStatus =
      res.provider_access_status ||
      (isSuccess
        ? 'ACCESSIBLE'
        : res.status === 'NOT_FOUND'
        ? 'NOT_FOUND'
        : res.status === 'ERROR'
        ? 'TRANSIENT_ERROR'
        : 'LOGIN_GATED');

    if (
      !isSuccess &&
      (res.status === 'RESTRICTED' ||
        providerAccessStatus === 'LOGIN_GATED' ||
        providerAccessStatus === 'RATE_LIMITED')
    ) {
      const promoted = await promoteToApifyMonitor(res.status_reason);
      if (promoted) {
        return promoted;
      }
    }

    if (isSuccess) {
      await this.recordProviderCircuitSuccess('PUBLIC_IG_NATIVE', nowMs);
    } else if (
      providerAccessStatus === 'LOGIN_GATED' ||
      providerAccessStatus === 'RATE_LIMITED' ||
      providerAccessStatus === 'TRANSIENT_ERROR'
    ) {
      await this.recordProviderCircuitFailure('PUBLIC_IG_NATIVE', {
        failureType: providerAccessStatus,
        reason: res.status_reason,
        nowMs,
      });
    }

    const updated = await this.updateMonitoredProfile(id, {
      status: res.status,
      status_reason: res.status_reason,
      account_privacy: res.account_privacy,
      provider_access_status: providerAccessStatus,
      privacy_source: res.privacy_source,
      last_checked_at: res.checked_at,
      last_attempted_check_at: res.checked_at,
      last_successful_check_at: isSuccess ? res.checked_at : profile.last_successful_check_at ?? null,
      current_provider: 'PUBLIC_IG_NATIVE',
      last_provider_error: isSuccess ? null : res.status_reason,
      consecutive_failures: nextFailures,
      next_retry_at: isSuccess ? null : this.computeRetryBackoffIso(nextFailures, nowMs),
    });

    await this.logActivity(
      'PROFILE_CHECKED',
      `Permitted probe completed for @${profile.username} [${providerAccessStatus}]: ${res.status_reason}`,
      profile.username
    );

    return updated;
  }

  static async updateMonitoredProfile(
    id: string,
    updates: Partial<MonitoredProfile>
  ): Promise<MonitoredProfile | null> {
    const profile = await this.getRawMonitoredProfileById(id);
    if (!profile) return null;

    const now = new Date().toISOString();
    let username = profile.username;
    let profile_url = profile.profile_url;

    if (updates.profile_url) {
      const normalized = normalizeProfileUrl(updates.profile_url);
      username = normalized.username;
      profile_url = normalized.cleanUrl;
    }

    const displayName = updates.display_name ?? profile.display_name;
    const status = updates.status ?? profile.status;
    const statusReason = updates.status_reason ?? profile.status_reason;
    const lastChecked = updates.last_checked_at ?? profile.last_checked_at;
    const reelsDetected = updates.reels_detected_count ?? profile.reels_detected_count;

    // Never let provider failure / login-wall downgrade operator-confirmed or known PUBLIC privacy
    let accountPrivacy: AccountPrivacyStatus = profile.account_privacy || 'UNKNOWN';
    let privacySource: string | null = profile.privacy_source ?? null;
    if (updates.privacy_source === 'OPERATOR_CONFIRMED' && updates.account_privacy) {
      accountPrivacy = updates.account_privacy;
      privacySource = 'OPERATOR_CONFIRMED';
    } else if (updates.account_privacy && updates.account_privacy !== 'UNKNOWN') {
      if (privacySource !== 'OPERATOR_CONFIRMED' && accountPrivacy !== 'PUBLIC') {
        accountPrivacy = updates.account_privacy;
        privacySource = updates.privacy_source ?? privacySource ?? 'PROBE_VERIFIED';
      } else if (privacySource !== 'OPERATOR_CONFIRMED' && updates.account_privacy === 'PRIVATE' && updates.privacy_source === 'PRIVACY_VERIFIED') {
        accountPrivacy = 'PRIVATE';
        privacySource = 'PRIVACY_VERIFIED';
      }
    }

    const providerAccessStatus: ProviderAccessStatus =
      updates.provider_access_status ??
      profile.provider_access_status ??
      (status === 'ACTIVE'
        ? 'ACCESSIBLE'
        : status === 'NOT_FOUND'
        ? 'NOT_FOUND'
        : status === 'ERROR'
        ? 'TRANSIENT_ERROR'
        : 'LOGIN_GATED');

    const lastAttempted =
      updates.last_attempted_check_at !== undefined
        ? updates.last_attempted_check_at
        : profile.last_attempted_check_at ?? lastChecked;
    const lastSuccessful =
      updates.last_successful_check_at !== undefined
        ? updates.last_successful_check_at
        : profile.last_successful_check_at ?? null;
    const currentProvider =
      updates.current_provider !== undefined
        ? updates.current_provider
        : profile.current_provider ?? null;
    const lastProviderError =
      updates.last_provider_error !== undefined
        ? updates.last_provider_error
        : profile.last_provider_error ?? null;
    const consecutiveFailures =
      updates.consecutive_failures !== undefined
        ? updates.consecutive_failures
        : profile.consecutive_failures ?? 0;
    const nextRetryAt =
      updates.next_retry_at !== undefined
        ? updates.next_retry_at
        : profile.next_retry_at ?? null;
    const linkedSourceId =
      updates.linked_instagram_source_id !== undefined
        ? updates.linked_instagram_source_id
        : profile.linked_instagram_source_id ?? null;

    const d1 = getD1Database();
    if (d1) {
      try {
        await d1
          .prepare(`
            UPDATE monitored_profiles
            SET username = ?, profile_url = ?, display_name = ?, status = ?,
                status_reason = ?, account_privacy = ?, provider_access_status = ?, privacy_source = ?,
                last_attempted_check_at = ?, last_successful_check_at = ?, current_provider = ?,
                last_provider_error = ?, consecutive_failures = ?, next_retry_at = ?,
                linked_instagram_source_id = ?, last_checked_at = ?, reels_detected_count = ?, updated_at = ?
            WHERE id = ?
          `)
          .bind(
            username,
            profile_url,
            displayName,
            status,
            statusReason,
            accountPrivacy,
            providerAccessStatus,
            privacySource,
            lastAttempted,
            lastSuccessful,
            currentProvider,
            lastProviderError,
            consecutiveFailures,
            nextRetryAt,
            linkedSourceId,
            lastChecked,
            reelsDetected,
            now,
            id
          )
          .run();
      } catch {
        await d1
          .prepare(`
            UPDATE monitored_profiles
            SET username = ?, profile_url = ?, display_name = ?, status = ?,
                status_reason = ?, last_checked_at = ?, reels_detected_count = ?, updated_at = ?
            WHERE id = ?
          `)
          .bind(
            username,
            profile_url,
            displayName,
            status,
            statusReason,
            lastChecked,
            reelsDetected,
            now,
            id
          )
          .run();
      }

      return {
        ...profile,
        username,
        profile_url,
        display_name: displayName,
        status,
        status_reason: statusReason,
        account_privacy: accountPrivacy,
        provider_access_status: providerAccessStatus,
        privacy_source: privacySource,
        last_attempted_check_at: lastAttempted,
        last_successful_check_at: lastSuccessful,
        current_provider: currentProvider,
        last_provider_error: lastProviderError,
        consecutive_failures: consecutiveFailures,
        next_retry_at: nextRetryAt,
        linked_instagram_source_id: linkedSourceId,
        last_checked_at: lastChecked,
        reels_detected_count: reelsDetected,
        updated_at: now,
      };
    }

    profile.username = username;
    profile.profile_url = profile_url;
    profile.display_name = displayName;
    profile.status = status;
    profile.status_reason = statusReason;
    profile.account_privacy = accountPrivacy;
    profile.provider_access_status = providerAccessStatus;
    profile.privacy_source = privacySource;
    profile.last_attempted_check_at = lastAttempted;
    profile.last_successful_check_at = lastSuccessful;
    profile.current_provider = currentProvider;
    profile.last_provider_error = lastProviderError;
    profile.consecutive_failures = consecutiveFailures;
    profile.next_retry_at = nextRetryAt;
    profile.linked_instagram_source_id = linkedSourceId;
    profile.last_checked_at = lastChecked;
    profile.reels_detected_count = reelsDetected;
    profile.updated_at = now;

    return profile;
  }

  static async removeMonitoredProfile(id: string): Promise<boolean> {
    const profile = await this.getMonitoredProfileById(id);
    if (!profile) return false;

    const d1 = getD1Database();
    if (d1) {
      await d1.prepare('DELETE FROM monitored_profiles WHERE id = ?').bind(id).run();
      const auto = await this.getAutomationSettings();
      if (auto.active_account_id === id) {
        const next = await d1
          .prepare('SELECT id FROM monitored_profiles ORDER BY created_at ASC LIMIT 1')
          .first<{ id: string }>();
        const nextId = next?.id || null;
        await d1
          .prepare('UPDATE automation_settings SET active_profile_id = ? WHERE id = \'default\'')
          .bind(nextId)
          .run();
        if (nextId) {
          await d1
            .prepare('UPDATE monitored_profiles SET is_active_source = 1 WHERE id = ?')
            .bind(nextId)
            .run();
        }
      }

      await this.logActivity(
        'PROFILE_REMOVED',
        `Public profile @${profile.username} removed from monitoring`,
        profile.username
      );

      return true;
    }

    store.profiles = store.profiles.filter((p) => p.id !== id);
    if (store.automation.active_account_id === id) {
      store.automation.active_account_id = store.profiles[0]?.id || null;
      if (store.profiles[0]) {
        store.profiles[0].is_active_source = true;
      }
    }

    await this.logActivity(
      'PROFILE_REMOVED',
      `Public profile @${profile.username} removed from monitoring`,
      profile.username
    );

    return true;
  }

  // ==========================================
  // Legacy Account Compatibility Layer
  // ==========================================

  static async getAccounts(): Promise<InstagramAccount[]> {
    const profiles = await this.getMonitoredProfiles();
    return profiles.map((p) => ({
      id: p.id,
      instagram_user_id: `public_${p.username}`,
      username: p.username,
      name: p.display_name,
      profile_picture_url: p.avatar_url,
      token_expires_at: new Date(Date.now() + 365 * 24 * 60 * 60 * 1000).toISOString(),
      status: p.status === 'ACTIVE' ? 'ACTIVE' : p.status === 'PAUSED' ? 'DISCONNECTED' : 'ERROR',
      is_active: p.is_active_source,
      last_synced_at: p.last_checked_at,
      followers_count: 0,
      media_count: p.reels_detected_count,
      created_at: p.created_at,
      updated_at: p.updated_at,
    }));
  }

  static async getAccountById(id: string): Promise<InstagramAccount | null> {
    const p = await this.getMonitoredProfileById(id);
    if (!p) return null;
    return {
      id: p.id,
      instagram_user_id: `public_${p.username}`,
      username: p.username,
      name: p.display_name,
      profile_picture_url: p.avatar_url,
      token_expires_at: new Date(Date.now() + 365 * 24 * 60 * 60 * 1000).toISOString(),
      status: p.status === 'ACTIVE' ? 'ACTIVE' : 'DISCONNECTED',
      is_active: p.is_active_source,
      last_synced_at: p.last_checked_at,
      followers_count: 0,
      media_count: p.reels_detected_count,
      created_at: p.created_at,
      updated_at: p.updated_at,
    };
  }

  static async getActiveAccount(): Promise<InstagramAccount | null> {
    const active = await this.getActiveMonitoredProfile();
    if (!active) return null;
    return this.getAccountById(active.id);
  }

  static async setActiveAccount(id: string): Promise<InstagramAccount | null> {
    const activated = await this.setActiveMonitoredProfile(id);
    if (!activated) return null;
    return this.getAccountById(id);
  }

  static async createAccount(data: {
    username: string;
    name?: string;
    instagram_user_id?: string;
    profile_picture_url?: string;
    raw_token?: string;
    expires_in_seconds?: number;
  }): Promise<InstagramAccount> {
    const profile = await this.addMonitoredProfile(data.username, data.name);
    return (await this.getAccountById(profile.id))!;
  }

  static async disconnectAccount(id: string): Promise<boolean> {
    const updated = await this.toggleProfileMonitoring(id, true);
    return !!updated;
  }

  static async reconnectAccount(id: string, _raw_token?: string): Promise<InstagramAccount | null> {
    const checked = await this.checkProfileNow(id);
    if (!checked) return null;
    return this.getAccountById(id);
  }

  static async deleteAccount(id: string): Promise<boolean> {
    return this.removeMonitoredProfile(id);
  }

  // ==========================================
  // Automation Settings & Atomic Concurrency Mutex
  // ==========================================

  static async getAutomationSettings(): Promise<AutomationSettings> {
    const d1 = getD1Database();
    if (d1) {
      let row = await d1
        .prepare('SELECT * FROM automation_settings WHERE id = \'default\'')
        .first<any>();
      if (!row) {
        await d1
          .prepare(
            `INSERT OR IGNORE INTO automation_settings (
              id, is_enabled, polling_interval_minutes, max_uploads_per_day,
              default_visibility, drive_folder_id, drive_folder_name
            ) VALUES ('default', 0, 30, 2, 'private', 'root', 'Instagram Reels Backup')`
          )
          .run();
        row = await d1
          .prepare('SELECT * FROM automation_settings WHERE id = \'default\'')
          .first<any>();
      }

      const isPassive =
        process.env.PASSIVE_STAGING_MODE === 'true' ||
        process.env.DISABLE_SCHEDULED_POLLING === 'true' ||
        process.env.ENVIRONMENT === 'staging' ||
        process.env.POLLING_INTERVAL_MINUTES === '0';
      const publishingPaused =
        Boolean(row.publishing_paused) || process.env.PUBLISHING_PAUSED === 'true';
      const hardStopped = isPassive || publishingPaused;

      const rawInterval =
        row.polling_interval_minutes !== null && row.polling_interval_minutes !== undefined
          ? Number(row.polling_interval_minutes)
          : 30;

      const sources = await this.listInstagramSources().catch(() => [] as InstagramSource[]);
      const latestSourcePoll = this.pickLatestIsoTimestamp(
        row.last_successful_check,
        ...sources.flatMap((s) => [s.last_monitored_at, s.last_successful_at, s.last_attempted_at])
      );

      return {
        id: row.id,
        is_enabled: hardStopped ? false : Boolean(row.is_enabled),
        active_account_id: row.active_profile_id || null,
        polling_interval_minutes: hardStopped ? 0 : rawInterval,
        last_successful_check: latestSourcePoll,
        is_running: hardStopped ? false : Boolean(row.is_running),
        lock_acquired_at: row.lock_acquired_at,
        max_uploads_per_day: Number(row.max_uploads_per_day || 2),
        default_visibility: row.default_visibility || 'private',
        publishing_paused: publishingPaused,
        drive_folder_id: row.drive_folder_id || 'root',
        drive_folder_name: row.drive_folder_name || 'Instagram Reels Backup',
        manual_publish_enabled: publishingPaused ? false : Boolean(row.manual_publish_enabled),
        manual_publish_updated_at: row.manual_publish_updated_at ?? null,
        created_at: row.created_at,
        updated_at: row.updated_at,
      };
    }

    const isPassive =
      process.env.PASSIVE_STAGING_MODE === 'true' ||
      process.env.DISABLE_SCHEDULED_POLLING === 'true' ||
      process.env.ENVIRONMENT === 'staging' ||
      process.env.POLLING_INTERVAL_MINUTES === '0';
    const publishingPaused =
      Boolean(store.automation.publishing_paused) || process.env.PUBLISHING_PAUSED === 'true';

    const latestSourcePoll = this.pickLatestIsoTimestamp(
      store.automation.last_successful_check,
      ...store.instagramSources.flatMap((s) => [
        s.last_monitored_at,
        s.last_successful_at,
        s.last_attempted_at,
      ])
    );

    if (isPassive || publishingPaused) {
      return {
        ...store.automation,
        is_enabled: false,
        is_running: false,
        polling_interval_minutes: 0,
        last_successful_check: latestSourcePoll,
        publishing_paused: publishingPaused,
        manual_publish_enabled: publishingPaused ? false : Boolean(store.automation.manual_publish_enabled),
        manual_publish_updated_at: store.automation.manual_publish_updated_at ?? null,
      };
    }

    return {
      ...store.automation,
      last_successful_check: latestSourcePoll,
      publishing_paused: false,
      manual_publish_enabled: Boolean(store.automation.manual_publish_enabled),
      manual_publish_updated_at: store.automation.manual_publish_updated_at ?? null,
    };
  }

  private static validateAutomationUpdates(
    updates: Partial<AutomationSettings>
  ): Partial<AutomationSettings> {
    const validated: Partial<AutomationSettings> = { ...updates };
    // Manual publishing authorization must only be mutated via setManualPublishingAuthorization
    delete validated.manual_publish_enabled;
    delete validated.manual_publish_updated_at;

    if (updates.polling_interval_minutes !== undefined) {
      const interval = Number(updates.polling_interval_minutes);
      if (!Number.isInteger(interval) || interval < 1 || interval > 1440) {
        throw new Error('Polling interval must be a whole number between 1 and 1440 minutes.');
      }
      validated.polling_interval_minutes = interval;
    }

    if (updates.max_uploads_per_day !== undefined) {
      const cap = Number(updates.max_uploads_per_day);
      if (!Number.isInteger(cap) || cap < 1 || cap > 100) {
        throw new Error('Daily upload cap must be a whole number between 1 and 100.');
      }
      validated.max_uploads_per_day = cap;
    }

    if (updates.default_visibility !== undefined) {
      if (!['private', 'unlisted', 'public'].includes(updates.default_visibility)) {
        throw new Error('Default YouTube visibility must be private, unlisted, or public.');
      }
    }

    if (updates.drive_folder_name !== undefined) {
      const trimmed = updates.drive_folder_name.trim();
      if (!trimmed || trimmed.length > 120) {
        throw new Error('Google Drive target folder name must be between 1 and 120 characters.');
      }
      validated.drive_folder_name = trimmed;
    }

    return validated;
  }

  static async updateAutomationSettings(
    updates: Partial<AutomationSettings>
  ): Promise<AutomationSettings> {
    const sanitizedUpdates = this.validateAutomationUpdates(updates);
    const d1 = getD1Database();
    if (d1) {
      const current = await this.getAutomationSettings();
      const updated: AutomationSettings = {
        ...current,
        ...sanitizedUpdates,
        updated_at: new Date().toISOString(),
      };

      try {
        await d1
          .prepare(`
            UPDATE automation_settings
            SET is_enabled = ?, active_profile_id = ?, polling_interval_minutes = ?,
                max_uploads_per_day = ?, default_visibility = ?, publishing_paused = ?,
                drive_folder_id = ?, drive_folder_name = ?, updated_at = ?
            WHERE id = 'default'
          `)
          .bind(
            updated.is_enabled ? 1 : 0,
            updated.active_account_id,
            updated.polling_interval_minutes,
            updated.max_uploads_per_day,
            updated.default_visibility,
            updated.publishing_paused ? 1 : 0,
            updated.drive_folder_id,
            updated.drive_folder_name,
            updated.updated_at
          )
          .run();
      } catch {
        await d1
          .prepare(`
            UPDATE automation_settings
            SET is_enabled = ?, active_profile_id = ?, polling_interval_minutes = ?,
                max_uploads_per_day = ?, default_visibility = ?, drive_folder_id = ?,
                drive_folder_name = ?, updated_at = ?
            WHERE id = 'default'
          `)
          .bind(
            updated.is_enabled ? 1 : 0,
            updated.active_account_id,
            updated.polling_interval_minutes,
            updated.max_uploads_per_day,
            updated.default_visibility,
            updated.drive_folder_id,
            updated.drive_folder_name,
            updated.updated_at
          )
          .run();
      }

      await this.logActivity('SETTINGS_UPDATED', 'Automation configuration updated');
      return updated;
    }

    Object.assign(store.automation, sanitizedUpdates, {
      updated_at: new Date().toISOString(),
    });
    await this.logActivity('SETTINGS_UPDATED', 'Automation configuration updated');
    return store.automation;
  }

  /**
   * Independently authorizes or locks Manual Immediate Publishing (Publish Now).
   * Never modifies `automation_settings.is_enabled` or `publishing_schedule_settings.is_enabled`.
   * Always records an explicit audit log entry with state telemetry.
   */
  static async setManualPublishingAuthorization(
    enabled: boolean,
    options?: { reason?: string }
  ): Promise<{
    enabled: boolean;
    previousEnabled: boolean;
    updatedAt: string;
    automatedPublishingEnabled: boolean;
    scheduledPublishingEnabled: boolean;
  }> {
    const [currentAuto, currentSchedule] = await Promise.all([
      this.getAutomationSettings(),
      this.getPublishingScheduleSettings(),
    ]);
    const previousEnabled = Boolean(currentAuto.manual_publish_enabled);
    const updatedAt = new Date().toISOString();

    const d1 = getD1Database();
    if (d1) {
      await d1
        .prepare(`
          UPDATE automation_settings
          SET manual_publish_enabled = ?, manual_publish_updated_at = ?, updated_at = ?
          WHERE id = 'default'
        `)
        .bind(enabled ? 1 : 0, updatedAt, updatedAt)
        .run();
    } else {
      store.automation.manual_publish_enabled = enabled;
      store.automation.manual_publish_updated_at = updatedAt;
      store.automation.updated_at = updatedAt;
    }

    const reasonText = options?.reason?.trim();
    await this.logActivity(
      'MANUAL_PUBLISH_AUTHORIZATION_UPDATED',
      `Manual Immediate Publishing (Publish Now) authorization set to ${
        enabled ? 'ENABLED' : 'LOCKED (OFF)'
      }${reasonText ? ` (${reasonText})` : ''}.`,
      undefined,
      {
        previousEnabled,
        manualPublishEnabled: enabled,
        automatedPublishingEnabled: Boolean(currentAuto.is_enabled),
        scheduledPublishingEnabled: Boolean(currentSchedule.is_enabled),
        updatedAt,
        reason: reasonText || null,
      }
    );

    return {
      enabled,
      previousEnabled,
      updatedAt,
      automatedPublishingEnabled: Boolean(currentAuto.is_enabled),
      scheduledPublishingEnabled: Boolean(currentSchedule.is_enabled),
    };
  }

  /**
   * Atomically acquires execution lock in D1 using a single atomic SQL transaction.
   * Prevents race conditions across concurrent Cloudflare Cron or worker invocations.
   * Stale locks (>10 minutes) are automatically broken.
   */
  static async acquireAutomationLock(): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      const now = new Date().toISOString();
      // Ensure row exists
      await this.getAutomationSettings();

      // Atomic conditional update
      const res = await d1
        .prepare(`
          UPDATE automation_settings
          SET is_running = 1, lock_acquired_at = ?, updated_at = ?
          WHERE id = 'default'
            AND (
              is_running = 0
              OR (lock_acquired_at IS NOT NULL AND datetime(lock_acquired_at) < datetime('now', '-10 minutes'))
              OR (lock_acquired_at IS NULL AND datetime(updated_at) < datetime('now', '-10 minutes'))
            )
        `)
        .bind(now, now)
        .run();

      return (res.meta.changes || 0) > 0;
    }

    // In-memory fallback (non-production only)
    const current = await this.getAutomationSettings();
    if (current.is_running) {
      if (current.lock_acquired_at) {
        const lockAge = Date.now() - new Date(current.lock_acquired_at).getTime();
        if (lockAge > 10 * 60 * 1000) {
          console.warn('Breaking stale in-memory execution lock');
        } else {
          return false;
        }
      } else {
        return false;
      }
    }

    const now = new Date().toISOString();
    store.automation.is_running = true;
    store.automation.lock_acquired_at = now;
    return true;
  }

  /**
   * Releases execution lock and durable check timestamp.
   */
  static async releaseAutomationLock(success: boolean = true): Promise<void> {
    const now = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      if (success) {
        await d1
          .prepare(`
            UPDATE automation_settings
            SET is_running = 0, lock_acquired_at = NULL, last_successful_check = ?, updated_at = ?
            WHERE id = 'default'
          `)
          .bind(now, now)
          .run();
      } else {
        await d1
          .prepare(`
            UPDATE automation_settings
            SET is_running = 0, lock_acquired_at = NULL, updated_at = ?
            WHERE id = 'default'
          `)
          .bind(now)
          .run();
      }
      return;
    }

    store.automation.is_running = false;
    store.automation.lock_acquired_at = null;
    if (success) {
      store.automation.last_successful_check = now;
    }
  }

  // ==========================================
  // Durable Idempotency & Reel Tracking
  // ==========================================

  /**
   * Helper to map a raw D1 SQL row to an UploadJob typed object
   */
  private static mapRowToUploadJob(r: any): UploadJob {
    return {
      id: r.id,
      reel_id: r.reel_id,
      instagram_account_id: r.profile_id || '',
      account_username: r.account_username,
      caption: r.caption || '',
      thumbnail_url: r.thumbnail_url || '',
      original_reel_url: r.original_reel_url,
      drive_file_id: r.drive_file_id || null,
      drive_file_url: r.drive_file_url || null,
      drive_md5_checksum: r.drive_md5_checksum || null,
      youtube_video_id: r.youtube_video_id || null,
      youtube_video_url: r.youtube_video_url || null,
      encrypted_youtube_upload_session_uri: r.encrypted_youtube_upload_session_uri || null,
      status: r.status as JobStatus,
      error_details: r.error_details || null,
      retry_count: Number(r.retry_count || 0),
      max_retries: Number(r.max_retries || 3),
      detected_at: r.detected_at,
      completed_at: r.completed_at || null,
      shortcode: r.shortcode,
      rights_confirmed: Boolean(r.rights_confirmed),
      rights_status: (r.rights_status as PerReelRightsStatus) || (r.rights_confirmed ? 'RIGHTS_CONFIRMED' : 'PENDING_RIGHTS_REVIEW'),
      rights_decided_at: r.rights_decided_at ?? null,
      rights_operator_identity: r.rights_operator_identity ?? null,
      rights_evidence: r.rights_evidence ?? null,
      source_authorization_id: r.source_authorization_id ?? null,
      next_retry_at: r.next_retry_at ?? null,
      last_error_code: r.last_error_code ?? null,
      last_error_message: r.last_error_message ?? null,
      permanent_failure_reason: r.permanent_failure_reason ?? null,
      auto_recovered: Boolean(r.auto_recovered),
      processing_lease_token: r.processing_lease_token ?? null,
      processing_lease_expires_at:
        r.processing_lease_expires_at !== undefined && r.processing_lease_expires_at !== null
          ? Number(r.processing_lease_expires_at)
          : null,
      media_source_type: r.media_source_type,
      resolved_provider: r.resolved_provider ?? null,
      media_duration_seconds:
        r.media_duration_seconds !== undefined && r.media_duration_seconds !== null
          ? Number(r.media_duration_seconds)
          : null,
      media_size_bytes:
        r.media_size_bytes !== undefined && r.media_size_bytes !== null
          ? Number(r.media_size_bytes)
          : null,
      youtube_privacy_status: r.youtube_privacy_status ?? null,
      stage_retries_json: r.stage_retries_json ?? null,
      youtube_title: r.youtube_title ?? null,
      youtube_description: r.youtube_description ?? null,
      youtube_tags_json: r.youtube_tags_json ?? null,
      original_caption: r.original_caption ?? null,
      ai_youtube_title: r.ai_youtube_title ?? null,
      ai_youtube_description: r.ai_youtube_description ?? null,
      ai_hashtags_json: r.ai_hashtags_json ?? null,
      ai_keywords_json: r.ai_keywords_json ?? null,
      ai_youtube_category: r.ai_youtube_category ?? null,
      ai_youtube_category_id: r.ai_youtube_category_id ?? null,
      ai_model: r.ai_model ?? null,
      ai_generated_at: r.ai_generated_at ?? null,
      ai_generation_status: r.ai_generation_status ?? null,
      ai_originality_status: r.ai_originality_status ?? null,
      ai_originality_reason: r.ai_originality_reason ?? null,
      ai_similarity_score:
        r.ai_similarity_score !== undefined && r.ai_similarity_score !== null
          ? Number(r.ai_similarity_score)
          : null,
      publishing_mode: r.publishing_mode ?? null,
      bulk_batch_id: r.bulk_batch_id ?? null,
      bulk_item_id: r.bulk_item_id ?? null,
      created_at: r.created_at,
      updated_at: r.updated_at,
    };
  }

  /**
   * Checks whether a Reel ID has already been recorded in durable storage.
   * If allowOrphanRecovery is true, a reel that exists in the reels table
   * without any associated upload_job is treated as unrecorded so that a crash
   * between reel insertion and job creation does not permanently lose processing work.
   */
  static async isReelRecorded(
    reelId: string,
    options?: { allowOrphanRecovery?: boolean }
  ): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      const fromJobs = await d1
        .prepare('SELECT id FROM upload_jobs WHERE reel_id = ? OR shortcode = ?')
        .bind(reelId, reelId)
        .first();

      const fromReels = await d1
        .prepare('SELECT id FROM reels WHERE reel_id = ?')
        .bind(reelId)
        .first();

      if (options?.allowOrphanRecovery) {
        if (fromJobs) return true;
        if (fromReels) return false; // Orphaned record; allow recovery
        return false;
      }

      return fromJobs !== null || fromReels !== null;
    }

    const jobExists = store.uploadJobs.some(
      (j) => j.reel_id === reelId || j.shortcode === reelId
    );
    const recordedInSet = store.recordedReels.has(reelId);

    if (options?.allowOrphanRecovery) {
      if (jobExists) return true;
      if (recordedInSet) return false;
      return false;
    }

    return recordedInSet || jobExists;
  }

  /**
   * Persists a Reel record for durable idempotency.
   */
  static async recordReel(
    reelId: string,
    profileId?: string,
    permalink?: string
  ): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      const exists = await this.isReelRecorded(reelId);
      if (exists) return false;

      const id = `reel-${crypto.randomUUID()}`;
      const now = new Date().toISOString();

      await d1
        .prepare(`
          INSERT OR IGNORE INTO reels (id, profile_id, reel_id, permalink, published_at, created_at)
          VALUES (?, ?, ?, ?, ?, ?)
        `)
        .bind(
          id,
          profileId || null,
          reelId,
          permalink || `https://instagram.com/reel/${reelId}`,
          now,
          now
        )
        .run();

      return true;
    }

    if (store.recordedReels.has(reelId)) return false;
    store.recordedReels.add(reelId);
    return true;
  }

  /**
   * Atomically registers a discovered reel and creates its upload job in a single D1 transaction.
   * Eliminates any window for crashes to separate reel registration from job queueing.
   */
  static async registerDiscoveredReel(
    reel: { reel_id: string; permalink: string; caption?: string; thumbnail_url?: string },
    profile: { id: string; username: string }
  ): Promise<UploadJob> {
    const now = new Date().toISOString();
    const jobId = crypto.randomUUID();
    const reelRecordId = `reel-${crypto.randomUUID()}`;

    const d1 = getD1Database();
    if (d1) {
      await d1.batch([
        d1.prepare(`
          INSERT OR IGNORE INTO reels (id, profile_id, reel_id, permalink, published_at, created_at)
          VALUES (?, ?, ?, ?, ?, ?)
        `).bind(reelRecordId, profile.id, reel.reel_id, reel.permalink, now, now),
        d1.prepare(`
          INSERT OR IGNORE INTO upload_jobs (
            id, reel_id, profile_id, account_username, caption,
            thumbnail_url, original_reel_url, status, detected_at, created_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, 'DETECTED', ?, ?, ?)
        `).bind(
          jobId,
          reel.reel_id,
          profile.id,
          profile.username,
          reel.caption || '',
          reel.thumbnail_url || 'https://images.unsplash.com/photo-1618005182384-a83a8bd57fbe?w=400',
          reel.permalink,
          now,
          now,
          now
        ),
      ]);

      const job = await this.getUploadJobByReelId(reel.reel_id);
      return job!;
    }

    store.recordedReels.add(reel.reel_id);
    const existing = store.uploadJobs.find((j) => j.reel_id === reel.reel_id);
    if (existing) return existing;

    const newJob: UploadJob = {
      id: jobId,
      reel_id: reel.reel_id,
      instagram_account_id: profile.id,
      account_username: profile.username,
      caption: reel.caption || '',
      thumbnail_url:
        reel.thumbnail_url || 'https://images.unsplash.com/photo-1618005182384-a83a8bd57fbe?w=400',
      original_reel_url: reel.permalink,
      drive_file_id: null,
      drive_file_url: null,
      youtube_video_id: null,
      youtube_video_url: null,
      encrypted_youtube_upload_session_uri: null,
      status: 'DETECTED',
      error_details: null,
      retry_count: 0,
      max_retries: 3,
      detected_at: now,
      completed_at: null,
      created_at: now,
      updated_at: now,
    };
    store.uploadJobs.unshift(newJob);
    return newJob;
  }

  // ==========================================
  // Upload Jobs & Submissions
  // ==========================================

  static async getUploadJobs(filters?: {
    accountId?: string;
    status?: JobStatus;
    search?: string;
  }): Promise<UploadJob[]> {
    const d1 = getD1Database();
    if (d1) {
      let query = 'SELECT * FROM upload_jobs';
      const conditions: string[] = [];
      const params: unknown[] = [];

      if (filters?.accountId) {
        conditions.push('profile_id = ?');
        params.push(filters.accountId);
      }
      if (filters?.status) {
        conditions.push('status = ?');
        params.push(filters.status);
      }
      if (filters?.search) {
        conditions.push('(LOWER(caption) LIKE ? OR LOWER(account_username) LIKE ? OR LOWER(reel_id) LIKE ?)');
        const s = `%${filters.search.toLowerCase()}%`;
        params.push(s, s, s);
      }

      if (conditions.length > 0) {
        query += ' WHERE ' + conditions.join(' AND ');
      }
      query += ' ORDER BY created_at DESC';

      const res = await d1.prepare(query).bind(...params).all<any>();
      return res.results.map((r) => this.mapRowToUploadJob(r));
    }

    let jobs = [...store.uploadJobs];
    if (filters?.accountId) {
      jobs = jobs.filter((j) => j.instagram_account_id === filters.accountId);
    }
    if (filters?.status) {
      jobs = jobs.filter((j) => j.status === filters.status);
    }
    if (filters?.search) {
      const q = filters.search.toLowerCase();
      jobs = jobs.filter(
        (j) =>
          j.caption.toLowerCase().includes(q) ||
          j.account_username.toLowerCase().includes(q) ||
          j.reel_id.toLowerCase().includes(q)
      );
    }

    return jobs.sort(
      (a, b) => new Date(b.created_at).getTime() - new Date(a.created_at).getTime()
    );
  }

  static async getUploadJobById(id: string): Promise<UploadJob | null> {
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM upload_jobs WHERE id = ?')
        .bind(id)
        .first<any>();
      if (!r) return null;
      return this.mapRowToUploadJob(r);
    }

    return store.uploadJobs.find((j) => j.id === id) || null;
  }

  static async getUploadJobByShortcode(shortcode: string): Promise<UploadJob | null> {
    const clean = shortcode.trim();
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM upload_jobs WHERE shortcode = ? OR original_reel_url LIKE ? LIMIT 1')
        .bind(clean, `%${clean}%`)
        .first<any>();
      if (!r) return null;
      return this.mapRowToUploadJob(r);
    }

    return (
      store.uploadJobs.find(
        (j) => j.shortcode === clean || j.original_reel_url?.includes(clean)
      ) || null
    );
  }

  static async getUploadJobByReelId(reelId: string): Promise<UploadJob | null> {
    const clean = reelId.trim();
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM upload_jobs WHERE reel_id = ? LIMIT 1')
        .bind(clean)
        .first<any>();
      if (!r) return null;
      return this.mapRowToUploadJob(r);
    }

    return store.uploadJobs.find((j) => j.reel_id === clean) || null;
  }

  static async getUploadJobByOriginalUrl(url: string): Promise<UploadJob | null> {
    const clean = url.trim().toLowerCase();
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM upload_jobs WHERE LOWER(original_reel_url) = ? LIMIT 1')
        .bind(clean)
        .first<any>();
      if (!r) return null;
      return this.mapRowToUploadJob(r);
    }

    return store.uploadJobs.find((j) => j.original_reel_url?.toLowerCase() === clean) || null;
  }

  static async addUploadJob(job: Partial<UploadJob>): Promise<UploadJob> {
    const now = new Date().toISOString();
    const newJob: UploadJob = {
      id: job.id || crypto.randomUUID(),
      reel_id: job.reel_id || `reel_${Date.now()}`,
      instagram_account_id: job.instagram_account_id || '',
      account_username: job.account_username || 'creator',
      caption: job.caption || '',
      thumbnail_url:
        job.thumbnail_url ||
        'https://images.unsplash.com/photo-1618005182384-a83a8bd57fbe?w=400',
      original_reel_url: job.original_reel_url || 'https://instagram.com/reel/mock',
      drive_file_id: job.drive_file_id || null,
      drive_file_url: job.drive_file_url || null,
      drive_md5_checksum: job.drive_md5_checksum || null,
      youtube_video_id: job.youtube_video_id || null,
      youtube_video_url: job.youtube_video_url || null,
      encrypted_youtube_upload_session_uri: job.encrypted_youtube_upload_session_uri || null,
      status: job.status || 'SUBMITTED',
      error_details: job.error_details || null,
      retry_count: job.retry_count ?? 0,
      max_retries: job.max_retries ?? 3,
      detected_at: job.detected_at || now,
      completed_at: job.completed_at || null,
      shortcode: job.shortcode,
      rights_confirmed: Boolean(job.rights_confirmed),
      rights_status:
        job.rights_status ||
        (job.rights_confirmed ? 'RIGHTS_CONFIRMED' : 'PENDING_RIGHTS_REVIEW'),
      rights_decided_at: job.rights_decided_at ?? (job.rights_confirmed ? now : null),
      rights_operator_identity: job.rights_operator_identity ?? null,
      rights_evidence: job.rights_evidence ?? null,
      source_authorization_id: job.source_authorization_id ?? null,
      next_retry_at: job.next_retry_at ?? null,
      last_error_code: job.last_error_code ?? null,
      last_error_message: job.last_error_message ?? null,
      permanent_failure_reason: job.permanent_failure_reason ?? null,
      auto_recovered: Boolean(job.auto_recovered),
      processing_lease_token: job.processing_lease_token ?? null,
      processing_lease_expires_at: job.processing_lease_expires_at ?? null,
      media_source_type: job.media_source_type || 'PUBLIC_PROBE',
      original_caption: job.original_caption ?? (job.caption || null),
      ai_youtube_title: job.ai_youtube_title ?? null,
      ai_youtube_description: job.ai_youtube_description ?? null,
      ai_hashtags_json: job.ai_hashtags_json ?? null,
      ai_keywords_json: job.ai_keywords_json ?? null,
      ai_youtube_category: job.ai_youtube_category ?? null,
      ai_youtube_category_id: job.ai_youtube_category_id ?? null,
      ai_model: job.ai_model ?? null,
      ai_generated_at: job.ai_generated_at ?? null,
      ai_generation_status: job.ai_generation_status ?? null,
      ai_originality_status: job.ai_originality_status ?? null,
      ai_originality_reason: job.ai_originality_reason ?? null,
      ai_similarity_score: job.ai_similarity_score ?? null,
      publishing_mode: job.publishing_mode ?? null,
      created_at: now,
      updated_at: now,
    };

    const d1 = getD1Database();
    if (d1) {
      let res: any;
      try {
        res = await d1
          .prepare(`
            INSERT OR IGNORE INTO upload_jobs (
              id, reel_id, profile_id, account_username, caption,
              thumbnail_url, original_reel_url, shortcode, media_source_type,
              rights_confirmed, rights_status, rights_decided_at, rights_operator_identity, rights_evidence,
              source_authorization_id,
              drive_file_id, drive_file_url, youtube_video_id,
              youtube_video_url, encrypted_youtube_upload_session_uri, status, error_details, retry_count, max_retries,
              next_retry_at, last_error_code, last_error_message, permanent_failure_reason, auto_recovered,
              processing_lease_token, processing_lease_expires_at,
              original_caption, ai_youtube_title, ai_youtube_description, ai_hashtags_json,
              ai_keywords_json, ai_youtube_category, ai_youtube_category_id, ai_model,
              ai_generated_at, ai_generation_status, ai_originality_status, ai_originality_reason,
              ai_similarity_score, publishing_mode,
              detected_at, completed_at, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          `)
          .bind(
            newJob.id,
            newJob.reel_id,
            newJob.instagram_account_id || null,
            newJob.account_username,
            newJob.caption,
            newJob.thumbnail_url,
            newJob.original_reel_url,
            newJob.shortcode || null,
            newJob.media_source_type || 'PUBLIC_PROBE',
            newJob.rights_confirmed ? 1 : 0,
            newJob.rights_status || 'PENDING_RIGHTS_REVIEW',
            newJob.rights_decided_at ?? null,
            newJob.rights_operator_identity ?? null,
            newJob.rights_evidence ?? null,
            newJob.source_authorization_id ?? null,
            newJob.drive_file_id,
            newJob.drive_file_url,
            newJob.youtube_video_id,
            newJob.youtube_video_url,
            newJob.encrypted_youtube_upload_session_uri || null,
            newJob.status,
            newJob.error_details,
            newJob.retry_count,
            newJob.max_retries,
            newJob.next_retry_at ?? null,
            newJob.last_error_code ?? null,
            newJob.last_error_message ?? null,
            newJob.permanent_failure_reason ?? null,
            newJob.auto_recovered ? 1 : 0,
            newJob.processing_lease_token ?? null,
            newJob.processing_lease_expires_at ?? null,
            newJob.original_caption ?? null,
            newJob.ai_youtube_title ?? null,
            newJob.ai_youtube_description ?? null,
            newJob.ai_hashtags_json ?? null,
            newJob.ai_keywords_json ?? null,
            newJob.ai_youtube_category ?? null,
            newJob.ai_youtube_category_id ?? null,
            newJob.ai_model ?? null,
            newJob.ai_generated_at ?? null,
            newJob.ai_generation_status ?? null,
            newJob.ai_originality_status ?? null,
            newJob.ai_originality_reason ?? null,
            newJob.ai_similarity_score ?? null,
            newJob.publishing_mode ?? null,
            newJob.detected_at,
            newJob.completed_at,
            newJob.created_at,
            newJob.updated_at
          )
          .run();
      } catch {
      try {
        res = await d1
          .prepare(`
            INSERT OR IGNORE INTO upload_jobs (
              id, reel_id, profile_id, account_username, caption,
              thumbnail_url, original_reel_url, shortcode, media_source_type,
              rights_confirmed, rights_status, rights_decided_at, rights_operator_identity, rights_evidence,
              drive_file_id, drive_file_url, youtube_video_id,
              youtube_video_url, encrypted_youtube_upload_session_uri, status, error_details, retry_count, max_retries,
              original_caption, ai_youtube_title, ai_youtube_description, ai_hashtags_json,
              ai_keywords_json, ai_youtube_category, ai_youtube_category_id, ai_model,
              ai_generated_at, ai_generation_status, ai_originality_status, ai_originality_reason,
              ai_similarity_score, publishing_mode,
              detected_at, completed_at, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          `)
          .bind(
            newJob.id,
            newJob.reel_id,
            newJob.instagram_account_id || null,
            newJob.account_username,
            newJob.caption,
            newJob.thumbnail_url,
            newJob.original_reel_url,
            newJob.shortcode || null,
            newJob.media_source_type || 'PUBLIC_PROBE',
            newJob.rights_confirmed ? 1 : 0,
            newJob.rights_status || 'PENDING_RIGHTS_REVIEW',
            newJob.rights_decided_at ?? null,
            newJob.rights_operator_identity ?? null,
            newJob.rights_evidence ?? null,
            newJob.drive_file_id,
            newJob.drive_file_url,
            newJob.youtube_video_id,
            newJob.youtube_video_url,
            newJob.encrypted_youtube_upload_session_uri || null,
            newJob.status,
            newJob.error_details,
            newJob.retry_count,
            newJob.max_retries,
            newJob.original_caption ?? null,
            newJob.ai_youtube_title ?? null,
            newJob.ai_youtube_description ?? null,
            newJob.ai_hashtags_json ?? null,
            newJob.ai_keywords_json ?? null,
            newJob.ai_youtube_category ?? null,
            newJob.ai_youtube_category_id ?? null,
            newJob.ai_model ?? null,
            newJob.ai_generated_at ?? null,
            newJob.ai_generation_status ?? null,
            newJob.ai_originality_status ?? null,
            newJob.ai_originality_reason ?? null,
            newJob.ai_similarity_score ?? null,
            newJob.publishing_mode ?? null,
            newJob.detected_at,
            newJob.completed_at,
            newJob.created_at,
            newJob.updated_at
          )
          .run();
      } catch {
        try {
          res = await d1
            .prepare(`
              INSERT OR IGNORE INTO upload_jobs (
                id, reel_id, profile_id, account_username, caption,
                thumbnail_url, original_reel_url, shortcode, media_source_type,
                rights_confirmed, drive_file_id, drive_file_url, youtube_video_id,
                youtube_video_url, encrypted_youtube_upload_session_uri, status, error_details, retry_count, max_retries,
                original_caption, ai_youtube_title, ai_youtube_description, ai_hashtags_json,
                ai_keywords_json, ai_youtube_category, ai_youtube_category_id, ai_model,
                ai_generated_at, ai_generation_status, ai_originality_status, ai_originality_reason,
                ai_similarity_score, publishing_mode,
                detected_at, completed_at, created_at, updated_at
              ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            `)
            .bind(
              newJob.id,
              newJob.reel_id,
              newJob.instagram_account_id || null,
              newJob.account_username,
              newJob.caption,
              newJob.thumbnail_url,
              newJob.original_reel_url,
              newJob.shortcode || null,
              newJob.media_source_type || 'PUBLIC_PROBE',
              newJob.rights_confirmed ? 1 : 0,
              newJob.drive_file_id,
              newJob.drive_file_url,
              newJob.youtube_video_id,
              newJob.youtube_video_url,
              newJob.encrypted_youtube_upload_session_uri || null,
              newJob.status,
              newJob.error_details,
              newJob.retry_count,
              newJob.max_retries,
              newJob.original_caption ?? null,
              newJob.ai_youtube_title ?? null,
              newJob.ai_youtube_description ?? null,
              newJob.ai_hashtags_json ?? null,
              newJob.ai_keywords_json ?? null,
              newJob.ai_youtube_category ?? null,
              newJob.ai_youtube_category_id ?? null,
              newJob.ai_model ?? null,
              newJob.ai_generated_at ?? null,
              newJob.ai_generation_status ?? null,
              newJob.ai_originality_status ?? null,
              newJob.ai_originality_reason ?? null,
              newJob.ai_similarity_score ?? null,
              newJob.publishing_mode ?? null,
              newJob.detected_at,
              newJob.completed_at,
              newJob.created_at,
              newJob.updated_at
            )
            .run();
        } catch {
        res = await d1
          .prepare(`
            INSERT OR IGNORE INTO upload_jobs (
              id, reel_id, profile_id, account_username, caption,
              thumbnail_url, original_reel_url, shortcode, media_source_type,
              rights_confirmed, drive_file_id, drive_file_url, youtube_video_id,
              youtube_video_url, encrypted_youtube_upload_session_uri, status, error_details, retry_count, max_retries,
              detected_at, completed_at, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          `)
          .bind(
            newJob.id,
            newJob.reel_id,
            newJob.instagram_account_id || null,
            newJob.account_username,
            newJob.caption,
            newJob.thumbnail_url,
            newJob.original_reel_url,
            newJob.shortcode || null,
            newJob.media_source_type || 'PUBLIC_PROBE',
            newJob.rights_confirmed ? 1 : 0,
            newJob.drive_file_id,
            newJob.drive_file_url,
            newJob.youtube_video_id,
            newJob.youtube_video_url,
            newJob.encrypted_youtube_upload_session_uri || null,
            newJob.status,
            newJob.error_details,
            newJob.retry_count,
            newJob.max_retries,
            newJob.detected_at,
            newJob.completed_at,
            newJob.created_at,
            newJob.updated_at
          )
          .run();
        }
      }
      }

      // If an existing record was not inserted due to unique constraint, retrieve and return canonical job
      if ((res.meta.changes || 0) === 0) {
        const existing =
          (newJob.shortcode ? await this.getUploadJobByShortcode(newJob.shortcode) : null) ||
          (await this.getUploadJobByReelId(newJob.reel_id));
        if (existing) {
          return existing;
        }
      }

      if (newJob.drive_md5_checksum) {
        try {
          await d1
            .prepare('UPDATE upload_jobs SET drive_md5_checksum = ? WHERE id = ?')
            .bind(newJob.drive_md5_checksum, newJob.id)
            .run();
        } catch {
          // Graceful fallback on pre-0024 schemas
        }
      }

      return newJob;
    }

    // In-memory fallback
    if (newJob.shortcode) {
      const existingByShortcode = store.uploadJobs.find((j) => j.shortcode === newJob.shortcode);
      if (existingByShortcode) return existingByShortcode;
    }
    const existingByReel = store.uploadJobs.find((j) => j.reel_id === newJob.reel_id);
    if (existingByReel) return existingByReel;

    store.uploadJobs.unshift(newJob);
    return newJob;
  }

  static async updateUploadJob(
    id: string,
    updates: Partial<UploadJob>
  ): Promise<UploadJob | null> {
    const job = await this.getUploadJobById(id);
    if (!job) return null;

    const now = new Date().toISOString();
    const updated: UploadJob = {
      ...job,
      ...updates,
      updated_at: now,
    };

    const d1 = getD1Database();
    if (d1) {
      try {
        await d1
          .prepare(`
            UPDATE upload_jobs
            SET caption = ?, thumbnail_url = ?, status = ?, drive_file_id = ?,
                drive_file_url = ?, youtube_video_id = ?, youtube_video_url = ?,
                encrypted_youtube_upload_session_uri = ?, error_details = ?, retry_count = ?,
                completed_at = ?, account_username = ?, media_source_type = ?,
                rights_confirmed = ?, rights_status = ?, rights_decided_at = ?,
                rights_operator_identity = ?, rights_evidence = ?, source_authorization_id = ?,
                next_retry_at = ?, last_error_code = ?, last_error_message = ?,
                permanent_failure_reason = ?, auto_recovered = ?,
                processing_lease_token = ?, processing_lease_expires_at = ?,
                resolved_provider = ?, media_duration_seconds = ?,
                media_size_bytes = ?, youtube_privacy_status = ?, stage_retries_json = ?,
                youtube_title = ?, youtube_description = ?, youtube_tags_json = ?,
                original_caption = ?, ai_youtube_title = ?, ai_youtube_description = ?,
                ai_hashtags_json = ?, ai_keywords_json = ?, ai_youtube_category = ?,
                ai_youtube_category_id = ?, ai_model = ?, ai_generated_at = ?,
                ai_generation_status = ?, ai_originality_status = ?, ai_originality_reason = ?,
                ai_similarity_score = ?, publishing_mode = ?,
                updated_at = ?
            WHERE id = ?
          `)
          .bind(
            updated.caption,
            updated.thumbnail_url,
            updated.status,
            updated.drive_file_id,
            updated.drive_file_url,
            updated.youtube_video_id,
            updated.youtube_video_url,
            updated.encrypted_youtube_upload_session_uri || null,
            updated.error_details,
            updated.retry_count,
            updated.completed_at,
            updated.account_username,
            updated.media_source_type || 'PUBLIC_PROBE',
            updated.rights_confirmed ? 1 : 0,
            updated.rights_status || (updated.rights_confirmed ? 'RIGHTS_CONFIRMED' : 'PENDING_RIGHTS_REVIEW'),
            updated.rights_decided_at ?? null,
            updated.rights_operator_identity ?? null,
            updated.rights_evidence ?? null,
            updated.source_authorization_id ?? null,
            updated.next_retry_at ?? null,
            updated.last_error_code ?? null,
            updated.last_error_message ?? null,
            updated.permanent_failure_reason ?? null,
            updated.auto_recovered ? 1 : 0,
            updated.processing_lease_token ?? null,
            updated.processing_lease_expires_at ?? null,
            updated.resolved_provider ?? null,
            updated.media_duration_seconds ?? null,
            updated.media_size_bytes ?? null,
            updated.youtube_privacy_status ?? null,
            updated.stage_retries_json ?? null,
            updated.youtube_title ?? null,
            updated.youtube_description ?? null,
            updated.youtube_tags_json ?? null,
            updated.original_caption ?? null,
            updated.ai_youtube_title ?? null,
            updated.ai_youtube_description ?? null,
            updated.ai_hashtags_json ?? null,
            updated.ai_keywords_json ?? null,
            updated.ai_youtube_category ?? null,
            updated.ai_youtube_category_id ?? null,
            updated.ai_model ?? null,
            updated.ai_generated_at ?? null,
            updated.ai_generation_status ?? null,
            updated.ai_originality_status ?? null,
            updated.ai_originality_reason ?? null,
            updated.ai_similarity_score ?? null,
            updated.publishing_mode ?? null,
            now,
            id
          )
          .run();
      } catch {
      try {
        await d1
          .prepare(`
            UPDATE upload_jobs
            SET caption = ?, thumbnail_url = ?, status = ?, drive_file_id = ?,
                drive_file_url = ?, youtube_video_id = ?, youtube_video_url = ?,
                encrypted_youtube_upload_session_uri = ?, error_details = ?, retry_count = ?,
                completed_at = ?, account_username = ?, media_source_type = ?,
                rights_confirmed = ?, rights_status = ?, rights_decided_at = ?,
                rights_operator_identity = ?, rights_evidence = ?,
                resolved_provider = ?, media_duration_seconds = ?,
                media_size_bytes = ?, youtube_privacy_status = ?, stage_retries_json = ?,
                youtube_title = ?, youtube_description = ?, youtube_tags_json = ?,
                original_caption = ?, ai_youtube_title = ?, ai_youtube_description = ?,
                ai_hashtags_json = ?, ai_keywords_json = ?, ai_youtube_category = ?,
                ai_youtube_category_id = ?, ai_model = ?, ai_generated_at = ?,
                ai_generation_status = ?, ai_originality_status = ?, ai_originality_reason = ?,
                ai_similarity_score = ?, publishing_mode = ?,
                updated_at = ?
            WHERE id = ?
          `)
          .bind(
            updated.caption,
            updated.thumbnail_url,
            updated.status,
            updated.drive_file_id,
            updated.drive_file_url,
            updated.youtube_video_id,
            updated.youtube_video_url,
            updated.encrypted_youtube_upload_session_uri || null,
            updated.error_details,
            updated.retry_count,
            updated.completed_at,
            updated.account_username,
            updated.media_source_type || 'PUBLIC_PROBE',
            updated.rights_confirmed ? 1 : 0,
            updated.rights_status || (updated.rights_confirmed ? 'RIGHTS_CONFIRMED' : 'PENDING_RIGHTS_REVIEW'),
            updated.rights_decided_at ?? null,
            updated.rights_operator_identity ?? null,
            updated.rights_evidence ?? null,
            updated.resolved_provider ?? null,
            updated.media_duration_seconds ?? null,
            updated.media_size_bytes ?? null,
            updated.youtube_privacy_status ?? null,
            updated.stage_retries_json ?? null,
            updated.youtube_title ?? null,
            updated.youtube_description ?? null,
            updated.youtube_tags_json ?? null,
            updated.original_caption ?? null,
            updated.ai_youtube_title ?? null,
            updated.ai_youtube_description ?? null,
            updated.ai_hashtags_json ?? null,
            updated.ai_keywords_json ?? null,
            updated.ai_youtube_category ?? null,
            updated.ai_youtube_category_id ?? null,
            updated.ai_model ?? null,
            updated.ai_generated_at ?? null,
            updated.ai_generation_status ?? null,
            updated.ai_originality_status ?? null,
            updated.ai_originality_reason ?? null,
            updated.ai_similarity_score ?? null,
            updated.publishing_mode ?? null,
            now,
            id
          )
          .run();
      } catch {
      try {
        await d1
          .prepare(`
            UPDATE upload_jobs
            SET caption = ?, thumbnail_url = ?, status = ?, drive_file_id = ?,
                drive_file_url = ?, youtube_video_id = ?, youtube_video_url = ?,
                encrypted_youtube_upload_session_uri = ?, error_details = ?, retry_count = ?,
                completed_at = ?, account_username = ?, media_source_type = ?,
                rights_confirmed = ?, resolved_provider = ?, media_duration_seconds = ?,
                media_size_bytes = ?, youtube_privacy_status = ?, stage_retries_json = ?,
                youtube_title = ?, youtube_description = ?, youtube_tags_json = ?,
                original_caption = ?, ai_youtube_title = ?, ai_youtube_description = ?,
                ai_hashtags_json = ?, ai_keywords_json = ?, ai_youtube_category = ?,
                ai_youtube_category_id = ?, ai_model = ?, ai_generated_at = ?,
                ai_generation_status = ?, ai_originality_status = ?, ai_originality_reason = ?,
                ai_similarity_score = ?, publishing_mode = ?,
                updated_at = ?
            WHERE id = ?
          `)
          .bind(
            updated.caption,
            updated.thumbnail_url,
            updated.status,
            updated.drive_file_id,
            updated.drive_file_url,
            updated.youtube_video_id,
            updated.youtube_video_url,
            updated.encrypted_youtube_upload_session_uri || null,
            updated.error_details,
            updated.retry_count,
            updated.completed_at,
            updated.account_username,
            updated.media_source_type || 'PUBLIC_PROBE',
            updated.rights_confirmed ? 1 : 0,
            updated.resolved_provider ?? null,
            updated.media_duration_seconds ?? null,
            updated.media_size_bytes ?? null,
            updated.youtube_privacy_status ?? null,
            updated.stage_retries_json ?? null,
            updated.youtube_title ?? null,
            updated.youtube_description ?? null,
            updated.youtube_tags_json ?? null,
            updated.original_caption ?? null,
            updated.ai_youtube_title ?? null,
            updated.ai_youtube_description ?? null,
            updated.ai_hashtags_json ?? null,
            updated.ai_keywords_json ?? null,
            updated.ai_youtube_category ?? null,
            updated.ai_youtube_category_id ?? null,
            updated.ai_model ?? null,
            updated.ai_generated_at ?? null,
            updated.ai_generation_status ?? null,
            updated.ai_originality_status ?? null,
            updated.ai_originality_reason ?? null,
            updated.ai_similarity_score ?? null,
            updated.publishing_mode ?? null,
            now,
            id
          )
          .run();
      } catch {
        try {
          await d1
            .prepare(`
              UPDATE upload_jobs
              SET caption = ?, thumbnail_url = ?, status = ?, drive_file_id = ?,
                  drive_file_url = ?, youtube_video_id = ?, youtube_video_url = ?,
                  encrypted_youtube_upload_session_uri = ?, error_details = ?, retry_count = ?,
                  completed_at = ?, account_username = ?, media_source_type = ?,
                  rights_confirmed = ?, resolved_provider = ?, media_duration_seconds = ?,
                  media_size_bytes = ?, youtube_privacy_status = ?, stage_retries_json = ?,
                  youtube_title = ?, youtube_description = ?, youtube_tags_json = ?,
                  updated_at = ?
              WHERE id = ?
            `)
            .bind(
              updated.caption,
              updated.thumbnail_url,
              updated.status,
              updated.drive_file_id,
              updated.drive_file_url,
              updated.youtube_video_id,
              updated.youtube_video_url,
              updated.encrypted_youtube_upload_session_uri || null,
              updated.error_details,
              updated.retry_count,
              updated.completed_at,
              updated.account_username,
              updated.media_source_type || 'PUBLIC_PROBE',
              updated.rights_confirmed ? 1 : 0,
              updated.resolved_provider ?? null,
              updated.media_duration_seconds ?? null,
              updated.media_size_bytes ?? null,
              updated.youtube_privacy_status ?? null,
              updated.stage_retries_json ?? null,
              updated.youtube_title ?? null,
              updated.youtube_description ?? null,
              updated.youtube_tags_json ?? null,
              now,
              id
            )
            .run();
        } catch {
        try {
          // Fallback for pre-0005 (0004) schemas
          await d1
            .prepare(`
              UPDATE upload_jobs
              SET caption = ?, thumbnail_url = ?, status = ?, drive_file_id = ?,
                  drive_file_url = ?, youtube_video_id = ?, youtube_video_url = ?,
                  encrypted_youtube_upload_session_uri = ?, error_details = ?, retry_count = ?,
                  completed_at = ?, account_username = ?, media_source_type = ?,
                  rights_confirmed = ?, resolved_provider = ?, media_duration_seconds = ?,
                  media_size_bytes = ?, youtube_privacy_status = ?, stage_retries_json = ?,
                  updated_at = ?
              WHERE id = ?
            `)
            .bind(
              updated.caption,
              updated.thumbnail_url,
              updated.status,
              updated.drive_file_id,
              updated.drive_file_url,
              updated.youtube_video_id,
              updated.youtube_video_url,
              updated.encrypted_youtube_upload_session_uri || null,
              updated.error_details,
              updated.retry_count,
              updated.completed_at,
              updated.account_username,
              updated.media_source_type || 'PUBLIC_PROBE',
              updated.rights_confirmed ? 1 : 0,
              updated.resolved_provider ?? null,
              updated.media_duration_seconds ?? null,
              updated.media_size_bytes ?? null,
              updated.youtube_privacy_status ?? null,
              updated.stage_retries_json ?? null,
              now,
              id
            )
            .run();
        } catch {
          // Fallback for pre-0004 schemas
          await d1
            .prepare(`
              UPDATE upload_jobs
              SET caption = ?, thumbnail_url = ?, status = ?, drive_file_id = ?,
                  drive_file_url = ?, youtube_video_id = ?, youtube_video_url = ?,
                  encrypted_youtube_upload_session_uri = ?, error_details = ?, retry_count = ?,
                  completed_at = ?, account_username = ?, updated_at = ?
              WHERE id = ?
            `)
            .bind(
              updated.caption,
              updated.thumbnail_url,
              updated.status,
              updated.drive_file_id,
              updated.drive_file_url,
              updated.youtube_video_id,
              updated.youtube_video_url,
              updated.encrypted_youtube_upload_session_uri || null,
              updated.error_details,
              updated.retry_count,
              updated.completed_at,
              updated.account_username,
              now,
              id
            )
            .run();
        }
        }
        }
        }
      }

      if (updates.drive_md5_checksum !== undefined) {
        try {
          await d1
            .prepare('UPDATE upload_jobs SET drive_md5_checksum = ? WHERE id = ?')
            .bind(updated.drive_md5_checksum ?? null, id)
            .run();
        } catch {
          // Graceful fallback on pre-0024 schemas
        }
      }

      return updated;
    }

    Object.assign(job, updates, { updated_at: now });
    return job;
  }

  static async retryUploadJob(id: string): Promise<UploadJob | null> {
    const job = await this.getUploadJobById(id);
    if (!job) return null;

    const updated = await this.updateUploadJob(id, {
      status: 'RETRYING',
      retry_count: job.retry_count + 1,
      error_details: null,
    });

    await this.logActivity(
      'JOB_RETRIED',
      `Manual retry triggered for reel on @${job.account_username}`,
      job.account_username
    );

    return updated;
  }

  // ==========================================
  // Chronological Activity Logs
  // ==========================================

  static async getActivityLogs(limit: number = 20): Promise<ActivityLog[]> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare('SELECT * FROM activity_logs ORDER BY created_at DESC LIMIT ?')
        .bind(limit)
        .all<any>();
      return res.results.map((r) => ({
        id: r.id,
        event_type: r.event_type as ActivityEventType,
        message: r.message,
        account_username: r.account_username || undefined,
        details: r.details ? JSON.parse(r.details) : undefined,
        created_at: r.created_at,
      }));
    }

    return store.activityLogs.slice(0, limit);
  }

  static async logActivity(
    eventType: ActivityEventType,
    message: string,
    accountUsername?: string,
    details?: Record<string, unknown>
  ): Promise<ActivityLog> {
    const now = new Date().toISOString();
    const log: ActivityLog = {
      id: crypto.randomUUID(),
      event_type: eventType,
      message,
      account_username: accountUsername,
      details,
      created_at: now,
    };

    const d1 = getD1Database();
    if (d1) {
      await d1
        .prepare(`
          INSERT INTO activity_logs (id, event_type, message, account_username, details, created_at)
          VALUES (?, ?, ?, ?, ?, ?)
        `)
        .bind(
          log.id,
          log.event_type,
          log.message,
          log.account_username || null,
          details ? JSON.stringify(details) : null,
          now
        )
        .run();
      return log;
    }

    store.activityLogs.unshift(log);
    if (store.activityLogs.length > 100) {
      store.activityLogs = store.activityLogs.slice(0, 100);
    }
    return log;
  }

  // ==========================================
  // Integrations & Encrypted Google Credentials
  // ==========================================

  static async getIntegrations(): Promise<IntegrationStatus> {
    const d1 = getD1Database();
    if (d1) {
      const rows = await d1.prepare('SELECT * FROM integrations_config').all<any>();
      const base = createInitialIntegrations();

      for (const r of rows.results) {
        if (r.service_name in base) {
          try {
            const parsed = JSON.parse(r.config_data);
            (base as any)[r.service_name] = {
              ...(base as any)[r.service_name],
              ...parsed,
              connected: Boolean(r.is_connected),
            };
          } catch {
            // fallback
          }
        }
      }

      // Check if real Google credentials are in database
      const [driveCreds, youtubeCreds, legacyCreds] = await Promise.all([
        this.getGoogleServiceCredentials('drive'),
        this.getGoogleServiceCredentials('youtube'),
        this.getGoogleCredentials(),
      ]);

      if (driveCreds) {
        const hasScope = hasRequiredDriveScope(driveCreds.scope);
        base.google_drive.connected = hasScope;
        base.google_drive.email = driveCreds.email;
        base.google_drive.scope_missing = !hasScope;
        base.google_drive.status = hasScope ? 'connected' : 'scope_missing';
      } else if (!youtubeCreds && legacyCreds && !base.google_drive.scope_missing) {
        base.google_drive.connected = true;
        base.google_drive.email = legacyCreds.email;
        base.google_drive.status = 'connected';
      } else {
        base.google_drive.connected = false;
        if (!base.google_drive.scope_missing) {
          base.google_drive.email = 'Not connected';
          base.google_drive.status = 'disconnected';
        }
      }

      if (youtubeCreds && youtubeCreds.channelId) {
        base.youtube.connected = true;
        base.youtube.channel_title = youtubeCreds.channelTitle || 'Connected Channel';
        base.youtube.channel_id = youtubeCreds.channelId;
      } else if (!driveCreds && legacyCreds && legacyCreds.channelTitle) {
        base.youtube.connected = true;
        base.youtube.channel_title = legacyCreds.channelTitle;
        base.youtube.channel_id = legacyCreds.channelId || 'None';
      } else {
        base.youtube.connected = false;
        base.youtube.channel_title = 'Not connected';
        base.youtube.channel_id = 'None';
      }

      return base;
    }

    const driveCreds = store.googleServiceCredentials.get('drive');
    const youtubeCreds = store.googleServiceCredentials.get('youtube');
    const legacyCreds = store.googleCredentials;

    if (driveCreds) {
      const hasScope = hasRequiredDriveScope(driveCreds.scope);
      store.integrations.google_drive.connected = hasScope;
      store.integrations.google_drive.email = driveCreds.email;
      store.integrations.google_drive.scope_missing = !hasScope;
      store.integrations.google_drive.status = hasScope ? 'connected' : 'scope_missing';
    } else if (!youtubeCreds && legacyCreds && !store.integrations.google_drive.scope_missing) {
      store.integrations.google_drive.connected = true;
      store.integrations.google_drive.email = legacyCreds.email;
      store.integrations.google_drive.status = 'connected';
    } else {
      store.integrations.google_drive.connected = false;
      if (!store.integrations.google_drive.scope_missing) {
        store.integrations.google_drive.email = 'Not connected';
        store.integrations.google_drive.status = 'disconnected';
      }
    }

    if (youtubeCreds && youtubeCreds.channelId) {
      store.integrations.youtube.connected = true;
      store.integrations.youtube.channel_title = youtubeCreds.channelTitle || 'Connected Channel';
      store.integrations.youtube.channel_id = youtubeCreds.channelId;
    } else if (!driveCreds && legacyCreds && legacyCreds.channelTitle) {
      store.integrations.youtube.connected = true;
      store.integrations.youtube.channel_title = legacyCreds.channelTitle;
      store.integrations.youtube.channel_id = legacyCreds.channelId || 'None';
    } else {
      store.integrations.youtube.connected = false;
      store.integrations.youtube.channel_title = 'Not connected';
      store.integrations.youtube.channel_id = 'None';
    }

    return store.integrations;
  }

  static async updateIntegration(
    service: keyof IntegrationStatus,
    data: Partial<IntegrationStatus[keyof IntegrationStatus]>
  ): Promise<IntegrationStatus> {
    const d1 = getD1Database();
    if (d1) {
      const now = new Date().toISOString();
      const isConn = (data as any).connected ? 1 : 0;
      await d1
        .prepare(`
          INSERT INTO integrations_config (service_name, is_connected, config_data, updated_at)
          VALUES (?, ?, ?, ?)
          ON CONFLICT(service_name) DO UPDATE SET
            is_connected = excluded.is_connected,
            config_data = excluded.config_data,
            updated_at = excluded.updated_at
        `)
        .bind(service, isConn, JSON.stringify(data), now)
        .run();

      return this.getIntegrations();
    }

    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    store.integrations[service] = { ...store.integrations[service], ...(data as any) };
    return store.integrations;
  }

  /**
   * Persists AES-256-GCM encrypted Google service credentials (drive or youtube) in D1.
   */

  /**
   * Atomically reserves the next available outbound Instagram request slot
   * in Cloudflare D1 across all Worker isolates (Phase 10.3).
   *
   * Invariants:
   * 1. Single conditional SQL write with RETURNING (zero separate SELECT-then-UPDATE).
   * 2. Atomic calculation: MAX(now_ms, previous_next_slot) + interval_ms.
   * 3. Preserves all unrelated config_data JSON fields via json_set().
   * 4. Fails closed on D1 errors, quota limits, timeouts, or missing records.
   */
  static async reserveGlobalInstagramSlot(
    spacingMs: number = 2500,
    referenceNowMs?: number,
    customToken?: string
  ): Promise<SlotReservationResult> {
    const token = customToken || crypto.randomUUID();
    const nowMs = typeof referenceNowMs === 'number' ? referenceNowMs : Date.now();
    const d1 = getD1Database();

    if (d1) {
      try {
        const sql = `
          UPDATE integrations_config
          SET 
            config_data = json_set(
              config_data,
              '$.next_available_slot_ms',
              MAX(?1, COALESCE(CAST(json_extract(config_data, '$.next_available_slot_ms') AS INTEGER), 0)) + ?2,
              '$.last_reserved_at_iso',
              datetime('now')
            ),
            updated_at = datetime('now')
          WHERE service_name = 'meta'
          RETURNING 
            (CAST(json_extract(config_data, '$.next_available_slot_ms') AS INTEGER) - ?2) AS reserved_slot_ms,
            config_data;
        `;

        const row = await d1.prepare(sql).bind(nowMs, spacingMs).first<{
          reserved_slot_ms: number;
          config_data: string;
        }>();

        if (!row || typeof row.reserved_slot_ms !== 'number' || isNaN(row.reserved_slot_ms)) {
          return {
            success: false,
            error: 'D1 Coordinator: Missing integrations_config record for service_name = meta, or invalid reservation response',
            source: 'D1_ATOMIC',
          };
        }

        return {
          success: true,
          reservationToken: token,
          reservedSlotMs: Math.round(row.reserved_slot_ms),
          source: 'D1_ATOMIC',
        };
      } catch (err: any) {
        return {
          success: false,
          error: `D1 Coordinator reservation error: ${err?.message || String(err)}`,
          source: 'D1_ATOMIC',
        };
      }
    }

    // Fallback for non-D1 test execution
    const allocated = Math.max(nowMs, store.memoryGlobalSlotMs || 0);
    store.memoryGlobalSlotMs = allocated + spacingMs;
    return {
      success: true,
      reservationToken: token,
      reservedSlotMs: allocated,
      source: 'IN_MEMORY_FALLBACK',
    };
  }

  /**
   * Atomically acquires the exclusive dispatch gate for an outbound Instagram request.
   *
   * Invariants:
   * 1. Single conditional SQL write with RETURNING.
   * 2. Guarantees actual outbound dispatch spacing >= spacingMs (default 2500ms)
   *    at the real mocked/live fetch() boundary, even when predecessor suffered
   *    network latency or timer jitter.
   * 3. Mutual exclusion: only 1 worker holds active_dispatch_token at a time.
   * 4. Crash recovery: active_dispatch_token expires automatically after ttlMs (15s).
   * 5. Fails closed on D1 errors or missing records.
   */
  static async tryAcquireDispatchGate(
    token: string,
    nowMs: number,
    spacingMs: number = 2500,
    ttlMs: number = 15000
  ): Promise<DispatchGateResult> {
    const d1 = getD1Database();

    if (d1) {
      try {
        const updateSql = [
          "UPDATE integrations_config",
          "SET config_data = json_set(",
          "  config_data,",
          "  '$.active_dispatch_token', ?1,",
          "  '$.active_dispatch_expires_at', ?2 + ?3,",
          "  '$.last_actual_dispatch_ms', ?2,",
          "  '$.next_allowed_dispatch_ms', ?2 + ?4,",
          "  '$.last_dispatch_at_iso', datetime('now')",
          "),",
          "updated_at = datetime('now')",
          "WHERE service_name = 'meta'",
          "  AND (",
          "    json_extract(config_data, '$.next_allowed_dispatch_ms') IS NULL",
          "    OR ?2 >= CAST(json_extract(config_data, '$.next_allowed_dispatch_ms') AS INTEGER)",
          "  )",
          "  AND (",
          "    json_extract(config_data, '$.active_dispatch_token') IS NULL",
          "    OR json_extract(config_data, '$.active_dispatch_token') = ?1",
          "    OR ?2 >= COALESCE(CAST(json_extract(config_data, '$.active_dispatch_expires_at') AS INTEGER), 0)",
          "  )",
          "RETURNING",
          "  CAST(json_extract(config_data, '$.last_actual_dispatch_ms') AS INTEGER) as actual_dispatch_ms,",
          "  CAST(json_extract(config_data, '$.next_allowed_dispatch_ms') AS INTEGER) as next_allowed_ms;"
        ].join('\n');

        const row = await d1
          .prepare(updateSql)
          .bind(token, nowMs, ttlMs, spacingMs)
          .first<{ actual_dispatch_ms: number; next_allowed_ms: number }>();

        if (row && typeof row.actual_dispatch_ms === 'number') {
          return {
            acquired: true,
            actualDispatchMs: Math.round(row.actual_dispatch_ms),
            nextAllowedMs: Math.round(row.next_allowed_ms),
            source: 'D1_ATOMIC',
          };
        }

        // If not acquired, inspect config_data to calculate precise wait time
        const inspectSql = "SELECT config_data FROM integrations_config WHERE service_name = 'meta';";
        const stateRow = await d1.prepare(inspectSql).first<{ config_data: string }>();

        if (!stateRow) {
          return {
            acquired: false,
            waitMs: spacingMs,
            error: 'MISSING_ROW',
            source: 'D1_ATOMIC',
          };
        }

        let parsed: any = {};
        try {
          parsed = JSON.parse(stateRow.config_data);
        } catch {
          return {
            acquired: false,
            waitMs: spacingMs,
            error: 'CORRUPT_CONFIG_JSON',
            source: 'D1_ATOMIC',
          };
        }

        const nextAllowed = Number(parsed.next_allowed_dispatch_ms || 0);
        const activeToken = parsed.active_dispatch_token;
        const activeExpires = Number(parsed.active_dispatch_expires_at || 0);

        let targetTime = nextAllowed;
        if (activeToken && activeExpires > nowMs) {
          targetTime = Math.max(nextAllowed, activeExpires);
        }

        const waitMs = Math.max(50, targetTime - nowMs);
        return {
          acquired: false,
          waitMs,
          nextAllowedMs: nextAllowed,
          source: 'D1_ATOMIC',
        };
      } catch (err: any) {
        return {
          acquired: false,
          error: "D1 Coordinator dispatch gate error: " + (err?.message || String(err)),
          source: 'D1_ATOMIC',
        };
      }
    }

    // Fallback for non-D1 test execution
    const gate = store.memoryDispatchGate || {
      activeToken: null,
      expiresAt: 0,
      lastActualMs: 0,
      nextAllowedMs: 0,
    };
    store.memoryDispatchGate = gate;

    const isTokenFree =
      !gate.activeToken ||
      gate.activeToken === token ||
      nowMs >= gate.expiresAt;

    const isSpacingSatisfied = !gate.nextAllowedMs || nowMs >= gate.nextAllowedMs;

    if (isTokenFree && isSpacingSatisfied) {
      gate.activeToken = token;
      gate.expiresAt = nowMs + ttlMs;
      gate.lastActualMs = nowMs;
      gate.nextAllowedMs = nowMs + spacingMs;
      return {
        acquired: true,
        actualDispatchMs: gate.lastActualMs,
        nextAllowedMs: gate.nextAllowedMs,
        source: 'IN_MEMORY_FALLBACK',
      };
    }

    const waitMs = Math.max(50, gate.nextAllowedMs - nowMs);
    return {
      acquired: false,
      waitMs,
      nextAllowedMs: gate.nextAllowedMs,
      source: 'IN_MEMORY_FALLBACK',
    };
  }

  /**
   * Releases the active dispatch token in Cloudflare D1 while preserving
   * next_allowed_dispatch_ms so subsequent dispatches respect the interval.
   */
  static async releaseDispatchGate(token: string): Promise<void> {
    const d1 = getD1Database();

    if (d1) {
      try {
        const sql = [
          "UPDATE integrations_config",
          "SET config_data = json_set(config_data, '$.active_dispatch_token', null),",
          "    updated_at = datetime('now')",
          "WHERE service_name = 'meta'",
          "  AND json_extract(config_data, '$.active_dispatch_token') = ?1;"
        ].join('\n');
        await d1.prepare(sql).bind(token).run();
      } catch {
        // Ignored; TTL provides guaranteed crash recovery
      }
      return;
    }

    if (store.memoryDispatchGate && store.memoryDispatchGate.activeToken === token) {
      store.memoryDispatchGate.activeToken = null;
    }
  }

  /**
   * Heartbeats/renews the active dispatch lock while a long-running outbound request
   * is in flight. Extends expires_at by ttlMs and pushes next_allowed forward.
   * Strictly fails if the token was lost, expired, or superseded.
   */
  static async renewDispatchGateLock(
    token: string,
    nowMs: number,
    ttlMs: number = 15000,
    spacingMs: number = 2500
  ): Promise<boolean> {
    const d1 = getD1Database();

    if (d1) {
      try {
        const sql = [
          "UPDATE integrations_config",
          "SET config_data = json_set(",
          "  config_data,",
          "  '$.active_dispatch_expires_at', ?2 + ?3,",
          "  '$.next_allowed_dispatch_ms', ?2 + ?4,",
          "  '$.last_heartbeat_at_iso', datetime('now')",
          "),",
          "updated_at = datetime('now')",
          "WHERE service_name = 'meta'",
          "  AND json_extract(config_data, '$.active_dispatch_token') = ?1",
          "  AND ?2 < COALESCE(CAST(json_extract(config_data, '$.active_dispatch_expires_at') AS INTEGER), 0);"
        ].join('\n');

        const result = await d1.prepare(sql).bind(token, nowMs, ttlMs, spacingMs).run();
        const changes = (result as any)?.meta?.changes ?? (result as any)?.changes ?? 0;
        return changes > 0;
      } catch {
        return false;
      }
    }

    if (store.memoryDispatchGate && store.memoryDispatchGate.activeToken === token) {
      if (nowMs < store.memoryDispatchGate.expiresAt) {
        store.memoryDispatchGate.expiresAt = nowMs + ttlMs;
        store.memoryDispatchGate.nextAllowedMs = nowMs + spacingMs;
        return true;
      }
    }
    return false;
  }

  /**
   * Fencing check: verifies whether token is currently the valid, unexpired holder
   * of the exclusive dispatch lock.
   */
  static async isDispatchGateHeld(token: string, nowMs: number): Promise<boolean> {
    const d1 = getD1Database();

    if (d1) {
      try {
        const row = await d1
          .prepare("SELECT config_data FROM integrations_config WHERE service_name = 'meta';")
          .first<{ config_data: string }>();

        if (!row || !row.config_data) return false;
        const config = JSON.parse(row.config_data);
        const activeToken = config.active_dispatch_token;
        const expiresAt = Number(config.active_dispatch_expires_at || 0);

        return activeToken === token && nowMs < expiresAt;
      } catch {
        return false;
      }
    }

    if (store.memoryDispatchGate && store.memoryDispatchGate.activeToken === token) {
      return nowMs < store.memoryDispatchGate.expiresAt;
    }
    return false;
  }

  static async saveGoogleServiceCredentials(
    creds: StoredGoogleServiceCredentials
  ): Promise<void> {
    const d1 = getD1Database();
    if (d1) {
      const now = new Date().toISOString();
      await d1
        .prepare(`
          INSERT INTO google_service_credentials (
            service, encrypted_access_token, encrypted_refresh_token,
            expires_at, email, channel_id, channel_title, scope, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(service) DO UPDATE SET
            encrypted_access_token = excluded.encrypted_access_token,
            encrypted_refresh_token = COALESCE(excluded.encrypted_refresh_token, google_service_credentials.encrypted_refresh_token),
            expires_at = excluded.expires_at,
            email = excluded.email,
            channel_id = COALESCE(excluded.channel_id, google_service_credentials.channel_id),
            channel_title = COALESCE(excluded.channel_title, google_service_credentials.channel_title),
            scope = COALESCE(excluded.scope, google_service_credentials.scope),
            updated_at = excluded.updated_at
        `)
        .bind(
          creds.service,
          creds.encryptedAccessToken,
          creds.encryptedRefreshToken || null,
          creds.expiresAt,
          creds.email,
          creds.channelId || null,
          creds.channelTitle || null,
          creds.scope || null,
          now
        )
        .run();

      if (creds.service === 'drive') {
        await d1
          .prepare(`
            INSERT INTO google_credentials (
              id, encrypted_access_token, encrypted_refresh_token,
              expires_at, email, channel_id, channel_title, updated_at
            ) VALUES ('default', ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
              encrypted_access_token = excluded.encrypted_access_token,
              encrypted_refresh_token = COALESCE(excluded.encrypted_refresh_token, google_credentials.encrypted_refresh_token),
              expires_at = excluded.expires_at,
              email = excluded.email,
              updated_at = excluded.updated_at
          `)
          .bind(
            creds.encryptedAccessToken,
            creds.encryptedRefreshToken || null,
            creds.expiresAt,
            creds.email,
            creds.channelId || null,
            creds.channelTitle || null,
            now
          )
          .run();

        const hasScope = hasRequiredDriveScope(creds.scope);
        await this.updateIntegration('google_drive', {
          connected: hasScope,
          email: creds.email,
          scope_missing: !hasScope,
          status: hasScope ? 'connected' : 'scope_missing',
        });
      } else if (creds.service === 'youtube') {
        const isConnected = Boolean(creds.channelId);
        await this.updateIntegration('youtube', {
          connected: isConnected,
          channel_title: creds.channelTitle || (isConnected ? 'Connected Channel' : 'No Channel Found'),
          channel_id: creds.channelId || 'None',
        });
      }
      return;
    }

    const existingMem = store.googleServiceCredentials.get(creds.service);
    store.googleServiceCredentials.set(creds.service, {
      ...creds,
      createdAt: creds.createdAt || existingMem?.createdAt || creds.updatedAt || new Date().toISOString(),
    });
    if (creds.service === 'drive') {
      const hasScope = hasRequiredDriveScope(creds.scope);
      store.integrations.google_drive.connected = hasScope;
      store.integrations.google_drive.email = creds.email;
      store.integrations.google_drive.scope_missing = !hasScope;
      store.integrations.google_drive.status = hasScope ? 'connected' : 'scope_missing';
      store.googleCredentials = {
        encryptedAccessToken: creds.encryptedAccessToken,
        encryptedRefreshToken: creds.encryptedRefreshToken,
        expiresAt: creds.expiresAt,
        email: creds.email,
        channelId: creds.channelId,
        channelTitle: creds.channelTitle,
        updatedAt: creds.updatedAt || new Date().toISOString(),
      };
    } else if (creds.service === 'youtube') {
      const isConnected = Boolean(creds.channelId);
      store.integrations.youtube.connected = isConnected;
      store.integrations.youtube.channel_title =
        creds.channelTitle || (isConnected ? 'Connected Channel' : 'No Channel Found');
      store.integrations.youtube.channel_id = creds.channelId || 'None';
    }
  }

  /**
   * Retrieves AES-256-GCM encrypted Google service credentials for 'drive' or 'youtube'.
   */
  static async getGoogleServiceCredentials(
    service: GoogleOAuthService
  ): Promise<StoredGoogleServiceCredentials | null> {
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM google_service_credentials WHERE service = ?')
        .bind(service)
        .first<any>();
      if (r) {
        return {
          service: r.service as GoogleOAuthService,
          encryptedAccessToken: r.encrypted_access_token,
          encryptedRefreshToken: r.encrypted_refresh_token || undefined,
          expiresAt: Number(r.expires_at),
          email: r.email,
          channelId: r.channel_id || undefined,
          channelTitle: r.channel_title || undefined,
          scope: r.scope || undefined,
          createdAt: r.created_at,
          updatedAt: r.updated_at,
        };
      }
      return null;
    }

    return store.googleServiceCredentials.get(service) || null;
  }

  /**
   * Returns the latest interactive OAuth callback grant timestamps (where a refresh token
   * was issued) for 'drive' and 'youtube' by reading SETTINGS_UPDATED activity logs.
   * Background access-token refreshes do not reset this timestamp, preserving accurate
   * Google OAuth Testing-mode 7-day renewal tracking without adding D1 migrations.
   */
  static async getLatestOAuthGrantTimestamps(): Promise<Record<'drive' | 'youtube', string | null>> {
    const result: Record<'drive' | 'youtube', string | null> = {
      drive: null,
      youtube: null,
    };

    const considerRow = (detailsRaw: unknown, createdAt: unknown) => {
      if (typeof createdAt !== 'string' || !createdAt) return;
      let parsed: Record<string, unknown> | null = null;
      if (typeof detailsRaw === 'string') {
        try {
          parsed = JSON.parse(detailsRaw) as Record<string, unknown>;
        } catch {
          return;
        }
      } else if (detailsRaw && typeof detailsRaw === 'object') {
        parsed = detailsRaw as Record<string, unknown>;
      }
      if (!parsed || parsed.hasRefreshToken !== true) return;
      const service = parsed.service;
      if (service !== 'drive' && service !== 'youtube') return;
      if (!result[service]) {
        result[service] = createdAt;
      }
    };

    const d1 = getD1Database();
    if (d1) {
      try {
        const res = await d1
          .prepare(
            `SELECT details, message, created_at FROM activity_logs
             WHERE event_type = 'SETTINGS_UPDATED'
               AND (details LIKE '%hasRefreshToken%' OR message LIKE 'Google Drive account%authorized%' OR message LIKE 'Google YouTube account%authorized%')
             ORDER BY created_at DESC LIMIT 200`
          )
          .all<{ details: string | null; message: string | null; created_at: string }>();
        for (const row of res.results || []) {
          considerRow(row.details, row.created_at);
          if (!row.details) {
            if (!result.drive && row.message?.startsWith('Google Drive account')) {
              result.drive = row.created_at;
            }
            if (!result.youtube && row.message?.startsWith('Google YouTube account')) {
              result.youtube = row.created_at;
            }
          }
          if (result.drive && result.youtube) break;
        }
      } catch {
        // Ignore read failure and allow callers to fall back safely
      }
      return result;
    }

    for (const log of store.activityLogs) {
      if (log.event_type !== 'SETTINGS_UPDATED') continue;
      considerRow(log.details, log.created_at);
      if (result.drive && result.youtube) break;
    }
    return result;
  }

  static async getLatestOAuthMonitorStatus(): Promise<{
    checkedAt: string;
    ok: boolean;
    error?: string | null;
  } | null> {
    const d1 = getD1Database();
    if (d1) {
      try {
        const row = await d1
          .prepare(
            `SELECT event_type, message, details, created_at FROM activity_logs
             WHERE event_type IN ('OAUTH_MONITOR_CHECK', 'OAUTH_MONITOR_FAILED')
             ORDER BY created_at DESC LIMIT 1`
          )
          .first<{ event_type: string; message: string; details: string | null; created_at: string }>();
        if (!row) return null;
        return {
          checkedAt: row.created_at,
          ok: row.event_type === 'OAUTH_MONITOR_CHECK',
          error: row.event_type === 'OAUTH_MONITOR_FAILED' ? row.message : null,
        };
      } catch {
        return null;
      }
    }
    const latest = store.activityLogs.find(
      (l) => l.event_type === 'OAUTH_MONITOR_CHECK' || l.event_type === 'OAUTH_MONITOR_FAILED'
    );
    if (!latest) return null;
    return {
      checkedAt: latest.created_at,
      ok: latest.event_type === 'OAUTH_MONITOR_CHECK',
      error: latest.event_type === 'OAUTH_MONITOR_FAILED' ? latest.message : null,
    };
  }

  static async hasLoggedOAuthWarning(
    service: GoogleOAuthService,
    warningStage: string,
    grantIso: string | null
  ): Promise<boolean> {
    const d1 = getD1Database();
    const keyTag = `${service}:${warningStage}:${grantIso || 'unknown'}`;
    if (d1) {
      try {
        const row = await d1
          .prepare(
            `SELECT id FROM activity_logs
             WHERE event_type = 'OAUTH_RENEWAL_WARNING' AND details LIKE ?
             ORDER BY created_at DESC LIMIT 1`
          )
          .bind(`%${keyTag}%`)
          .first<{ id: string }>();
        return Boolean(row);
      } catch {
        return false;
      }
    }
    return store.activityLogs.some((l) => {
      if (l.event_type !== 'OAUTH_RENEWAL_WARNING') return false;
      const detailsStr = typeof l.details === 'string' ? l.details : JSON.stringify(l.details || '');
      return detailsStr.includes(keyTag);
    });
  }

  /**
   * Clears stored credentials and connection status for a specific Google service.
   */
  static async clearGoogleServiceCredentials(service: GoogleOAuthService): Promise<void> {
    const d1 = getD1Database();
    if (d1) {
      await d1.prepare('DELETE FROM google_service_credentials WHERE service = ?').bind(service).run();
      const remaining = await d1.prepare('SELECT COUNT(*) as count FROM google_service_credentials').first<{ count: number }>();
      if (!remaining || remaining.count === 0) {
        await d1.prepare("DELETE FROM google_credentials WHERE id = 'default'").run();
      }
      if (service === 'drive') {
        await this.updateIntegration('google_drive', {
          connected: false,
          email: 'Not connected',
          scope_missing: false,
          status: 'disconnected',
        });
      } else {
        await this.updateIntegration('youtube', {
          connected: false,
          channel_title: 'Not connected',
          channel_id: 'None',
        });
      }
      return;
    }

    store.googleServiceCredentials.delete(service);
    if (store.googleServiceCredentials.size === 0) {
      store.googleCredentials = null;
    }
    if (service === 'drive') {
      store.integrations.google_drive.connected = false;
      store.integrations.google_drive.email = 'Not connected';
      store.integrations.google_drive.scope_missing = false;
      store.integrations.google_drive.status = 'disconnected';
    } else {
      store.integrations.youtube.connected = false;
      store.integrations.youtube.channel_title = 'Not connected';
      store.integrations.youtube.channel_id = 'None';
    }
  }

  /**
   * Persists AES-256-GCM encrypted Google credentials in legacy google_credentials table
   * for backward compatibility with existing tests and single-record callers.
   */
  static async saveGoogleCredentials(creds: StoredGoogleCredentials): Promise<void> {
    const d1 = getD1Database();
    if (d1) {
      const now = new Date().toISOString();
      await d1
        .prepare(`
          INSERT INTO google_credentials (
            id, encrypted_access_token, encrypted_refresh_token,
            expires_at, email, channel_id, channel_title, updated_at
          ) VALUES ('default', ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(id) DO UPDATE SET
            encrypted_access_token = excluded.encrypted_access_token,
            encrypted_refresh_token = COALESCE(excluded.encrypted_refresh_token, google_credentials.encrypted_refresh_token),
            expires_at = excluded.expires_at,
            email = excluded.email,
            channel_id = COALESCE(excluded.channel_id, google_credentials.channel_id),
            channel_title = COALESCE(excluded.channel_title, google_credentials.channel_title),
            updated_at = excluded.updated_at
        `)
        .bind(
          creds.encryptedAccessToken,
          creds.encryptedRefreshToken || null,
          creds.expiresAt,
          creds.email,
          creds.channelId || null,
          creds.channelTitle || null,
          now
        )
        .run();

      await this.saveGoogleServiceCredentials({
        service: 'drive',
        encryptedAccessToken: creds.encryptedAccessToken,
        encryptedRefreshToken: creds.encryptedRefreshToken,
        expiresAt: creds.expiresAt,
        email: creds.email,
        channelId: creds.channelId,
        channelTitle: creds.channelTitle,
        scope: REQUIRED_DRIVE_SCOPE,
        updatedAt: now,
      });

      await this.saveGoogleServiceCredentials({
        service: 'youtube',
        encryptedAccessToken: creds.encryptedAccessToken,
        encryptedRefreshToken: creds.encryptedRefreshToken,
        expiresAt: creds.expiresAt,
        email: creds.email,
        channelId: creds.channelId || 'legacy-channel-id',
        channelTitle: creds.channelTitle || 'Connected Channel',
        updatedAt: now,
      });

      await this.updateIntegration('google_drive', {
        connected: true,
        email: creds.email,
      } as any);

      await this.updateIntegration('youtube', {
        connected: true,
        channel_title: creds.channelTitle || 'Connected Channel',
        channel_id: creds.channelId || 'legacy-channel-id',
      } as any);
      return;
    }

    store.googleCredentials = creds;
    const now = new Date().toISOString();
    store.googleServiceCredentials.set('drive', {
      service: 'drive',
      encryptedAccessToken: creds.encryptedAccessToken,
      encryptedRefreshToken: creds.encryptedRefreshToken,
      expiresAt: creds.expiresAt,
      email: creds.email,
      channelId: creds.channelId,
      channelTitle: creds.channelTitle,
      scope: REQUIRED_DRIVE_SCOPE,
      updatedAt: now,
    });
    store.googleServiceCredentials.set('youtube', {
      service: 'youtube',
      encryptedAccessToken: creds.encryptedAccessToken,
      encryptedRefreshToken: creds.encryptedRefreshToken,
      expiresAt: creds.expiresAt,
      email: creds.email,
      channelId: creds.channelId || 'legacy-channel-id',
      channelTitle: creds.channelTitle || 'Connected Channel',
      updatedAt: now,
    });

    store.integrations.google_drive.connected = true;
    store.integrations.google_drive.email = creds.email;
    store.integrations.youtube.connected = true;
    store.integrations.youtube.channel_title = creds.channelTitle || 'Connected Channel';
    store.integrations.youtube.channel_id = creds.channelId || 'legacy-channel-id';
  }

  /**
   * Retrieves AES-256-GCM encrypted Google credentials from legacy table.
   */
  static async getGoogleCredentials(): Promise<StoredGoogleCredentials | null> {
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM google_credentials WHERE id = \'default\'')
        .first<any>();
      if (!r) return null;
      return {
        encryptedAccessToken: r.encrypted_access_token,
        encryptedRefreshToken: r.encrypted_refresh_token || undefined,
        expiresAt: Number(r.expires_at),
        email: r.email,
        channelId: r.channel_id || undefined,
        channelTitle: r.channel_title || undefined,
        updatedAt: r.updated_at,
      };
    }

    return store.googleCredentials;
  }

  static async clearGoogleCredentials(): Promise<void> {
    const d1 = getD1Database();
    if (d1) {
      await d1.prepare('DELETE FROM google_credentials WHERE id = \'default\'').run();
      await d1.prepare('DELETE FROM google_service_credentials').run();
      await this.updateIntegration('google_drive', {
        connected: false,
        email: 'Not connected',
      } as any);
      await this.updateIntegration('youtube', {
        connected: false,
        channel_title: 'Not connected',
        channel_id: 'None',
      } as any);
      return;
    }

    store.googleCredentials = null;
    store.googleServiceCredentials.clear();
    store.integrations.google_drive.connected = false;
    store.integrations.google_drive.email = 'Not connected';
    store.integrations.youtube.connected = false;
    store.integrations.youtube.channel_title = 'Not connected';
    store.integrations.youtube.channel_id = 'None';
  }

  // ==========================================
  // Ephemeral OAuth State & CSRF Token Defense
  // ==========================================

  /**
   * Persists OAuth CSRF state token with an expiration timestamp and provider tag.
   */
  static async saveOAuthState(
    state: string,
    redirectUri: string,
    expiresInMs = 600000,
    provider: string = 'google'
  ): Promise<void> {
    const now = new Date().toISOString();
    const expiresAt = Date.now() + expiresInMs;

    const d1 = getD1Database();
    if (d1) {
      // Purge expired tokens first
      await d1.prepare('DELETE FROM oauth_states WHERE expires_at < ?').bind(Date.now()).run();

      await d1
        .prepare(`
          INSERT INTO oauth_states (state, provider, redirect_uri, created_at, expires_at)
          VALUES (?, ?, ?, ?, ?)
        `)
        .bind(state, provider, redirectUri, now, expiresAt)
        .run();
      return;
    }

    store.oauthStates.set(state, {
      state,
      provider,
      redirect_uri: redirectUri,
      created_at: now,
      expires_at: expiresAt,
    });
  }

  /**
   * Atomically fetches and consumes an OAuth CSRF state record (single-use replay defense).
   */
  static async consumeOAuthStateRecord(
    state: string
  ): Promise<{ valid: boolean; provider: string; redirectUri: string } | null> {
    const d1 = getD1Database();
    if (d1) {
      const now = Date.now();
      const r = await d1
        .prepare('SELECT state, provider, redirect_uri FROM oauth_states WHERE state = ? AND expires_at > ?')
        .bind(state, now)
        .first<{ state: string; provider: string; redirect_uri: string }>();

      if (!r) return null;

      // Atomically consume (single-use token)
      await d1.prepare('DELETE FROM oauth_states WHERE state = ?').bind(state).run();
      return {
        valid: true,
        provider: r.provider || 'google',
        redirectUri: r.redirect_uri,
      };
    }

    const record = store.oauthStates.get(state);
    if (!record) return null;
    if (Date.now() > record.expires_at) {
      store.oauthStates.delete(state);
      return null;
    }
    store.oauthStates.delete(state);
    return {
      valid: true,
      provider: record.provider || 'google',
      redirectUri: record.redirect_uri,
    };
  }

  /**
   * Validates and atomically consumes an OAuth CSRF state token (prevents replay attacks).
   */
  static async validateAndConsumeOAuthState(state: string): Promise<boolean> {
    const record = await this.consumeOAuthStateRecord(state);
    return Boolean(record?.valid);
  }

  // ==========================================
  // Execution Readiness & Dashboard Aggregations
  // ==========================================

  private static getUtcDayStartIso(): string {
    return `${new Date().toISOString().slice(0, 10)}T00:00:00.000Z`;
  }

  static async getTodayCompletedUploadsCount(): Promise<number> {
    const todayStart = this.getUtcDayStartIso();
    const d1 = getD1Database();
    if (d1) {
      const row = await d1
        .prepare(
          `SELECT COUNT(*) as cnt FROM upload_jobs WHERE status = 'COMPLETED' AND COALESCE(completed_at, updated_at, created_at) >= ?`
        )
        .bind(todayStart)
        .first<{ cnt: number }>();
      return Number(row?.cnt || 0);
    }

    return store.uploadJobs.filter((j) => {
      if (j.status !== 'COMPLETED') return false;
      const ts = j.completed_at || j.updated_at || j.created_at;
      return Boolean(ts && ts >= todayStart);
    }).length;
  }

  static async evaluateExecutionReadiness(): Promise<ExecutionReadiness> {
    const [
      profiles,
      activeProfile,
      automation,
      integrations,
      driveCreds,
      youtubeCreds,
      legacyCreds,
      dailyUploadsUsed,
      driveReserve,
    ] = await Promise.all([
      this.getMonitoredProfiles(),
      this.getActiveMonitoredProfile(),
      this.getAutomationSettings(),
      this.getIntegrations(),
      this.getGoogleServiceCredentials('drive'),
      this.getGoogleServiceCredentials('youtube'),
      this.getGoogleCredentials(),
      this.getTodayCompletedUploadsCount(),
      this.getDriveReserveSummary().catch(() => undefined),
    ]);

    const hasSeparateCreds = Boolean(driveCreds || youtubeCreds);
    const driveHasScope = driveCreds ? hasRequiredDriveScope(driveCreds.scope) : false;
    const driveTokensAvailable = Boolean(
      (driveCreds && driveHasScope) ||
      (!hasSeparateCreds && legacyCreds) ||
      process.env.GOOGLE_ACCESS_TOKEN
    );
    const youtubeTokensAvailable = Boolean(
      (youtubeCreds && youtubeCreds.channelId) ||
      (!hasSeparateCreds && legacyCreds && legacyCreds.channelTitle) ||
      process.env.GOOGLE_ACCESS_TOKEN
    );
    const googleTokensAvailable = Boolean(driveTokensAvailable && youtubeTokensAvailable);

    const googleDriveConnected = Boolean(
      integrations.google_drive.connected && driveTokensAvailable
    );
    const youtubeConnected = Boolean(
      integrations.youtube.connected && youtubeTokensAvailable
    );

    const activeProfileConfigured = Boolean(
      activeProfile && activeProfile.status !== 'PAUSED'
    );
    const hasRunnableProfiles = profiles.some((p) => p.status !== 'PAUSED');

    const blockingReasons: string[] = [];

    if (!activeProfile) {
      blockingReasons.push('No monitored Instagram profile is configured.');
    } else if (!activeProfileConfigured && !hasRunnableProfiles) {
      blockingReasons.push('All monitored Instagram profiles are paused.');
    } else if (!activeProfileConfigured) {
      blockingReasons.push(`Active profile @${activeProfile.username} is paused.`);
    }

    const isPassive = process.env.PASSIVE_STAGING_MODE === 'true';
    if (!isPassive) {
      if (
        !Number.isInteger(automation.polling_interval_minutes) ||
        automation.polling_interval_minutes < 1 ||
        automation.polling_interval_minutes > 1440
      ) {
        blockingReasons.push('Polling interval must be configured between 1 and 1440 minutes.');
      }
    }

    const schedule = await this.getPublishingScheduleSettings();
    const effectiveDailyLimit = getEffectiveDailyLimitFromSettings(schedule, automation);

    if (effectiveDailyLimit < 1) {
      blockingReasons.push('Daily YouTube upload cap must be at least 1.');
    }

    if (!['private', 'unlisted', 'public'].includes(automation.default_visibility)) {
      blockingReasons.push('Default YouTube visibility configuration is invalid.');
    }

    if (!automation.drive_folder_name || !automation.drive_folder_name.trim()) {
      blockingReasons.push('Google Drive target folder name is not configured.');
    }

    if (!googleDriveConnected) {
      if (driveCreds && !driveHasScope) {
        blockingReasons.push(
          'Google Drive permission (drive.file) not granted. Re-authorize Google Drive in Settings.'
        );
      } else {
        blockingReasons.push('Google Drive OAuth integration is not connected in Settings.');
      }
    }

    if (!youtubeConnected) {
      blockingReasons.push('YouTube channel OAuth integration is not connected in Settings.');
    }

    if (
      driveReserve?.apifyExhausted &&
      driveReserve.unpublishedDriveCount <= 0
    ) {
      blockingReasons.push(
        'Apify Exhausted • Drive Reserve Empty (0 unpublished videos remaining).'
      );
    }

    const integrationsReady = blockingReasons.length === 0;
    const dailyQuotaReached = effectiveDailyLimit >= 1 && dailyUploadsUsed >= effectiveDailyLimit;

    if (dailyQuotaReached) {
      blockingReasons.push(
        `Daily upload limit reached (${dailyUploadsUsed}/${effectiveDailyLimit} today).`
      );
    }

    return {
      ready_for_live_upload: blockingReasons.length === 0,
      integrations_ready: integrationsReady,
      daily_quota_reached: dailyQuotaReached,
      google_drive_connected: googleDriveConnected,
      youtube_connected: youtubeConnected,
      google_oauth_tokens_available: googleTokensAvailable,
      active_profile_configured: activeProfileConfigured,
      automation_enabled: automation.is_enabled,
      daily_uploads_used: dailyUploadsUsed,
      daily_upload_limit: effectiveDailyLimit,
      drive_reserve: driveReserve,
      blocking_reasons: blockingReasons,
    };
  }

  static async getDashboardMetrics(): Promise<DashboardMetrics> {
    const [profiles, automation, recentActivity, readiness] = await Promise.all([
      this.getMonitoredProfiles(),
      this.getAutomationSettings(),
      this.getActivityLogs(8),
      this.evaluateExecutionReadiness(),
    ]);

    const activeProfile = profiles.find((p) => p.is_active_source) || profiles[0] || null;
    const todayStart = this.getUtcDayStartIso();
    const d1 = getD1Database();

    let totalReelsDetected = 0;
    let reelsDetectedToday = 0;
    let totalVideosUploaded = 0;
    let failedUploads = 0;
    let inProgressUploads = 0;
    let archivedDriveCount = 0;
    let metadataGeneratedCount = 0;
    let youtubeProcessingCount = 0;
    let autoRecoveredCount = 0;
    let requiringAuthCount = 0;
    let permanentlyFailedCount = 0;

    if (d1) {
      let stats: any = null;
      try {
        stats = await d1
          .prepare(`
            SELECT
              COUNT(*) as total_jobs,
              SUM(CASE WHEN COALESCE(detected_at, created_at) >= ? THEN 1 ELSE 0 END) as today_jobs,
              COUNT(DISTINCT CASE WHEN status = 'COMPLETED' AND youtube_video_id IS NOT NULL AND TRIM(youtube_video_id) != '' THEN youtube_video_id END) as completed_jobs,
              SUM(CASE WHEN status IN ('FAILED', 'PERMANENTLY_FAILED') THEN 1 ELSE 0 END) as failed_jobs,
              SUM(CASE WHEN status NOT IN ('COMPLETED', 'FAILED', 'PERMANENTLY_FAILED', 'WAITING_FOR_AUTHORIZATION') THEN 1 ELSE 0 END) as in_progress_jobs,
              SUM(CASE WHEN drive_file_id IS NOT NULL AND TRIM(drive_file_id) != '' THEN 1 ELSE 0 END) as drive_archived_jobs,
              SUM(CASE WHEN ai_generation_status = 'COMPLETED' OR (ai_youtube_title IS NOT NULL AND TRIM(ai_youtube_title) != '') THEN 1 ELSE 0 END) as metadata_generated_jobs,
              SUM(CASE WHEN status IN ('YOUTUBE_PROCESSING', 'VERIFYING_YOUTUBE_PUBLICATION', 'VERIFYING_UPLOAD') THEN 1 ELSE 0 END) as yt_processing_jobs,
              SUM(CASE WHEN COALESCE(auto_recovered, 0) = 1 THEN 1 ELSE 0 END) as auto_recovered_jobs,
              SUM(CASE WHEN status = 'WAITING_FOR_AUTHORIZATION' THEN 1 ELSE 0 END) as requiring_auth_jobs
            FROM upload_jobs
          `)
          .bind(todayStart)
          .first<any>();
      } catch {
        stats = await d1
          .prepare(`
            SELECT
              COUNT(*) as total_jobs,
              SUM(CASE WHEN COALESCE(detected_at, created_at) >= ? THEN 1 ELSE 0 END) as today_jobs,
              COUNT(DISTINCT CASE WHEN status = 'COMPLETED' AND youtube_video_id IS NOT NULL AND TRIM(youtube_video_id) != '' THEN youtube_video_id END) as completed_jobs,
              SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed_jobs,
              SUM(CASE WHEN status NOT IN ('COMPLETED', 'FAILED') THEN 1 ELSE 0 END) as in_progress_jobs,
              SUM(CASE WHEN drive_file_id IS NOT NULL AND TRIM(drive_file_id) != '' THEN 1 ELSE 0 END) as drive_archived_jobs,
              SUM(CASE WHEN ai_generation_status = 'COMPLETED' OR (ai_youtube_title IS NOT NULL AND TRIM(ai_youtube_title) != '') THEN 1 ELSE 0 END) as metadata_generated_jobs,
              SUM(CASE WHEN status IN ('VERIFYING_YOUTUBE_PUBLICATION', 'VERIFYING_UPLOAD') THEN 1 ELSE 0 END) as yt_processing_jobs,
              0 as auto_recovered_jobs,
              SUM(CASE WHEN status = 'WAITING_FOR_AUTHORIZATION' THEN 1 ELSE 0 END) as requiring_auth_jobs
            FROM upload_jobs
          `)
          .bind(todayStart)
          .first<any>();
      }

      totalReelsDetected = Number(stats?.total_jobs || 0);
      reelsDetectedToday = Math.min(totalReelsDetected, Number(stats?.today_jobs || 0));
      totalVideosUploaded = Number(stats?.completed_jobs || 0);
      failedUploads = Number(stats?.failed_jobs || 0);
      permanentlyFailedCount = failedUploads;
      inProgressUploads = Number(stats?.in_progress_jobs || 0);
      archivedDriveCount = Number(stats?.drive_archived_jobs || 0);
      metadataGeneratedCount = Number(stats?.metadata_generated_jobs || 0);
      youtubeProcessingCount = Number(stats?.yt_processing_jobs || 0);
      autoRecoveredCount = Number(stats?.auto_recovered_jobs || 0);
      requiringAuthCount = Number(stats?.requiring_auth_jobs || 0);
    } else {
      const jobs = store.uploadJobs;
      totalReelsDetected = jobs.length;
      reelsDetectedToday = Math.min(
        totalReelsDetected,
        jobs.filter((j) => {
          const ts = j.detected_at || j.created_at;
          return Boolean(ts && ts >= todayStart);
        }).length
      );
      const publishedVideoIds = new Set(
        jobs
          .filter((j) => j.status === 'COMPLETED' && typeof j.youtube_video_id === 'string' && j.youtube_video_id.trim().length > 0)
          .map((j) => j.youtube_video_id!.trim())
      );
      totalVideosUploaded = publishedVideoIds.size;
      failedUploads = jobs.filter((j) => j.status === 'FAILED' || j.status === 'PERMANENTLY_FAILED').length;
      permanentlyFailedCount = failedUploads;
      inProgressUploads = jobs.filter(
        (j) =>
          j.status !== 'COMPLETED' &&
          j.status !== 'FAILED' &&
          j.status !== 'PERMANENTLY_FAILED' &&
          j.status !== 'WAITING_FOR_AUTHORIZATION'
      ).length;
      archivedDriveCount = jobs.filter(
        (j) => typeof j.drive_file_id === 'string' && j.drive_file_id.trim().length > 0
      ).length;
      metadataGeneratedCount = jobs.filter(
        (j) =>
          j.ai_generation_status === 'COMPLETED' ||
          (typeof j.ai_youtube_title === 'string' && j.ai_youtube_title.trim().length > 0)
      ).length;
      youtubeProcessingCount = jobs.filter(
        (j) =>
          j.status === 'YOUTUBE_PROCESSING' ||
          j.status === 'VERIFYING_YOUTUBE_PUBLICATION' ||
          j.status === 'VERIFYING_UPLOAD'
      ).length;
      autoRecoveredCount = jobs.filter((j) => Boolean(j.auto_recovered)).length;
      requiringAuthCount = jobs.filter(
        (j) => j.status === 'WAITING_FOR_AUTHORIZATION'
      ).length;
    }

    const terminalTotal = totalVideosUploaded + failedUploads;
    const successRate =
      terminalTotal > 0 ? Math.round((totalVideosUploaded / terminalTotal) * 100) : null;

    const activeLegacyAccount = activeProfile
      ? await this.getAccountById(activeProfile.id)
      : null;
    if (activeLegacyAccount) {
      activeLegacyAccount.last_synced_at = this.pickLatestIsoTimestamp(
        activeLegacyAccount.last_synced_at,
        automation.last_successful_check,
        activeProfile?.last_successful_check_at,
        activeProfile?.last_attempted_check_at
      );
    }

    const activeProfilesCount = profiles.filter((p) => p.status === 'ACTIVE').length;
    const driveConnected = readiness.google_drive_connected;

    return {
      total_profiles: profiles.length,
      active_profiles_count: activeProfilesCount,
      active_profile: activeProfile,
      total_accounts: profiles.length,
      active_accounts_count: activeProfilesCount,
      active_account: activeLegacyAccount,
      total_reels_detected: totalReelsDetected,
      reels_detected_today: reelsDetectedToday,
      total_videos_uploaded: totalVideosUploaded,
      failed_uploads: failedUploads,
      in_progress_uploads: inProgressUploads,
      success_rate: successRate,
      pipeline_metrics: {
        reels_submitted: totalReelsDetected,
        archived_in_drive: archivedDriveCount,
        metadata_generated: metadataGeneratedCount,
        uploads_in_progress: inProgressUploads,
        youtube_processing: youtubeProcessingCount,
        shorts_completed: totalVideosUploaded,
        auto_recovered_failures: autoRecoveredCount,
        requiring_authorization: requiringAuthCount,
        permanently_failed: permanentlyFailedCount,
      },
      generated_at: new Date().toISOString(),
      data_source: d1 ? 'cloudflare_d1' : 'local_memory',
      is_production: process.env.NODE_ENV === 'production',
      readiness,
      drive_reserve: readiness.drive_reserve,
      storage: {
        connected: driveConnected,
        available: false,
        used_bytes: null,
        total_bytes: null,
        used_formatted: 'N/A',
        total_formatted: 'N/A',
        percentage: null,
        reels_stored: driveConnected ? archivedDriveCount : null,
        folder_name: automation.drive_folder_name,
        source: 'unavailable',
        note: driveConnected
          ? 'Google Drive quota lookup unavailable.'
          : 'Google Drive not connected. Connect Google OAuth in Settings.',
      },
      automation,
      last_apify_poll_at:
        activeProfile?.last_successful_check_at ||
        activeProfile?.last_attempted_check_at ||
        null,
      recent_activity: recentActivity,
    };
  }

  // ==========================================
  // Standing Operator Content-Rights Declaration (Phase 11.0)
  // ==========================================

  static async getRightsDeclaration(): Promise<OperatorRightsDeclaration | null> {
    const d1 = getD1Database();
    if (d1) {
      try {
        const row = await d1
          .prepare(
            'SELECT * FROM operator_rights_declarations ORDER BY updated_at DESC LIMIT 1'
          )
          .first<Record<string, unknown>>();
        if (!row) return null;
        return {
          id: String(row.id),
          operator_identity: String(row.operator_identity),
          policy_version: String(row.policy_version || '1.0.0'),
          status: row.status === 'REVOKED' ? 'REVOKED' : 'ACTIVE',
          declaration_text: String(row.declaration_text || ''),
          declared_at: String(row.declared_at),
          revoked_at: row.revoked_at ? String(row.revoked_at) : null,
          updated_at: String(row.updated_at),
        };
      } catch {
        return null;
      }
    }

    return store.rightsDeclaration;
  }

  /**
   * @deprecated Legacy standing declaration status reader (display/telemetry only).
   * Standing declarations MUST NEVER authorize or bypass per-Reel rights checks.
   */
  static async hasActiveRightsDeclaration(): Promise<boolean> {
    const decl = await this.getRightsDeclaration();
    return Boolean(decl && decl.status === 'ACTIVE');
  }

  static async saveRightsDeclaration(input: {
    operatorIdentity: string;
    policyVersion?: string;
    declarationText?: string;
    status?: 'ACTIVE' | 'REVOKED';
  }): Promise<OperatorRightsDeclaration> {
    const now = new Date().toISOString();
    const status = input.status || 'ACTIVE';
    const policyVersion = input.policyVersion || '1.0.0';
    const declarationText =
      input.declarationText ||
      'Operator standing declaration: every Reel submitted to this AutoShorts workflow is content owned by the operator or authorized with explicit creator permission to download, archive, and publicly republish.';

    const existing = await this.getRightsDeclaration();
    const record: OperatorRightsDeclaration = {
      id: existing?.id || 'default-operator-rights',
      operator_identity: input.operatorIdentity.trim() || 'operator',
      policy_version: policyVersion,
      status,
      declaration_text: declarationText,
      declared_at: status === 'ACTIVE' ? now : existing?.declared_at || now,
      revoked_at: status === 'REVOKED' ? now : null,
      updated_at: now,
    };

    const d1 = getD1Database();
    if (d1) {
      await d1
        .prepare(`
          INSERT INTO operator_rights_declarations (
            id, operator_identity, policy_version, status, declaration_text,
            declared_at, revoked_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(id) DO UPDATE SET
            operator_identity = excluded.operator_identity,
            policy_version = excluded.policy_version,
            status = excluded.status,
            declaration_text = excluded.declaration_text,
            declared_at = excluded.declared_at,
            revoked_at = excluded.revoked_at,
            updated_at = excluded.updated_at
        `)
        .bind(
          record.id,
          record.operator_identity,
          record.policy_version,
          record.status,
          record.declaration_text,
          record.declared_at,
          record.revoked_at,
          record.updated_at
        )
        .run();
    } else {
      store.rightsDeclaration = record;
    }

    await this.logActivity(
      'SETTINGS_UPDATED',
      `Standing content-rights declaration ${status === 'ACTIVE' ? 'activated' : 'revoked'} by ${record.operator_identity} (policy v${record.policy_version})`,
      undefined,
      {
        declarationId: record.id,
        operatorIdentity: record.operator_identity,
        policyVersion: record.policy_version,
        status: record.status,
        declaredAt: record.declared_at,
        revokedAt: record.revoked_at,
      }
    );

    return record;
  }

  // =========================================================================
  // Bulk Reel URL Submission and Sequential Processing Queue Methods
  // =========================================================================

  private static mapRowToBulkBatch(r: any): BulkBatch {
    return {
      id: r.id,
      name: r.name || null,
      total_count: Number(r.total_count || 0),
      valid_count: Number(r.valid_count || 0),
      invalid_count: Number(r.invalid_count || 0),
      pending_count: Number(r.pending_count || 0),
      processing_count: Number(r.processing_count || 0),
      completed_count: Number(r.completed_count || 0),
      failed_count: Number(r.failed_count || 0),
      skipped_count: Number(r.skipped_count || 0),
      status: r.status as BulkBatchStatus,
      is_paused: Boolean(r.is_paused),
      created_at: r.created_at,
      updated_at: r.updated_at,
    };
  }

  private static mapRowToBulkQueueItem(r: any): BulkQueueItem {
    return {
      id: r.id,
      batch_id: r.batch_id,
      position: Number(r.position),
      original_url: r.original_url,
      shortcode: r.shortcode,
      job_id: r.job_id || null,
      status: r.status as BulkQueueItemStatus,
      lease_token: r.lease_token || null,
      lease_expires_at: r.lease_expires_at ? Number(r.lease_expires_at) : null,
      attempts: Number(r.attempts || 0),
      max_attempts: Number(r.max_attempts || 3),
      rights_confirmed: Boolean(r.rights_confirmed),
      rights_status:
        (r.rights_status as PerReelRightsStatus) ||
        (r.rights_confirmed ? 'RIGHTS_CONFIRMED' : 'PENDING_RIGHTS_REVIEW'),
      rights_decided_at: r.rights_decided_at || null,
      rights_operator_identity: r.rights_operator_identity || null,
      rights_evidence: r.rights_evidence || null,
      error_details: r.error_details || null,
      result_summary: r.result_summary || null,
      started_at: r.started_at || null,
      completed_at: r.completed_at || null,
      created_at: r.created_at,
      updated_at: r.updated_at,
    };
  }

  static async createBulkBatch(data: {
    id?: string;
    name?: string;
    totalCount: number;
    validCount: number;
    invalidCount: number;
  }): Promise<BulkBatch> {
    const id = data.id || crypto.randomUUID();
    const now = new Date().toISOString();
    const batch: BulkBatch = {
      id,
      name: data.name || `Batch ${new Date().toLocaleString()}`,
      total_count: data.totalCount,
      valid_count: data.validCount,
      invalid_count: data.invalidCount,
      pending_count: data.validCount,
      processing_count: 0,
      completed_count: 0,
      failed_count: 0,
      skipped_count: 0,
      status: data.validCount > 0 ? 'PENDING' : 'FAILED',
      is_paused: false,
      created_at: now,
      updated_at: now,
    };

    const d1 = getD1Database();
    if (d1) {
      await d1
        .prepare(`
          INSERT INTO bulk_batches (
            id, name, total_count, valid_count, invalid_count, pending_count,
            processing_count, completed_count, failed_count, skipped_count,
            status, is_paused, created_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, 0, 0, 0, 0, ?, 0, ?, ?)
        `)
        .bind(
          batch.id,
          batch.name,
          batch.total_count,
          batch.valid_count,
          batch.invalid_count,
          batch.pending_count,
          batch.status,
          now,
          now
        )
        .run();
    } else {
      store.bulkBatches.unshift(batch);
    }

    return batch;
  }

  static async getBulkBatchById(batchId: string): Promise<BulkBatch | null> {
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM bulk_batches WHERE id = ? LIMIT 1')
        .bind(batchId)
        .first<any>();
      if (!r) return null;
      return this.mapRowToBulkBatch(r);
    }
    return store.bulkBatches.find((b) => b.id === batchId) || null;
  }

  static async getLatestBulkBatch(): Promise<BulkBatch | null> {
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM bulk_batches ORDER BY created_at DESC LIMIT 1')
        .first<any>();
      if (!r) return null;
      return this.mapRowToBulkBatch(r);
    }
    return store.bulkBatches[0] || null;
  }

  static async updateBulkBatch(
    batchId: string,
    updates: Partial<BulkBatch>
  ): Promise<BulkBatch | null> {
    const existing = await this.getBulkBatchById(batchId);
    if (!existing) return null;

    const now = new Date().toISOString();
    const updated: BulkBatch = {
      ...existing,
      ...updates,
      updated_at: now,
    };

    const d1 = getD1Database();
    if (d1) {
      await d1
        .prepare(`
          UPDATE bulk_batches
          SET name = ?, total_count = ?, valid_count = ?, invalid_count = ?,
              pending_count = ?, processing_count = ?, completed_count = ?,
              failed_count = ?, skipped_count = ?, status = ?, is_paused = ?,
              updated_at = ?
          WHERE id = ?
        `)
        .bind(
          updated.name,
          updated.total_count,
          updated.valid_count,
          updated.invalid_count,
          updated.pending_count,
          updated.processing_count,
          updated.completed_count,
          updated.failed_count,
          updated.skipped_count,
          updated.status,
          updated.is_paused ? 1 : 0,
          now,
          batchId
        )
        .run();
    } else {
      const idx = store.bulkBatches.findIndex((b) => b.id === batchId);
      if (idx !== -1) {
        store.bulkBatches[idx] = updated;
      }
    }

    return updated;
  }

  static async addBulkQueueItems(
    items: Array<{
      batchId: string;
      position: number;
      originalUrl: string;
      shortcode: string;
      rightsConfirmed?: boolean;
      rightsStatus?: PerReelRightsStatus;
      rightsDecidedAt?: string | null;
      rightsOperatorIdentity?: string | null;
      rightsEvidence?: string | null;
    }>
  ): Promise<BulkQueueItem[]> {
    if (items.length === 0) return [];
    const now = new Date().toISOString();
    const createdItems: BulkQueueItem[] = [];

    const d1 = getD1Database();
    for (const item of items) {
      const confirmed = Boolean(item.rightsConfirmed);
      const rightsStatus: PerReelRightsStatus =
        item.rightsStatus || (confirmed ? 'RIGHTS_CONFIRMED' : 'PENDING_RIGHTS_REVIEW');
      const queueItem: BulkQueueItem = {
        id: crypto.randomUUID(),
        batch_id: item.batchId,
        position: item.position,
        original_url: item.originalUrl,
        shortcode: item.shortcode,
        job_id: null,
        status: 'PENDING',
        lease_token: null,
        lease_expires_at: null,
        attempts: 0,
        max_attempts: 3,
        rights_confirmed: confirmed,
        rights_status: rightsStatus,
        rights_decided_at: item.rightsDecidedAt ?? (confirmed ? now : null),
        rights_operator_identity: item.rightsOperatorIdentity ?? null,
        rights_evidence: item.rightsEvidence ?? null,
        error_details: null,
        result_summary: null,
        started_at: null,
        completed_at: null,
        created_at: now,
        updated_at: now,
      };

      if (d1) {
        try {
          await d1
            .prepare(`
              INSERT INTO bulk_queue_items (
                id, batch_id, position, original_url, shortcode, job_id,
                status, lease_token, lease_expires_at, attempts, max_attempts,
                rights_confirmed, rights_status, rights_decided_at, rights_operator_identity, rights_evidence,
                error_details, result_summary, started_at, completed_at,
                created_at, updated_at
              ) VALUES (?, ?, ?, ?, ?, NULL, 'PENDING', NULL, NULL, 0, 3, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, ?, ?)
            `)
            .bind(
              queueItem.id,
              queueItem.batch_id,
              queueItem.position,
              queueItem.original_url,
              queueItem.shortcode,
              queueItem.rights_confirmed ? 1 : 0,
              queueItem.rights_status,
              queueItem.rights_decided_at || null,
              queueItem.rights_operator_identity || null,
              queueItem.rights_evidence || null,
              now,
              now
            )
            .run();
        } catch {
          await d1
            .prepare(`
              INSERT INTO bulk_queue_items (
                id, batch_id, position, original_url, shortcode, job_id,
                status, lease_token, lease_expires_at, attempts, max_attempts,
                error_details, result_summary, started_at, completed_at,
                created_at, updated_at
              ) VALUES (?, ?, ?, ?, ?, NULL, 'PENDING', NULL, NULL, 0, 3, NULL, NULL, NULL, NULL, ?, ?)
            `)
            .bind(
              queueItem.id,
              queueItem.batch_id,
              queueItem.position,
              queueItem.original_url,
              queueItem.shortcode,
              now,
              now
            )
            .run();
        }
      } else {
        store.bulkQueueItems.push(queueItem);
      }

      createdItems.push(queueItem);
    }

    return createdItems;
  }

  static async getBulkQueueItems(batchId: string): Promise<BulkQueueItem[]> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare('SELECT * FROM bulk_queue_items WHERE batch_id = ? ORDER BY position ASC')
        .bind(batchId)
        .all<any>();
      return (res.results || []).map((r) => this.mapRowToBulkQueueItem(r));
    }
    return store.bulkQueueItems
      .filter((i) => i.batch_id === batchId)
      .sort((a, b) => a.position - b.position);
  }

  static async getBulkQueueItemById(itemId: string): Promise<BulkQueueItem | null> {
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM bulk_queue_items WHERE id = ? LIMIT 1')
        .bind(itemId)
        .first<any>();
      if (!r) return null;
      return this.mapRowToBulkQueueItem(r);
    }
    return store.bulkQueueItems.find((i) => i.id === itemId) || null;
  }

  static async updateBulkQueueItem(
    itemId: string,
    updates: Partial<BulkQueueItem>,
    expectedLeaseToken?: string
  ): Promise<BulkQueueItem | null> {
    const existing = await this.getBulkQueueItemById(itemId);
    if (!existing) return null;

    if (expectedLeaseToken && existing.lease_token !== expectedLeaseToken) {
      // Lease token mismatch or superseded by another claim - fail-closed fencing
      return null;
    }

    const now = new Date().toISOString();
    const updated: BulkQueueItem = {
      ...existing,
      ...updates,
      updated_at: now,
    };

    const d1 = getD1Database();
    if (d1) {
      const sql = expectedLeaseToken
        ? `
          UPDATE bulk_queue_items
          SET job_id = ?, status = ?, lease_token = ?, lease_expires_at = ?,
              attempts = ?, error_details = ?, result_summary = ?,
              started_at = ?, completed_at = ?, updated_at = ?
          WHERE id = ? AND lease_token = ?
        `
        : `
          UPDATE bulk_queue_items
          SET job_id = ?, status = ?, lease_token = ?, lease_expires_at = ?,
              attempts = ?, error_details = ?, result_summary = ?,
              started_at = ?, completed_at = ?, updated_at = ?
          WHERE id = ?
        `;

      const bindings: any[] = [
        updated.job_id,
        updated.status,
        updated.lease_token,
        updated.lease_expires_at,
        updated.attempts,
        updated.error_details,
        updated.result_summary,
        updated.started_at,
        updated.completed_at,
        now,
        itemId,
      ];
      if (expectedLeaseToken) {
        bindings.push(expectedLeaseToken);
      }

      const res = await d1.prepare(sql).bind(...bindings).run();
      const changes = (res as any)?.meta?.changes ?? (res as any)?.changes ?? 0;
      if (expectedLeaseToken && changes === 0) {
        return null;
      }
    } else {
      const idx = store.bulkQueueItems.findIndex((i) => i.id === itemId);
      if (idx !== -1) {
        if (expectedLeaseToken && store.bulkQueueItems[idx].lease_token !== expectedLeaseToken) {
          return null;
        }
        store.bulkQueueItems[idx] = updated;
      }
    }

    return updated;
  }

  /**
   * Extends the processing lease of a claimed bulk queue item while waiting
   * for the D1 coordinator slot or long processing phases.
   * Fails if the lease token has been superseded or the item is no longer PROCESSING.
   */
  static async renewQueueItemLease(
    itemId: string,
    leaseToken: string,
    extensionMs: number = 180_000,
    referenceNowMs?: number
  ): Promise<boolean> {
    const d1 = getD1Database();
    const now = typeof referenceNowMs === 'number' ? referenceNowMs : Date.now();
    const newExpiresAt = now + extensionMs;
    const nowIso = new Date(now).toISOString();

    if (d1) {
      try {
        const result = await d1
          .prepare([
            "UPDATE bulk_queue_items",
            "SET lease_expires_at = ?,",
            "    updated_at = ?",
            "WHERE id = ?",
            "  AND lease_token = ?",
            "  AND status = 'PROCESSING'"
          ].join('\n'))
          .bind(newExpiresAt, nowIso, itemId, leaseToken)
          .run();

        const changes = (result as any)?.meta?.changes ?? (result as any)?.changes ?? 0;
        return changes > 0;
      } catch {
        return false;
      }
    }

    const item = store.bulkQueueItems.find(
      (i) => i.id === itemId && i.lease_token === leaseToken && i.status === 'PROCESSING'
    );
    if (!item) return false;
    item.lease_expires_at = newExpiresAt;
    item.updated_at = nowIso;
    return true;
  }

  static async getActiveProcessingQueueItem(): Promise<BulkQueueItem | null> {
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare(`
          SELECT * FROM bulk_queue_items
          WHERE status = 'PROCESSING'
          ORDER BY batch_id, position ASC
          LIMIT 1
        `)
        .first<any>();
      if (!r) return null;
      return this.mapRowToBulkQueueItem(r);
    }
    return (
      store.bulkQueueItems
        .filter((i) => i.status === 'PROCESSING')
        .sort((a, b) => a.position - b.position)[0] || null
    );
  }

  static async recalculateBatchCounts(batchId: string): Promise<BulkBatch | null> {
    const items = await this.getBulkQueueItems(batchId);
    let pending = 0;
    let processing = 0;
    let completed = 0;
    let failed = 0;
    let skipped = 0;

    for (const item of items) {
      if (item.status === 'PENDING') pending++;
      else if (item.status === 'PROCESSING') processing++;
      else if (item.status === 'COMPLETED') completed++;
      else if (item.status === 'FAILED') failed++;
      else if (item.status === 'SKIPPED') skipped++;
    }

    const batch = await this.getBulkBatchById(batchId);
    if (!batch) return null;

    let newStatus = batch.status;
    if (batch.is_paused) {
      newStatus = 'PAUSED';
    } else if (processing > 0) {
      newStatus = 'PROCESSING';
    } else if (pending > 0) {
      newStatus = batch.status === 'PROCESSING' ? 'PROCESSING' : 'PENDING';
    } else if (items.length > 0) {
      if (failed > 0 && completed === 0) {
        newStatus = 'FAILED';
      } else {
        newStatus = 'COMPLETED';
      }
    }

    return this.updateBulkBatch(batchId, {
      pending_count: pending,
      processing_count: processing,
      completed_count: completed,
      failed_count: failed,
      skipped_count: skipped,
      status: newStatus,
    });
  }

  static async claimNextPendingQueueItem(
    leaseMs = 180_000
  ): Promise<{ item: BulkQueueItem | null; reason?: string }> {
    const latestBatch = await this.getLatestBulkBatch();
    if (!latestBatch) {
      return { item: null, reason: 'NO_BATCH' };
    }

    if (latestBatch.is_paused) {
      return { item: null, reason: 'QUEUE_PAUSED' };
    }

    // Step A: Check if an item is already actively processing
    const activeItem = await this.getActiveProcessingQueueItem();
    if (activeItem) {
      const nowMs = Date.now();
      const leaseExpired = !activeItem.lease_expires_at || activeItem.lease_expires_at <= nowMs;

      if (activeItem.job_id) {
        const job = await this.getUploadJobById(activeItem.job_id);
        if (job) {
          if (job.status === 'COMPLETED') {
            await this.updateBulkQueueItem(activeItem.id, {
              status: 'COMPLETED',
              result_summary: `YouTube: ${job.youtube_video_id || 'Completed'}`,
              completed_at: new Date().toISOString(),
              lease_token: null,
              lease_expires_at: null,
            });
            await this.recalculateBatchCounts(activeItem.batch_id);
          } else if (job.status === 'FAILED') {
            await this.updateBulkQueueItem(activeItem.id, {
              status: 'FAILED',
              error_details: job.error_details || 'Job execution failed',
              completed_at: new Date().toISOString(),
              lease_token: null,
              lease_expires_at: null,
            });
            await this.recalculateBatchCounts(activeItem.batch_id);
          } else if (!leaseExpired) {
            return { item: activeItem, reason: 'ITEM_ALREADY_PROCESSING' };
          } else {
            const jobUpdatedMs = job.updated_at ? new Date(job.updated_at).getTime() : 0;
            const STALE_JOB_THRESHOLD_MS = 300_000;
            if (nowMs - jobUpdatedMs > STALE_JOB_THRESHOLD_MS) {
              await this.updateBulkQueueItem(activeItem.id, {
                status: 'FAILED',
                error_details: 'Processing lease expired and job stalled without completion.',
                completed_at: new Date().toISOString(),
                lease_token: null,
                lease_expires_at: null,
              });
              await this.recalculateBatchCounts(activeItem.batch_id);
            } else {
              const newLeaseExpires = nowMs + leaseMs;
              const renewed = await this.updateBulkQueueItem(activeItem.id, {
                lease_expires_at: newLeaseExpires,
              });
              return { item: renewed, reason: 'ITEM_ALREADY_PROCESSING' };
            }
          }
        }
      } else {
        if (!leaseExpired) {
          return { item: activeItem, reason: 'ITEM_ALREADY_PROCESSING' };
        } else {
          if (activeItem.attempts >= activeItem.max_attempts) {
            await this.updateBulkQueueItem(activeItem.id, {
              status: 'FAILED',
              error_details: 'Initial dispatch timed out before job creation.',
              completed_at: new Date().toISOString(),
              lease_token: null,
              lease_expires_at: null,
            });
            await this.recalculateBatchCounts(activeItem.batch_id);
          } else {
            await this.updateBulkQueueItem(activeItem.id, {
              status: 'PENDING',
              lease_token: null,
              lease_expires_at: null,
            });
          }
        }
      }
    }

    // Step B: Atomically claim next pending item in submission order
    const nowIso = new Date().toISOString();
    const leaseToken = crypto.randomUUID();
    const leaseExpiresAt = Date.now() + leaseMs;

    const d1 = getD1Database();
    if (d1) {
      const nextPending = await d1
        .prepare(`
          SELECT * FROM bulk_queue_items
          WHERE status = 'PENDING'
          ORDER BY batch_id, position ASC
          LIMIT 1
        `)
        .first<any>();

      if (!nextPending) {
        return { item: null, reason: 'NO_PENDING_ITEMS' };
      }

      const claimResult = await d1
        .prepare(`
          UPDATE bulk_queue_items
          SET status = 'PROCESSING',
              lease_token = ?,
              lease_expires_at = ?,
              attempts = attempts + 1,
              started_at = ?,
              updated_at = ?
          WHERE id = ? AND status = 'PENDING'
        `)
        .bind(leaseToken, leaseExpiresAt, nowIso, nowIso, nextPending.id)
        .run();

      const changes = claimResult.meta?.changes ?? 0;
      if (changes === 0) {
        return { item: null, reason: 'RACE_LOST' };
      }

      await d1
        .prepare("UPDATE bulk_batches SET status = 'PROCESSING', updated_at = ? WHERE id = ?")
        .bind(nowIso, nextPending.batch_id)
        .run();

      const claimed = await this.getBulkQueueItemById(nextPending.id);
      return { item: claimed };
    } else {
      const pendingItems = store.bulkQueueItems
        .filter((i) => i.status === 'PENDING')
        .sort((a, b) => a.position - b.position);

      if (pendingItems.length === 0) {
        return { item: null, reason: 'NO_PENDING_ITEMS' };
      }

      const candidate = pendingItems[0];
      candidate.status = 'PROCESSING';
      candidate.lease_token = leaseToken;
      candidate.lease_expires_at = leaseExpiresAt;
      candidate.attempts += 1;
      candidate.started_at = nowIso;
      candidate.updated_at = nowIso;

      const batch = store.bulkBatches.find((b) => b.id === candidate.batch_id);
      if (batch) {
        batch.status = 'PROCESSING';
        batch.updated_at = nowIso;
      }

      return { item: { ...candidate } };
    }
  }

  static async pauseBulkQueue(batchId?: string): Promise<boolean> {
    const now = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      if (batchId) {
        await d1
          .prepare("UPDATE bulk_batches SET is_paused = 1, status = 'PAUSED', updated_at = ? WHERE id = ?")
          .bind(now, batchId)
          .run();
      } else {
        await d1
          .prepare("UPDATE bulk_batches SET is_paused = 1, status = 'PAUSED', updated_at = ?")
          .bind(now)
          .run();
      }
      return true;
    } else {
      for (const b of store.bulkBatches) {
        if (!batchId || b.id === batchId) {
          b.is_paused = true;
          b.status = 'PAUSED';
          b.updated_at = now;
        }
      }
      return true;
    }
  }

  static async resumeBulkQueue(batchId?: string): Promise<boolean> {
    const now = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      if (batchId) {
        await d1
          .prepare("UPDATE bulk_batches SET is_paused = 0, status = 'PROCESSING', updated_at = ? WHERE id = ?")
          .bind(now, batchId)
          .run();
      } else {
        await d1
          .prepare("UPDATE bulk_batches SET is_paused = 0, status = 'PROCESSING', updated_at = ?")
          .bind(now)
          .run();
      }
      return true;
    } else {
      for (const b of store.bulkBatches) {
        if (!batchId || b.id === batchId) {
          b.is_paused = false;
          b.status = 'PROCESSING';
          b.updated_at = now;
        }
      }
      return true;
    }
  }

  static async clearPendingQueueItems(batchId?: string): Promise<number> {
    const now = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      const sql = batchId
        ? "UPDATE bulk_queue_items SET status = 'SKIPPED', error_details = 'Cancelled by user', updated_at = ? WHERE batch_id = ? AND status = 'PENDING'"
        : "UPDATE bulk_queue_items SET status = 'SKIPPED', error_details = 'Cancelled by user', updated_at = ? WHERE status = 'PENDING'";
      const stmt = batchId ? d1.prepare(sql).bind(now, batchId) : d1.prepare(sql).bind(now);
      const res = await stmt.run();
      const changed = res.meta?.changes ?? 0;
      if (batchId) {
        await this.recalculateBatchCounts(batchId);
      }
      return changed;
    } else {
      let count = 0;
      for (const i of store.bulkQueueItems) {
        if ((!batchId || i.batch_id === batchId) && i.status === 'PENDING') {
          i.status = 'SKIPPED';
          i.error_details = 'Cancelled by user';
          i.updated_at = now;
          count++;
        }
      }
      if (batchId) {
        await this.recalculateBatchCounts(batchId);
      }
      return count;
    }
  }

  // ============================================================================
  // Sequential 5-Reel Automation Scheduler (Migration 0012)
  // ============================================================================

  private static mapRowToAutomationBatch(r: any): AutomationBatch {
    return {
      batch_id: r.batch_id,
      profile_id: r.profile_id,
      account_username: r.account_username,
      target_count: Number(r.target_count),
      completed_count: Number(r.completed_count),
      current_reel_shortcode: r.current_reel_shortcode || null,
      batch_status: r.batch_status as AutomationBatchStatus,
      next_execution_at: r.next_execution_at || null,
      last_error: r.last_error || null,
      execution_lock_token: r.execution_lock_token || null,
      execution_lock_expires_at: r.execution_lock_expires_at ? Number(r.execution_lock_expires_at) : null,
      created_at: r.created_at,
      updated_at: r.updated_at,
    };
  }

  private static mapRowToAutomationBatchItem(r: any): AutomationBatchItem {
    return {
      id: r.id,
      batch_id: r.batch_id,
      position: Number(r.position),
      shortcode: r.shortcode,
      original_url: r.original_url,
      caption: r.caption || null,
      published_at: r.published_at || null,
      job_id: r.job_id || null,
      status: r.status as AutomationBatchItemStatus,
      youtube_video_id: r.youtube_video_id || null,
      drive_file_id: r.drive_file_id || null,
      rights_confirmed: Boolean(r.rights_confirmed),
      rights_status:
        (r.rights_status as PerReelRightsStatus) ||
        (r.rights_confirmed ? 'RIGHTS_CONFIRMED' : 'PENDING_RIGHTS_REVIEW'),
      rights_decided_at: r.rights_decided_at || null,
      rights_operator_identity: r.rights_operator_identity || null,
      rights_evidence: r.rights_evidence || null,
      error_details: r.error_details || null,
      started_at: r.started_at || null,
      completed_at: r.completed_at || null,
      created_at: r.created_at,
      updated_at: r.updated_at,
    };
  }

  static async createAutomationBatch(data: {
    batch_id?: string;
    profile_id: string;
    account_username: string;
    target_count?: number;
    next_execution_at?: string | null;
  }): Promise<AutomationBatch> {
    const batchId = data.batch_id || `batch-${crypto.randomUUID()}`;
    const now = new Date().toISOString();
    const batch: AutomationBatch = {
      batch_id: batchId,
      profile_id: data.profile_id,
      account_username: data.account_username,
      target_count: data.target_count ?? 5,
      completed_count: 0,
      current_reel_shortcode: null,
      batch_status: 'PENDING',
      next_execution_at: data.next_execution_at !== undefined ? data.next_execution_at : now,
      last_error: null,
      execution_lock_token: null,
      execution_lock_expires_at: null,
      created_at: now,
      updated_at: now,
    };

    const d1 = getD1Database();
    if (d1) {
      await d1
        .prepare(`
          INSERT INTO automation_batches (
            batch_id, profile_id, account_username, target_count, completed_count,
            current_reel_shortcode, batch_status, next_execution_at, last_error,
            execution_lock_token, execution_lock_expires_at, created_at, updated_at
          ) VALUES (?, ?, ?, ?, 0, NULL, 'PENDING', ?, NULL, NULL, NULL, ?, ?)
        `)
        .bind(
          batch.batch_id,
          batch.profile_id,
          batch.account_username,
          batch.target_count,
          batch.next_execution_at,
          now,
          now
        )
        .run();
    } else {
      store.automationBatches.unshift(batch);
    }

    return batch;
  }

  static async getAutomationBatch(batchId: string): Promise<AutomationBatch | null> {
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM automation_batches WHERE batch_id = ? LIMIT 1')
        .bind(batchId)
        .first<any>();
      if (!r) return null;
      return this.mapRowToAutomationBatch(r);
    }
    return store.automationBatches.find((b) => b.batch_id === batchId) || null;
  }

  static async getLatestAutomationBatch(): Promise<AutomationBatch | null> {
    const d1 = getD1Database();
    if (d1) {
      const r = await d1
        .prepare('SELECT * FROM automation_batches ORDER BY created_at DESC LIMIT 1')
        .first<any>();
      if (!r) return null;
      return this.mapRowToAutomationBatch(r);
    }
    return store.automationBatches[0] || null;
  }

  static async updateAutomationBatch(
    batchId: string,
    updates: Partial<AutomationBatch>
  ): Promise<AutomationBatch | null> {
    const now = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      const current = await this.getAutomationBatch(batchId);
      if (!current) return null;

      const updated = { ...current, ...updates, updated_at: now };
      await d1
        .prepare(`
          UPDATE automation_batches SET
            completed_count = ?,
            current_reel_shortcode = ?,
            batch_status = ?,
            next_execution_at = ?,
            last_error = ?,
            execution_lock_token = ?,
            execution_lock_expires_at = ?,
            updated_at = ?
          WHERE batch_id = ?
        `)
        .bind(
          updated.completed_count,
          updated.current_reel_shortcode,
          updated.batch_status,
          updated.next_execution_at,
          updated.last_error,
          updated.execution_lock_token,
          updated.execution_lock_expires_at,
          now,
          batchId
        )
        .run();
      return updated;
    } else {
      const b = store.automationBatches.find((x) => x.batch_id === batchId);
      if (!b) return null;
      Object.assign(b, updates, { updated_at: now });
      return { ...b };
    }
  }

  static async addAutomationBatchItems(
    items: Array<{
      id?: string;
      batch_id: string;
      position: number;
      shortcode: string;
      original_url: string;
      caption?: string | null;
      published_at?: string | null;
      rights_confirmed?: boolean;
      rights_status?: PerReelRightsStatus;
      rights_decided_at?: string | null;
      rights_operator_identity?: string | null;
      rights_evidence?: string | null;
    }>
  ): Promise<AutomationBatchItem[]> {
    if (items.length === 0) return [];
    const now = new Date().toISOString();
    const created: AutomationBatchItem[] = [];

    const d1 = getD1Database();
    for (const item of items) {
      const confirmed = Boolean(item.rights_confirmed);
      const rightsStatus: PerReelRightsStatus =
        item.rights_status || (confirmed ? 'RIGHTS_CONFIRMED' : 'PENDING_RIGHTS_REVIEW');
      const batchItem: AutomationBatchItem = {
        id: item.id || `item-${crypto.randomUUID()}`,
        batch_id: item.batch_id,
        position: item.position,
        shortcode: item.shortcode,
        original_url: item.original_url,
        caption: item.caption || null,
        published_at: item.published_at || null,
        job_id: null,
        status: 'PENDING',
        youtube_video_id: null,
        drive_file_id: null,
        rights_confirmed: confirmed,
        rights_status: rightsStatus,
        rights_decided_at: item.rights_decided_at ?? (confirmed ? now : null),
        rights_operator_identity: item.rights_operator_identity ?? null,
        rights_evidence: item.rights_evidence ?? null,
        error_details: null,
        started_at: null,
        completed_at: null,
        created_at: now,
        updated_at: now,
      };

      if (d1) {
        try {
          await d1
            .prepare(`
              INSERT INTO automation_batch_items (
                id, batch_id, position, shortcode, original_url,
                caption, published_at, job_id, status, youtube_video_id,
                drive_file_id, rights_confirmed, rights_status, rights_decided_at,
                rights_operator_identity, rights_evidence,
                error_details, started_at, completed_at,
                created_at, updated_at
              ) VALUES (?, ?, ?, ?, ?, ?, ?, NULL, 'PENDING', NULL, NULL, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?, ?)
            `)
            .bind(
              batchItem.id,
              batchItem.batch_id,
              batchItem.position,
              batchItem.shortcode,
              batchItem.original_url,
              batchItem.caption,
              batchItem.published_at,
              batchItem.rights_confirmed ? 1 : 0,
              batchItem.rights_status,
              batchItem.rights_decided_at || null,
              batchItem.rights_operator_identity || null,
              batchItem.rights_evidence || null,
              now,
              now
            )
            .run();
        } catch {
          await d1
            .prepare(`
              INSERT INTO automation_batch_items (
                id, batch_id, position, shortcode, original_url,
                caption, published_at, job_id, status, youtube_video_id,
                drive_file_id, error_details, started_at, completed_at,
                created_at, updated_at
              ) VALUES (?, ?, ?, ?, ?, ?, ?, NULL, 'PENDING', NULL, NULL, NULL, NULL, NULL, ?, ?)
            `)
            .bind(
              batchItem.id,
              batchItem.batch_id,
              batchItem.position,
              batchItem.shortcode,
              batchItem.original_url,
              batchItem.caption,
              batchItem.published_at,
              now,
              now
            )
            .run();
        }
      } else {
        store.automationBatchItems.push(batchItem);
      }
      created.push(batchItem);
    }
    return created;
  }

  static async getAutomationBatchItems(batchId: string): Promise<AutomationBatchItem[]> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare('SELECT * FROM automation_batch_items WHERE batch_id = ? ORDER BY position ASC')
        .bind(batchId)
        .all<any>();
      return (res.results || []).map((r) => this.mapRowToAutomationBatchItem(r));
    }
    return store.automationBatchItems
      .filter((i) => i.batch_id === batchId)
      .sort((a, b) => a.position - b.position);
  }

  static async updateAutomationBatchItem(
    itemId: string,
    updates: Partial<AutomationBatchItem>
  ): Promise<AutomationBatchItem | null> {
    const now = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare('SELECT * FROM automation_batch_items WHERE id = ? LIMIT 1')
        .bind(itemId)
        .first<any>();
      if (!res) return null;
      const current = this.mapRowToAutomationBatchItem(res);
      const updated = { ...current, ...updates, updated_at: now };

      await d1
        .prepare(`
          UPDATE automation_batch_items SET
            job_id = ?,
            status = ?,
            youtube_video_id = ?,
            drive_file_id = ?,
            error_details = ?,
            started_at = ?,
            completed_at = ?,
            updated_at = ?
          WHERE id = ?
        `)
        .bind(
          updated.job_id,
          updated.status,
          updated.youtube_video_id,
          updated.drive_file_id,
          updated.error_details,
          updated.started_at,
          updated.completed_at,
          now,
          itemId
        )
        .run();
      return updated;
    } else {
      const item = store.automationBatchItems.find((i) => i.id === itemId);
      if (!item) return null;
      Object.assign(item, updates, { updated_at: now });
      return { ...item };
    }
  }

  static async acquireAutomationBatchLock(
    batchId: string,
    lockDurationMs: number = 60_000
  ): Promise<{ acquired: boolean; token?: string }> {
    const token = crypto.randomUUID();
    const now = Date.now();
    const expiresAt = now + lockDurationMs;
    const nowIso = new Date().toISOString();

    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare(`
          UPDATE automation_batches
          SET execution_lock_token = ?,
              execution_lock_expires_at = ?,
              updated_at = ?
          WHERE batch_id = ?
            AND (
              execution_lock_token IS NULL
              OR execution_lock_expires_at IS NULL
              OR execution_lock_expires_at < ?
            )
        `)
        .bind(token, expiresAt, nowIso, batchId, now)
        .run();

      const changed = res.meta?.changes ?? 0;
      if (changed > 0) {
        return { acquired: true, token };
      }
      return { acquired: false };
    } else {
      const batch = store.automationBatches.find((b) => b.batch_id === batchId);
      if (!batch) return { acquired: false };

      const isLocked =
        batch.execution_lock_token !== null &&
        batch.execution_lock_expires_at !== null &&
        batch.execution_lock_expires_at >= now;

      if (isLocked) {
        return { acquired: false };
      }

      batch.execution_lock_token = token;
      batch.execution_lock_expires_at = expiresAt;
      batch.updated_at = nowIso;
      return { acquired: true, token };
    }
  }

  static async releaseAutomationBatchLock(
    batchId: string,
    token: string
  ): Promise<boolean> {
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare(`
          UPDATE automation_batches
          SET execution_lock_token = NULL,
              execution_lock_expires_at = NULL,
              updated_at = ?
          WHERE batch_id = ? AND execution_lock_token = ?
        `)
        .bind(nowIso, batchId, token)
        .run();
      return (res.meta?.changes ?? 0) > 0;
    } else {
      const batch = store.automationBatches.find((b) => b.batch_id === batchId);
      if (!batch) return false;
      if (batch.execution_lock_token === token) {
        batch.execution_lock_token = null;
        batch.execution_lock_expires_at = null;
        batch.updated_at = nowIso;
        return true;
      }
      return false;
    }
  }

  // ==========================================
  // Google Drive to YouTube Shorts FIFO Queue (Phase 2)
  // ==========================================

  /**
   * Adds a newly discovered video to the Google Drive FIFO queue.
   * Enforces strict uniqueness on drive_file_id (idempotent, never duplicates).
   */
  static async addDriveQueueItem(item: DriveQueueItem): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare(`
          INSERT INTO drive_video_queue (
            id, drive_file_id, drive_filename, drive_created_time, mime_type,
            size_bytes, md5_checksum, position, queue_status, retry_count,
            max_retries, lease_token, lease_expires_at, error_details,
            discovered_at, started_at, completed_at, created_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(drive_file_id) DO NOTHING
        `)
        .bind(
          item.id,
          item.drive_file_id,
          item.drive_filename,
          item.drive_created_time,
          item.mime_type,
          item.size_bytes,
          item.md5_checksum ?? null,
          item.position,
          item.queue_status,
          item.retry_count,
          item.max_retries,
          item.lease_token ?? null,
          item.lease_expires_at ?? null,
          item.error_details ?? null,
          item.discovered_at,
          item.started_at ?? null,
          item.completed_at ?? null,
          item.created_at,
          item.updated_at
        )
        .run();
      return (res.meta?.changes ?? 0) > 0;
    } else {
      const existing = store.driveVideoQueue.find((x) => x.drive_file_id === item.drive_file_id);
      if (existing) return false;
      store.driveVideoQueue.push({ ...item });
      return true;
    }
  }

  /**
   * Retrieves a single drive queue item by its Google Drive file ID.
   */
  static async getDriveQueueItemByFileId(driveFileId: string): Promise<DriveQueueItem | null> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare('SELECT * FROM drive_video_queue WHERE drive_file_id = ? LIMIT 1')
        .bind(driveFileId)
        .first<any>();
      if (!res) return null;
      return {
        id: res.id,
        drive_file_id: res.drive_file_id,
        drive_filename: res.drive_filename,
        drive_created_time: res.drive_created_time,
        mime_type: res.mime_type,
        size_bytes: Number(res.size_bytes || 0),
        md5_checksum: res.md5_checksum,
        position: Number(res.position || 0),
        queue_status: res.queue_status as DriveQueueStatus,
        retry_count: Number(res.retry_count || 0),
        max_retries: Number(res.max_retries || 3),
        lease_token: res.lease_token,
        lease_expires_at: res.lease_expires_at ? Number(res.lease_expires_at) : null,
        error_details: res.error_details,
        discovered_at: res.discovered_at,
        started_at: res.started_at,
        completed_at: res.completed_at,
        created_at: res.created_at,
        updated_at: res.updated_at,
      };
    } else {
      const item = store.driveVideoQueue.find((x) => x.drive_file_id === driveFileId);
      return item ? { ...item } : null;
    }
  }

  /**
   * Lists all drive queue items, optionally filtered by status, ordered by position ASC.
   */
  static async getDriveQueueItems(status?: DriveQueueStatus): Promise<DriveQueueItem[]> {
    const d1 = getD1Database();
    if (d1) {
      let query = 'SELECT * FROM drive_video_queue';
      const params: any[] = [];
      if (status) {
        query += ' WHERE queue_status = ?';
        params.push(status);
      }
      query += ' ORDER BY position ASC, drive_created_time ASC, drive_file_id ASC';
      const stmt = d1.prepare(query);
      const res = params.length > 0 ? await stmt.bind(...params).all<any>() : await stmt.all<any>();
      return res.results.map((r) => ({
        id: r.id,
        drive_file_id: r.drive_file_id,
        drive_filename: r.drive_filename,
        drive_created_time: r.drive_created_time,
        mime_type: r.mime_type,
        size_bytes: Number(r.size_bytes || 0),
        md5_checksum: r.md5_checksum,
        position: Number(r.position || 0),
        queue_status: r.queue_status as DriveQueueStatus,
        retry_count: Number(r.retry_count || 0),
        max_retries: Number(r.max_retries || 3),
        lease_token: r.lease_token,
        lease_expires_at: r.lease_expires_at ? Number(r.lease_expires_at) : null,
        error_details: r.error_details,
        discovered_at: r.discovered_at,
        started_at: r.started_at,
        completed_at: r.completed_at,
        created_at: r.created_at,
        updated_at: r.updated_at,
      }));
    } else {
      let list = [...store.driveVideoQueue];
      if (status) {
        list = list.filter((x) => x.queue_status === status);
      }
      return list.sort((a, b) => {
        if (a.position !== b.position) return a.position - b.position;
        const timeA = new Date(a.drive_created_time).getTime();
        const timeB = new Date(b.drive_created_time).getTime();
        if (timeA !== timeB) return timeA - timeB;
        return a.drive_file_id.localeCompare(b.drive_file_id);
      });
    }
  }

  /**
   * Retrieves the next pending video in strict FIFO order (oldest createdTime first, file ID tie-breaker).
   */
  static async getNextPendingDriveQueueItem(): Promise<DriveQueueItem | null> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare(`
          SELECT * FROM drive_video_queue
          WHERE queue_status = 'PENDING'
          ORDER BY drive_created_time ASC, drive_file_id ASC
          LIMIT 1
        `)
        .first<any>();
      if (!res) return null;
      return {
        id: res.id,
        drive_file_id: res.drive_file_id,
        drive_filename: res.drive_filename,
        drive_created_time: res.drive_created_time,
        mime_type: res.mime_type,
        size_bytes: Number(res.size_bytes || 0),
        md5_checksum: res.md5_checksum,
        position: Number(res.position || 0),
        queue_status: res.queue_status as DriveQueueStatus,
        retry_count: Number(res.retry_count || 0),
        max_retries: Number(res.max_retries || 3),
        lease_token: res.lease_token,
        lease_expires_at: res.lease_expires_at ? Number(res.lease_expires_at) : null,
        error_details: res.error_details,
        discovered_at: res.discovered_at,
        started_at: res.started_at,
        completed_at: res.completed_at,
        created_at: res.created_at,
        updated_at: res.updated_at,
      };
    } else {
      const pending = store.driveVideoQueue
        .filter((x) => x.queue_status === 'PENDING')
        .sort((a, b) => {
          const timeA = new Date(a.drive_created_time).getTime();
          const timeB = new Date(b.drive_created_time).getTime();
          if (timeA !== timeB) return timeA - timeB;
          return a.drive_file_id.localeCompare(b.drive_file_id);
        });
      return pending[0] ? { ...pending[0] } : null;
    }
  }

  /**
   * Atomically acquires an execution lease for a video in the queue to prevent double-processing.
   */
  static async acquireDriveQueueLease(
    driveFileId: string,
    leaseToken: string,
    durationMs: number = 300000
  ): Promise<boolean> {
    const now = Date.now();
    const expiresAt = now + durationMs;
    const nowIso = new Date(now).toISOString();

    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare(`
          UPDATE drive_video_queue
          SET queue_status = 'PROCESSING',
              lease_token = ?,
              lease_expires_at = ?,
              started_at = ?,
              updated_at = ?
          WHERE drive_file_id = ?
            AND (
              queue_status = 'PENDING'
              OR (queue_status = 'PROCESSING' AND lease_expires_at < ?)
            )
        `)
        .bind(leaseToken, expiresAt, nowIso, nowIso, driveFileId, now)
        .run();
      return (res.meta?.changes ?? 0) > 0;
    } else {
      const item = store.driveVideoQueue.find((x) => x.drive_file_id === driveFileId);
      if (!item) return false;
      const canAcquire =
        item.queue_status === 'PENDING' ||
        (item.queue_status === 'PROCESSING' && (item.lease_expires_at ?? 0) < now);
      if (!canAcquire) return false;

      item.queue_status = 'PROCESSING';
      item.lease_token = leaseToken;
      item.lease_expires_at = expiresAt;
      item.started_at = nowIso;
      item.updated_at = nowIso;
      return true;
    }
  }

  /**
   * Releases an execution lease on a video, setting final PUBLISHED status or handling retry / FAILED.
   */
  static async releaseDriveQueueLease(
    driveFileId: string,
    leaseToken: string,
    success: boolean,
    errorDetails?: string
  ): Promise<boolean> {
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();

    if (d1) {
      if (success) {
        const res = await d1
          .prepare(`
            UPDATE drive_video_queue
            SET queue_status = 'PUBLISHED',
                lease_token = NULL,
                lease_expires_at = NULL,
                completed_at = ?,
                updated_at = ?
            WHERE drive_file_id = ? AND lease_token = ?
          `)
          .bind(nowIso, nowIso, driveFileId, leaseToken)
          .run();
        return (res.meta?.changes ?? 0) > 0;
      } else {
        const isReconcileHold = Boolean(
          errorDetails && errorDetails.startsWith('RECONCILIATION_REQUIRED:')
        );
        const res = await d1
          .prepare(`
            UPDATE drive_video_queue
            SET retry_count = retry_count + 1,
                queue_status = CASE
                  WHEN ? = 1 THEN 'FAILED'
                  WHEN retry_count + 1 >= max_retries THEN 'FAILED'
                  ELSE 'PENDING'
                END,
                lease_token = NULL,
                lease_expires_at = NULL,
                error_details = ?,
                updated_at = ?
            WHERE drive_file_id = ? AND lease_token = ?
          `)
          .bind(
            isReconcileHold ? 1 : 0,
            errorDetails || 'Unknown processing error',
            nowIso,
            driveFileId,
            leaseToken
          )
          .run();
        return (res.meta?.changes ?? 0) > 0;
      }
    } else {
      const item = store.driveVideoQueue.find((x) => x.drive_file_id === driveFileId);
      if (!item || item.lease_token !== leaseToken) return false;

      if (success) {
        item.queue_status = 'PUBLISHED';
        item.lease_token = null;
        item.lease_expires_at = null;
        item.completed_at = nowIso;
        item.updated_at = nowIso;
      } else {
        const isReconcileHold = Boolean(
          errorDetails && errorDetails.startsWith('RECONCILIATION_REQUIRED:')
        );
        item.retry_count += 1;
        item.queue_status =
          isReconcileHold || item.retry_count >= item.max_retries ? 'FAILED' : 'PENDING';
        item.lease_token = null;
        item.lease_expires_at = null;
        item.error_details = errorDetails || 'Unknown processing error';
        item.updated_at = nowIso;
      }
      return true;
    }
  }

  /**
   * Resets failed drive queue items back to PENDING so they can be re-attempted.
   * Items locked in RECONCILIATION_REQUIRED hold are intentionally excluded from blind retry.
   */
  static async retryFailedDriveQueueItem(driveFileId?: string): Promise<{ success: boolean; message: string; retriedCount: number }> {
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      if (driveFileId) {
        const existing = await d1
          .prepare(`SELECT queue_status, error_details FROM drive_video_queue WHERE drive_file_id = ?`)
          .bind(driveFileId)
          .first<{ queue_status: string; error_details: string | null }>();
        if (existing?.error_details?.startsWith('RECONCILIATION_REQUIRED:')) {
          return {
            success: false,
            message: `Item ${driveFileId} requires reconciliation before retry (${existing.error_details}).`,
            retriedCount: 0,
          };
        }
        const res = await d1
          .prepare(`
            UPDATE drive_video_queue
            SET queue_status = 'PENDING',
                retry_count = 0,
                lease_token = NULL,
                lease_expires_at = NULL,
                error_details = NULL,
                updated_at = ?
            WHERE drive_file_id = ?
              AND queue_status = 'FAILED'
              AND (error_details IS NULL OR error_details NOT LIKE 'RECONCILIATION_REQUIRED:%')
          `)
          .bind(nowIso, driveFileId)
          .run();
        const count = res.meta?.changes ?? 0;
        return {
          success: count > 0,
          message: count > 0 ? `Reset item ${driveFileId} to PENDING` : `Item ${driveFileId} not found in FAILED state`,
          retriedCount: count,
        };
      } else {
        const res = await d1
          .prepare(`
            UPDATE drive_video_queue
            SET queue_status = 'PENDING',
                retry_count = 0,
                lease_token = NULL,
                lease_expires_at = NULL,
                error_details = NULL,
                updated_at = ?
            WHERE queue_status = 'FAILED'
              AND (error_details IS NULL OR error_details NOT LIKE 'RECONCILIATION_REQUIRED:%')
          `)
          .bind(nowIso)
          .run();
        const count = res.meta?.changes ?? 0;
        return {
          success: true,
          message: `Reset ${count} failed items to PENDING`,
          retriedCount: count,
        };
      }
    } else {
      if (driveFileId) {
        const target = store.driveVideoQueue.find((i) => i.drive_file_id === driveFileId);
        if (target?.error_details?.startsWith('RECONCILIATION_REQUIRED:')) {
          return {
            success: false,
            message: `Item ${driveFileId} requires reconciliation before retry (${target.error_details}).`,
            retriedCount: 0,
          };
        }
      }
      let count = 0;
      for (const item of store.driveVideoQueue) {
        if (
          item.queue_status === 'FAILED' &&
          !item.error_details?.startsWith('RECONCILIATION_REQUIRED:') &&
          (!driveFileId || item.drive_file_id === driveFileId)
        ) {
          item.queue_status = 'PENDING';
          item.retry_count = 0;
          item.lease_token = null;
          item.lease_expires_at = null;
          item.error_details = undefined;
          item.updated_at = nowIso;
          count++;
        }
      }
      return {
        success: driveFileId ? count > 0 : true,
        message: driveFileId && count === 0 ? `Item ${driveFileId} not found in FAILED state` : `Reset ${count} failed items to PENDING`,
        retriedCount: count,
      };
    }
  }

  /**
   * Marks a Drive FIFO queue item as SKIPPED when the underlying Drive file is deleted,
   * trashed, moved out of the configured folder, or permanently invalid.
   * Clears any active execution lease so FIFO advances cleanly to the next item.
   */
  static async skipDriveQueueItem(
    driveFileId: string,
    errorDetails: string,
    leaseToken?: string
  ): Promise<boolean> {
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      const query = leaseToken
        ? `
          UPDATE drive_video_queue
          SET queue_status = 'SKIPPED',
              lease_token = NULL,
              lease_expires_at = NULL,
              error_details = ?,
              updated_at = ?
          WHERE drive_file_id = ?
            AND (lease_token = ? OR queue_status IN ('PENDING', 'PROCESSING'))
        `
        : `
          UPDATE drive_video_queue
          SET queue_status = 'SKIPPED',
              lease_token = NULL,
              lease_expires_at = NULL,
              error_details = ?,
              updated_at = ?
          WHERE drive_file_id = ?
            AND queue_status IN ('PENDING', 'PROCESSING', 'FAILED')
        `;
      const stmt = d1.prepare(query);
      const res = leaseToken
        ? await stmt.bind(errorDetails, nowIso, driveFileId, leaseToken).run()
        : await stmt.bind(errorDetails, nowIso, driveFileId).run();
      return (res.meta?.changes ?? 0) > 0;
    }

    const item = store.driveVideoQueue.find((x) => x.drive_file_id === driveFileId);
    if (!item) return false;
    if (
      item.queue_status === 'PUBLISHED' ||
      (leaseToken && item.queue_status === 'PROCESSING' && item.lease_token && item.lease_token !== leaseToken)
    ) {
      return false;
    }
    item.queue_status = 'SKIPPED';
    item.lease_token = null;
    item.lease_expires_at = null;
    item.error_details = errorDetails;
    item.updated_at = nowIso;
    return true;
  }

  // ==========================================
  // Configurable Publishing Schedule Settings
  // ==========================================

  static async getPublishingScheduleSettings(): Promise<PublishingScheduleSettings> {
    const d1 = getD1Database();
    if (d1) {
      try {
        const row = await d1
          .prepare('SELECT * FROM publishing_schedule_settings WHERE id = ? LIMIT 1')
          .bind('default')
          .first<any>();
        if (row) {
          const rawSlots = row.slots_json || row.target_slots;
          return {
            id: row.id,
            is_enabled: Boolean(row.is_enabled),
            daily_target: Number(row.daily_target),
            timezone: row.timezone,
            slots: typeof rawSlots === 'string' ? JSON.parse(rawSlots) : (rawSlots || ['12:00', '18:30']),
            min_interval_hours: Number(row.min_interval_hours),
            weekly_target: Number(row.weekly_target),
            apply_to_historical: Boolean(row.apply_to_historical),
            apply_to_new: Boolean(row.apply_to_new),
            created_at: row.created_at,
            updated_at: row.updated_at,
          };
        }
      } catch {
        // Table does not exist in legacy/in-memory test databases before migration 0015
      }
    }
    return { ...store.publishingScheduleSettings };
  }

  static async updatePublishingScheduleSettings(
    updates: Partial<PublishingScheduleSettings>
  ): Promise<PublishingScheduleSettings> {
    const current = await this.getPublishingScheduleSettings();
    const updated: PublishingScheduleSettings = {
      ...current,
      ...updates,
      updated_at: new Date().toISOString(),
    };

    const d1 = getD1Database();
    if (d1) {
      await d1
        .prepare(`
          INSERT INTO publishing_schedule_settings (
            id, is_enabled, daily_target, timezone, slots_json, min_interval_hours,
            weekly_target, apply_to_historical, apply_to_new, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(id) DO UPDATE SET
            is_enabled = excluded.is_enabled,
            daily_target = excluded.daily_target,
            timezone = excluded.timezone,
            slots_json = excluded.slots_json,
            min_interval_hours = excluded.min_interval_hours,
            weekly_target = excluded.weekly_target,
            apply_to_historical = excluded.apply_to_historical,
            apply_to_new = excluded.apply_to_new,
            updated_at = excluded.updated_at
        `)
        .bind(
          'default',
          updated.is_enabled ? 1 : 0,
          updated.daily_target,
          updated.timezone,
          JSON.stringify(updated.slots),
          updated.min_interval_hours,
          updated.weekly_target,
          updated.apply_to_historical ? 1 : 0,
          updated.apply_to_new ? 1 : 0,
          updated.updated_at
        )
        .run();

      if (updates.daily_target !== undefined) {
        try {
          await d1
            .prepare(`UPDATE automation_settings SET max_uploads_per_day = ?, updated_at = ? WHERE id = 'default'`)
            .bind(updated.daily_target, updated.updated_at)
            .run();
        } catch {
          // Safe fallback if automation_settings is absent in isolated unit tests
        }
      }
    }

    store.publishingScheduleSettings = { ...updated };
    if (updates.daily_target !== undefined) {
      store.automation.max_uploads_per_day = updated.daily_target;
      store.automation.updated_at = updated.updated_at;
    }
    return updated;
  }

  // ==========================================
  // Global Upload Registry (Duplicate Prevention)
  // ==========================================

  static async getUploadRegistryByShortcode(shortcode: string): Promise<UploadRegistryRecord | null> {
    const clean = shortcode.trim();
    const d1 = getD1Database();
    if (d1) {
      const row = await d1
        .prepare('SELECT * FROM upload_registry WHERE shortcode = ? LIMIT 1')
        .bind(clean)
        .first<any>();
      if (!row) return null;
      return {
        id: row.id,
        shortcode: row.shortcode,
        reel_id: row.reel_id,
        instagram_media_id: row.instagram_media_id,
        drive_file_id: row.drive_file_id,
        drive_md5_checksum: row.drive_md5_checksum ?? null,
        youtube_video_id: row.youtube_video_id,
        youtube_video_url: row.youtube_video_url,
        target_youtube_channel: row.target_youtube_channel,
        acquisition_source: row.acquisition_source,
        publishing_status: row.publishing_status,
        job_id: row.job_id,
        upload_timestamp: row.upload_timestamp,
        created_at: row.created_at,
        updated_at: row.updated_at,
      };
    }
    return store.uploadRegistry.get(clean) || null;
  }

  static async getUploadRegistryByReelId(reelId: string): Promise<UploadRegistryRecord | null> {
    const clean = reelId.trim();
    const d1 = getD1Database();
    if (d1) {
      const row = await d1
        .prepare('SELECT * FROM upload_registry WHERE reel_id = ? LIMIT 1')
        .bind(clean)
        .first<any>();
      if (!row) return null;
      return {
        id: row.id,
        shortcode: row.shortcode,
        reel_id: row.reel_id,
        instagram_media_id: row.instagram_media_id,
        drive_file_id: row.drive_file_id,
        drive_md5_checksum: row.drive_md5_checksum ?? null,
        youtube_video_id: row.youtube_video_id,
        youtube_video_url: row.youtube_video_url,
        target_youtube_channel: row.target_youtube_channel,
        acquisition_source: row.acquisition_source,
        publishing_status: row.publishing_status,
        job_id: row.job_id,
        upload_timestamp: row.upload_timestamp,
        created_at: row.created_at,
        updated_at: row.updated_at,
      };
    }
    for (const record of store.uploadRegistry.values()) {
      if (record.reel_id === clean) return { ...record };
    }
    return null;
  }

  static async listUploadRegistryRecords(): Promise<UploadRegistryRecord[]> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1.prepare('SELECT * FROM upload_registry ORDER BY created_at ASC').all<any>();
      return (res.results || []).map((row) => ({
        id: row.id,
        shortcode: row.shortcode,
        reel_id: row.reel_id,
        instagram_media_id: row.instagram_media_id,
        drive_file_id: row.drive_file_id,
        drive_md5_checksum: row.drive_md5_checksum ?? null,
        youtube_video_id: row.youtube_video_id,
        youtube_video_url: row.youtube_video_url,
        target_youtube_channel: row.target_youtube_channel,
        acquisition_source: row.acquisition_source,
        publishing_status: row.publishing_status,
        job_id: row.job_id,
        upload_timestamp: row.upload_timestamp,
        created_at: row.created_at,
        updated_at: row.updated_at,
      }));
    }
    return Array.from(store.uploadRegistry.values()).map((r) => ({ ...r }));
  }

  static async findUploadRegistryConflict(params: {
    shortcode?: string | null;
    reelId?: string | null;
    driveFileId?: string | null;
    driveMd5Checksum?: string | null;
  }): Promise<{
    record: UploadRegistryRecord;
    matchedKey: 'reel_id' | 'drive_file_id' | 'drive_md5_checksum';
  } | null> {
    const cleanShortcode = params.shortcode?.trim() || '';
    const cleanReelId = params.reelId?.trim() || (cleanShortcode ? `reel_${cleanShortcode}` : '');
    const cleanDriveFileId = params.driveFileId?.trim() || '';
    const cleanMd5 = params.driveMd5Checksum?.trim().toLowerCase() || '';

    const all = await this.listUploadRegistryRecords();
    for (const r of all) {
      const activeOrDone =
        r.publishing_status === 'PUBLISHED' ||
        r.publishing_status === 'PROCESSING' ||
        r.publishing_status === 'RECONCILIATION_REQUIRED' ||
        Boolean(r.youtube_video_id);
      if (!activeOrDone) continue;

      if (
        (cleanShortcode && r.shortcode === cleanShortcode) ||
        (cleanReelId && r.reel_id === cleanReelId)
      ) {
        return { record: r, matchedKey: 'reel_id' };
      }
      if (cleanDriveFileId && r.drive_file_id && r.drive_file_id.trim() === cleanDriveFileId) {
        return { record: r, matchedKey: 'drive_file_id' };
      }
      if (cleanMd5 && r.drive_md5_checksum && r.drive_md5_checksum.trim().toLowerCase() === cleanMd5) {
        return { record: r, matchedKey: 'drive_md5_checksum' };
      }
    }
    return null;
  }

  static async upsertUploadRegistry(
    record: Partial<UploadRegistryRecord> & { shortcode: string; reel_id: string }
  ): Promise<UploadRegistryRecord> {
    const nowIso = new Date().toISOString();
    const existing = await this.getUploadRegistryByShortcode(record.shortcode);

    // Hard immutability protection for completed or reconciliation-held registry records:
    // never silently downgrade PUBLISHED, and never downgrade RECONCILIATION_REQUIRED to FAILED/PROCESSING/PENDING.
    let resolvedStatus = record.publishing_status ?? existing?.publishing_status ?? 'PROCESSING';
    let preserveExistingIdentifiers = false;
    if (existing?.publishing_status === 'PUBLISHED') {
      resolvedStatus = 'PUBLISHED';
      preserveExistingIdentifiers = true;
    } else if (
      existing?.publishing_status === 'RECONCILIATION_REQUIRED' &&
      resolvedStatus !== 'PUBLISHED' &&
      resolvedStatus !== 'DUPLICATE_ALREADY_PUBLISHED'
    ) {
      resolvedStatus = 'RECONCILIATION_REQUIRED';
      preserveExistingIdentifiers = true;
    }

    const updated: UploadRegistryRecord = {
      id: existing?.id || record.id || `reg_${crypto.randomUUID()}`,
      shortcode: record.shortcode,
      reel_id: existing?.reel_id || record.reel_id,
      instagram_media_id: record.instagram_media_id ?? existing?.instagram_media_id ?? null,
      drive_file_id: preserveExistingIdentifiers
        ? (existing?.drive_file_id ?? record.drive_file_id ?? null)
        : (record.drive_file_id ?? existing?.drive_file_id ?? null),
      drive_md5_checksum: preserveExistingIdentifiers
        ? (existing?.drive_md5_checksum ?? record.drive_md5_checksum ?? null)
        : (record.drive_md5_checksum ?? existing?.drive_md5_checksum ?? null),
      youtube_video_id: preserveExistingIdentifiers
        ? (existing?.youtube_video_id ?? record.youtube_video_id ?? null)
        : (record.youtube_video_id ?? existing?.youtube_video_id ?? null),
      youtube_video_url: preserveExistingIdentifiers
        ? (existing?.youtube_video_url ?? record.youtube_video_url ?? null)
        : (record.youtube_video_url ?? existing?.youtube_video_url ?? null),
      target_youtube_channel: preserveExistingIdentifiers
        ? (existing?.target_youtube_channel ?? record.target_youtube_channel ?? null)
        : (record.target_youtube_channel ?? existing?.target_youtube_channel ?? null),
      acquisition_source: existing?.acquisition_source ?? record.acquisition_source ?? 'MANUAL_URL',
      publishing_status: resolvedStatus,
      job_id: preserveExistingIdentifiers
        ? (existing?.job_id ?? record.job_id ?? null)
        : (record.job_id ?? existing?.job_id ?? null),
      upload_timestamp: preserveExistingIdentifiers
        ? (existing?.upload_timestamp ?? record.upload_timestamp ?? null)
        : (record.upload_timestamp ?? existing?.upload_timestamp ?? null),
      created_at: existing?.created_at || nowIso,
      updated_at: nowIso,
    };

    const d1 = getD1Database();
    if (d1) {
      await d1
        .prepare(`
          INSERT INTO upload_registry (
            id, shortcode, reel_id, instagram_media_id, drive_file_id,
            youtube_video_id, youtube_video_url, target_youtube_channel,
            acquisition_source, publishing_status, job_id, upload_timestamp,
            created_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(shortcode) DO UPDATE SET
            reel_id = upload_registry.reel_id,
            instagram_media_id = COALESCE(upload_registry.instagram_media_id, excluded.instagram_media_id),
            drive_file_id = COALESCE(upload_registry.drive_file_id, excluded.drive_file_id),
            youtube_video_id = COALESCE(upload_registry.youtube_video_id, excluded.youtube_video_id),
            youtube_video_url = COALESCE(upload_registry.youtube_video_url, excluded.youtube_video_url),
            target_youtube_channel = COALESCE(upload_registry.target_youtube_channel, excluded.target_youtube_channel),
            acquisition_source = upload_registry.acquisition_source,
            publishing_status = CASE
              WHEN upload_registry.publishing_status = 'PUBLISHED' THEN 'PUBLISHED'
              WHEN upload_registry.publishing_status = 'RECONCILIATION_REQUIRED'
                AND excluded.publishing_status NOT IN ('PUBLISHED', 'DUPLICATE_ALREADY_PUBLISHED')
                THEN 'RECONCILIATION_REQUIRED'
              ELSE excluded.publishing_status
            END,
            job_id = COALESCE(upload_registry.job_id, excluded.job_id),
            upload_timestamp = COALESCE(upload_registry.upload_timestamp, excluded.upload_timestamp),
            updated_at = excluded.updated_at
        `)
        .bind(
          updated.id,
          updated.shortcode,
          updated.reel_id,
          updated.instagram_media_id,
          updated.drive_file_id,
          updated.youtube_video_id,
          updated.youtube_video_url,
          updated.target_youtube_channel,
          updated.acquisition_source,
          updated.publishing_status,
          updated.job_id,
          updated.upload_timestamp,
          updated.created_at,
          updated.updated_at
        )
        .run();

      if (updated.drive_md5_checksum) {
        try {
          await d1
            .prepare(
              'UPDATE upload_registry SET drive_md5_checksum = COALESCE(drive_md5_checksum, ?) WHERE shortcode = ?'
            )
            .bind(updated.drive_md5_checksum.trim().toLowerCase(), updated.shortcode)
            .run();
        } catch {
          // Graceful fallback on pre-0024 schemas
        }
      }
    }

    store.uploadRegistry.set(updated.shortcode, { ...updated });
    return updated;
  }

  /**
   * Atomically attempts to claim an upload_registry entry for PROCESSING.
   * Enforces multi-key uniqueness across shortcode, reel_id, drive_file_id, and drive_md5_checksum:
   * - Never reclaims PUBLISHED, PROCESSING, or RECONCILIATION_REQUIRED rows.
   * - Checks existing drive_file_id and drive_md5_checksum conflicts before insert AND catches
   *   SQLite partial unique index collisions cleanly across concurrent Worker isolates.
   */
  static async tryClaimUploadRegistry(
    record: Partial<UploadRegistryRecord> & { shortcode: string; reel_id: string }
  ): Promise<{ claimed: boolean; record: UploadRegistryRecord }> {
    const nowIso = new Date().toISOString();
    const cleanMd5 = record.drive_md5_checksum?.trim().toLowerCase() || null;
    const candidate: UploadRegistryRecord = {
      id: record.id || `reg_${crypto.randomUUID()}`,
      shortcode: record.shortcode,
      reel_id: record.reel_id,
      instagram_media_id: record.instagram_media_id ?? null,
      drive_file_id: record.drive_file_id?.trim() || null,
      drive_md5_checksum: cleanMd5,
      youtube_video_id: null,
      youtube_video_url: null,
      target_youtube_channel: record.target_youtube_channel ?? null,
      acquisition_source: record.acquisition_source ?? 'MANUAL_URL',
      publishing_status: 'PROCESSING',
      job_id: record.job_id ?? null,
      upload_timestamp: null,
      created_at: nowIso,
      updated_at: nowIso,
    };

    const conflict = await this.findUploadRegistryConflict({
      shortcode: candidate.shortcode,
      reelId: candidate.reel_id,
      driveFileId: candidate.drive_file_id,
      driveMd5Checksum: candidate.drive_md5_checksum,
    });
    if (conflict) {
      return { claimed: false, record: conflict.record };
    }

    const mapRow = (row: any): UploadRegistryRecord => ({
      id: row.id,
      shortcode: row.shortcode,
      reel_id: row.reel_id,
      instagram_media_id: row.instagram_media_id,
      drive_file_id: row.drive_file_id,
      drive_md5_checksum: row.drive_md5_checksum ?? null,
      youtube_video_id: row.youtube_video_id,
      youtube_video_url: row.youtube_video_url,
      target_youtube_channel: row.target_youtube_channel,
      acquisition_source: row.acquisition_source,
      publishing_status: row.publishing_status,
      job_id: row.job_id,
      upload_timestamp: row.upload_timestamp,
      created_at: row.created_at,
      updated_at: row.updated_at,
    });

    const d1 = getD1Database();
    if (d1) {
      let inserted: any = null;
      try {
        inserted = await d1
          .prepare(`
            INSERT INTO upload_registry (
              id, shortcode, reel_id, instagram_media_id, drive_file_id, drive_md5_checksum,
              youtube_video_id, youtube_video_url, target_youtube_channel,
              acquisition_source, publishing_status, job_id, upload_timestamp,
              created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?, 'PROCESSING', ?, NULL, ?, ?)
            ON CONFLICT(shortcode) DO NOTHING
            RETURNING *
          `)
          .bind(
            candidate.id,
            candidate.shortcode,
            candidate.reel_id,
            candidate.instagram_media_id,
            candidate.drive_file_id,
            candidate.drive_md5_checksum,
            candidate.target_youtube_channel,
            candidate.acquisition_source,
            candidate.job_id,
            nowIso,
            nowIso
          )
          .first<any>();
      } catch (err: any) {
        const msg = String(err?.message || '');
        if (/no such column:\s*drive_md5_checksum/i.test(msg)) {
          inserted = await d1
            .prepare(`
              INSERT INTO upload_registry (
                id, shortcode, reel_id, instagram_media_id, drive_file_id,
                youtube_video_id, youtube_video_url, target_youtube_channel,
                acquisition_source, publishing_status, job_id, upload_timestamp,
                created_at, updated_at
              ) VALUES (?, ?, ?, ?, ?, NULL, NULL, ?, ?, 'PROCESSING', ?, NULL, ?, ?)
              ON CONFLICT(shortcode) DO NOTHING
              RETURNING *
            `)
            .bind(
              candidate.id,
              candidate.shortcode,
              candidate.reel_id,
              candidate.instagram_media_id,
              candidate.drive_file_id,
              candidate.target_youtube_channel,
              candidate.acquisition_source,
              candidate.job_id,
              nowIso,
              nowIso
            )
            .first<any>();
        } else {
          const lostConflict = await this.findUploadRegistryConflict({
            shortcode: candidate.shortcode,
            reelId: candidate.reel_id,
            driveFileId: candidate.drive_file_id,
            driveMd5Checksum: candidate.drive_md5_checksum,
          });
          return { claimed: false, record: lostConflict?.record || candidate };
        }
      }

      if (inserted) {
        const mapped = mapRow(inserted);
        store.uploadRegistry.set(mapped.shortcode, { ...mapped });
        return { claimed: true, record: mapped };
      }

      // Only atomic reclaim from explicit FAILED state (never PUBLISHED, PROCESSING, or RECONCILIATION_REQUIRED)
      let reclaimed: any = null;
      try {
        reclaimed = await d1
          .prepare(`
            UPDATE upload_registry
            SET publishing_status = 'PROCESSING',
                instagram_media_id = COALESCE(?, instagram_media_id),
                drive_file_id = COALESCE(?, drive_file_id),
                drive_md5_checksum = COALESCE(?, drive_md5_checksum),
                acquisition_source = ?,
                job_id = COALESCE(?, job_id),
                target_youtube_channel = COALESCE(?, target_youtube_channel),
                updated_at = ?
            WHERE shortcode = ? AND publishing_status = 'FAILED'
            RETURNING *
          `)
          .bind(
            candidate.instagram_media_id,
            candidate.drive_file_id,
            candidate.drive_md5_checksum,
            candidate.acquisition_source,
            candidate.job_id,
            candidate.target_youtube_channel,
            nowIso,
            candidate.shortcode
          )
          .first<any>();
      } catch (err: any) {
        const msg = String(err?.message || '');
        if (/no such column:\s*drive_md5_checksum/i.test(msg)) {
          reclaimed = await d1
            .prepare(`
              UPDATE upload_registry
              SET publishing_status = 'PROCESSING',
                  instagram_media_id = COALESCE(?, instagram_media_id),
                  drive_file_id = COALESCE(?, drive_file_id),
                  acquisition_source = ?,
                  job_id = COALESCE(?, job_id),
                  target_youtube_channel = COALESCE(?, target_youtube_channel),
                  updated_at = ?
              WHERE shortcode = ? AND publishing_status = 'FAILED'
              RETURNING *
            `)
            .bind(
              candidate.instagram_media_id,
              candidate.drive_file_id,
              candidate.acquisition_source,
              candidate.job_id,
              candidate.target_youtube_channel,
              nowIso,
              candidate.shortcode
            )
            .first<any>();
        } else {
          const lostConflict = await this.findUploadRegistryConflict({
            shortcode: candidate.shortcode,
            reelId: candidate.reel_id,
            driveFileId: candidate.drive_file_id,
            driveMd5Checksum: candidate.drive_md5_checksum,
          });
          return { claimed: false, record: lostConflict?.record || candidate };
        }
      }

      if (reclaimed) {
        const mapped = mapRow(reclaimed);
        store.uploadRegistry.set(mapped.shortcode, { ...mapped });
        return { claimed: true, record: mapped };
      }

      const existing = await this.getUploadRegistryByShortcode(candidate.shortcode);
      return { claimed: false, record: existing || candidate };
    }

    // Synchronous atomic check-and-set in in-memory fallback store
    const existing = store.uploadRegistry.get(candidate.shortcode);
    if (!existing) {
      store.uploadRegistry.set(candidate.shortcode, { ...candidate });
      return { claimed: true, record: { ...candidate } };
    }

    if (existing.publishing_status === 'FAILED') {
      const updated: UploadRegistryRecord = {
        ...existing,
        publishing_status: 'PROCESSING',
        instagram_media_id: candidate.instagram_media_id ?? existing.instagram_media_id,
        drive_file_id: candidate.drive_file_id ?? existing.drive_file_id,
        drive_md5_checksum: candidate.drive_md5_checksum ?? existing.drive_md5_checksum,
        acquisition_source: candidate.acquisition_source,
        job_id: candidate.job_id ?? existing.job_id,
        target_youtube_channel: candidate.target_youtube_channel ?? existing.target_youtube_channel,
        updated_at: nowIso,
      };
      store.uploadRegistry.set(candidate.shortcode, updated);
      return { claimed: true, record: { ...updated } };
    }

    return { claimed: false, record: { ...existing } };
  }

  /**
   * Retrieves the daily publishing quota record for a given IST date string (YYYY-MM-DD).
   */
  static async getDailyPublishingQuota(istDate: string): Promise<DailyPublishingQuota | null> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare('SELECT * FROM daily_publishing_quota WHERE ist_date = ?')
        .bind(istDate)
        .first<any>();
      if (!res) return null;
      return {
        ist_date: res.ist_date,
        successful_uploads_count: Number(res.successful_uploads_count || 0),
        max_limit: Number(res.max_limit || 2),
        updated_at: res.updated_at,
      };
    } else {
      const q = store.dailyPublishingQuota.get(istDate);
      return q ? { ...q } : null;
    }
  }

  private static ensuredQuotaSchemaD1 = new WeakSet<object>();

  private static async ensureGlobalQuotaSchema(d1: D1Database): Promise<void> {
    if (this.ensuredQuotaSchemaD1.has(d1)) return;
    await d1.batch([
      d1.prepare(`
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
        )
      `),
      d1.prepare(
        `CREATE UNIQUE INDEX IF NOT EXISTS idx_global_res_date_slot ON global_publishing_slot_reservations(ist_date, slot_index)`
      ),
      d1.prepare(
        `CREATE UNIQUE INDEX IF NOT EXISTS idx_global_res_reel_key ON global_publishing_slot_reservations(reel_key) WHERE reel_key IS NOT NULL`
      ),
      d1.prepare(
        `CREATE INDEX IF NOT EXISTS idx_global_res_status_time ON global_publishing_slot_reservations(status, ist_date, reserved_at_ms)`
      ),
      d1.prepare(`
        CREATE TABLE IF NOT EXISTS global_publishing_quota_receipts (
          canonical_key TEXT PRIMARY KEY,
          root_key TEXT NOT NULL,
          ist_date TEXT NOT NULL,
          created_at TEXT NOT NULL DEFAULT (datetime('now'))
        )
      `),
      d1.prepare(
        `CREATE INDEX IF NOT EXISTS idx_global_quota_receipts_root ON global_publishing_quota_receipts(root_key)`
      ),
      d1.prepare(
        `CREATE INDEX IF NOT EXISTS idx_global_quota_receipts_date ON global_publishing_quota_receipts(ist_date)`
      ),
    ]);
    this.ensuredQuotaSchemaD1.add(d1);
  }

  private static mapSlotReservationRow(row: any): GlobalSlotReservationRecord {
    return {
      reservation_id: row.reservation_id,
      ist_date: row.ist_date,
      slot_index: Number(row.slot_index),
      slot_time: row.slot_time,
      source: row.source,
      reel_key: row.reel_key ?? null,
      youtube_video_id: row.youtube_video_id ?? null,
      status: row.status as 'RESERVED' | 'CONFIRMED' | 'AMBIGUOUS',
      lease_expires_at: Number(row.lease_expires_at),
      reserved_at_ms: Number(row.reserved_at_ms),
      confirmed_at_ms: row.confirmed_at_ms !== null && row.confirmed_at_ms !== undefined ? Number(row.confirmed_at_ms) : null,
      reason: row.reason ?? null,
      created_at: row.created_at,
      updated_at: row.updated_at,
    };
  }

  private static async pruneExpiredSlotReservationsD1(d1: D1Database, nowMs: number): Promise<void> {
    try {
      await d1
        .prepare(`
          DELETE FROM global_publishing_slot_reservations
          WHERE status = 'RESERVED'
            AND lease_expires_at <= ?
            AND (
              reel_key IS NULL OR (
                NOT EXISTS (
                  SELECT 1 FROM upload_registry ur
                  WHERE ('sc:' || ur.shortcode = reel_key OR 'reel:' || ur.reel_id = reel_key OR 'drv:' || ur.drive_file_id = reel_key)
                    AND ur.publishing_status IN ('PUBLISHED', 'RECONCILIATION_REQUIRED')
                )
                AND NOT EXISTS (
                  SELECT 1 FROM upload_jobs uj
                  WHERE ('sc:' || uj.shortcode = reel_key OR 'reel:' || uj.reel_id = reel_key OR 'drv:' || uj.drive_file_id = reel_key OR 'job:' || uj.id = reel_key)
                    AND uj.status = 'AMBIGUOUS_UPLOAD'
                )
              )
            )
        `)
        .bind(nowMs)
        .run();
    } catch {
      // Fallback for pre-0015 schemas without upload_registry
      await d1
        .prepare(`DELETE FROM global_publishing_slot_reservations WHERE status = 'RESERVED' AND lease_expires_at <= ?`)
        .bind(nowMs)
        .run();
    }
  }

  static async getGlobalSlotReservations(options?: {
    istDates?: string[];
    nowMs?: number;
  }): Promise<GlobalSlotReservationRecord[]> {
    const nowMs = options?.nowMs ?? Date.now();
    const d1 = getD1Database();
    if (d1) {
      await this.ensureGlobalQuotaSchema(d1);
      await this.pruneExpiredSlotReservationsD1(d1, nowMs);
      let sql = `
        SELECT * FROM global_publishing_slot_reservations
        WHERE (status IN ('CONFIRMED', 'AMBIGUOUS') OR (status = 'RESERVED' AND lease_expires_at > ?))
      `;
      const binds: any[] = [nowMs];
      if (options?.istDates && options.istDates.length > 0) {
        const placeholders = options.istDates.map(() => '?').join(', ');
        sql += ` AND ist_date IN (${placeholders})`;
        binds.push(...options.istDates);
      }
      sql += ' ORDER BY COALESCE(confirmed_at_ms, reserved_at_ms) DESC';
      const res = await d1.prepare(sql).bind(...binds).all<any>();
      return res.results.map((r) => this.mapSlotReservationRow(r));
    }

    const datesSet = options?.istDates ? new Set(options.istDates) : null;
    for (const [id, rec] of store.globalSlotReservations.entries()) {
      if (rec.status === 'RESERVED' && rec.lease_expires_at <= nowMs) {
        store.globalSlotReservations.delete(id);
      }
    }
    return Array.from(store.globalSlotReservations.values())
      .filter((r) => !datesSet || datesSet.has(r.ist_date))
      .map((r) => ({ ...r }));
  }

  static async getGlobalSlotReservationByReelKey(reelKey: string): Promise<GlobalSlotReservationRecord | null> {
    const clean = reelKey.trim();
    if (!clean) return null;
    const d1 = getD1Database();
    if (d1) {
      await this.ensureGlobalQuotaSchema(d1);
      const row = await d1
        .prepare('SELECT * FROM global_publishing_slot_reservations WHERE reel_key = ? LIMIT 1')
        .bind(clean)
        .first<any>();
      return row ? this.mapSlotReservationRow(row) : null;
    }
    for (const r of store.globalSlotReservations.values()) {
      if (r.reel_key === clean) return { ...r };
    }
    return null;
  }

  /**
   * Atomically reserves a daily publishing slot inside D1 using SQLite single-statement
   * conditional INSERT + UNIQUE(ist_date, slot_index) + UNIQUE(reel_key) constraints.
   * Prevents concurrent Worker isolates from oversubscribing remaining daily/weekly slots
   * or violating the minimum cross-pipeline interval.
   */
  static async tryReserveGlobalPublishingSlot(params: {
    istDate: string;
    weeklyDates: string[];
    nowMs: number;
    dailyLimit: number;
    weeklyLimit: number;
    minIntervalMs: number;
    unmatchedExternalToday: number;
    unmatchedExternalWeek: number;
    candidateSlots: Array<{ slotIndex: number; slotTime: string }>;
    source: string;
    reelKey?: string | null;
    leaseTtlMs?: number;
  }): Promise<TryReserveSlotResult> {
    const nowIso = new Date(params.nowMs).toISOString();
    const leaseTtlMs = Math.max(30_000, params.leaseTtlMs ?? 600_000);
    const leaseExpiresAt = params.nowMs + leaseTtlMs;
    const cutoffMs = params.minIntervalMs > 0 ? params.nowMs - params.minIntervalMs : params.nowMs;
    const cleanReelKey = params.reelKey?.trim() || null;

    if (params.candidateSlots.length === 0) {
      return { acquired: false, code: 'NO_ELIGIBLE_SLOT' };
    }

    const d1 = getD1Database();
    if (d1) {
      await this.ensureGlobalQuotaSchema(d1);
      await this.pruneExpiredSlotReservationsD1(d1, params.nowMs);

      if (cleanReelKey) {
        const existingForReel = await d1
          .prepare(`
            SELECT * FROM global_publishing_slot_reservations
            WHERE reel_key = ?
              AND (status IN ('CONFIRMED', 'AMBIGUOUS') OR (status = 'RESERVED' AND lease_expires_at > ?))
            LIMIT 1
          `)
          .bind(cleanReelKey, params.nowMs)
          .first<any>();
        if (existingForReel) {
          return {
            acquired: false,
            code: 'DUPLICATE_REEL_RESERVATION',
            existing: this.mapSlotReservationRow(existingForReel),
          };
        }
      }

      const weeklyPlaceholders = params.weeklyDates.map(() => '?').join(', ');

      for (const candidate of params.candidateSlots) {
        const reservationId = `res_${crypto.randomUUID()}`;
        const inserted = await d1
          .prepare(`
            INSERT INTO global_publishing_slot_reservations (
              reservation_id, ist_date, slot_index, slot_time, source, reel_key,
              status, lease_expires_at, reserved_at_ms, created_at, updated_at
            )
            SELECT ?, ?, ?, ?, ?, ?, 'RESERVED', ?, ?, ?, ?
            WHERE
              (
                SELECT COUNT(*) FROM global_publishing_slot_reservations
                WHERE ist_date = ?
                  AND (status IN ('CONFIRMED', 'AMBIGUOUS') OR (status = 'RESERVED' AND lease_expires_at > ?))
              ) + ? < ?
              AND (
                SELECT COUNT(*) FROM global_publishing_slot_reservations
                WHERE ist_date IN (${weeklyPlaceholders})
                  AND (status IN ('CONFIRMED', 'AMBIGUOUS') OR (status = 'RESERVED' AND lease_expires_at > ?))
              ) + ? < ?
              AND NOT EXISTS (
                SELECT 1 FROM global_publishing_slot_reservations r_int
                WHERE (
                  r_int.status IN ('CONFIRMED', 'AMBIGUOUS')
                  OR (r_int.status = 'RESERVED' AND r_int.lease_expires_at > ?)
                )
                  AND COALESCE(r_int.confirmed_at_ms, r_int.reserved_at_ms) <= ?
                  AND COALESCE(r_int.confirmed_at_ms, r_int.reserved_at_ms) > ?
              )
              AND (
                ? IS NULL OR NOT EXISTS (
                  SELECT 1 FROM global_publishing_slot_reservations r_dup
                  WHERE r_dup.reel_key = ?
                )
              )
            ON CONFLICT DO NOTHING
            RETURNING *
          `)
          .bind(
            reservationId,
            params.istDate,
            candidate.slotIndex,
            candidate.slotTime,
            params.source,
            cleanReelKey,
            leaseExpiresAt,
            params.nowMs,
            nowIso,
            nowIso,
            params.istDate,
            params.nowMs,
            params.unmatchedExternalToday,
            params.dailyLimit,
            ...params.weeklyDates,
            params.nowMs,
            params.unmatchedExternalWeek,
            params.weeklyLimit,
            params.nowMs,
            params.nowMs,
            cutoffMs,
            cleanReelKey,
            cleanReelKey
          )
          .first<any>();

        if (inserted) {
          return {
            acquired: true,
            code: 'RESERVED',
            reservation: this.mapSlotReservationRow(inserted),
          };
        }
      }

      // Diagnose exact denial reason after atomic race failure
      if (cleanReelKey) {
        const dupRow = await this.getGlobalSlotReservationByReelKey(cleanReelKey);
        if (dupRow && (dupRow.status !== 'RESERVED' || dupRow.lease_expires_at > params.nowMs)) {
          return { acquired: false, code: 'DUPLICATE_REEL_RESERVATION', existing: dupRow };
        }
      }

      const activeTodayRow = await d1
        .prepare(`
          SELECT COUNT(*) AS cnt FROM global_publishing_slot_reservations
          WHERE ist_date = ? AND (status IN ('CONFIRMED', 'AMBIGUOUS') OR (status = 'RESERVED' AND lease_expires_at > ?))
        `)
        .bind(params.istDate, params.nowMs)
        .first<{ cnt: number }>();
      if (Number(activeTodayRow?.cnt || 0) + params.unmatchedExternalToday >= params.dailyLimit) {
        return { acquired: false, code: 'DAILY_CAP_REACHED' };
      }

      const activeWeekRow = await d1
        .prepare(`
          SELECT COUNT(*) AS cnt FROM global_publishing_slot_reservations
          WHERE ist_date IN (${weeklyPlaceholders})
            AND (status IN ('CONFIRMED', 'AMBIGUOUS') OR (status = 'RESERVED' AND lease_expires_at > ?))
        `)
        .bind(...params.weeklyDates, params.nowMs)
        .first<{ cnt: number }>();
      if (Number(activeWeekRow?.cnt || 0) + params.unmatchedExternalWeek >= params.weeklyLimit) {
        return { acquired: false, code: 'WEEKLY_CAP_REACHED' };
      }

      if (params.minIntervalMs > 0) {
        const recentIntervalRow = await d1
          .prepare(`
            SELECT COALESCE(confirmed_at_ms, reserved_at_ms) AS ts FROM global_publishing_slot_reservations
            WHERE (status IN ('CONFIRMED', 'AMBIGUOUS') OR (status = 'RESERVED' AND lease_expires_at > ?))
              AND COALESCE(confirmed_at_ms, reserved_at_ms) <= ?
              AND COALESCE(confirmed_at_ms, reserved_at_ms) > ?
            ORDER BY ts DESC LIMIT 1
          `)
          .bind(params.nowMs, params.nowMs, cutoffMs)
          .first<{ ts: number }>();
        if (recentIntervalRow) {
          const retryAfterMs = Math.max(0, Number(recentIntervalRow.ts) + params.minIntervalMs - params.nowMs);
          return { acquired: false, code: 'MIN_INTERVAL_NOT_ELAPSED', retryAfterMs };
        }
      }

      return { acquired: false, code: 'DAILY_CAP_REACHED' };
    }

    // Synchronous in-memory fallback store enforcement
    for (const [id, r] of store.globalSlotReservations.entries()) {
      if (r.status === 'RESERVED' && r.lease_expires_at <= params.nowMs) {
        store.globalSlotReservations.delete(id);
      }
    }
    const allActive = Array.from(store.globalSlotReservations.values());
    if (cleanReelKey) {
      const dup = allActive.find((r) => r.reel_key === cleanReelKey);
      if (dup) {
        return { acquired: false, code: 'DUPLICATE_REEL_RESERVATION', existing: { ...dup } };
      }
    }
    const activeToday = allActive.filter((r) => r.ist_date === params.istDate);
    if (activeToday.length + params.unmatchedExternalToday >= params.dailyLimit) {
      return { acquired: false, code: 'DAILY_CAP_REACHED' };
    }
    const weekSet = new Set(params.weeklyDates);
    const activeWeek = allActive.filter((r) => weekSet.has(r.ist_date));
    if (activeWeek.length + params.unmatchedExternalWeek >= params.weeklyLimit) {
      return { acquired: false, code: 'WEEKLY_CAP_REACHED' };
    }
    if (params.minIntervalMs > 0) {
      const blocking = allActive.find((r) => {
        const ts = r.confirmed_at_ms ?? r.reserved_at_ms;
        return ts <= params.nowMs && ts > cutoffMs;
      });
      if (blocking) {
        const ts = blocking.confirmed_at_ms ?? blocking.reserved_at_ms;
        return {
          acquired: false,
          code: 'MIN_INTERVAL_NOT_ELAPSED',
          retryAfterMs: Math.max(0, ts + params.minIntervalMs - params.nowMs),
        };
      }
    }
    for (const candidate of params.candidateSlots) {
      const slotTaken = activeToday.some((r) => r.slot_index === candidate.slotIndex);
      if (!slotTaken) {
        const created: GlobalSlotReservationRecord = {
          reservation_id: `res_${crypto.randomUUID()}`,
          ist_date: params.istDate,
          slot_index: candidate.slotIndex,
          slot_time: candidate.slotTime,
          source: params.source,
          reel_key: cleanReelKey,
          youtube_video_id: null,
          status: 'RESERVED',
          lease_expires_at: leaseExpiresAt,
          reserved_at_ms: params.nowMs,
          confirmed_at_ms: null,
          reason: null,
          created_at: nowIso,
          updated_at: nowIso,
        };
        store.globalSlotReservations.set(created.reservation_id, created);
        return { acquired: true, code: 'RESERVED', reservation: { ...created } };
      }
    }
    return { acquired: false, code: 'DAILY_CAP_REACHED' };
  }

  static async bindGlobalPublishingSlotReelKey(
    reservationId: string,
    reelKey: string
  ): Promise<{ bound: boolean; existing?: GlobalSlotReservationRecord | null }> {
    const cleanKey = reelKey.trim();
    if (!reservationId || !cleanKey) return { bound: false };
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      await this.ensureGlobalQuotaSchema(d1);
      try {
        const updated = await d1
          .prepare(`
            UPDATE global_publishing_slot_reservations
            SET reel_key = ?, updated_at = ?
            WHERE reservation_id = ? AND status = 'RESERVED'
            RETURNING *
          `)
          .bind(cleanKey, nowIso, reservationId)
          .first<any>();
        return { bound: Boolean(updated) };
      } catch (err: any) {
        if (String(err?.message || '').toUpperCase().includes('CONSTRAINT') || String(err?.message || '').toUpperCase().includes('UNIQUE')) {
          const existing = await this.getGlobalSlotReservationByReelKey(cleanKey);
          return { bound: false, existing };
        }
        throw err;
      }
    }
    const existing = Array.from(store.globalSlotReservations.values()).find(
      (r) => r.reel_key === cleanKey && r.reservation_id !== reservationId
    );
    if (existing) return { bound: false, existing: { ...existing } };
    const row = store.globalSlotReservations.get(reservationId);
    if (!row || row.status !== 'RESERVED') return { bound: false };
    row.reel_key = cleanKey;
    row.updated_at = nowIso;
    return { bound: true };
  }

  static async confirmGlobalPublishingSlotReservation(
    reservationId: string,
    params?: { youtubeVideoId?: string | null; reelKey?: string | null; confirmedAtMs?: number }
  ): Promise<boolean> {
    if (!reservationId) return false;
    const nowMs = params?.confirmedAtMs ?? Date.now();
    const nowIso = new Date(nowMs).toISOString();
    const d1 = getD1Database();
    if (d1) {
      await this.ensureGlobalQuotaSchema(d1);
      try {
        const res = await d1
          .prepare(`
            UPDATE global_publishing_slot_reservations
            SET status = 'CONFIRMED',
                youtube_video_id = COALESCE(youtube_video_id, ?),
                reel_key = COALESCE(reel_key, ?),
                confirmed_at_ms = COALESCE(confirmed_at_ms, ?),
                updated_at = ?
            WHERE reservation_id = ? AND status IN ('RESERVED', 'AMBIGUOUS', 'CONFIRMED')
          `)
          .bind(params?.youtubeVideoId || null, params?.reelKey || null, nowMs, nowIso, reservationId)
          .run();
        return (res.meta?.changes ?? 0) > 0;
      } catch {
        // Fallback if reel_key already belongs to a sibling confirmed row: still confirm without overwriting reel_key
        const res = await d1
          .prepare(`
            UPDATE global_publishing_slot_reservations
            SET status = 'CONFIRMED',
                youtube_video_id = COALESCE(youtube_video_id, ?),
                confirmed_at_ms = COALESCE(confirmed_at_ms, ?),
                updated_at = ?
            WHERE reservation_id = ? AND status IN ('RESERVED', 'AMBIGUOUS', 'CONFIRMED')
          `)
          .bind(params?.youtubeVideoId || null, nowMs, nowIso, reservationId)
          .run();
        return (res.meta?.changes ?? 0) > 0;
      }
    }
    const row = store.globalSlotReservations.get(reservationId);
    if (!row) return false;
    row.status = 'CONFIRMED';
    if (params?.youtubeVideoId) row.youtube_video_id = row.youtube_video_id || params.youtubeVideoId;
    if (params?.reelKey && !Array.from(store.globalSlotReservations.values()).some((r) => r.reel_key === params.reelKey && r.reservation_id !== reservationId)) {
      row.reel_key = row.reel_key || params.reelKey;
    }
    row.confirmed_at_ms = row.confirmed_at_ms ?? nowMs;
    row.updated_at = nowIso;
    return true;
  }

  static async markGlobalPublishingSlotAmbiguous(
    reservationId: string,
    params?: { reason?: string | null; reelKey?: string | null; nowMs?: number }
  ): Promise<boolean> {
    if (!reservationId) return false;
    const nowMs = params?.nowMs ?? Date.now();
    const nowIso = new Date(nowMs).toISOString();
    const durableHorizonMs = nowMs + 365 * 24 * 3600_000;
    const d1 = getD1Database();
    if (d1) {
      await this.ensureGlobalQuotaSchema(d1);
      const res = await d1
        .prepare(`
          UPDATE global_publishing_slot_reservations
          SET status = 'AMBIGUOUS',
              reason = COALESCE(?, reason),
              reel_key = COALESCE(reel_key, ?),
              lease_expires_at = ?,
              updated_at = ?
          WHERE reservation_id = ? AND status IN ('RESERVED', 'AMBIGUOUS')
        `)
        .bind(params?.reason || null, params?.reelKey || null, durableHorizonMs, nowIso, reservationId)
        .run();
      return (res.meta?.changes ?? 0) > 0;
    }
    const row = store.globalSlotReservations.get(reservationId);
    if (!row || row.status === 'CONFIRMED') return false;
    row.status = 'AMBIGUOUS';
    if (params?.reason) row.reason = params.reason;
    if (params?.reelKey) row.reel_key = row.reel_key || params.reelKey;
    row.lease_expires_at = durableHorizonMs;
    row.updated_at = nowIso;
    return true;
  }

  static async releaseGlobalPublishingSlotReservation(reservationId: string): Promise<boolean> {
    if (!reservationId) return false;
    const d1 = getD1Database();
    if (d1) {
      await this.ensureGlobalQuotaSchema(d1);
      // Strictly ONLY release non-ambiguous, unconfirmed RESERVED leases
      const res = await d1
        .prepare(`DELETE FROM global_publishing_slot_reservations WHERE reservation_id = ? AND status = 'RESERVED'`)
        .bind(reservationId)
        .run();
      return (res.meta?.changes ?? 0) > 0;
    }
    const row = store.globalSlotReservations.get(reservationId);
    if (row && row.status === 'RESERVED') {
      store.globalSlotReservations.delete(reservationId);
      return true;
    }
    return false;
  }

  static async reconcileConfirmAmbiguousSlotReservation(params: {
    reelKeys: string[];
    youtubeVideoId?: string | null;
    confirmedAtMs?: number;
  }): Promise<boolean> {
    const keys = params.reelKeys.map((k) => k.trim()).filter(Boolean);
    if (keys.length === 0) return false;
    const nowMs = params.confirmedAtMs ?? Date.now();
    const nowIso = new Date(nowMs).toISOString();
    const d1 = getD1Database();
    if (d1) {
      await this.ensureGlobalQuotaSchema(d1);
      const placeholders = keys.map(() => '?').join(', ');
      const res = await d1
        .prepare(`
          UPDATE global_publishing_slot_reservations
          SET status = 'CONFIRMED',
              youtube_video_id = COALESCE(youtube_video_id, ?),
              confirmed_at_ms = COALESCE(confirmed_at_ms, ?),
              updated_at = ?
          WHERE reel_key IN (${placeholders}) AND status IN ('RESERVED', 'AMBIGUOUS')
        `)
        .bind(params.youtubeVideoId || null, nowMs, nowIso, ...keys)
        .run();
      return (res.meta?.changes ?? 0) > 0;
    }
    const keySet = new Set(keys);
    let updated = false;
    for (const r of store.globalSlotReservations.values()) {
      if (r.reel_key && keySet.has(r.reel_key) && r.status !== 'CONFIRMED') {
        r.status = 'CONFIRMED';
        r.youtube_video_id = r.youtube_video_id || params.youtubeVideoId || null;
        r.confirmed_at_ms = r.confirmed_at_ms ?? nowMs;
        r.updated_at = nowIso;
        updated = true;
      }
    }
    return updated;
  }

  static async reconcileResetUploadRegistryFromReconciliation(shortcode: string): Promise<boolean> {
    const clean = shortcode.trim();
    if (!clean) return false;
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      try {
        const res = await d1
          .prepare(`
            UPDATE upload_registry
            SET publishing_status = 'FAILED', updated_at = ?
            WHERE shortcode = ? AND publishing_status = 'RECONCILIATION_REQUIRED'
          `)
          .bind(nowIso, clean)
          .run();
        const reg = store.uploadRegistry.get(clean);
        if (reg && reg.publishing_status === 'RECONCILIATION_REQUIRED') {
          reg.publishing_status = 'FAILED';
          reg.updated_at = nowIso;
        }
        return (res.meta?.changes ?? 0) > 0;
      } catch {
        return false;
      }
    }
    const existing = store.uploadRegistry.get(clean);
    if (existing && existing.publishing_status === 'RECONCILIATION_REQUIRED') {
      existing.publishing_status = 'FAILED';
      existing.updated_at = nowIso;
      return true;
    }
    return false;
  }

  static async reconcileReleaseAmbiguousSlotReservation(params: {
    reservationId?: string;
    reelKeys?: string[];
  }): Promise<boolean> {
    const keys = (params.reelKeys || []).map((k) => k.trim()).filter(Boolean);
    const d1 = getD1Database();
    if (d1) {
      await this.ensureGlobalQuotaSchema(d1);
      let changes = 0;
      if (params.reservationId) {
        const res = await d1
          .prepare(`DELETE FROM global_publishing_slot_reservations WHERE reservation_id = ? AND status = 'AMBIGUOUS'`)
          .bind(params.reservationId)
          .run();
        changes += res.meta?.changes ?? 0;
      }
      if (keys.length > 0) {
        const placeholders = keys.map(() => '?').join(', ');
        const res = await d1
          .prepare(`DELETE FROM global_publishing_slot_reservations WHERE reel_key IN (${placeholders}) AND status = 'AMBIGUOUS'`)
          .bind(...keys)
          .run();
        changes += res.meta?.changes ?? 0;
      }
      return changes > 0;
    }
    const keySet = new Set(keys);
    let deleted = false;
    for (const [id, r] of store.globalSlotReservations.entries()) {
      if (r.status === 'AMBIGUOUS' && (id === params.reservationId || (r.reel_key && keySet.has(r.reel_key)))) {
        store.globalSlotReservations.delete(id);
        deleted = true;
      }
    }
    return deleted;
  }

  private static sortCanonicalQuotaKeys(keys: Iterable<string>): string[] {
    const rank = (k: string): number => {
      if (k.startsWith('sc:')) return 1;
      if (k.startsWith('reel:')) return 2;
      if (k.startsWith('yt:')) return 3;
      if (k.startsWith('drv:')) return 4;
      if (k.startsWith('job:')) return 5;
      return 6;
    };
    return Array.from(new Set(Array.from(keys).filter(Boolean))).sort((a, b) => {
      const diff = rank(a) - rank(b);
      return diff !== 0 ? diff : a.localeCompare(b);
    });
  }

  private static async discoverCanonicalQuotaAliasesD1(
    d1: D1Database,
    aliasKeys: Set<string>
  ): Promise<string[]> {
    const addTokensFromValues = (vals: {
      yt?: string | null;
      sc?: string | null;
      reelId?: string | null;
      drv?: string | null;
      jobId?: string | null;
    }) => {
      const yt = vals.yt?.trim();
      const rawSc = vals.sc?.trim();
      const cleanSc = rawSc ? rawSc.replace(/^reel_/, '') : '';
      const rawReel = vals.reelId?.trim();
      const reelSc = rawReel ? rawReel.replace(/^reel_/, '') : '';
      const drv = vals.drv?.trim();
      const job = vals.jobId?.trim();
      if (cleanSc) {
        aliasKeys.add(`sc:${cleanSc}`);
        aliasKeys.add(`reel:reel_${cleanSc}`);
      }
      if (rawReel) {
        aliasKeys.add(`reel:${rawReel}`);
        if (reelSc) aliasKeys.add(`sc:${reelSc}`);
      }
      if (yt) aliasKeys.add(`yt:${yt}`);
      if (drv) aliasKeys.add(`drv:${drv}`);
      if (job) aliasKeys.add(`job:${job}`);
    };

    const extractByPrefix = (prefix: string): string[] =>
      Array.from(aliasKeys)
        .filter((k) => k.startsWith(prefix))
        .map((k) => k.slice(prefix.length))
        .filter(Boolean);

    // Iteratively resolve up to 2 hops across bridge tables so disjoint IDs converge cleanly
    for (let pass = 0; pass < 2; pass++) {
      const sizeBefore = aliasKeys.size;
      const scVals = extractByPrefix('sc:');
      const reelVals = extractByPrefix('reel:');
      const ytVals = extractByPrefix('yt:');
      const drvVals = extractByPrefix('drv:');
      const jobVals = extractByPrefix('job:');

      const tryQuery = async (sql: string, binds: any[], mapRowFn: (row: any) => void) => {
        if (binds.length === 0) return;
        try {
          const res = await d1.prepare(sql).bind(...binds).all<any>();
          for (const row of res.results) mapRowFn(row);
        } catch {
          // Ignore tables not present in older migration test schemas
        }
      };

      const buildOrClauses = (
        pairs: Array<{ col: string; vals: string[] }>
      ): { where: string; binds: string[] } => {
        const clauses: string[] = [];
        const binds: string[] = [];
        for (const p of pairs) {
          if (p.vals.length > 0) {
            clauses.push(`${p.col} IN (${p.vals.map(() => '?').join(', ')})`);
            binds.push(...p.vals);
          }
        }
        return { where: clauses.join(' OR '), binds };
      };

      const regQ = buildOrClauses([
        { col: 'shortcode', vals: scVals },
        { col: 'reel_id', vals: reelVals },
        { col: 'youtube_video_id', vals: ytVals },
        { col: 'drive_file_id', vals: drvVals },
        { col: 'job_id', vals: jobVals },
      ]);
      if (regQ.binds.length > 0) {
        await tryQuery(
          `SELECT shortcode, reel_id, youtube_video_id, drive_file_id, job_id FROM upload_registry WHERE ${regQ.where}`,
          regQ.binds,
          (r) =>
            addTokensFromValues({
              sc: r.shortcode,
              reelId: r.reel_id,
              yt: r.youtube_video_id,
              drv: r.drive_file_id,
              jobId: r.job_id,
            })
        );
      }

      const jobQ = buildOrClauses([
        { col: 'shortcode', vals: scVals },
        { col: 'reel_id', vals: reelVals },
        { col: 'youtube_video_id', vals: ytVals },
        { col: 'drive_file_id', vals: drvVals },
        { col: 'id', vals: jobVals },
      ]);
      if (jobQ.binds.length > 0) {
        await tryQuery(
          `SELECT id, shortcode, reel_id, youtube_video_id, drive_file_id FROM upload_jobs WHERE ${jobQ.where}`,
          jobQ.binds,
          (r) =>
            addTokensFromValues({
              sc: r.shortcode,
              reelId: r.reel_id,
              yt: r.youtube_video_id,
              drv: r.drive_file_id,
              jobId: r.id,
            })
        );
      }

      const bfQ = buildOrClauses([
        { col: 'shortcode', vals: scVals },
        { col: 'youtube_video_id', vals: ytVals },
        { col: 'drive_file_id', vals: drvVals },
      ]);
      if (bfQ.binds.length > 0) {
        await tryQuery(
          `SELECT id, shortcode, youtube_video_id, drive_file_id FROM ig_backfill_reels WHERE ${bfQ.where}`,
          bfQ.binds,
          (r) =>
            addTokensFromValues({
              sc: r.shortcode,
              yt: r.youtube_video_id,
              drv: r.drive_file_id,
            })
        );
      }

      const drvRecQ = buildOrClauses([
        { col: 'youtube_video_id', vals: ytVals },
        { col: 'drive_file_id', vals: drvVals },
      ]);
      if (drvRecQ.binds.length > 0) {
        await tryQuery(
          `SELECT drive_file_id, youtube_video_id FROM drive_upload_records WHERE ${drvRecQ.where}`,
          drvRecQ.binds,
          (r) => addTokensFromValues({ drv: r.drive_file_id, yt: r.youtube_video_id })
        );
      }

      const resKeysToMatch = Array.from(aliasKeys).filter((k) => k.startsWith('sc:') || k.startsWith('drv:'));
      const resQ = buildOrClauses([
        { col: 'reel_key', vals: resKeysToMatch },
        { col: 'youtube_video_id', vals: ytVals },
      ]);
      if (resQ.binds.length > 0) {
        await tryQuery(
          `SELECT reel_key, youtube_video_id FROM global_publishing_slot_reservations WHERE ${resQ.where}`,
          resQ.binds,
          (r) => {
            if (typeof r.reel_key === 'string') {
              if (r.reel_key.startsWith('sc:')) addTokensFromValues({ sc: r.reel_key.slice(3) });
              else if (r.reel_key.startsWith('drv:')) addTokensFromValues({ drv: r.reel_key.slice(4) });
            }
            if (r.youtube_video_id) addTokensFromValues({ yt: r.youtube_video_id });
          }
        );
      }

      const allCurrentKeys = Array.from(aliasKeys);
      if (allCurrentKeys.length > 0) {
        const keyPlaceholders = allCurrentKeys.map(() => '?').join(', ');
        await tryQuery(
          `SELECT canonical_key FROM global_publishing_quota_receipts
           WHERE root_key IN (
             SELECT root_key FROM global_publishing_quota_receipts
             WHERE canonical_key IN (${keyPlaceholders})
           )`,
          allCurrentKeys,
          (r) => {
            const ck = typeof r.canonical_key === 'string' ? r.canonical_key : '';
            if (ck.startsWith('sc:')) addTokensFromValues({ sc: ck.slice(3) });
            else if (ck.startsWith('reel:')) addTokensFromValues({ reelId: ck.slice(5) });
            else if (ck.startsWith('yt:')) addTokensFromValues({ yt: ck.slice(3) });
            else if (ck.startsWith('drv:')) addTokensFromValues({ drv: ck.slice(4) });
            else if (ck.startsWith('job:')) addTokensFromValues({ jobId: ck.slice(4) });
          }
        );
      }

      if (aliasKeys.size === sizeBefore) break;
    }

    return this.sortCanonicalQuotaKeys(aliasKeys);
  }

  /**
   * Atomically credits daily publishing quota AT MOST ONCE per canonical publication
   * across YouTube video ID, Instagram shortcode, Reel ID, Drive file ID, and Job ID.
   * Safe across separate Worker isolates via D1 atomic batch transactions and UNIQUE constraints,
   * without relying solely on an in-memory mutex.
   */
  static async recordConfirmedQuotaPublication(params: {
    istDate: string;
    maxLimit?: number;
    youtubeVideoId?: string | null;
    shortcode?: string | null;
    reelId?: string | null;
    driveFileId?: string | null;
    jobId?: string | null;
    reservationId?: string | null;
    nowMs?: number;
  }): Promise<{ credited: boolean; quota: DailyPublishingQuota }> {
    const maxLimit = Math.max(1, params.maxLimit ?? 2);
    const aliasKeys = new Set<string>();
    const yt = params.youtubeVideoId?.trim();
    const rawSc = params.shortcode?.trim();
    const cleanSc = rawSc ? rawSc.replace(/^reel_/, '') : '';
    const rawReel = params.reelId?.trim();
    const reelSc = rawReel ? rawReel.replace(/^reel_/, '') : '';
    const drv = params.driveFileId?.trim();
    const job = params.jobId?.trim();

    if (cleanSc) {
      aliasKeys.add(`sc:${cleanSc}`);
      aliasKeys.add(`reel:reel_${cleanSc}`);
    }
    if (rawReel) {
      aliasKeys.add(`reel:${rawReel}`);
      if (reelSc) aliasKeys.add(`sc:${reelSc}`);
    }
    if (yt) aliasKeys.add(`yt:${yt}`);
    if (drv) aliasKeys.add(`drv:${drv}`);
    if (job) aliasKeys.add(`job:${job}`);

    const nowMs = params.nowMs ?? Date.now();
    const nowIso = new Date(nowMs).toISOString();
    const d1 = getD1Database();

    if (d1) {
      await this.ensureGlobalQuotaSchema(d1);

      if (aliasKeys.size === 0) {
        const batchRes = await d1.batch([
          ...(params.reservationId
            ? [
                d1
                  .prepare(`
                    UPDATE global_publishing_slot_reservations
                    SET status = 'CONFIRMED',
                        youtube_video_id = COALESCE(youtube_video_id, ?),
                        confirmed_at_ms = COALESCE(confirmed_at_ms, ?),
                        updated_at = ?
                    WHERE reservation_id = ? AND status IN ('RESERVED', 'AMBIGUOUS', 'CONFIRMED')
                  `)
                  .bind(yt || null, nowMs, nowIso, params.reservationId),
              ]
            : []),
          d1
            .prepare(`
              INSERT INTO daily_publishing_quota (ist_date, successful_uploads_count, max_limit, updated_at)
              VALUES (?, 1, ?, ?)
              ON CONFLICT(ist_date) DO UPDATE SET
                max_limit = excluded.max_limit,
                successful_uploads_count = MIN(excluded.max_limit, successful_uploads_count + 1),
                updated_at = excluded.updated_at
              RETURNING *
            `)
            .bind(params.istDate, maxLimit, nowIso),
        ]);
        const quotaRow = batchRes[batchRes.length - 1]?.results?.[0] as any;
        return {
          credited: true,
          quota: quotaRow
            ? {
                ist_date: quotaRow.ist_date,
                successful_uploads_count: Number(quotaRow.successful_uploads_count || 0),
                max_limit: Number(quotaRow.max_limit || maxLimit),
                updated_at: quotaRow.updated_at,
              }
            : { ist_date: params.istDate, successful_uploads_count: 1, max_limit: maxLimit, updated_at: nowIso },
        };
      }

      const keys = await this.discoverCanonicalQuotaAliasesD1(d1, aliasKeys);
      const rootKey = keys[0];

      const attachExtraAliasesToRoot = async (winningRoot: string) => {
        const stmts = keys.map((k) =>
          d1
            .prepare(
              `INSERT OR IGNORE INTO global_publishing_quota_receipts (canonical_key, root_key, ist_date, created_at) VALUES (?, ?, ?, ?)`
            )
            .bind(k, winningRoot, params.istDate, nowIso)
        );
        if (params.reservationId) {
          stmts.push(
            d1
              .prepare(`
                UPDATE global_publishing_slot_reservations
                SET status = 'CONFIRMED',
                    youtube_video_id = COALESCE(youtube_video_id, ?),
                    confirmed_at_ms = COALESCE(confirmed_at_ms, ?),
                    updated_at = ?
                WHERE reservation_id = ? AND status IN ('RESERVED', 'AMBIGUOUS', 'CONFIRMED')
              `)
              .bind(yt || null, nowMs, nowIso, params.reservationId)
          );
        }
        await d1.batch(stmts);
        for (const k of keys) {
          store.globalQuotaClaimedKeys.set(k, winningRoot);
        }
        return (await this.getDailyPublishingQuota(params.istDate)) || {
          ist_date: params.istDate,
          successful_uploads_count: 0,
          max_limit: maxLimit,
          updated_at: nowIso,
        };
      };

      const placeholders = keys.map(() => '?').join(', ');
      const existingClaim = await d1
        .prepare(
          `SELECT root_key FROM global_publishing_quota_receipts WHERE canonical_key IN (${placeholders}) LIMIT 1`
        )
        .bind(...keys)
        .first<{ root_key: string }>();

      if (existingClaim?.root_key) {
        const quota = await attachExtraAliasesToRoot(existingClaim.root_key);
        return { credited: false, quota };
      }

      // Single atomic SQLite batch transaction: insert ALL canonical alias keys STRICTLY
      // (without OR IGNORE so any cross-isolate duplicate rolls back the entire transaction),
      // confirm reservation if supplied, and increment daily_publishing_quota atomically.
      try {
        const atomicBatch = [
          ...keys.map((k) =>
            d1
              .prepare(
                `INSERT INTO global_publishing_quota_receipts (canonical_key, root_key, ist_date, created_at) VALUES (?, ?, ?, ?)`
              )
              .bind(k, rootKey, params.istDate, nowIso)
          ),
          ...(params.reservationId
            ? [
                d1
                  .prepare(`
                    UPDATE global_publishing_slot_reservations
                    SET status = 'CONFIRMED',
                        youtube_video_id = COALESCE(youtube_video_id, ?),
                        confirmed_at_ms = COALESCE(confirmed_at_ms, ?),
                        updated_at = ?
                    WHERE reservation_id = ? AND status IN ('RESERVED', 'AMBIGUOUS', 'CONFIRMED')
                  `)
                  .bind(yt || null, nowMs, nowIso, params.reservationId),
              ]
            : []),
          d1
            .prepare(`
              INSERT INTO daily_publishing_quota (ist_date, successful_uploads_count, max_limit, updated_at)
              VALUES (?, 1, ?, ?)
              ON CONFLICT(ist_date) DO UPDATE SET
                max_limit = excluded.max_limit,
                successful_uploads_count = MIN(excluded.max_limit, successful_uploads_count + 1),
                updated_at = excluded.updated_at
              RETURNING *
            `)
            .bind(params.istDate, maxLimit, nowIso),
        ];

        const batchResults = await d1.batch(atomicBatch);
        const quotaRow = batchResults[batchResults.length - 1]?.results?.[0] as any;
        for (const k of keys) {
          store.globalQuotaClaimedKeys.set(k, rootKey);
        }
        return {
          credited: true,
          quota: quotaRow
            ? {
                ist_date: quotaRow.ist_date,
                successful_uploads_count: Number(quotaRow.successful_uploads_count || 0),
                max_limit: Number(quotaRow.max_limit || maxLimit),
                updated_at: quotaRow.updated_at,
              }
            : { ist_date: params.istDate, successful_uploads_count: 1, max_limit: maxLimit, updated_at: nowIso },
        };
      } catch (batchErr: any) {
        const msg = String(batchErr?.message || '').toUpperCase();
        if (msg.includes('CONSTRAINT') || msg.includes('UNIQUE') || msg.includes('PRIMARY KEY')) {
          // Another isolate won the race and rolled back this transaction cleanly.
          const winner = await d1
            .prepare(
              `SELECT root_key FROM global_publishing_quota_receipts WHERE canonical_key IN (${placeholders}) LIMIT 1`
            )
            .bind(...keys)
            .first<{ root_key: string }>();
          if (winner?.root_key) {
            const quota = await attachExtraAliasesToRoot(winner.root_key);
            return { credited: false, quota };
          }
          const existingQuota = (await this.getDailyPublishingQuota(params.istDate)) || {
            ist_date: params.istDate,
            successful_uploads_count: 0,
            max_limit: maxLimit,
            updated_at: nowIso,
          };
          return { credited: false, quota: existingQuota };
        }
        throw batchErr;
      }
    }

    // In-memory fallback mode (no D1 binding attached)
    const memKeys = this.sortCanonicalQuotaKeys(aliasKeys);
    if (memKeys.length === 0) {
      if (params.reservationId) {
        await this.confirmGlobalPublishingSlotReservation(params.reservationId, {
          youtubeVideoId: yt,
          confirmedAtMs: nowMs,
        });
      }
      const quota = await this.incrementDailyPublishingQuota(params.istDate, maxLimit);
      return { credited: true, quota };
    }

    const memRootKey = memKeys[0];
    const existingInMemoryKey = memKeys.find((k) => store.globalQuotaClaimedKeys.has(k));
    if (existingInMemoryKey) {
      const resolvedRoot = store.globalQuotaClaimedKeys.get(existingInMemoryKey)!;
      for (const k of memKeys) {
        store.globalQuotaClaimedKeys.set(k, resolvedRoot);
      }
      if (params.reservationId) {
        await this.confirmGlobalPublishingSlotReservation(params.reservationId, {
          youtubeVideoId: yt,
          confirmedAtMs: nowMs,
        });
      }
      const existingQuota = (await this.getDailyPublishingQuota(params.istDate)) || {
        ist_date: params.istDate,
        successful_uploads_count: 0,
        max_limit: maxLimit,
        updated_at: nowIso,
      };
      return { credited: false, quota: existingQuota };
    }

    for (const k of memKeys) {
      store.globalQuotaClaimedKeys.set(k, memRootKey);
    }
    if (params.reservationId) {
      await this.confirmGlobalPublishingSlotReservation(params.reservationId, {
        youtubeVideoId: yt,
        confirmedAtMs: nowMs,
      });
    }
    const quota = await this.incrementDailyPublishingQuota(params.istDate, maxLimit);
    return { credited: true, quota };
  }

  /**
   * Atomically increments the daily publishing quota count upon confirmed publication.
   */
  static async incrementDailyPublishingQuota(
    istDate: string,
    maxLimit: number = 2
  ): Promise<DailyPublishingQuota> {
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();

    if (d1) {
      const res = await d1
        .prepare(`
          INSERT INTO daily_publishing_quota (ist_date, successful_uploads_count, max_limit, updated_at)
          VALUES (?, 1, ?, ?)
          ON CONFLICT(ist_date) DO UPDATE SET
            max_limit = excluded.max_limit,
            successful_uploads_count = MIN(excluded.max_limit, successful_uploads_count + 1),
            updated_at = excluded.updated_at
          RETURNING *
        `)
        .bind(istDate, maxLimit, nowIso)
        .first<any>();
      return {
        ist_date: res.ist_date,
        successful_uploads_count: Number(res.successful_uploads_count || 0),
        max_limit: Number(res.max_limit || maxLimit),
        updated_at: res.updated_at,
      };
    } else {
      const current = store.dailyPublishingQuota.get(istDate);
      if (current) {
        current.max_limit = maxLimit;
        current.successful_uploads_count = Math.min(maxLimit, current.successful_uploads_count + 1);
        current.updated_at = nowIso;
        return { ...current };
      } else {
        const created: DailyPublishingQuota = {
          ist_date: istDate,
          successful_uploads_count: Math.min(maxLimit, 1),
          max_limit: maxLimit,
          updated_at: nowIso,
        };
        store.dailyPublishingQuota.set(istDate, created);
        return { ...created };
      }
    }
  }

  /**
   * Saves or updates generated AI video metadata for a queue item.
   */
  static async saveVideoAiMetadata(metadata: VideoAiMetadata): Promise<boolean> {
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();

    if (d1) {
      let res: any;
      try {
        res = await d1
          .prepare(`
            INSERT INTO video_ai_metadata (
              drive_file_id, title, caption, description, hashtags_json, tags_json,
              original_caption, keywords_json, youtube_category, youtube_category_id,
              ai_model, generation_status, originality_status, originality_reason, similarity_score,
              created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(drive_file_id) DO UPDATE SET
              title = excluded.title,
              caption = excluded.caption,
              description = excluded.description,
              hashtags_json = excluded.hashtags_json,
              tags_json = excluded.tags_json,
              original_caption = excluded.original_caption,
              keywords_json = excluded.keywords_json,
              youtube_category = excluded.youtube_category,
              youtube_category_id = excluded.youtube_category_id,
              ai_model = excluded.ai_model,
              generation_status = excluded.generation_status,
              originality_status = excluded.originality_status,
              originality_reason = excluded.originality_reason,
              similarity_score = excluded.similarity_score,
              updated_at = excluded.updated_at
          `)
          .bind(
            metadata.drive_file_id,
            metadata.title,
            metadata.caption,
            metadata.description,
            metadata.hashtags_json,
            metadata.tags_json ?? null,
            metadata.original_caption ?? null,
            metadata.keywords_json ?? null,
            metadata.youtube_category ?? null,
            metadata.youtube_category_id ?? null,
            metadata.ai_model,
            metadata.generation_status,
            metadata.originality_status ?? 'PASSED',
            metadata.originality_reason ?? null,
            metadata.similarity_score ?? null,
            metadata.created_at || nowIso,
            nowIso
          )
          .run();
      } catch {
        res = await d1
          .prepare(`
            INSERT INTO video_ai_metadata (
              drive_file_id, title, caption, description, hashtags_json, tags_json,
              ai_model, generation_status, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(drive_file_id) DO UPDATE SET
              title = excluded.title,
              caption = excluded.caption,
              description = excluded.description,
              hashtags_json = excluded.hashtags_json,
              tags_json = excluded.tags_json,
              ai_model = excluded.ai_model,
              generation_status = excluded.generation_status,
              updated_at = excluded.updated_at
          `)
          .bind(
            metadata.drive_file_id,
            metadata.title,
            metadata.caption,
            metadata.description,
            metadata.hashtags_json,
            metadata.tags_json ?? null,
            metadata.ai_model,
            metadata.generation_status,
            metadata.created_at || nowIso,
            nowIso
          )
          .run();
      }
      return (res.meta?.changes ?? 0) > 0;
    } else {
      store.videoAiMetadata.set(metadata.drive_file_id, {
        ...metadata,
        updated_at: nowIso,
      });
      return true;
    }
  }

  /**
   * Retrieves saved AI video metadata for a queue item.
   */
  static async getVideoAiMetadata(driveFileId: string): Promise<VideoAiMetadata | null> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare('SELECT * FROM video_ai_metadata WHERE drive_file_id = ?')
        .bind(driveFileId)
        .first<any>();
      if (!res) return null;
      return {
        drive_file_id: res.drive_file_id,
        title: res.title,
        caption: res.caption,
        description: res.description,
        hashtags_json: res.hashtags_json,
        tags_json: res.tags_json,
        original_caption: res.original_caption ?? null,
        keywords_json: res.keywords_json ?? null,
        youtube_category: res.youtube_category ?? null,
        youtube_category_id: res.youtube_category_id ?? null,
        ai_model: res.ai_model,
        generation_status: res.generation_status,
        originality_status: res.originality_status ?? null,
        originality_reason: res.originality_reason ?? null,
        similarity_score:
          res.similarity_score !== undefined && res.similarity_score !== null
            ? Number(res.similarity_score)
            : null,
        created_at: res.created_at,
        updated_at: res.updated_at,
      };
    } else {
      const meta = store.videoAiMetadata.get(driveFileId);
      return meta ? { ...meta } : null;
    }
  }

  /**
   * Records a confirmed YouTube publication receipt for a Drive video.
   */
  static async recordDriveUpload(record: DriveUploadRecord): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare(`
          INSERT INTO drive_upload_records (
            id, drive_file_id, youtube_video_id, youtube_video_url, privacy_status,
            ist_date, slot_time_ist, published_at, receipt_signature
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        `)
        .bind(
          record.id,
          record.drive_file_id,
          record.youtube_video_id,
          record.youtube_video_url,
          record.privacy_status,
          record.ist_date,
          record.slot_time_ist ?? null,
          record.published_at,
          record.receipt_signature ?? null
        )
        .run();
      return (res.meta?.changes ?? 0) > 0;
    } else {
      store.driveUploadRecords.push({ ...record });
      return true;
    }
  }

  /**
   * Retrieves publication records, optionally filtered by IST date.
   */
  static async getDriveUploadRecords(istDate?: string): Promise<DriveUploadRecord[]> {
    const d1 = getD1Database();
    if (d1) {
      let query = 'SELECT * FROM drive_upload_records';
      const params: any[] = [];
      if (istDate) {
        query += ' WHERE ist_date = ?';
        params.push(istDate);
      }
      query += ' ORDER BY published_at DESC';
      const stmt = d1.prepare(query);
      const res = params.length > 0 ? await stmt.bind(...params).all<any>() : await stmt.all<any>();
      return res.results.map((r) => ({
        id: r.id,
        drive_file_id: r.drive_file_id,
        youtube_video_id: r.youtube_video_id,
        youtube_video_url: r.youtube_video_url,
        privacy_status: r.privacy_status as any,
        ist_date: r.ist_date,
        slot_time_ist: r.slot_time_ist,
        published_at: r.published_at,
        receipt_signature: r.receipt_signature,
      }));
    } else {
      let list = [...store.driveUploadRecords];
      if (istDate) {
        list = list.filter((x) => x.ist_date === istDate);
      }
      return list.sort((a, b) => new Date(b.published_at).getTime() - new Date(a.published_at).getTime());
    }
  }

  /**
   * Alias for getDriveUploadRecords(istDate)
   */
  static async getDriveUploadRecordsByDate(istDate: string): Promise<DriveUploadRecord[]> {
    return this.getDriveUploadRecords(istDate);
  }

  /**
   * Computes total confirmed publications across the trailing 7-day calendar window ending on `istDate`.
   */
  static async getWeeklyPublishingCount(istDate: string): Promise<number> {
    const [year, month, day] = istDate.split('-').map(Number);
    const endUtc = Date.UTC(year, (month || 1) - 1, day || 1);
    const startUtc = endUtc - 6 * 24 * 60 * 60 * 1000;
    const startDate = new Date(startUtc).toISOString().slice(0, 10);

    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare(
          `SELECT COALESCE(SUM(successful_uploads_count), 0) AS total
           FROM daily_publishing_quota
           WHERE ist_date >= ? AND ist_date <= ?`
        )
        .bind(startDate, istDate)
        .first<{ total: number }>();
      return Number(res?.total || 0);
    }

    let total = 0;
    for (const [dateKey, quota] of store.dailyPublishingQuota.entries()) {
      if (dateKey >= startDate && dateKey <= istDate) {
        total += Number(quota.successful_uploads_count || 0);
      }
    }
    return total;
  }

  /**
   * Returns the ISO timestamp of the most recent Drive publication, if any.
   */
  static async getLastDriveUploadTimestamp(): Promise<string | null> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare(`SELECT published_at FROM drive_upload_records ORDER BY published_at DESC LIMIT 1`)
        .first<{ published_at: string }>();
      return res?.published_at || null;
    }

    if (store.driveUploadRecords.length === 0) return null;
    const sorted = [...store.driveUploadRecords].sort(
      (a, b) => new Date(b.published_at).getTime() - new Date(a.published_at).getTime()
    );
    return sorted[0]?.published_at || null;
  }

  // ============================================================================
  // Apify Multi-Account & Master Reel Architecture (Migration 0014)
  // ============================================================================

  static async addApifyAccount(account: ApifyAccount): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      if (account.is_default) {
        await d1.prepare('UPDATE apify_accounts SET is_default = 0').run();
      }
      const stmt = d1.prepare(`
        INSERT INTO apify_accounts (
          id, account_name, user_id, username, encrypted_api_token,
          plan_type, monthly_budget_usd, current_month_usage_usd,
          is_default, is_active, connection_status,
          last_validated_at, last_successful_run_at, last_error,
          actor_permissions_json, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `);
      await stmt
        .bind(
          sanitizeD1Value(account.id),
          sanitizeD1Value(account.account_name),
          sanitizeD1Value(account.user_id),
          sanitizeD1Value(account.username),
          sanitizeD1Value(account.encrypted_api_token),
          sanitizeD1Value(account.plan_type, 'plan_type'),
          typeof account.monthly_budget_usd === 'number' ? account.monthly_budget_usd : Number(account.monthly_budget_usd) || 5.0,
          typeof account.current_month_usage_usd === 'number' ? account.current_month_usage_usd : Number(account.current_month_usage_usd) || 0.0,
          account.is_default ? 1 : 0,
          account.is_active ? 1 : 0,
          sanitizeD1Value(account.connection_status),
          sanitizeD1Value(account.last_validated_at),
          sanitizeD1Value(account.last_successful_run_at),
          sanitizeD1Value(account.last_error),
          sanitizeD1Value(account.actor_permissions_json),
          sanitizeD1Value(account.created_at),
          sanitizeD1Value(account.updated_at)
        )
        .run();
      return true;
    } else {
      if (account.is_default) {
        store.apifyAccounts.forEach((a) => (a.is_default = false));
      }
      const normalizedAccount = {
        ...account,
        plan_type: (sanitizeD1Value(account.plan_type, 'plan_type') as string) || 'FREE',
      };
      store.apifyAccounts.push(normalizedAccount);
      return true;
    }
  }

  static async getApifyAccount(id: string): Promise<ApifyAccount | null> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1.prepare('SELECT * FROM apify_accounts WHERE id = ?').bind(id).first<any>();
      if (!res) return null;
      return {
        id: res.id,
        account_name: res.account_name,
        user_id: res.user_id,
        username: res.username,
        encrypted_api_token: res.encrypted_api_token,
        plan_type: res.plan_type,
        monthly_budget_usd: res.monthly_budget_usd,
        current_month_usage_usd: res.current_month_usage_usd,
        is_default: Boolean(res.is_default),
        is_active: Boolean(res.is_active),
        connection_status: res.connection_status,
        last_validated_at: res.last_validated_at,
        last_successful_run_at: res.last_successful_run_at,
        last_error: res.last_error,
        actor_permissions_json: res.actor_permissions_json,
        created_at: res.created_at,
        updated_at: res.updated_at,
      };
    } else {
      const found = store.apifyAccounts.find((a) => a.id === id);
      return found ? { ...found } : null;
    }
  }

  static async getDefaultApifyAccount(): Promise<ApifyAccount | null> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare('SELECT * FROM apify_accounts WHERE is_active = 1 AND is_default = 1 ORDER BY updated_at DESC LIMIT 1')
        .first<any>();
      if (res) {
        return {
          id: res.id,
          account_name: res.account_name,
          user_id: res.user_id,
          username: res.username,
          encrypted_api_token: res.encrypted_api_token,
          plan_type: res.plan_type,
          monthly_budget_usd: res.monthly_budget_usd,
          current_month_usage_usd: res.current_month_usage_usd,
          is_default: Boolean(res.is_default),
          is_active: Boolean(res.is_active),
          connection_status: res.connection_status,
          last_validated_at: res.last_validated_at,
          last_successful_run_at: res.last_successful_run_at,
          last_error: res.last_error,
          actor_permissions_json: res.actor_permissions_json,
          created_at: res.created_at,
          updated_at: res.updated_at,
        };
      }
      // Fallback to any active account
      const fallback = await d1
        .prepare('SELECT * FROM apify_accounts WHERE is_active = 1 ORDER BY created_at ASC LIMIT 1')
        .first<any>();
      if (!fallback) return null;
      return {
        id: fallback.id,
        account_name: fallback.account_name,
        user_id: fallback.user_id,
        username: fallback.username,
        encrypted_api_token: fallback.encrypted_api_token,
        plan_type: fallback.plan_type,
        monthly_budget_usd: fallback.monthly_budget_usd,
        current_month_usage_usd: fallback.current_month_usage_usd,
        is_default: Boolean(fallback.is_default),
        is_active: Boolean(fallback.is_active),
        connection_status: fallback.connection_status,
        last_validated_at: fallback.last_validated_at,
        last_successful_run_at: fallback.last_successful_run_at,
        last_error: fallback.last_error,
        actor_permissions_json: fallback.actor_permissions_json,
        created_at: fallback.created_at,
        updated_at: fallback.updated_at,
      };
    } else {
      const def = store.apifyAccounts.find((a) => a.is_active && a.is_default);
      if (def) return { ...def };
      const active = store.apifyAccounts.find((a) => a.is_active);
      return active ? { ...active } : null;
    }
  }

  static async listApifyAccounts(): Promise<ApifyAccount[]> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1.prepare('SELECT * FROM apify_accounts ORDER BY is_default DESC, created_at ASC').all<any>();
      return res.results.map((r) => ({
        id: r.id,
        account_name: r.account_name,
        user_id: r.user_id,
        username: r.username,
        encrypted_api_token: r.encrypted_api_token,
        plan_type: r.plan_type,
        monthly_budget_usd: r.monthly_budget_usd,
        current_month_usage_usd: r.current_month_usage_usd,
        is_default: Boolean(r.is_default),
        is_active: Boolean(r.is_active),
        connection_status: r.connection_status,
        last_validated_at: r.last_validated_at,
        last_successful_run_at: r.last_successful_run_at,
        last_error: r.last_error,
        actor_permissions_json: r.actor_permissions_json,
        created_at: r.created_at,
        updated_at: r.updated_at,
      }));
    } else {
      return store.apifyAccounts.map((a) => ({ ...a }));
    }
  }

  static async updateApifyAccount(id: string, updates: Partial<ApifyAccount>): Promise<boolean> {
    const d1 = getD1Database();
    const nowIso = new Date().toISOString();
    if (d1) {
      if (updates.is_default) {
        await d1.prepare('UPDATE apify_accounts SET is_default = 0 WHERE id != ?').bind(id).run();
      }
      const clauses: string[] = [];
      const values: any[] = [];
      for (const [key, val] of Object.entries(updates)) {
        if (key === 'id') continue;
        clauses.push(`${key} = ?`);
        values.push(sanitizeD1Value(val, key));
      }
      clauses.push('updated_at = ?');
      values.push(nowIso);
      values.push(id);

      const query = `UPDATE apify_accounts SET ${clauses.join(', ')} WHERE id = ?`;
      await d1.prepare(query).bind(...values).run();
      return true;
    } else {
      const idx = store.apifyAccounts.findIndex((a) => a.id === id);
      if (idx === -1) return false;
      if (updates.is_default) {
        store.apifyAccounts.forEach((a) => (a.is_default = false));
      }
      const normalizedUpdates = { ...updates };
      if (normalizedUpdates.plan_type !== undefined) {
        normalizedUpdates.plan_type = (sanitizeD1Value(normalizedUpdates.plan_type, 'plan_type') as string) || 'FREE';
      }
      store.apifyAccounts[idx] = {
        ...store.apifyAccounts[idx],
        ...normalizedUpdates,
        updated_at: nowIso,
      };
      return true;
    }
  }

  static async deleteApifyAccount(id: string): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      await d1.prepare('DELETE FROM apify_accounts WHERE id = ?').bind(id).run();
      return true;
    } else {
      const initialLen = store.apifyAccounts.length;
      store.apifyAccounts = store.apifyAccounts.filter((a) => a.id !== id);
      return store.apifyAccounts.length < initialLen;
    }
  }

  static async setDefaultApifyAccount(id: string): Promise<boolean> {
    return this.updateApifyAccount(id, { is_default: true });
  }

  static isApifyQuotaErrorMessage(message?: string | null): boolean {
    if (!message || typeof message !== 'string') return false;
    return /apify_budget_exhausted|monthly usage hard limit|hard limit exceeded|quota exceeded|insufficient credits|http\s*402|\b402\b|http\s*429|rate.?limit|token.*exhausted|usage limit/i.test(
      message
    );
  }

  /**
   * Evaluates all enabled/connected Apify accounts and returns whether Apify is completely
   * exhausted across every active account, automatically recovering on monthly rollover or
   * whenever a funded account is present.
   */
  static async getApifyAvailabilityState(nowMs: number = Date.now()): Promise<{
    exhausted: boolean;
    enabledAccounts: number;
    fundedAccounts: number;
    totalMonthlyBudgetUsd: number;
    totalMonthlyUsageUsd: number;
    remainingMonthlyBudgetUsd: number;
    fundedAccountIds: string[];
    reason: string;
  }> {
    let accounts: ApifyAccount[] = [];
    try {
      accounts = await this.listApifyAccounts();
    } catch {
      accounts = [];
    }

    if (accounts.length === 0) {
      return {
        exhausted: false,
        enabledAccounts: 0,
        fundedAccounts: 0,
        totalMonthlyBudgetUsd: 5.0,
        totalMonthlyUsageUsd: 0,
        remainingMonthlyBudgetUsd: 5.0,
        fundedAccountIds: [],
        reason: 'No D1 Apify accounts configured.',
      };
    }

    const now = new Date(nowMs);
    const monthStartIso = `${now.getUTCFullYear()}-${String(now.getUTCMonth() + 1).padStart(2, '0')}-01T00:00:00.000Z`;
    const ledgerByAccount = new Map<string, number>();

    const d1 = getD1Database();
    if (d1) {
      try {
        const res = await d1
          .prepare(
            `SELECT apify_account_id, COALESCE(SUM(charge_usd), 0) AS totalUsd
             FROM apify_usage_records
             WHERE recorded_at >= ?
             GROUP BY apify_account_id`
          )
          .bind(monthStartIso)
          .all<any>();
        for (const row of res.results || []) {
          if (row?.apify_account_id) {
            ledgerByAccount.set(String(row.apify_account_id), Number(row.totalUsd || 0));
          }
        }
      } catch {
        // Optional table fallback
      }
    } else {
      for (const r of store.apifyUsageRecords) {
        if (r.recorded_at >= monthStartIso && r.apify_account_id) {
          ledgerByAccount.set(
            r.apify_account_id,
            (ledgerByAccount.get(r.apify_account_id) || 0) + Number(r.charge_usd || 0)
          );
        }
      }
    }

    const enabled = accounts.filter(
      (a) =>
        a.is_active &&
        a.connection_status !== 'DISCONNECTED' &&
        a.connection_status !== 'INVALID'
    );

    const fundedIds: string[] = [];
    let totalBudget = 0;
    let totalUsage = 0;

    for (const acc of enabled) {
      const accBudget = Math.min(Math.max(0, Number(acc.monthly_budget_usd || 0)), 5.0);
      totalBudget += accBudget;

      const ledgerUsd = ledgerByAccount.get(acc.id) || 0;
      const rolledOverMonth = Boolean(acc.updated_at && acc.updated_at < monthStartIso);
      const effectiveUsage = rolledOverMonth
        ? ledgerUsd
        : Math.max(Number(acc.current_month_usage_usd || 0), ledgerUsd);
      totalUsage += effectiveUsage;

      const isQuotaFlagged =
        acc.connection_status === 'RATE_LIMITED' ||
        (acc.connection_status !== 'CONNECTED' &&
          this.isApifyQuotaErrorMessage(acc.last_error));

      if (
        acc.connection_status === 'CONNECTED' &&
        !isQuotaFlagged &&
        accBudget > 0 &&
        effectiveUsage < accBudget - 1e-6
      ) {
        fundedIds.push(acc.id);
      }
    }

    const remaining = Math.max(0, Number((totalBudget - totalUsage).toFixed(4)));
    const exhausted = fundedIds.length === 0;

    let reason = `Apify ready (${fundedIds.length}/${enabled.length} enabled account(s) funded, $${remaining.toFixed(2)} remaining).`;
    if (exhausted) {
      reason =
        enabled.length === 0
          ? 'No active connected Apify accounts available (all exhausted, rate-limited, or disconnected).'
          : `All enabled Apify accounts (${enabled.length}/${enabled.length}) exhausted monthly credits/quota ($${totalUsage.toFixed(2)} / $${totalBudget.toFixed(2)}).`;
    }

    return {
      exhausted,
      enabledAccounts: enabled.length,
      fundedAccounts: fundedIds.length,
      totalMonthlyBudgetUsd: Number(totalBudget.toFixed(4)),
      totalMonthlyUsageUsd: Number(totalUsage.toFixed(4)),
      remainingMonthlyBudgetUsd: remaining,
      fundedAccountIds: fundedIds,
      reason,
    };
  }

  static async markApifyAccountQuotaExhausted(
    accountId: string,
    reason: string
  ): Promise<boolean> {
    if (!accountId) return false;
    return this.updateApifyAccount(accountId, {
      connection_status: 'RATE_LIMITED',
      last_error: reason.slice(0, 300),
    });
  }

  /**
   * Resolves deduplicated unpublished Drive-backed candidates from D1 (`upload_jobs`,
   * `master_reels`, `drive_video_queue`) ordered oldest-first for Drive Reserve Mode.
   */
  static async getEligibleD1ReserveCandidates(nowMs: number = Date.now()): Promise<
    Array<{
      sourceTable: 'upload_jobs' | 'master_reels' | 'drive_video_queue';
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
      createdAt: string;
      rightsConfirmed: boolean;
      sourceAuthorizationId: string | null;
      needsAiRegeneration: boolean;
    }>
  > {
    let jobs: UploadJob[] = [];
    let masterReels: MasterReel[] = [];
    let registry: UploadRegistryRecord[] = [];
    let sourceAuths: SourceAuthorization[] = [];
    let driveQueue: DriveQueueItem[] = [];

    try {
      jobs = await this.getUploadJobs();
    } catch {
      jobs = [];
    }
    try {
      masterReels = await this.listMasterReels({ limit: 5000, orderBy: 'published_at_asc' });
    } catch {
      masterReels = [];
    }
    try {
      registry = await this.listUploadRegistryRecords();
    } catch {
      registry = [];
    }
    try {
      sourceAuths = await this.listSourceAuthorizations();
    } catch {
      sourceAuths = [];
    }
    try {
      driveQueue = await this.getDriveQueueItems();
    } catch {
      driveQueue = [];
    }

    const activeAuthorizedHandles = new Set<string>();
    const authIdByHandle = new Map<string, string>();
    for (const auth of sourceAuths) {
      if (auth.status !== 'ACTIVE') continue;
      if (auth.expires_at && Date.parse(auth.expires_at) <= nowMs) continue;
      const h = normalizeSourceHandle(auth.source_handle);
      if (h) {
        activeAuthorizedHandles.add(h);
        if (!authIdByHandle.has(h)) authIdByHandle.set(h, auth.id);
      }
    }

    const blockedShortcodes = new Set<string>();
    const blockedReelIds = new Set<string>();
    const blockedDriveFileIds = new Set<string>();
    const blockedMd5s = new Set<string>();

    const recordBlocked = (params: {
      shortcode?: string | null;
      reelId?: string | null;
      driveFileId?: string | null;
      md5?: string | null;
    }) => {
      const sc = params.shortcode?.trim().toLowerCase();
      const rid = params.reelId?.trim().toLowerCase();
      const dfid = params.driveFileId?.trim();
      const md5 = params.md5?.trim().toLowerCase();
      if (sc && !sc.startsWith('drv_')) blockedShortcodes.add(sc);
      if (rid && !rid.startsWith('reel_drv_')) blockedReelIds.add(rid);
      if (dfid) blockedDriveFileIds.add(dfid);
      if (md5) blockedMd5s.add(md5);
    };

    for (const r of registry) {
      if (
        r.publishing_status === 'PUBLISHED' ||
        r.publishing_status === 'PROCESSING' ||
        r.publishing_status === 'RECONCILIATION_REQUIRED' ||
        Boolean(r.youtube_video_id)
      ) {
        recordBlocked({
          shortcode: r.shortcode,
          reelId: r.reel_id,
          driveFileId: r.drive_file_id,
          md5: r.drive_md5_checksum,
        });
      }
    }

    for (const j of jobs) {
      const sc = j.shortcode || j.reel_id.replace(/^reel_/, '');
      const hasActiveOther =
        j.status === 'COMPLETED' ||
        Boolean(j.youtube_video_id) ||
        (Boolean(j.processing_lease_expires_at) && Number(j.processing_lease_expires_at) > nowMs) ||
        j.status === 'UPLOADING' ||
        j.status === 'YOUTUBE_PROCESSING' ||
        j.status === 'VERIFYING_YOUTUBE_PUBLICATION' ||
        j.status === 'AMBIGUOUS_UPLOAD';
      if (hasActiveOther) {
        recordBlocked({
          shortcode: sc,
          reelId: j.reel_id,
          driveFileId: j.drive_file_id,
          md5: j.drive_md5_checksum,
        });
      }
    }

    for (const m of masterReels) {
      if (m.publishing_status === 'PUBLISHED' || Boolean(m.youtube_video_id)) {
        recordBlocked({
          shortcode: m.shortcode,
          reelId: `reel_${m.shortcode}`,
          driveFileId: m.drive_file_id,
          md5: m.drive_md5_checksum,
        });
      }
    }

    const isAlreadyBlocked = (params: {
      shortcode?: string | null;
      reelId?: string | null;
      driveFileId?: string | null;
      md5?: string | null;
    }): boolean => {
      const sc = params.shortcode?.trim().toLowerCase();
      const rid = params.reelId?.trim().toLowerCase();
      const dfid = params.driveFileId?.trim();
      const md5 = params.md5?.trim().toLowerCase();
      if (sc && blockedShortcodes.has(sc)) return true;
      if (rid && blockedReelIds.has(rid)) return true;
      if (dfid && blockedDriveFileIds.has(dfid)) return true;
      if (md5 && blockedMd5s.has(md5)) return true;
      return false;
    };

    const candidates: Array<{
      sourceTable: 'upload_jobs' | 'master_reels' | 'drive_video_queue';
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
      createdAt: string;
      rightsConfirmed: boolean;
      sourceAuthorizationId: string | null;
      needsAiRegeneration: boolean;
    }> = [];

    const seenDriveFiles = new Set<string>();
    const seenShortcodes = new Set<string>();

    const nonRecoverableJobErrorCodes = new Set([
      'AUTHORIZATION_MISSING',
      'PERMANENT_RIGHTS_REJECTED',
      'PERMANENT_MEDIA_NOT_FOUND',
      'PERMANENT_ACCESS_RESTRICTED',
      'DRIVE_FILE_UNAVAILABLE',
    ]);

    // Priority 1A: Eligible Drive-backed upload_jobs (oldest first)
    const sortedJobs = [...jobs].sort(
      (a, b) => Date.parse(a.created_at) - Date.parse(b.created_at)
    );
    for (const j of sortedJobs) {
      const driveId = j.drive_file_id?.trim();
      if (!driveId || j.youtube_video_id || j.status === 'COMPLETED') continue;
      if (j.rights_status === 'RIGHTS_REJECTED') continue;
      if (j.last_error_code && nonRecoverableJobErrorCodes.has(j.last_error_code)) continue;
      if (
        j.last_error_code === 'PERMANENT_AI_ORIGINALITY_FAILED' &&
        !/illegal invocation|gemini|ai_metadata_hold/i.test(j.permanent_failure_reason || '')
      ) {
        continue;
      }

      const normHandle = normalizeSourceHandle(j.account_username);
      const hasSourceAuth = Boolean(normHandle && activeAuthorizedHandles.has(normHandle));
      const rightsOk = Boolean(j.rights_confirmed) || hasSourceAuth;
      if (!rightsOk) continue;

      const sc = j.shortcode || j.reel_id.replace(/^reel_/, '');
      if (isAlreadyBlocked({ shortcode: sc, reelId: j.reel_id, driveFileId: driveId, md5: j.drive_md5_checksum })) {
        continue;
      }
      if (seenDriveFiles.has(driveId) || (sc && seenShortcodes.has(sc.toLowerCase()))) continue;

      seenDriveFiles.add(driveId);
      if (sc) seenShortcodes.add(sc.toLowerCase());
      candidates.push({
        sourceTable: 'upload_jobs',
        jobId: j.id,
        shortcode: sc,
        reelId: j.reel_id,
        driveFileId: driveId,
        driveFileUrl: j.drive_file_url || `https://drive.google.com/file/d/${driveId}/view`,
        driveMd5Checksum: j.drive_md5_checksum || null,
        caption: j.original_caption || j.caption || `Reel #${sc}`,
        accountUsername: j.account_username || 'creator',
        originalReelUrl: j.original_reel_url || `https://www.instagram.com/reel/${sc}/`,
        thumbnailUrl: j.thumbnail_url || null,
        createdAt: j.created_at,
        rightsConfirmed: Boolean(j.rights_confirmed),
        sourceAuthorizationId: j.source_authorization_id || (normHandle ? authIdByHandle.get(normHandle) || null : null),
        needsAiRegeneration: j.status === 'PERMANENTLY_FAILED' || j.ai_generation_status === 'FAILED',
      });
    }

    // Priority 1B: Drive-archived master_reels not yet bridged/published
    for (const m of masterReels) {
      const driveId = m.drive_file_id?.trim();
      if (!driveId || m.youtube_video_id || m.publishing_status === 'PUBLISHED') continue;
      if (m.acquisition_status === 'FAILED' || m.acquisition_status === 'SKIPPED') continue;
      if (m.rights_status === 'RIGHTS_REJECTED') continue;
      if (m.last_error && /drive_file_unavailable|trashed/i.test(m.last_error)) continue;

      const normHandle = normalizeSourceHandle(m.source_username);
      const hasSourceAuth = Boolean(normHandle && activeAuthorizedHandles.has(normHandle));
      const rightsOk = Boolean(m.rights_confirmed) || hasSourceAuth;
      if (!rightsOk) continue;

      const sc = m.shortcode;
      const reelId = `reel_${sc}`;
      if (isAlreadyBlocked({ shortcode: sc, reelId, driveFileId: driveId, md5: m.drive_md5_checksum })) {
        continue;
      }
      if (seenDriveFiles.has(driveId) || seenShortcodes.has(sc.toLowerCase())) continue;

      seenDriveFiles.add(driveId);
      seenShortcodes.add(sc.toLowerCase());
      candidates.push({
        sourceTable: 'master_reels',
        shortcode: sc,
        reelId,
        driveFileId: driveId,
        driveFileUrl: m.drive_file_url || `https://drive.google.com/file/d/${driveId}/view`,
        driveMd5Checksum: m.drive_md5_checksum || null,
        caption: m.caption || `Reel #${sc}`,
        accountUsername: m.source_username || 'creator',
        originalReelUrl: m.canonical_url || `https://www.instagram.com/reel/${sc}/`,
        thumbnailUrl: m.thumbnail_url || null,
        createdAt: m.original_published_at || m.created_at,
        rightsConfirmed: Boolean(m.rights_confirmed),
        sourceAuthorizationId: normHandle ? authIdByHandle.get(normHandle) || null : null,
        needsAiRegeneration: false,
      });
    }

    // Priority 1C: Pending drive_video_queue items
    for (const q of driveQueue) {
      if (q.queue_status !== 'PENDING' && q.queue_status !== 'FAILED') continue;
      const driveId = q.drive_file_id?.trim();
      if (!driveId) continue;
      if (q.error_details && /drive_file_unavailable|trashed/i.test(q.error_details)) continue;

      const nameMatch = q.drive_filename.match(/^reel_([A-Za-z0-9_-]{5,})_/i);
      const sc = nameMatch?.[1] || `drv_${driveId.replace(/[^A-Za-z0-9]/g, '').slice(0, 12)}`;
      const reelId = `reel_${sc}`;
      if (isAlreadyBlocked({ shortcode: sc, reelId, driveFileId: driveId, md5: q.md5_checksum })) {
        continue;
      }
      if (seenDriveFiles.has(driveId) || seenShortcodes.has(sc.toLowerCase())) continue;

      seenDriveFiles.add(driveId);
      seenShortcodes.add(sc.toLowerCase());
      candidates.push({
        sourceTable: 'drive_video_queue',
        shortcode: sc,
        reelId,
        driveFileId: driveId,
        driveFileUrl: `https://drive.google.com/file/d/${driveId}/view`,
        driveMd5Checksum: q.md5_checksum || null,
        caption: q.drive_filename.replace(/\.[^/.]+$/, '').replace(/[_-]+/g, ' '),
        accountUsername: 'drive_reserve',
        originalReelUrl: `https://drive.google.com/file/d/${driveId}/view`,
        thumbnailUrl: null,
        createdAt: q.drive_created_time || q.created_at,
        rightsConfirmed: true,
        sourceAuthorizationId: null,
        needsAiRegeneration: false,
      });
    }

    return candidates;
  }

  static async getDriveReserveSummary(nowMs: number = Date.now()): Promise<DriveReserveStatus> {
    const [apifyState, candidates] = await Promise.all([
      this.getApifyAvailabilityState(nowMs),
      this.getEligibleD1ReserveCandidates(nowMs),
    ]);
    const unpublishedDriveCount = candidates.length;
    const apifyExhausted = apifyState.exhausted;
    const fallbackActive = apifyExhausted && unpublishedDriveCount > 0;

    return {
      apifyExhausted,
      fallbackActive,
      unpublishedDriveCount,
      enabledApifyAccounts: apifyState.enabledAccounts,
      fundedApifyAccounts: apifyState.fundedAccounts,
      totalMonthlyBudgetUsd: apifyState.totalMonthlyBudgetUsd,
      totalMonthlyUsageUsd: apifyState.totalMonthlyUsageUsd,
      remainingMonthlyBudgetUsd: apifyState.remainingMonthlyBudgetUsd,
      reason: apifyExhausted
        ? unpublishedDriveCount > 0
          ? `Apify Credits Exhausted — Drive Reserve Mode Active (${unpublishedDriveCount} unpublished videos ready).`
          : 'Apify Exhausted • Drive Reserve Empty (0 unpublished videos remaining).'
        : `Drive Reserve Standby: ${unpublishedDriveCount} unpublished video(s) ready.`,
    };
  }

  // --- Instagram Sources ---

  private static mapRowToInstagramSource(res: any): InstagramSource {
    return {
      id: res.id,
      profile_url: res.profile_url,
      username: res.username,
      display_name: res.display_name,
      avatar_url: res.avatar_url,
      assigned_apify_account_id: res.assigned_apify_account_id,
      scraper_actor_id: res.scraper_actor_id,
      scraper_task_id: res.scraper_task_id,
      monitoring_frequency_hours: res.monitoring_frequency_hours,
      max_batch_size: res.max_batch_size,
      is_monitoring_enabled: Boolean(res.is_monitoring_enabled),
      is_backfill_enabled: Boolean(res.is_backfill_enabled),
      total_reels_discovered: res.total_reels_discovered,
      last_monitored_at: res.last_monitored_at,
      last_error: res.last_error,
      monitored_profile_id: res.monitored_profile_id ?? null,
      account_privacy: (res.account_privacy as AccountPrivacyStatus) || 'UNKNOWN',
      provider_access_status: (res.provider_access_status as ProviderAccessStatus) || 'ACCESSIBLE',
      privacy_source: res.privacy_source ?? null,
      last_attempted_at: res.last_attempted_at ?? res.last_monitored_at ?? null,
      last_successful_at: res.last_successful_at ?? null,
      consecutive_failures: Number(res.consecutive_failures || 0),
      next_retry_at: res.next_retry_at ?? null,
      created_at: res.created_at,
      updated_at: res.updated_at,
    };
  }

  static async addInstagramSource(source: InstagramSource): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      try {
        await d1
          .prepare(`
            INSERT INTO instagram_sources (
              id, profile_url, username, display_name, avatar_url,
              assigned_apify_account_id, scraper_actor_id, scraper_task_id,
              monitoring_frequency_hours, max_batch_size, is_monitoring_enabled,
              is_backfill_enabled, total_reels_discovered, last_monitored_at,
              last_error, monitored_profile_id, account_privacy, provider_access_status,
              privacy_source, last_attempted_at, last_successful_at, consecutive_failures,
              next_retry_at, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          `)
          .bind(
            source.id,
            source.profile_url,
            source.username,
            source.display_name || null,
            source.avatar_url || null,
            source.assigned_apify_account_id || null,
            source.scraper_actor_id,
            source.scraper_task_id || null,
            source.monitoring_frequency_hours,
            source.max_batch_size,
            source.is_monitoring_enabled ? 1 : 0,
            source.is_backfill_enabled ? 1 : 0,
            source.total_reels_discovered,
            source.last_monitored_at || null,
            source.last_error || null,
            source.monitored_profile_id || null,
            source.account_privacy || 'UNKNOWN',
            source.provider_access_status || 'ACCESSIBLE',
            source.privacy_source || null,
            source.last_attempted_at || null,
            source.last_successful_at || null,
            source.consecutive_failures || 0,
            source.next_retry_at || null,
            source.created_at,
            source.updated_at
          )
          .run();
      } catch {
        await d1
          .prepare(`
            INSERT INTO instagram_sources (
              id, profile_url, username, display_name, avatar_url,
              assigned_apify_account_id, scraper_actor_id, scraper_task_id,
              monitoring_frequency_hours, max_batch_size, is_monitoring_enabled,
              is_backfill_enabled, total_reels_discovered, last_monitored_at,
              last_error, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          `)
          .bind(
            source.id,
            source.profile_url,
            source.username,
            source.display_name || null,
            source.avatar_url || null,
            source.assigned_apify_account_id || null,
            source.scraper_actor_id,
            source.scraper_task_id || null,
            source.monitoring_frequency_hours,
            source.max_batch_size,
            source.is_monitoring_enabled ? 1 : 0,
            source.is_backfill_enabled ? 1 : 0,
            source.total_reels_discovered,
            source.last_monitored_at || null,
            source.last_error || null,
            source.created_at,
            source.updated_at
          )
          .run();
      }
      return true;
    } else {
      store.instagramSources.push({ ...source });
      return true;
    }
  }

  static async getMasterReelCountsBySource(): Promise<{
    bySourceId: Record<string, number>;
    byUnlinkedUsername: Record<string, number>;
  }> {
    const bySourceId: Record<string, number> = {};
    const byUnlinkedUsername: Record<string, number> = {};
    const d1 = getD1Database();
    if (d1) {
      try {
        const res = await d1
          .prepare(
            `SELECT source_id, LOWER(TRIM(COALESCE(source_username, ''))) AS norm_user, COUNT(*) AS cnt
             FROM master_reels
             GROUP BY source_id, LOWER(TRIM(COALESCE(source_username, '')))`
          )
          .all<any>();
        for (const row of res.results || []) {
          const cnt = Number(row?.cnt || 0);
          if (row?.source_id) {
            const sid = String(row.source_id);
            bySourceId[sid] = (bySourceId[sid] || 0) + cnt;
          } else if (row?.norm_user) {
            const uname = String(row.norm_user).replace(/^@/, '');
            byUnlinkedUsername[uname] = (byUnlinkedUsername[uname] || 0) + cnt;
          }
        }
      } catch {
        // Degrade gracefully when mock D1 omits master_reels
      }
      return { bySourceId, byUnlinkedUsername };
    }
    for (const r of store.masterReels) {
      if (r.source_id) {
        bySourceId[r.source_id] = (bySourceId[r.source_id] || 0) + 1;
      } else if (r.source_username) {
        const uname = r.source_username.trim().toLowerCase().replace(/^@/, '');
        byUnlinkedUsername[uname] = (byUnlinkedUsername[uname] || 0) + 1;
      }
    }
    return { bySourceId, byUnlinkedUsername };
  }

  private static resolveMasterCountForSource(
    counts: { bySourceId: Record<string, number>; byUnlinkedUsername: Record<string, number> },
    source: Pick<InstagramSource, 'id' | 'username'>
  ): number {
    const uname = (source.username || '').trim().toLowerCase().replace(/^@/, '');
    return (counts.bySourceId[source.id] || 0) + (counts.byUnlinkedUsername[uname] || 0);
  }

  static async getInstagramSource(id: string): Promise<InstagramSource | null> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1.prepare('SELECT * FROM instagram_sources WHERE id = ?').bind(id).first<any>();
      if (!res) return null;
      const mapped = this.mapRowToInstagramSource(res);
      const counts = await this.getMasterReelCountsBySource();
      mapped.total_reels_discovered = Math.max(
        Number(mapped.total_reels_discovered || 0),
        this.resolveMasterCountForSource(counts, mapped)
      );
      return mapped;
    } else {
      const found = store.instagramSources.find((s) => s.id === id);
      if (!found) return null;
      const counts = await this.getMasterReelCountsBySource();
      return {
        ...found,
        total_reels_discovered: Math.max(
          Number(found.total_reels_discovered || 0),
          this.resolveMasterCountForSource(counts, found)
        ),
      };
    }
  }

  static async getInstagramSourceByUsername(username: string): Promise<InstagramSource | null> {
    const cleanUsername = username.trim().replace(/^@/, '');
    const d1 = getD1Database();
    if (d1) {
      const res = await d1.prepare('SELECT * FROM instagram_sources WHERE username = ? COLLATE NOCASE').bind(cleanUsername).first<any>();
      if (!res) return null;
      const mapped = this.mapRowToInstagramSource(res);
      const counts = await this.getMasterReelCountsBySource();
      mapped.total_reels_discovered = Math.max(
        Number(mapped.total_reels_discovered || 0),
        this.resolveMasterCountForSource(counts, mapped)
      );
      return mapped;
    } else {
      const found = store.instagramSources.find(
        (s) => s.username.toLowerCase() === cleanUsername.toLowerCase()
      );
      if (!found) return null;
      const counts = await this.getMasterReelCountsBySource();
      return {
        ...found,
        total_reels_discovered: Math.max(
          Number(found.total_reels_discovered || 0),
          this.resolveMasterCountForSource(counts, found)
        ),
      };
    }
  }

  static async listInstagramSources(): Promise<InstagramSource[]> {
    const d1 = getD1Database();
    const counts = await this.getMasterReelCountsBySource();
    if (d1) {
      const res = await d1.prepare('SELECT * FROM instagram_sources ORDER BY created_at ASC').all<any>();
      return res.results.map((r) => {
        const mapped = this.mapRowToInstagramSource(r);
        mapped.total_reels_discovered = Math.max(
          Number(mapped.total_reels_discovered || 0),
          this.resolveMasterCountForSource(counts, mapped)
        );
        return mapped;
      });
    } else {
      return store.instagramSources.map((s) => ({
        ...s,
        total_reels_discovered: Math.max(
          Number(s.total_reels_discovered || 0),
          this.resolveMasterCountForSource(counts, s)
        ),
      }));
    }
  }

  static async updateInstagramSource(id: string, updates: Partial<InstagramSource>): Promise<boolean> {
    const d1 = getD1Database();
    const nowIso = new Date().toISOString();
    if (d1) {
      const clauses: string[] = [];
      const values: any[] = [];
      for (const [key, val] of Object.entries(updates)) {
        if (key === 'id') continue;
        clauses.push(`${key} = ?`);
        values.push(sanitizeD1Value(val, key));
      }
      clauses.push('updated_at = ?');
      values.push(nowIso);
      values.push(id);

      const query = `UPDATE instagram_sources SET ${clauses.join(', ')} WHERE id = ?`;
      await d1.prepare(query).bind(...values).run();
      return true;
    } else {
      const idx = store.instagramSources.findIndex((s) => s.id === id);
      if (idx === -1) return false;
      store.instagramSources[idx] = {
        ...store.instagramSources[idx],
        ...updates,
        updated_at: nowIso,
      };
      return true;
    }
  }

  static async deleteInstagramSource(id: string): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      await d1.prepare('DELETE FROM instagram_sources WHERE id = ?').bind(id).run();
      return true;
    } else {
      const initial = store.instagramSources.length;
      store.instagramSources = store.instagramSources.filter((s) => s.id !== id);
      return store.instagramSources.length < initial;
    }
  }

  // --- Master Reels ---

  private static mapRowToMasterReel(r: any): MasterReel {
    return {
      id: r.id,
      shortcode: r.shortcode,
      media_id: r.media_id,
      source_id: r.source_id,
      source_username: r.source_username,
      canonical_url: r.canonical_url,
      video_url: r.video_url,
      thumbnail_url: r.thumbnail_url,
      caption: r.caption,
      duration_seconds: r.duration_seconds,
      original_published_at: r.original_published_at,
      views_count: r.views_count,
      likes_count: r.likes_count,
      comments_count: r.comments_count,
      discovery_workflow: r.discovery_workflow,
      apify_account_id: r.apify_account_id,
      apify_run_id: r.apify_run_id,
      apify_dataset_id: r.apify_dataset_id,
      acquisition_status: r.acquisition_status,
      drive_file_id: r.drive_file_id,
      drive_file_url: r.drive_file_url,
      drive_folder_id: r.drive_folder_id,
      drive_md5_checksum: r.drive_md5_checksum ?? null,
      publishing_status: r.publishing_status,
      youtube_video_id: r.youtube_video_id,
      youtube_video_url: r.youtube_video_url,
      youtube_privacy_status: r.youtube_privacy_status,
      rights_confirmed: Boolean(r.rights_confirmed),
      rights_status:
        (r.rights_status as PerReelRightsStatus) ||
        (r.rights_confirmed ? 'RIGHTS_CONFIRMED' : 'PENDING_RIGHTS_REVIEW'),
      rights_decided_at: r.rights_decided_at ?? null,
      rights_operator_identity: r.rights_operator_identity ?? null,
      rights_evidence: r.rights_evidence ?? null,
      retry_count: r.retry_count,
      max_retries: r.max_retries,
      lease_token: r.lease_token,
      lease_expires_at: r.lease_expires_at,
      last_error: r.last_error,
      archived_at: r.archived_at,
      published_at: r.published_at,
      created_at: r.created_at,
      updated_at: r.updated_at,
    };
  }

  static async addMasterReel(reel: MasterReel): Promise<boolean> {
    const rightsConfirmed = Boolean(reel.rights_confirmed);
    const rightsStatus: PerReelRightsStatus =
      reel.rights_status ||
      (rightsConfirmed ? 'RIGHTS_CONFIRMED' : 'PENDING_RIGHTS_REVIEW');

    const normalizedReel: MasterReel = {
      ...reel,
      rights_confirmed: rightsConfirmed,
      rights_status: rightsStatus,
      rights_decided_at: reel.rights_decided_at ?? (rightsConfirmed ? reel.created_at : null),
      rights_operator_identity: reel.rights_operator_identity ?? null,
      rights_evidence: reel.rights_evidence ?? null,
    };

    const d1 = getD1Database();
    if (d1) {
      try {
        await d1
          .prepare(`
            INSERT OR IGNORE INTO master_reels (
              id, shortcode, media_id, source_id, source_username, canonical_url,
              video_url, thumbnail_url, caption, duration_seconds, original_published_at,
              views_count, likes_count, comments_count, discovery_workflow,
              apify_account_id, apify_run_id, apify_dataset_id, acquisition_status,
              drive_file_id, drive_file_url, drive_folder_id, publishing_status,
              youtube_video_id, youtube_video_url, youtube_privacy_status,
              rights_confirmed, rights_status, rights_decided_at, rights_operator_identity, rights_evidence,
              retry_count, max_retries, lease_token, lease_expires_at,
              last_error, archived_at, published_at, created_at, updated_at
            ) VALUES (
              ?, ?, ?, ?, ?, ?,
              ?, ?, ?, ?, ?,
              ?, ?, ?, ?,
              ?, ?, ?, ?,
              ?, ?, ?, ?,
              ?, ?, ?,
              ?, ?, ?, ?, ?,
              ?, ?, ?, ?,
              ?, ?, ?, ?, ?
            )
          `)
          .bind(
            normalizedReel.id,
            normalizedReel.shortcode,
            normalizedReel.media_id || null,
            normalizedReel.source_id || null,
            normalizedReel.source_username,
            normalizedReel.canonical_url,
            normalizedReel.video_url || null,
            normalizedReel.thumbnail_url || null,
            normalizedReel.caption || null,
            normalizedReel.duration_seconds || null,
            normalizedReel.original_published_at || null,
            normalizedReel.views_count || 0,
            normalizedReel.likes_count || 0,
            normalizedReel.comments_count || 0,
            normalizedReel.discovery_workflow,
            normalizedReel.apify_account_id || null,
            normalizedReel.apify_run_id || null,
            normalizedReel.apify_dataset_id || null,
            normalizedReel.acquisition_status,
            normalizedReel.drive_file_id || null,
            normalizedReel.drive_file_url || null,
            normalizedReel.drive_folder_id || null,
            normalizedReel.publishing_status,
            normalizedReel.youtube_video_id || null,
            normalizedReel.youtube_video_url || null,
            normalizedReel.youtube_privacy_status || 'private',
            normalizedReel.rights_confirmed ? 1 : 0,
            normalizedReel.rights_status,
            normalizedReel.rights_decided_at || null,
            normalizedReel.rights_operator_identity || null,
            normalizedReel.rights_evidence || null,
            normalizedReel.retry_count || 0,
            normalizedReel.max_retries || 3,
            normalizedReel.lease_token || null,
            normalizedReel.lease_expires_at || null,
            normalizedReel.last_error || null,
            normalizedReel.archived_at || null,
            normalizedReel.published_at || null,
            normalizedReel.created_at,
            normalizedReel.updated_at
          )
          .run();
      } catch {
        await d1
          .prepare(`
            INSERT OR IGNORE INTO master_reels (
              id, shortcode, media_id, source_id, source_username, canonical_url,
              video_url, thumbnail_url, caption, duration_seconds, original_published_at,
              views_count, likes_count, comments_count, discovery_workflow,
              apify_account_id, apify_run_id, apify_dataset_id, acquisition_status,
              drive_file_id, drive_file_url, drive_folder_id, publishing_status,
              youtube_video_id, youtube_video_url, youtube_privacy_status,
              rights_confirmed, retry_count, max_retries, lease_token, lease_expires_at,
              last_error, archived_at, published_at, created_at, updated_at
            ) VALUES (
              ?, ?, ?, ?, ?, ?,
              ?, ?, ?, ?, ?,
              ?, ?, ?, ?,
              ?, ?, ?, ?,
              ?, ?, ?, ?,
              ?, ?, ?,
              ?, ?, ?, ?, ?,
              ?, ?, ?, ?, ?
            )
          `)
          .bind(
            normalizedReel.id,
            normalizedReel.shortcode,
            normalizedReel.media_id || null,
            normalizedReel.source_id || null,
            normalizedReel.source_username,
            normalizedReel.canonical_url,
            normalizedReel.video_url || null,
            normalizedReel.thumbnail_url || null,
            normalizedReel.caption || null,
            normalizedReel.duration_seconds || null,
            normalizedReel.original_published_at || null,
            normalizedReel.views_count || 0,
            normalizedReel.likes_count || 0,
            normalizedReel.comments_count || 0,
            normalizedReel.discovery_workflow,
            normalizedReel.apify_account_id || null,
            normalizedReel.apify_run_id || null,
            normalizedReel.apify_dataset_id || null,
            normalizedReel.acquisition_status,
            normalizedReel.drive_file_id || null,
            normalizedReel.drive_file_url || null,
            normalizedReel.drive_folder_id || null,
            normalizedReel.publishing_status,
            normalizedReel.youtube_video_id || null,
            normalizedReel.youtube_video_url || null,
            normalizedReel.youtube_privacy_status || 'private',
            normalizedReel.rights_confirmed ? 1 : 0,
            normalizedReel.retry_count || 0,
            normalizedReel.max_retries || 3,
            normalizedReel.lease_token || null,
            normalizedReel.lease_expires_at || null,
            normalizedReel.last_error || null,
            normalizedReel.archived_at || null,
            normalizedReel.published_at || null,
            normalizedReel.created_at,
            normalizedReel.updated_at
          )
          .run();
      }
      return true;
    } else {
      if (store.masterReels.some((r) => r.shortcode === normalizedReel.shortcode)) {
        return false;
      }
      store.masterReels.push(normalizedReel);
      return true;
    }
  }

  static async getMasterReelByShortcode(shortcode: string): Promise<MasterReel | null> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1.prepare('SELECT * FROM master_reels WHERE shortcode = ?').bind(shortcode).first<any>();
      if (!res) return null;
      return this.mapRowToMasterReel(res);
    } else {
      const found = store.masterReels.find((r) => r.shortcode === shortcode);
      return found ? { ...found } : null;
    }
  }

  static async listMasterReels(options: {
    sourceId?: string;
    acquisitionStatus?: ReelAcquisitionStatus;
    publishingStatus?: MasterReelPublishingStatus;
    discoveryWorkflow?: string;
    limit?: number;
    offset?: number;
    orderBy?: 'published_at_desc' | 'published_at_asc';
  } = {}): Promise<MasterReel[]> {
    const {
      sourceId,
      acquisitionStatus,
      publishingStatus,
      discoveryWorkflow,
      limit = 100,
      offset = 0,
      orderBy = 'published_at_desc',
    } = options;

    const d1 = getD1Database();
    if (d1) {
      let query = 'SELECT * FROM master_reels';
      const clauses: string[] = [];
      const params: any[] = [];

      if (sourceId) {
        clauses.push('source_id = ?');
        params.push(sourceId);
      }
      if (acquisitionStatus) {
        clauses.push('acquisition_status = ?');
        params.push(acquisitionStatus);
      }
      if (publishingStatus) {
        clauses.push('publishing_status = ?');
        params.push(publishingStatus);
      }
      if (discoveryWorkflow) {
        clauses.push('discovery_workflow = ?');
        params.push(discoveryWorkflow);
      }

      if (clauses.length > 0) {
        query += ` WHERE ${clauses.join(' AND ')}`;
      }

      if (orderBy === 'published_at_asc') {
        query += ' ORDER BY original_published_at ASC';
      } else {
        query += ' ORDER BY original_published_at DESC';
      }

      query += ' LIMIT ? OFFSET ?';
      params.push(limit, offset);

      const res = await d1.prepare(query).bind(...params).all<any>();
      return res.results.map((r) => this.mapRowToMasterReel(r));
    } else {
      let list = [...store.masterReels];
      if (sourceId) list = list.filter((r) => r.source_id === sourceId);
      if (acquisitionStatus) list = list.filter((r) => r.acquisition_status === acquisitionStatus);
      if (publishingStatus) list = list.filter((r) => r.publishing_status === publishingStatus);
      if (discoveryWorkflow) list = list.filter((r) => r.discovery_workflow === discoveryWorkflow);

      if (orderBy === 'published_at_asc') {
        list.sort((a, b) => (a.original_published_at || '').localeCompare(b.original_published_at || ''));
      } else {
        list.sort((a, b) => (b.original_published_at || '').localeCompare(a.original_published_at || ''));
      }

      return list.slice(offset, offset + limit);
    }
  }

  static async updateMasterReelStatus(
    shortcode: string,
    updates: Partial<MasterReel>
  ): Promise<boolean> {
    const d1 = getD1Database();
    const nowIso = new Date().toISOString();
    if (d1) {
      const clauses: string[] = [];
      const values: any[] = [];
      for (const [key, val] of Object.entries(updates)) {
        if (key === 'shortcode') continue;
        clauses.push(`${key} = ?`);
        values.push(sanitizeD1Value(val, key));
      }
      clauses.push('updated_at = ?');
      values.push(nowIso);
      values.push(shortcode);

      const query = `UPDATE master_reels SET ${clauses.join(', ')} WHERE shortcode = ?`;
      try {
        await d1.prepare(query).bind(...values).run();
      } catch (err: any) {
        if (
          updates.drive_md5_checksum !== undefined &&
          /no such column:\s*drive_md5_checksum/i.test(String(err?.message || ''))
        ) {
          const filteredEntries = Object.entries(updates).filter(
            ([k]) => k !== 'shortcode' && k !== 'drive_md5_checksum'
          );
          const fClauses = filteredEntries.map(([k]) => `${k} = ?`);
          const fValues = filteredEntries.map(([k, v]) => sanitizeD1Value(v, k));
          fClauses.push('updated_at = ?');
          fValues.push(nowIso, shortcode);
          await d1.prepare(`UPDATE master_reels SET ${fClauses.join(', ')} WHERE shortcode = ?`).bind(...fValues).run();
        } else {
          throw err;
        }
      }
      return true;
    } else {
      const idx = store.masterReels.findIndex((r) => r.shortcode === shortcode);
      if (idx === -1) return false;
      store.masterReels[idx] = {
        ...store.masterReels[idx],
        ...updates,
        updated_at: nowIso,
      };
      return true;
    }
  }

  // --- Historical Backfill Cursor ---

  static async getHistoricalBackfillCursor(sourceId: string): Promise<HistoricalBackfillCursor | null> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1.prepare('SELECT * FROM historical_backfill_cursor WHERE source_id = ?').bind(sourceId).first<any>();
      if (!res) return null;
      return {
        source_id: res.source_id,
        cursor_position: res.cursor_position,
        last_scraped_timestamp: res.last_scraped_timestamp,
        oldest_timestamp_reached: res.oldest_timestamp_reached,
        status: res.status,
        batch_size: res.batch_size,
        total_discovered_count: res.total_discovered_count,
        total_archived_count: res.total_archived_count,
        current_batch_count: res.current_batch_count,
        max_cost_limit_usd: res.max_cost_limit_usd,
        accumulated_cost_usd: res.accumulated_cost_usd,
        last_error: res.last_error,
        last_run_at: res.last_run_at,
        created_at: res.created_at,
        updated_at: res.updated_at,
      };
    } else {
      const found = store.historicalBackfillCursors.get(sourceId);
      return found ? { ...found } : null;
    }
  }

  static async saveHistoricalBackfillCursor(cursor: HistoricalBackfillCursor): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      const stmt = d1.prepare(`
        INSERT INTO historical_backfill_cursor (
          source_id, cursor_position, last_scraped_timestamp, oldest_timestamp_reached,
          status, batch_size, total_discovered_count, total_archived_count,
          current_batch_count, max_cost_limit_usd, accumulated_cost_usd,
          last_error, last_run_at, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(source_id) DO UPDATE SET
          cursor_position = excluded.cursor_position,
          last_scraped_timestamp = excluded.last_scraped_timestamp,
          oldest_timestamp_reached = excluded.oldest_timestamp_reached,
          status = excluded.status,
          batch_size = excluded.batch_size,
          total_discovered_count = excluded.total_discovered_count,
          total_archived_count = excluded.total_archived_count,
          current_batch_count = excluded.current_batch_count,
          max_cost_limit_usd = excluded.max_cost_limit_usd,
          accumulated_cost_usd = excluded.accumulated_cost_usd,
          last_error = excluded.last_error,
          last_run_at = excluded.last_run_at,
          updated_at = excluded.updated_at
      `);
      await stmt
        .bind(
          cursor.source_id,
          cursor.cursor_position || null,
          cursor.last_scraped_timestamp || null,
          cursor.oldest_timestamp_reached || null,
          cursor.status,
          cursor.batch_size,
          cursor.total_discovered_count,
          cursor.total_archived_count,
          cursor.current_batch_count,
          cursor.max_cost_limit_usd,
          cursor.accumulated_cost_usd,
          cursor.last_error || null,
          cursor.last_run_at || null,
          cursor.created_at,
          cursor.updated_at
        )
        .run();
      return true;
    } else {
      store.historicalBackfillCursors.set(cursor.source_id, { ...cursor });
      return true;
    }
  }

  /**
   * Atomically transitions a backfill cursor into RUNNING state when not already RUNNING or PAUSED.
   * Returns true only to the caller that acquired the start lock.
   */
  static async tryClaimBackfillStart(sourceId: string, nowIso: string): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare(
          `UPDATE historical_backfill_cursor
           SET status = 'RUNNING', last_run_at = ?, last_error = NULL, updated_at = ?
           WHERE source_id = ? AND status NOT IN ('RUNNING', 'PAUSED')`
        )
        .bind(nowIso, nowIso, sourceId)
        .run();
      return (res.meta?.changes ?? 0) > 0;
    }
    const existing = store.historicalBackfillCursors.get(sourceId);
    if (!existing || existing.status === 'RUNNING' || existing.status === 'PAUSED') {
      return false;
    }
    store.historicalBackfillCursors.set(sourceId, {
      ...existing,
      status: 'RUNNING',
      last_run_at: nowIso,
      last_error: null,
      updated_at: nowIso,
    });
    return true;
  }

  /**
   * Looks up the latest active (PENDING) historical backfill run tracked in apify_webhook_events.
   */
  static async getActiveHistoricalBackfillEvent(sourceId: string): Promise<ApifyWebhookEvent | null> {
    const d1 = getD1Database();
    const matchesSource = (payloadJson?: string | null): boolean => {
      if (!payloadJson) return false;
      try {
        const parsed = JSON.parse(payloadJson);
        return parsed?.sourceId === sourceId;
      } catch {
        return false;
      }
    };

    if (d1) {
      const rows = await d1
        .prepare(
          `SELECT * FROM apify_webhook_events
           WHERE event_type = 'HISTORICAL_BACKFILL_ACTIVE'
             AND processing_status = 'PENDING'
             AND payload_json LIKE ?
           ORDER BY received_at DESC
           LIMIT 5`
        )
        .bind(`%"sourceId":"${sourceId}"%`)
        .all<any>();
      for (const row of rows.results || []) {
        if (matchesSource(row.payload_json)) {
          return {
            id: row.id,
            event_id: row.event_id,
            apify_account_id: row.apify_account_id,
            event_type: row.event_type,
            run_id: row.run_id,
            actor_id: row.actor_id,
            dataset_id: row.dataset_id,
            payload_json: row.payload_json,
            processing_status: row.processing_status,
            reels_discovered_count: row.reels_discovered_count,
            error_details: row.error_details,
            received_at: row.received_at,
            processed_at: row.processed_at,
          };
        }
      }
      return null;
    }

    const candidates = store.apifyWebhookEvents
      .filter(
        (e) =>
          e.event_type === 'HISTORICAL_BACKFILL_ACTIVE' &&
          e.processing_status === 'PENDING' &&
          matchesSource(e.payload_json)
      )
      .sort((a, b) => (b.received_at || '').localeCompare(a.received_at || ''));
    return candidates[0] ? { ...candidates[0] } : null;
  }

  /**
   * Atomically claims a PENDING backfill run event for completion so concurrent polls never ingest twice.
   */
  static async claimPendingBackfillEvent(eventId: string, nowIso: string = new Date().toISOString()): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare(
          `UPDATE apify_webhook_events
           SET processing_status = 'PROCESSED', processed_at = ?
           WHERE event_id = ? AND processing_status = 'PENDING'`
        )
        .bind(nowIso, eventId)
        .run();
      return (res.meta?.changes ?? 0) > 0;
    }
    const evt = store.apifyWebhookEvents.find(
      (e) => e.event_id === eventId && e.processing_status === 'PENDING'
    );
    if (!evt) return false;
    evt.processing_status = 'PROCESSED';
    evt.processed_at = nowIso;
    return true;
  }

  // --- Apify Webhook Events ---

  static async recordApifyWebhookEvent(event: ApifyWebhookEvent): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      const stmt = d1.prepare(`
        INSERT OR IGNORE INTO apify_webhook_events (
          id, event_id, apify_account_id, event_type, run_id, actor_id, dataset_id,
          payload_json, processing_status, reels_discovered_count, error_details,
          received_at, processed_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `);
      await stmt
        .bind(
          event.id,
          event.event_id || null,
          event.apify_account_id || null,
          event.event_type,
          event.run_id || null,
          event.actor_id || null,
          event.dataset_id || null,
          event.payload_json || null,
          event.processing_status,
          event.reels_discovered_count || 0,
          event.error_details || null,
          event.received_at,
          event.processed_at || null
        )
        .run();
      return true;
    } else {
      if (event.event_id && store.apifyWebhookEvents.some((e) => e.event_id === event.event_id)) {
        return false;
      }
      store.apifyWebhookEvents.push({ ...event });
      return true;
    }
  }

  static async getApifyWebhookEvent(eventId: string): Promise<ApifyWebhookEvent | null> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1.prepare('SELECT * FROM apify_webhook_events WHERE event_id = ?').bind(eventId).first<any>();
      if (!res) return null;
      return {
        id: res.id,
        event_id: res.event_id,
        apify_account_id: res.apify_account_id,
        event_type: res.event_type,
        run_id: res.run_id,
        actor_id: res.actor_id,
        dataset_id: res.dataset_id,
        payload_json: res.payload_json,
        processing_status: res.processing_status,
        reels_discovered_count: res.reels_discovered_count,
        error_details: res.error_details,
        received_at: res.received_at,
        processed_at: res.processed_at,
      };
    } else {
      const found = store.apifyWebhookEvents.find((e) => e.event_id === eventId);
      return found ? { ...found } : null;
    }
  }

  static async updateApifyWebhookStatus(
    idOrEventId: string,
    status: 'PENDING' | 'PROCESSED' | 'FAILED' | 'IGNORED',
    errorDetails?: string,
    count?: number
  ): Promise<boolean> {
    const d1 = getD1Database();
    const nowIso = new Date().toISOString();
    if (d1) {
      let query = 'UPDATE apify_webhook_events SET processing_status = ?, processed_at = ?';
      const params: any[] = [status, nowIso];
      if (errorDetails !== undefined) {
        query += ', error_details = ?';
        params.push(errorDetails);
      }
      if (count !== undefined) {
        query += ', reels_discovered_count = ?';
        params.push(count);
      }
      query += ' WHERE id = ? OR event_id = ?';
      params.push(idOrEventId, idOrEventId);
      await d1.prepare(query).bind(...params).run();
      return true;
    } else {
      const evt = store.apifyWebhookEvents.find((e) => e.id === idOrEventId || e.event_id === idOrEventId);
      if (!evt) return false;
      evt.processing_status = status;
      evt.processed_at = nowIso;
      if (errorDetails !== undefined) evt.error_details = errorDetails;
      if (count !== undefined) evt.reels_discovered_count = count;
      return true;
    }
  }

  // --- Apify Usage Records ---

  static async recordApifyUsage(record: ApifyUsageRecord): Promise<boolean> {
    const d1 = getD1Database();
    if (d1) {
      const stmt = d1.prepare(`
        INSERT INTO apify_usage_records (
          id, apify_account_id, run_id, actor_id, workflow_type,
          charge_usd, dataset_items_count, duration_seconds, recorded_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
      `);
      await stmt
        .bind(
          record.id,
          record.apify_account_id,
          record.run_id,
          record.actor_id,
          record.workflow_type,
          record.charge_usd,
          record.dataset_items_count,
          record.duration_seconds || null,
          record.recorded_at
        )
        .run();

      // Atomically increment monthly usage on the account
      await d1
        .prepare("UPDATE apify_accounts SET current_month_usage_usd = current_month_usage_usd + ?, updated_at = datetime('now') WHERE id = ?")
        .bind(record.charge_usd, record.apify_account_id)
        .run();

      return true;
    } else {
      store.apifyUsageRecords.push({ ...record });
      const acc = store.apifyAccounts.find((a) => a.id === record.apify_account_id);
      if (acc) {
        acc.current_month_usage_usd += record.charge_usd;
      }
      return true;
    }
  }

  static async getApifyAccountUsage(accountId: string): Promise<{ totalUsd: number; recordsCount: number }> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1
        .prepare('SELECT SUM(charge_usd) as totalUsd, COUNT(*) as count FROM apify_usage_records WHERE apify_account_id = ?')
        .bind(accountId)
        .first<any>();
      return {
        totalUsd: Number(res?.totalUsd || 0),
        recordsCount: Number(res?.count || 0),
      };
    } else {
      const matches = store.apifyUsageRecords.filter((r) => r.apify_account_id === accountId);
      const totalUsd = matches.reduce((sum, r) => sum + r.charge_usd, 0);
      return { totalUsd, recordsCount: matches.length };
    }
  }

  static async getApifyUsageByRunId(runId: string): Promise<ApifyUsageRecord | null> {
    if (!runId) return null;
    const d1 = getD1Database();
    if (d1) {
      const row = await d1
        .prepare('SELECT * FROM apify_usage_records WHERE run_id = ? LIMIT 1')
        .bind(runId)
        .first<any>();
      if (!row) return null;
      return {
        id: row.id,
        apify_account_id: row.apify_account_id,
        run_id: row.run_id,
        actor_id: row.actor_id,
        workflow_type: row.workflow_type,
        charge_usd: Number(row.charge_usd || 0),
        dataset_items_count: Number(row.dataset_items_count || 0),
        duration_seconds: row.duration_seconds !== null && row.duration_seconds !== undefined ? Number(row.duration_seconds) : null,
        recorded_at: row.recorded_at,
      };
    }
    const found = store.apifyUsageRecords.find((r) => r.run_id === runId);
    return found ? { ...found } : null;
  }

  static async updateApifyUsageByRunId(
    runId: string,
    updates: { dataset_items_count?: number; duration_seconds?: number | null }
  ): Promise<void> {
    if (!runId) return;
    const d1 = getD1Database();
    if (d1) {
      const clauses: string[] = [];
      const values: any[] = [];
      if (updates.dataset_items_count !== undefined) {
        clauses.push('dataset_items_count = ?');
        values.push(updates.dataset_items_count);
      }
      if (updates.duration_seconds !== undefined) {
        clauses.push('duration_seconds = ?');
        values.push(updates.duration_seconds);
      }
      if (clauses.length === 0) return;
      values.push(runId);
      await d1.prepare(`UPDATE apify_usage_records SET ${clauses.join(', ')} WHERE run_id = ?`).bind(...values).run();
      return;
    }
    const rec = store.apifyUsageRecords.find((r) => r.run_id === runId);
    if (rec) {
      if (updates.dataset_items_count !== undefined) rec.dataset_items_count = updates.dataset_items_count;
      if (updates.duration_seconds !== undefined) rec.duration_seconds = updates.duration_seconds;
    }
  }

  /**
   * Computes current UTC calendar month Apify spend and remaining budget across
   * either a specific account or the entire workspace against the hard $5.00/mo ceiling.
   */
  static async getApifyMonthlyBudgetSummary(accountId?: string): Promise<{
    hardMonthlyCeilingUsd: number;
    monthlySpentUsd: number;
    monthlyRemainingUsd: number;
    totalUsageRecordsThisMonth: number;
    accountSpentUsd: number;
  }> {
    const HARD_CEILING = 5.0;
    const now = new Date();
    const monthStartIso = `${now.getUTCFullYear()}-${String(now.getUTCMonth() + 1).padStart(2, '0')}-01T00:00:00.000Z`;
    const accounts = await this.listApifyAccounts();
    const activeAccounts = accounts.filter((a) => a.is_active);
    const configuredMonthlyMax = activeAccounts.reduce(
      (maxSum, acc) => maxSum + Math.min(Math.max(0, Number(acc.monthly_budget_usd || 0)), HARD_CEILING),
      0
    );
    const effectiveCeiling =
      activeAccounts.length > 0 ? Math.min(HARD_CEILING, configuredMonthlyMax || HARD_CEILING) : HARD_CEILING;

    const d1 = getD1Database();
    let recordsTotalAllUsd = 0;
    let recordsCount = 0;
    let recordsAccountUsd = 0;

    if (d1) {
      const globalRow = await d1
        .prepare(
          'SELECT COALESCE(SUM(charge_usd), 0) as totalUsd, COUNT(*) as count FROM apify_usage_records WHERE recorded_at >= ?'
        )
        .bind(monthStartIso)
        .first<any>();
      recordsTotalAllUsd = Number(globalRow?.totalUsd || 0);
      recordsCount = Number(globalRow?.count || 0);

      if (accountId) {
        const accRow = await d1
          .prepare(
            'SELECT COALESCE(SUM(charge_usd), 0) as totalUsd FROM apify_usage_records WHERE apify_account_id = ? AND recorded_at >= ?'
          )
          .bind(accountId, monthStartIso)
          .first<any>();
        recordsAccountUsd = Number(accRow?.totalUsd || 0);
      }
    } else {
      const monthRecords = store.apifyUsageRecords.filter((r) => r.recorded_at >= monthStartIso);
      recordsTotalAllUsd = monthRecords.reduce((sum, r) => sum + Number(r.charge_usd || 0), 0);
      recordsCount = monthRecords.length;
      if (accountId) {
        recordsAccountUsd = monthRecords
          .filter((r) => r.apify_account_id === accountId)
          .reduce((sum, r) => sum + Number(r.charge_usd || 0), 0);
      }
    }

    const accountFieldTotalUsd = accounts.reduce(
      (sum, acc) => sum + Math.max(0, Number(acc.current_month_usage_usd || 0)),
      0
    );
    const targetAcc = accountId ? accounts.find((a) => a.id === accountId) : undefined;
    const accountSpentUsd = targetAcc
      ? Math.max(Number(targetAcc.current_month_usage_usd || 0), recordsAccountUsd)
      : 0;

    // Reconcile ledger sum and persisted account counter defensively (never under-report spend)
    const monthlySpentUsd = Number(Math.max(recordsTotalAllUsd, accountFieldTotalUsd).toFixed(4));
    const monthlyRemainingUsd = Number(Math.max(0, effectiveCeiling - monthlySpentUsd).toFixed(4));

    return {
      hardMonthlyCeilingUsd: HARD_CEILING,
      monthlySpentUsd,
      monthlyRemainingUsd,
      totalUsageRecordsThisMonth: recordsCount,
      accountSpentUsd: Number(accountSpentUsd.toFixed(4)),
    };
  }

  /**
   * Atomically reserves Apify monthly budget across concurrent Worker isolates inside
   * `apify_usage_records` before initiating any paid Actor run.
   * Uses existing `EXPIRED_URL_RECOVERY` workflow_type to comply with Migration 0014 constraints.
   */
  static async reserveApifyBudgetAtomic(params: {
    accountId: string;
    actorId: string;
    shortcode: string;
    estimatedChargeUsd?: number;
    idempotencyKey?: string;
  }): Promise<
    | {
        reserved: true;
        reservationId: string;
        reservedChargeUsd: number;
        monthlySpentUsd: number;
        monthlyRemainingUsd: number;
        alreadyReserved?: boolean;
      }
    | {
        reserved: false;
        code: 'APIFY_BUDGET_EXHAUSTED';
        monthlySpentUsd: number;
        hardMonthlyCeilingUsd: number;
        reason: string;
      }
  > {
    const HARD_CEILING = 5.0;
    const now = new Date();
    const nowIso = now.toISOString();
    const monthStartIso = `${now.getUTCFullYear()}-${String(now.getUTCMonth() + 1).padStart(2, '0')}-01T00:00:00.000Z`;
    const reserveUsd = Math.max(0.005, Math.min(0.1, Number(params.estimatedChargeUsd ?? 0.02)));

    const accounts = await this.listApifyAccounts();
    const targetAcc = accounts.find((a) => a.id === params.accountId);
    if (params.accountId && (!targetAcc || !targetAcc.is_active)) {
      const preSummary = await this.getApifyMonthlyBudgetSummary();
      return {
        reserved: false,
        code: 'APIFY_BUDGET_EXHAUSTED',
        monthlySpentUsd: preSummary.monthlySpentUsd,
        hardMonthlyCeilingUsd: HARD_CEILING,
        reason: `APIFY_BUDGET_EXHAUSTED: Active Apify account '${params.accountId}' not found or inactive (fail-closed).`,
      };
    }

    const activeAccounts = accounts.filter((a) => a.is_active);
    const configuredMax = activeAccounts.reduce(
      (sum, acc) => sum + Math.min(Math.max(0, Number(acc.monthly_budget_usd || 0)), HARD_CEILING),
      0
    );
    const workspaceLimit =
      activeAccounts.length > 0 ? Math.min(HARD_CEILING, configuredMax || HARD_CEILING) : HARD_CEILING;
    const accountLimit = Math.min(
      HARD_CEILING,
      Math.max(0, Number(targetAcc?.monthly_budget_usd ?? HARD_CEILING))
    );

    const cleanIdem = params.idempotencyKey?.trim().replace(/[^a-zA-Z0-9._-]/g, '_');
    const reservationId = cleanIdem ? `resv_${cleanIdem}` : `resv_${crypto.randomUUID()}`;
    const runMarker = cleanIdem ? `resv_idem_${cleanIdem}` : `resv_${params.shortcode}_${Date.now()}`;
    const d1 = getD1Database();

    if (d1 && targetAcc) {
      if (cleanIdem) {
        const existingRec = await d1
          .prepare('SELECT id, charge_usd FROM apify_usage_records WHERE id = ? LIMIT 1')
          .bind(reservationId)
          .first<any>();
        if (existingRec) {
          const summary = await this.getApifyMonthlyBudgetSummary(params.accountId);
          return {
            reserved: true,
            reservationId: existingRec.id,
            reservedChargeUsd: Number(existingRec.charge_usd || reserveUsd),
            monthlySpentUsd: summary.monthlySpentUsd,
            monthlyRemainingUsd: summary.monthlyRemainingUsd,
            alreadyReserved: true,
          };
        }
      }

      const preSummary = await this.getApifyMonthlyBudgetSummary(params.accountId);
      if (
        preSummary.monthlyRemainingUsd < 0.005 ||
        preSummary.monthlySpentUsd + reserveUsd > workspaceLimit + 1e-6 ||
        preSummary.accountSpentUsd + reserveUsd > accountLimit + 1e-6
      ) {
        return {
          reserved: false,
          code: 'APIFY_BUDGET_EXHAUSTED',
          monthlySpentUsd: preSummary.monthlySpentUsd,
          hardMonthlyCeilingUsd: HARD_CEILING,
          reason: `APIFY_BUDGET_EXHAUSTED: Monthly spend ($${preSummary.monthlySpentUsd.toFixed(2)} / $${HARD_CEILING.toFixed(2)}) reached limit.`,
        };
      }

      const stmt = d1.prepare(`
        INSERT INTO apify_usage_records (
          id, apify_account_id, run_id, actor_id, workflow_type,
          charge_usd, dataset_items_count, duration_seconds, recorded_at
        )
        SELECT ?, ?, ?, ?, 'EXPIRED_URL_RECOVERY', ?, 0, NULL, ?
        WHERE NOT EXISTS (SELECT 1 FROM apify_usage_records WHERE id = ?)
        AND (
          SELECT COALESCE(SUM(charge_usd), 0)
          FROM apify_usage_records
          WHERE recorded_at >= ?
        ) + ? <= ?
        AND (
          SELECT COALESCE(SUM(charge_usd), 0)
          FROM apify_usage_records
          WHERE apify_account_id = ? AND recorded_at >= ?
        ) + ? <= ?
      `);

      const ins = await stmt
        .bind(
          reservationId,
          params.accountId,
          runMarker,
          params.actorId,
          reserveUsd,
          nowIso,
          reservationId,
          monthStartIso,
          reserveUsd,
          workspaceLimit + 1e-6,
          params.accountId,
          monthStartIso,
          reserveUsd,
          accountLimit + 1e-6
        )
        .run();

      if ((ins.meta?.changes ?? 0) === 0) {
        if (cleanIdem) {
          const existingAfterRace = await d1
            .prepare('SELECT id, charge_usd FROM apify_usage_records WHERE id = ? LIMIT 1')
            .bind(reservationId)
            .first<any>();
          if (existingAfterRace) {
            const summary = await this.getApifyMonthlyBudgetSummary(params.accountId);
            return {
              reserved: true,
              reservationId: existingAfterRace.id,
              reservedChargeUsd: Number(existingAfterRace.charge_usd || reserveUsd),
              monthlySpentUsd: summary.monthlySpentUsd,
              monthlyRemainingUsd: summary.monthlyRemainingUsd,
              alreadyReserved: true,
            };
          }
        }
        const latest = await this.getApifyMonthlyBudgetSummary(params.accountId);
        return {
          reserved: false,
          code: 'APIFY_BUDGET_EXHAUSTED',
          monthlySpentUsd: latest.monthlySpentUsd,
          hardMonthlyCeilingUsd: HARD_CEILING,
          reason: `APIFY_BUDGET_EXHAUSTED: Concurrent monthly budget cap reached ($${latest.monthlySpentUsd.toFixed(2)} / $${HARD_CEILING.toFixed(2)}).`,
        };
      }

      await d1
        .prepare(
          'UPDATE apify_accounts SET current_month_usage_usd = current_month_usage_usd + ?, updated_at = ? WHERE id = ?'
        )
        .bind(reserveUsd, nowIso, params.accountId)
        .run();

      const updatedSummary = await this.getApifyMonthlyBudgetSummary(params.accountId);
      return {
        reserved: true,
        reservationId,
        reservedChargeUsd: reserveUsd,
        monthlySpentUsd: updatedSummary.monthlySpentUsd,
        monthlyRemainingUsd: updatedSummary.monthlyRemainingUsd,
      };
    }

    if (cleanIdem) {
      const existingMem = store.apifyUsageRecords.find((r) => r.id === reservationId);
      if (existingMem) {
        const post = await this.getApifyMonthlyBudgetSummary(params.accountId);
        return {
          reserved: true,
          reservationId: existingMem.id,
          reservedChargeUsd: existingMem.charge_usd,
          monthlySpentUsd: post.monthlySpentUsd,
          monthlyRemainingUsd: post.monthlyRemainingUsd,
          alreadyReserved: true,
        };
      }
    }

    // In-memory store / virtual account path
    const pre = await this.getApifyMonthlyBudgetSummary(params.accountId);
    if (
      pre.monthlyRemainingUsd < 0.005 ||
      pre.monthlySpentUsd + reserveUsd > workspaceLimit + 1e-6 ||
      (targetAcc && pre.accountSpentUsd + reserveUsd > accountLimit + 1e-6)
    ) {
      return {
        reserved: false,
        code: 'APIFY_BUDGET_EXHAUSTED',
        monthlySpentUsd: pre.monthlySpentUsd,
        hardMonthlyCeilingUsd: HARD_CEILING,
        reason: `APIFY_BUDGET_EXHAUSTED: Monthly spend ($${pre.monthlySpentUsd.toFixed(2)} / $${HARD_CEILING.toFixed(2)}) reached limit.`,
      };
    }

    if (targetAcc) {
      await this.recordApifyUsage({
        id: reservationId,
        apify_account_id: params.accountId,
        run_id: runMarker,
        actor_id: params.actorId,
        workflow_type: 'EXPIRED_URL_RECOVERY',
        charge_usd: reserveUsd,
        dataset_items_count: 0,
        recorded_at: nowIso,
      });
    }

    const post = await this.getApifyMonthlyBudgetSummary(params.accountId);
    return {
      reserved: true,
      reservationId,
      reservedChargeUsd: reserveUsd,
      monthlySpentUsd: post.monthlySpentUsd,
      monthlyRemainingUsd: post.monthlyRemainingUsd,
    };
  }

  /**
   * Finalizes or releases a previously reserved Apify budget record with exact run cost.
   */
  static async finalizeApifyBudgetReservation(params: {
    reservationId: string;
    accountId: string;
    runId: string;
    reservedChargeUsd: number;
    actualChargeUsd: number;
    datasetItemsCount: number;
    durationSeconds?: number | null;
  }): Promise<void> {
    const cleanActual = Math.max(0, Number(params.actualChargeUsd || 0));
    const delta = cleanActual - params.reservedChargeUsd;
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();

    if (d1) {
      await d1
        .prepare(
          `UPDATE apify_usage_records
           SET run_id = ?, charge_usd = ?, dataset_items_count = ?, duration_seconds = ?
           WHERE id = ?`
        )
        .bind(
          params.runId,
          cleanActual,
          params.datasetItemsCount,
          params.durationSeconds ?? null,
          params.reservationId
        )
        .run();

      if (Math.abs(delta) > 1e-6) {
        await d1
          .prepare(
            `UPDATE apify_accounts
             SET current_month_usage_usd = MAX(0, current_month_usage_usd + ?), updated_at = ?
             WHERE id = ?`
          )
          .bind(delta, nowIso, params.accountId)
          .run();
      }
      return;
    }

    const rec = store.apifyUsageRecords.find((r) => r.id === params.reservationId);
    if (rec) {
      rec.run_id = params.runId;
      rec.charge_usd = cleanActual;
      rec.dataset_items_count = params.datasetItemsCount;
      rec.duration_seconds = params.durationSeconds ?? null;
    }
    const acc = store.apifyAccounts.find((a) => a.id === params.accountId);
    if (acc && Math.abs(delta) > 1e-6) {
      acc.current_month_usage_usd = Math.max(0, Number(acc.current_month_usage_usd || 0) + delta);
      acc.updated_at = nowIso;
    }
  }

  /**
   * Checks whether another isolate has an active in-flight Apify fallback reservation
   * for this shortcode within the trailing window (default 45s).
   */
  static async hasActiveApifyFallbackReservation(
    shortcode: string,
    windowMs: number = 45000
  ): Promise<boolean> {
    const cutoffIso = new Date(Date.now() - windowMs).toISOString();
    const prefix = `resv_${shortcode}_%`;
    const d1 = getD1Database();
    if (d1) {
      const row = await d1
        .prepare(
          `SELECT id FROM apify_usage_records
           WHERE run_id LIKE ? AND recorded_at >= ?
           LIMIT 1`
        )
        .bind(prefix, cutoffIso)
        .first<any>();
      return Boolean(row?.id);
    }

    return store.apifyUsageRecords.some(
      (r) => r.run_id.startsWith(`resv_${shortcode}_`) && r.recorded_at >= cutoffIso
    );
  }

  // --- Old Videos Publishing Settings ---

  static async getOldVideosPublishingSettings(): Promise<OldVideosPublishingSettings> {
    const d1 = getD1Database();
    if (d1) {
      const res = await d1.prepare(`SELECT * FROM old_videos_publishing_settings WHERE id = 'default'`).first<any>();
      if (res) {
        return {
          id: res.id,
          is_historical_publishing_enabled: Boolean(res.is_historical_publishing_enabled),
          is_historical_archiving_enabled: Boolean(res.is_historical_archiving_enabled),
          publishing_strategy: res.publishing_strategy as any,
          max_historical_per_day: res.max_historical_per_day,
          date_range_start: res.date_range_start,
          date_range_end: res.date_range_end,
          mix_ratio_historical: res.mix_ratio_historical,
          mix_ratio_new: res.mix_ratio_new,
          scheduled_activation_time: res.scheduled_activation_time,
          created_at: res.created_at,
          updated_at: res.updated_at,
        };
      }
    }
    return { ...store.oldVideosPublishingSettings };
  }

  static async updateOldVideosPublishingSettings(updates: Partial<OldVideosPublishingSettings>): Promise<boolean> {
    const d1 = getD1Database();
    const nowIso = new Date().toISOString();
    if (d1) {
      const clauses: string[] = [];
      const values: any[] = [];
      for (const [key, val] of Object.entries(updates)) {
        if (key === 'id') continue;
        clauses.push(`${key} = ?`);
        values.push(sanitizeD1Value(val, key));
      }
      clauses.push('updated_at = ?');
      values.push(nowIso);

      const query = `UPDATE old_videos_publishing_settings SET ${clauses.join(', ')} WHERE id = 'default'`;
      await d1.prepare(query).bind(...values).run();
      return true;
    } else {
      store.oldVideosPublishingSettings = {
        ...store.oldVideosPublishingSettings,
        ...updates,
        updated_at: nowIso,
      };
      return true;
    }
  }

  // --- Unified Cross-Pipeline Publishing Stats ---

  static async getBackfillPublishingStats(
    dateStr: string,
    trailingDates: string[]
  ): Promise<{
    completedReels: Array<{
      id: string;
      shortcode: string | null;
      drive_file_id: string | null;
      youtube_video_id: string | null;
      processed_at: string | null;
      updated_at: string;
    }>;
    todayUsageCount: number;
    weeklyUsageCount: number;
  }> {
    const d1 = getD1Database();
    if (!d1) {
      return { completedReels: [], todayUsageCount: 0, weeklyUsageCount: 0 };
    }

    let completedReels: Array<{
      id: string;
      shortcode: string | null;
      drive_file_id: string | null;
      youtube_video_id: string | null;
      processed_at: string | null;
      updated_at: string;
    }> = [];
    let todayUsageCount = 0;
    let weeklyUsageCount = 0;

    try {
      const reelsRes = await d1
        .prepare(`
          SELECT id, shortcode, drive_file_id, youtube_video_id, processed_at, updated_at
          FROM ig_backfill_reels
          WHERE processing_status = 'COMPLETED'
          ORDER BY COALESCE(processed_at, updated_at) DESC
          LIMIT 200
        `)
        .all<any>();
      completedReels = (reelsRes.results || []).map((r: any) => ({
        id: r.id,
        shortcode: r.shortcode || null,
        drive_file_id: r.drive_file_id || null,
        youtube_video_id: r.youtube_video_id || null,
        processed_at: r.processed_at || null,
        updated_at: r.updated_at,
      }));
    } catch {
      // Optional table in pre-0007 minimal test schemas
    }

    try {
      const todayRow = await d1
        .prepare(`
          SELECT COALESCE(SUM(upload_count), 0) AS total
          FROM ig_backfill_daily_usage
          WHERE usage_date = ?
        `)
        .bind(dateStr)
        .first<{ total: number }>();
      todayUsageCount = Number(todayRow?.total || 0);

      if (trailingDates.length > 0) {
        const placeholders = trailingDates.map(() => '?').join(', ');
        const weekRow = await d1
          .prepare(`
            SELECT COALESCE(SUM(upload_count), 0) AS total
            FROM ig_backfill_daily_usage
            WHERE usage_date IN (${placeholders})
          `)
          .bind(...trailingDates)
          .first<{ total: number }>();
        weeklyUsageCount = Number(weekRow?.total || 0);
      }
    } catch {
      // Optional table in pre-0007 minimal test schemas
    }

    return { completedReels, todayUsageCount, weeklyUsageCount };
  }

  static async getUploadRegistryBridgeRecords(): Promise<
    Array<{
      shortcode: string;
      reel_id: string;
      drive_file_id: string | null;
      youtube_video_id: string | null;
      publishing_status: string;
      job_id: string | null;
      upload_timestamp: string | null;
    }>
  > {
    const d1 = getD1Database();
    if (d1) {
      try {
        const res = await d1
          .prepare(
            `SELECT shortcode, reel_id, drive_file_id, youtube_video_id, publishing_status, job_id, upload_timestamp
             FROM upload_registry`
          )
          .all<any>();
        return (res.results || []).map((r: any) => ({
          shortcode: r.shortcode,
          reel_id: r.reel_id,
          drive_file_id: r.drive_file_id || null,
          youtube_video_id: r.youtube_video_id || null,
          publishing_status: r.publishing_status,
          job_id: r.job_id || null,
          upload_timestamp: r.upload_timestamp || null,
        }));
      } catch {
        return [];
      }
    }
    return Array.from(store.uploadRegistry.values()).map((r) => ({
      shortcode: r.shortcode,
      reel_id: r.reel_id,
      drive_file_id: r.drive_file_id || null,
      youtube_video_id: r.youtube_video_id || null,
      publishing_status: r.publishing_status,
      job_id: r.job_id || null,
      upload_timestamp: r.upload_timestamp || null,
    }));
  }

  // --- Read-Only Legacy Registry Conflict Audit & Insert-Only Seeding ---

  static async auditLegacyRegistryConflicts(
    records: Array<{
      id?: string;
      shortcode: string;
      reel_id: string;
      drive_file_id?: string | null;
      youtube_video_id?: string | null;
      youtube_video_url?: string | null;
      target_youtube_channel?: string | null;
      acquisition_source?: UploadRegistryRecord['acquisition_source'];
      publishing_status: UploadRegistryRecord['publishing_status'];
      job_id?: string | null;
      upload_timestamp?: string | null;
    }>
  ): Promise<{
    totalInput: number;
    missing: typeof records;
    exactMatches: typeof records;
    conflicts: Array<{
      incoming: (typeof records)[number];
      existing: UploadRegistryRecord;
      matchedBy: 'shortcode' | 'reel_id' | 'youtube_video_id';
      conflictFields: string[];
    }>;
  }> {
    const d1 = getD1Database();
    const existingRows: UploadRegistryRecord[] = [];
    if (d1) {
      const res = await d1.prepare('SELECT * FROM upload_registry').all<any>();
      for (const r of res.results || []) {
        existingRows.push({
          id: r.id,
          shortcode: r.shortcode,
          reel_id: r.reel_id,
          instagram_media_id: r.instagram_media_id ?? null,
          drive_file_id: r.drive_file_id ?? null,
          youtube_video_id: r.youtube_video_id ?? null,
          youtube_video_url: r.youtube_video_url ?? null,
          target_youtube_channel: r.target_youtube_channel ?? null,
          acquisition_source: r.acquisition_source,
          publishing_status: r.publishing_status,
          job_id: r.job_id ?? null,
          upload_timestamp: r.upload_timestamp ?? null,
          created_at: r.created_at,
          updated_at: r.updated_at,
        });
      }
    } else {
      existingRows.push(...Array.from(store.uploadRegistry.values()));
    }

    const byShortcode = new Map(existingRows.map((r) => [r.shortcode, r]));
    const byReelId = new Map(existingRows.map((r) => [r.reel_id, r]));
    const byYoutubeId = new Map(
      existingRows
        .filter((r) => Boolean(r.youtube_video_id))
        .map((r) => [r.youtube_video_id as string, r])
    );

    const missing: typeof records = [];
    const exactMatches: typeof records = [];
    const conflicts: Array<{
      incoming: (typeof records)[number];
      existing: UploadRegistryRecord;
      matchedBy: 'shortcode' | 'reel_id' | 'youtube_video_id';
      conflictFields: string[];
    }> = [];

    for (const incoming of records) {
      const matchShortcode = byShortcode.get(incoming.shortcode);
      const matchReel = byReelId.get(incoming.reel_id);
      const matchYt = incoming.youtube_video_id ? byYoutubeId.get(incoming.youtube_video_id) : undefined;
      const existing = matchShortcode || matchReel || matchYt;

      if (!existing) {
        missing.push(incoming);
        continue;
      }

      const matchedBy: 'shortcode' | 'reel_id' | 'youtube_video_id' = matchShortcode
        ? 'shortcode'
        : matchReel
        ? 'reel_id'
        : 'youtube_video_id';

      const conflictFields: string[] = [];
      if (existing.shortcode !== incoming.shortcode) conflictFields.push('shortcode');
      if (existing.reel_id !== incoming.reel_id) conflictFields.push('reel_id');
      if ((existing.youtube_video_id ?? null) !== (incoming.youtube_video_id ?? null)) {
        conflictFields.push('youtube_video_id');
      }
      if ((existing.target_youtube_channel ?? null) !== (incoming.target_youtube_channel ?? null)) {
        conflictFields.push('target_youtube_channel');
      }
      if (existing.publishing_status !== incoming.publishing_status) {
        conflictFields.push('publishing_status');
      }
      if ((existing.job_id ?? null) !== (incoming.job_id ?? null)) {
        conflictFields.push('job_id');
      }

      if (conflictFields.length > 0) {
        conflicts.push({ incoming, existing, matchedBy, conflictFields });
      } else {
        exactMatches.push(incoming);
      }
    }

    return {
      totalInput: records.length,
      missing,
      exactMatches,
      conflicts,
    };
  }

  static async seedLegacyRegistryInsertOnly(
    records: Array<{
      id?: string;
      shortcode: string;
      reel_id: string;
      drive_file_id?: string | null;
      youtube_video_id?: string | null;
      youtube_video_url?: string | null;
      target_youtube_channel?: string | null;
      acquisition_source?: UploadRegistryRecord['acquisition_source'];
      publishing_status: UploadRegistryRecord['publishing_status'];
      job_id?: string | null;
      upload_timestamp?: string | null;
    }>
  ): Promise<{
    insertedCount: number;
    skippedExactCount: number;
    conflictCount: number;
    insertedShortcodes: string[];
    conflicts: Awaited<ReturnType<typeof Repository.auditLegacyRegistryConflicts>>['conflicts'];
  }> {
    const audit = await this.auditLegacyRegistryConflicts(records);
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();
    const insertedShortcodes: string[] = [];

    for (const rec of audit.missing) {
      const newRow: UploadRegistryRecord = {
        id: rec.id || `reg_${crypto.randomUUID()}`,
        shortcode: rec.shortcode,
        reel_id: rec.reel_id,
        instagram_media_id: null,
        drive_file_id: rec.drive_file_id ?? null,
        youtube_video_id: rec.youtube_video_id ?? null,
        youtube_video_url:
          rec.youtube_video_url ??
          (rec.youtube_video_id ? `https://youtube.com/shorts/${rec.youtube_video_id}` : null),
        target_youtube_channel: rec.target_youtube_channel ?? null,
        acquisition_source: rec.acquisition_source || 'LEGACY_UPLOAD_JOB',
        publishing_status: rec.publishing_status,
        job_id: rec.job_id ?? null,
        upload_timestamp: rec.upload_timestamp ?? null,
        created_at: nowIso,
        updated_at: nowIso,
      };

      if (d1) {
        // Strict insert-only guard: ON CONFLICT DO NOTHING guarantees existing rows are never overwritten
        const res = await d1
          .prepare(`
            INSERT INTO upload_registry (
              id, shortcode, reel_id, instagram_media_id, drive_file_id,
              youtube_video_id, youtube_video_url, target_youtube_channel,
              acquisition_source, publishing_status, job_id, upload_timestamp,
              created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT DO NOTHING
          `)
          .bind(
            newRow.id,
            newRow.shortcode,
            newRow.reel_id,
            newRow.instagram_media_id,
            newRow.drive_file_id,
            newRow.youtube_video_id,
            newRow.youtube_video_url,
            newRow.target_youtube_channel,
            newRow.acquisition_source,
            newRow.publishing_status,
            newRow.job_id,
            newRow.upload_timestamp,
            newRow.created_at,
            newRow.updated_at
          )
          .run();
        if ((res.meta?.changes ?? 0) > 0) {
          insertedShortcodes.push(newRow.shortcode);
        }
      } else if (!store.uploadRegistry.has(newRow.shortcode)) {
        store.uploadRegistry.set(newRow.shortcode, { ...newRow });
        insertedShortcodes.push(newRow.shortcode);
      }
    }

    return {
      insertedCount: insertedShortcodes.length,
      skippedExactCount: audit.exactMatches.length,
      conflictCount: audit.conflicts.length,
      insertedShortcodes,
      conflicts: audit.conflicts,
    };
  }

  // --- Processing Lock Inspection & Safe Abandoned-Lock Recovery ---

  static async inspectProcessingLocksAndInFlightState(options?: {
    nowMs?: number;
    staleThresholdMs?: number;
  }): Promise<{
    nowIso: string;
    staleThresholdMs: number;
    automationLock: {
      isRunning: boolean;
      lockAcquiredAt: string | null;
      isStale: boolean;
    };
    activeUploadJobs: Array<{
      id: string;
      shortcode: string | null;
      status: string;
      hasSessionUri: boolean;
      updatedAt: string;
      isStale: boolean;
    }>;
    driveQueueProcessing: Array<{
      id: string;
      driveFileId: string;
      leaseExpiresAt: number | null;
      isLeaseActive: boolean;
    }>;
    registryProcessing: Array<{ shortcode: string; publishingStatus: string; jobId: string | null; updatedAt: string }>;
    backfillProcessing: Array<{ id: string; shortcode: string; leaseExpiresAt: number | null; isLeaseActive: boolean }>;
    bulkQueueProcessing: Array<{ id: string; shortcode: string; leaseExpiresAt: number | null; isLeaseActive: boolean }>;
    batchLocks: Array<{ batchId: string; batchStatus: string; lockExpiresAt: number | null; isLockActive: boolean }>;
    masterReelsProcessing: Array<{ shortcode: string; acquisitionStatus: string; publishingStatus: string }>;
    hasActiveInFlightJobsOrLeases: boolean;
    hasActiveValidLocksOrJobs: boolean;
    hasAmbiguousSessions: boolean;
  }> {
    const nowMs = options?.nowMs ?? Date.now();
    const staleThresholdMs = options?.staleThresholdMs ?? 10 * 60_000;
    const nowIso = new Date(nowMs).toISOString();

    const rawD1 = getD1Database();
    let rawIsRunning = store.automation.is_running;
    let rawLockAcquiredAt = store.automation.lock_acquired_at;
    if (rawD1) {
      const rawAuto = await rawD1
        .prepare(`SELECT is_running, lock_acquired_at FROM automation_settings WHERE id = 'default' LIMIT 1`)
        .first<{ is_running: number; lock_acquired_at: string | null }>();
      if (rawAuto) {
        rawIsRunning = Boolean(rawAuto.is_running);
        rawLockAcquiredAt = rawAuto.lock_acquired_at ?? null;
      }
    }

    const lockMs = rawLockAcquiredAt ? new Date(rawLockAcquiredAt).getTime() : NaN;
    const isAutomationLockStale =
      !rawIsRunning ||
      !rawLockAcquiredAt ||
      Number.isNaN(lockMs) ||
      nowMs - lockMs >= staleThresholdMs;

    const jobs = await this.getUploadJobs();
    const activeStatuses = new Set([
      'RESOLVING_MEDIA',
      'DOWNLOADING',
      'ARCHIVING_TO_DRIVE',
      'PREPARING_YOUTUBE_METADATA',
      'UPLOADING_TO_YOUTUBE',
      'VERIFYING_YOUTUBE_PUBLICATION',
      'RETRYING',
      'AMBIGUOUS_UPLOAD',
    ]);
    const activeUploadJobs = jobs
      .filter((j) => activeStatuses.has(j.status))
      .map((j) => {
        const updatedMs = new Date(j.updated_at).getTime();
        const isStale = Number.isNaN(updatedMs) || nowMs - updatedMs >= staleThresholdMs;
        return {
          id: j.id,
          shortcode: j.shortcode || null,
          status: j.status,
          hasSessionUri: Boolean(j.encrypted_youtube_upload_session_uri),
          updatedAt: j.updated_at,
          isStale,
        };
      });

    const d1 = getD1Database();
    let driveQueueProcessing: Array<{ id: string; driveFileId: string; leaseExpiresAt: number | null; isLeaseActive: boolean }> = [];
    let registryProcessing: Array<{ shortcode: string; publishingStatus: string; jobId: string | null; updatedAt: string }> = [];
    let backfillProcessing: Array<{ id: string; shortcode: string; leaseExpiresAt: number | null; isLeaseActive: boolean }> = [];
    let bulkQueueProcessing: Array<{ id: string; shortcode: string; leaseExpiresAt: number | null; isLeaseActive: boolean }> = [];
    let batchLocks: Array<{ batchId: string; batchStatus: string; lockExpiresAt: number | null; isLockActive: boolean }> = [];
    let masterReelsProcessing: Array<{ shortcode: string; acquisitionStatus: string; publishingStatus: string }> = [];

    if (d1) {
      try {
        const r = await d1
          .prepare(`SELECT id, drive_file_id, lease_expires_at FROM drive_video_queue WHERE queue_status = 'PROCESSING'`)
          .all<any>();
        driveQueueProcessing = (r.results || []).map((row: any) => ({
          id: row.id,
          driveFileId: row.drive_file_id,
          leaseExpiresAt: row.lease_expires_at ?? null,
          isLeaseActive: typeof row.lease_expires_at === 'number' && row.lease_expires_at > nowMs,
        }));
      } catch {}

      try {
        const r = await d1
          .prepare(
            `SELECT shortcode, publishing_status, job_id, updated_at FROM upload_registry WHERE publishing_status IN ('PROCESSING', 'RECONCILIATION_REQUIRED')`
          )
          .all<any>();
        registryProcessing = (r.results || []).map((row: any) => ({
          shortcode: row.shortcode,
          publishingStatus: row.publishing_status,
          jobId: row.job_id ?? null,
          updatedAt: row.updated_at,
        }));
      } catch {}

      try {
        const r = await d1
          .prepare(`SELECT id, shortcode, lease_expires_at FROM ig_backfill_reels WHERE processing_status = 'PROCESSING'`)
          .all<any>();
        backfillProcessing = (r.results || []).map((row: any) => ({
          id: row.id,
          shortcode: row.shortcode,
          leaseExpiresAt: row.lease_expires_at ?? null,
          isLeaseActive: typeof row.lease_expires_at === 'number' && row.lease_expires_at > nowMs,
        }));
      } catch {}

      try {
        const r = await d1
          .prepare(`SELECT id, shortcode, lease_expires_at FROM bulk_queue_items WHERE status = 'PROCESSING'`)
          .all<any>();
        bulkQueueProcessing = (r.results || []).map((row: any) => ({
          id: row.id,
          shortcode: row.shortcode,
          leaseExpiresAt: row.lease_expires_at ?? null,
          isLeaseActive: typeof row.lease_expires_at === 'number' && row.lease_expires_at > nowMs,
        }));
      } catch {}

      try {
        const r = await d1
          .prepare(
            `SELECT batch_id, batch_status, execution_lock_expires_at FROM automation_batches WHERE batch_status = 'RUNNING' OR execution_lock_token IS NOT NULL`
          )
          .all<any>();
        batchLocks = (r.results || []).map((row: any) => ({
          batchId: row.batch_id,
          batchStatus: row.batch_status,
          lockExpiresAt: row.execution_lock_expires_at ?? null,
          isLockActive: typeof row.execution_lock_expires_at === 'number' && row.execution_lock_expires_at > nowMs,
        }));
      } catch {}

      try {
        const r = await d1
          .prepare(
            `SELECT shortcode, acquisition_status, publishing_status FROM master_reels WHERE acquisition_status = 'STREAMING' OR publishing_status IN ('PROCESSING', 'BLOCKED')`
          )
          .all<any>();
        masterReelsProcessing = (r.results || []).map((row: any) => ({
          shortcode: row.shortcode,
          acquisitionStatus: row.acquisition_status,
          publishingStatus: row.publishing_status,
        }));
      } catch {}
    } else {
      driveQueueProcessing = store.driveVideoQueue
        .filter((i) => i.queue_status === 'PROCESSING')
        .map((row) => ({
          id: row.id,
          driveFileId: row.drive_file_id,
          leaseExpiresAt: row.lease_expires_at ?? null,
          isLeaseActive: typeof row.lease_expires_at === 'number' && row.lease_expires_at > nowMs,
        }));
      registryProcessing = Array.from(store.uploadRegistry.values())
        .filter((r) => r.publishing_status === 'PROCESSING' || r.publishing_status === 'RECONCILIATION_REQUIRED')
        .map((row) => ({
          shortcode: row.shortcode,
          publishingStatus: row.publishing_status,
          jobId: row.job_id ?? null,
          updatedAt: row.updated_at,
        }));
      bulkQueueProcessing = store.bulkQueueItems
        .filter((i) => i.status === 'PROCESSING')
        .map((row) => ({
          id: row.id,
          shortcode: row.shortcode,
          leaseExpiresAt: row.lease_expires_at ?? null,
          isLeaseActive: typeof row.lease_expires_at === 'number' && row.lease_expires_at > nowMs,
        }));
      batchLocks = store.automationBatches
        .filter((b) => b.batch_status === 'RUNNING' || Boolean(b.execution_lock_token))
        .map((row) => ({
          batchId: row.batch_id,
          batchStatus: row.batch_status,
          lockExpiresAt: row.execution_lock_expires_at ?? null,
          isLockActive: typeof row.execution_lock_expires_at === 'number' && row.execution_lock_expires_at > nowMs,
        }));
      masterReelsProcessing = Array.from(store.masterReels.values())
        .filter((m) => m.acquisition_status === 'STREAMING' || m.publishing_status === 'PROCESSING' || m.publishing_status === 'BLOCKED')
        .map((row) => ({
          shortcode: row.shortcode,
          acquisitionStatus: row.acquisition_status,
          publishingStatus: row.publishing_status,
        }));
    }

    const hasFreshNonAmbiguousJob = activeUploadJobs.some((j) => j.status !== 'AMBIGUOUS_UPLOAD' && !j.isStale);
    const hasActiveLease =
      driveQueueProcessing.some((i) => i.isLeaseActive) ||
      backfillProcessing.some((i) => i.isLeaseActive) ||
      bulkQueueProcessing.some((i) => i.isLeaseActive) ||
      batchLocks.some((b) => b.isLockActive);
    const hasFreshRegistryClaim = registryProcessing.some((r) => {
      if (r.publishingStatus !== 'PROCESSING') return false;
      const ms = new Date(r.updatedAt).getTime();
      return !Number.isNaN(ms) && nowMs - ms < staleThresholdMs;
    });
    const hasActiveMasterWork = masterReelsProcessing.some(
      (m) => m.acquisitionStatus === 'STREAMING' || m.publishingStatus === 'PROCESSING'
    );
    const hasFreshAutomationLock = rawIsRunning && !isAutomationLockStale;

    const hasActiveInFlightJobsOrLeases =
      hasFreshNonAmbiguousJob || hasActiveLease || hasFreshRegistryClaim || hasActiveMasterWork;
    const hasActiveValidLocksOrJobs = hasFreshAutomationLock || hasActiveInFlightJobsOrLeases;
    const hasAmbiguousSessions = activeUploadJobs.some((j) => j.status === 'AMBIGUOUS_UPLOAD' || j.hasSessionUri);

    return {
      nowIso,
      staleThresholdMs,
      automationLock: {
        isRunning: rawIsRunning,
        lockAcquiredAt: rawLockAcquiredAt,
        isStale: isAutomationLockStale,
      },
      activeUploadJobs,
      driveQueueProcessing,
      registryProcessing,
      backfillProcessing,
      bulkQueueProcessing,
      batchLocks,
      masterReelsProcessing,
      hasActiveInFlightJobsOrLeases,
      hasActiveValidLocksOrJobs,
      hasAmbiguousSessions,
    };
  }

  /**
   * Safely inspects locks and releases ONLY genuinely abandoned/expired locks.
   * Refuses to unlock when any active non-expired job, lease, or worker lock is still valid,
   * and quarantines interrupted YouTube upload sessions to AMBIGUOUS_UPLOAD / RECONCILIATION_REQUIRED.
   */
  static async recoverAbandonedLocksSafely(options?: {
    success?: boolean;
    nowMs?: number;
    staleThresholdMs?: number;
    respectAutomationLockAge?: boolean;
  }): Promise<{
    unlocked: boolean;
    blocked: boolean;
    reason: string;
    quarantinedJobIds: string[];
    releasedExpiredDriveLeases: number;
    inspection: Awaited<ReturnType<typeof Repository.inspectProcessingLocksAndInFlightState>>;
  }> {
    const inspection = await this.inspectProcessingLocksAndInFlightState(options);
    const blockedByActiveWork = options?.respectAutomationLockAge
      ? inspection.hasActiveValidLocksOrJobs
      : inspection.hasActiveInFlightJobsOrLeases;
    if (blockedByActiveWork) {
      return {
        unlocked: false,
        blocked: true,
        reason:
          'Active non-expired processing lock, job, or queue lease detected. Refusing to clear locks while work is in flight.',
        quarantinedJobIds: [],
        releasedExpiredDriveLeases: 0,
        inspection,
      };
    }

    const quarantinedJobIds: string[] = [];
    let releasedExpiredDriveLeases = 0;

    // Quarantine stale upload_jobs that already entered YouTube upload or hold a session URI
    for (const staleJob of inspection.activeUploadJobs) {
      if (!staleJob.isStale) continue;
      if (
        staleJob.hasSessionUri ||
        staleJob.status === 'UPLOADING_TO_YOUTUBE' ||
        staleJob.status === 'VERIFYING_YOUTUBE_PUBLICATION'
      ) {
        await this.updateUploadJob(staleJob.id, {
          status: 'AMBIGUOUS_UPLOAD',
          error_details:
            'RECONCILIATION_REQUIRED: Interrupted stale upload session quarantined before lock release.',
        });
        if (staleJob.shortcode) {
          await this.upsertUploadRegistry({
            shortcode: staleJob.shortcode,
            reel_id: `reel_${staleJob.shortcode}`,
            publishing_status: 'RECONCILIATION_REQUIRED',
            job_id: staleJob.id,
          });
          const resRow = await this.getGlobalSlotReservationByReelKey(`sc:${staleJob.shortcode}`);
          if (resRow) {
            await this.markGlobalPublishingSlotAmbiguous(resRow.reservation_id, {
              reason: 'RECONCILIATION_REQUIRED: Interrupted stale upload session quarantined before lock release.',
              reelKey: `sc:${staleJob.shortcode}`,
            });
          }
        }
        quarantinedJobIds.push(staleJob.id);
      } else if (staleJob.status !== 'AMBIGUOUS_UPLOAD') {
        await this.updateUploadJob(staleJob.id, {
          status: 'FAILED',
          error_details: 'Recovered stale abandoned pre-upload job lock.',
        });
      }
    }

    // Release strictly expired Drive queue leases (without releasing RECONCILIATION_REQUIRED back to PENDING)
    const d1 = getD1Database();
    const nowIso = inspection.nowIso;
    for (const item of inspection.driveQueueProcessing) {
      if (item.isLeaseActive) continue;
      if (d1) {
        const res = await d1
          .prepare(`
            UPDATE drive_video_queue
            SET queue_status = 'PENDING', lease_token = NULL, lease_expires_at = NULL, updated_at = ?
            WHERE id = ? AND queue_status = 'PROCESSING' AND (lease_expires_at IS NULL OR lease_expires_at <= ?)
          `)
          .bind(nowIso, item.id, options?.nowMs ?? Date.now())
          .run();
        releasedExpiredDriveLeases += res.meta?.changes ?? 0;
      } else {
        const qItem = store.driveVideoQueue.find((i) => i.drive_file_id === item.driveFileId);
        if (qItem && qItem.queue_status === 'PROCESSING') {
          qItem.queue_status = 'PENDING';
          qItem.lease_token = null;
          qItem.lease_expires_at = null;
          qItem.updated_at = nowIso;
          releasedExpiredDriveLeases++;
        }
      }
    }

    await this.releaseAutomationLock(options?.success ?? true);

    return {
      unlocked: true,
      blocked: false,
      reason: 'Abandoned/expired locks safely inspected and released without touching active or ambiguous uploads.',
      quarantinedJobIds,
      releasedExpiredDriveLeases,
      inspection,
    };
  }

  // ==========================================
  // Phase 11E: Per-Reel Explicit Rights Decision, Profile-to-Apify Source Linker & D1 Circuit Breaker
  // ==========================================

  /**
   * Explicitly approves or rejects publishing rights for a specific Reel across
   * `upload_jobs`, `master_reels`, `bulk_queue_items`, and `automation_batch_items`.
   * Requires documented evidence and never auto-grants via standing declarations.
   */
  static async setReelRightsDecision(params: {
    shortcode?: string;
    jobId?: string;
    decision: 'RIGHTS_CONFIRMED' | 'RIGHTS_REJECTED';
    operatorIdentity: string;
    evidence: string;
    decidedAt?: string;
  }): Promise<{
    updatedJob: UploadJob | null;
    updatedMasterReel: MasterReel | null;
    decision: 'RIGHTS_CONFIRMED' | 'RIGHTS_REJECTED';
    decidedAt: string;
    operatorIdentity: string;
    evidence: string;
  }> {
    const decisionUpdate = buildPerReelRightsDecisionUpdate({
      decision: params.decision,
      operatorIdentity: params.operatorIdentity,
      evidence: params.evidence,
      decidedAt: params.decidedAt,
    });

    let targetJob = params.jobId ? await this.getUploadJobById(params.jobId) : null;
    const cleanShortcode =
      params.shortcode?.trim() ||
      targetJob?.shortcode ||
      targetJob?.reel_id.replace(/^reel_/, '') ||
      '';
    if (!targetJob && cleanShortcode) {
      targetJob = await this.getUploadJobByShortcode(cleanShortcode);
    }

    let updatedJob: UploadJob | null = null;
    if (targetJob) {
      updatedJob = await this.updateUploadJob(targetJob.id, {
        rights_confirmed: decisionUpdate.rights_confirmed,
        rights_status: decisionUpdate.rights_status,
        rights_decided_at: decisionUpdate.rights_decided_at,
        rights_operator_identity: decisionUpdate.rights_operator_identity,
        rights_evidence: decisionUpdate.rights_evidence,
      });
    }

    let updatedMasterReel: MasterReel | null = null;
    if (cleanShortcode) {
      const existingMaster = await this.getMasterReelByShortcode(cleanShortcode);
      if (existingMaster) {
        try {
          await this.updateMasterReelStatus(cleanShortcode, {
            rights_confirmed: decisionUpdate.rights_confirmed,
            rights_status: decisionUpdate.rights_status,
            rights_decided_at: decisionUpdate.rights_decided_at,
            rights_operator_identity: decisionUpdate.rights_operator_identity,
            rights_evidence: decisionUpdate.rights_evidence,
          });
        } catch {
          await this.updateMasterReelStatus(cleanShortcode, {
            rights_confirmed: decisionUpdate.rights_confirmed,
          });
        }
        updatedMasterReel = await this.getMasterReelByShortcode(cleanShortcode);
      }

      const d1 = getD1Database();
      if (d1) {
        try {
          await d1
            .prepare(`
              UPDATE bulk_queue_items
              SET rights_confirmed = ?, rights_status = ?, rights_decided_at = ?,
                  rights_operator_identity = ?, rights_evidence = ?, updated_at = ?
              WHERE shortcode = ?
            `)
            .bind(
              decisionUpdate.rights_confirmed ? 1 : 0,
              decisionUpdate.rights_status,
              decisionUpdate.rights_decided_at,
              decisionUpdate.rights_operator_identity,
              decisionUpdate.rights_evidence,
              decisionUpdate.rights_decided_at,
              cleanShortcode
            )
            .run();
        } catch {}

        try {
          await d1
            .prepare(`
              UPDATE automation_batch_items
              SET rights_confirmed = ?, rights_status = ?, rights_decided_at = ?,
                  rights_operator_identity = ?, rights_evidence = ?, updated_at = ?
              WHERE shortcode = ?
            `)
            .bind(
              decisionUpdate.rights_confirmed ? 1 : 0,
              decisionUpdate.rights_status,
              decisionUpdate.rights_decided_at,
              decisionUpdate.rights_operator_identity,
              decisionUpdate.rights_evidence,
              decisionUpdate.rights_decided_at,
              cleanShortcode
            )
            .run();
        } catch {}
      } else {
        for (const bi of store.bulkQueueItems) {
          if (bi.shortcode === cleanShortcode) {
            bi.rights_confirmed = decisionUpdate.rights_confirmed;
            bi.rights_status = decisionUpdate.rights_status;
            bi.rights_decided_at = decisionUpdate.rights_decided_at;
            bi.rights_operator_identity = decisionUpdate.rights_operator_identity;
            bi.rights_evidence = decisionUpdate.rights_evidence;
          }
        }
        for (const abi of store.automationBatchItems) {
          if (abi.shortcode === cleanShortcode) {
            abi.rights_confirmed = decisionUpdate.rights_confirmed;
            abi.rights_status = decisionUpdate.rights_status;
            abi.rights_decided_at = decisionUpdate.rights_decided_at;
            abi.rights_operator_identity = decisionUpdate.rights_operator_identity;
            abi.rights_evidence = decisionUpdate.rights_evidence;
          }
        }
      }
    }

    await this.logActivity(
      'RIGHTS_DECISION_RECORDED',
      `Explicit per-Reel rights decision [${decisionUpdate.rights_status}] recorded for ${
        cleanShortcode ? `Reel #${cleanShortcode}` : `Job ${params.jobId}`
      } by ${decisionUpdate.rights_operator_identity}.`,
      targetJob?.account_username,
      {
        shortcode: cleanShortcode || null,
        jobId: targetJob?.id || params.jobId || null,
        decision: decisionUpdate.rights_status,
        decidedAt: decisionUpdate.rights_decided_at,
        operatorIdentity: decisionUpdate.rights_operator_identity,
      }
    );

    return {
      updatedJob,
      updatedMasterReel,
      decision: params.decision,
      decidedAt: decisionUpdate.rights_decided_at,
      operatorIdentity: decisionUpdate.rights_operator_identity,
      evidence: decisionUpdate.rights_evidence,
    };
  }

  /**
   * Unifies legacy `monitored_profiles` with Apify-backed `instagram_sources` without
   * triggering scraping or altering publishing controls. Prevents duplicate registration
   * and preserves account privacy & relationships.
   */
  static async ensureInstagramSourceForProfile(
    profileId: string,
    options?: {
      assignedApifyAccountId?: string;
      monitoringFrequencyHours?: number;
      maxBatchSize?: number;
      enableMonitoring?: boolean;
      confirmedPublicPrivacy?: boolean;
    }
  ): Promise<{ profile: MonitoredProfile; source: InstagramSource; created: boolean }> {
    const profile = await this.getMonitoredProfileById(profileId);
    if (!profile) {
      throw new Error(`Monitored profile '${profileId}' not found.`);
    }

    const nowIso = new Date().toISOString();
    let source =
      (profile.linked_instagram_source_id
        ? await this.getInstagramSource(profile.linked_instagram_source_id)
        : null) || (await this.getInstagramSourceByUsername(profile.username));

    const resolvedPrivacy: AccountPrivacyStatus = options?.confirmedPublicPrivacy
      ? 'PUBLIC'
      : profile.account_privacy || 'UNKNOWN';
    const resolvedPrivacySource = options?.confirmedPublicPrivacy
      ? 'OPERATOR_CONFIRMED'
      : profile.privacy_source ?? null;

    let created = false;
    if (!source) {
      const defaultAccount = options?.assignedApifyAccountId
        ? await this.getApifyAccount(options.assignedApifyAccountId)
        : await this.getDefaultApifyAccount();
      const freqHours = Math.max(1, Math.min(168, Number(options?.monitoringFrequencyHours) || 12));
      const maxBatch = Math.max(1, Math.min(200, Number(options?.maxBatchSize) || 50));

      source = {
        id: `source_${crypto.randomUUID()}`,
        profile_url: profile.profile_url,
        username: profile.username,
        display_name: profile.display_name || `@${profile.username}`,
        avatar_url: profile.avatar_url,
        assigned_apify_account_id: defaultAccount?.id || null,
        scraper_actor_id: 'apify/instagram-scraper',
        scraper_task_id: null,
        monitoring_frequency_hours: freqHours,
        max_batch_size: maxBatch,
        // Never trigger scraping merely because a source was registered/linked
        is_monitoring_enabled: Boolean(options?.enableMonitoring),
        is_backfill_enabled: false,
        total_reels_discovered: 0,
        last_monitored_at: null,
        last_error: null,
        monitored_profile_id: profile.id,
        account_privacy: resolvedPrivacy,
        provider_access_status: 'APIFY_FALLBACK_ACTIVE',
        privacy_source: resolvedPrivacySource,
        last_attempted_at: profile.last_attempted_check_at ?? null,
        last_successful_at: null,
        consecutive_failures: 0,
        next_retry_at: null,
        created_at: nowIso,
        updated_at: nowIso,
      };
      await this.addInstagramSource(source);
      created = true;
    } else {
      await this.updateInstagramSource(source.id, {
        monitored_profile_id: profile.id,
        account_privacy: resolvedPrivacy,
        privacy_source: resolvedPrivacySource,
        ...(options?.enableMonitoring
          ? {
              is_monitoring_enabled: true,
              last_error: null,
              consecutive_failures: 0,
              next_retry_at: null,
            }
          : {}),
      });
      source = (await this.getInstagramSource(source.id)) || source;
    }

    const updatedProfile =
      (await this.updateMonitoredProfile(profile.id, {
        ...(options?.enableMonitoring ? { status: 'ACTIVE' } : {}),
        account_privacy: resolvedPrivacy,
        privacy_source: resolvedPrivacySource || undefined,
        linked_instagram_source_id: source.id,
        current_provider: 'APIFY_MONITOR',
        last_provider_error: null,
        consecutive_failures: 0,
        next_retry_at: null,
        provider_access_status:
          source.provider_access_status === 'ACCESSIBLE'
            ? 'ACCESSIBLE'
            : 'APIFY_FALLBACK_ACTIVE',
      })) || profile;

    return { profile: updatedProfile, source, created };
  }

  /**
   * Durable D1 Cross-Isolate Provider Circuit Breaker Helpers
   */
  static async getProviderCircuitBreaker(providerName: string): Promise<{
    provider_name: string;
    state: 'CLOSED' | 'HALF_OPEN' | 'OPEN';
    consecutive_failures: number;
    open_until_at: string | null;
    last_failure_type: string | null;
    last_reason: string | null;
    half_open_probe_token: string | null;
    updated_at: string;
  }> {
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      try {
        const row = await d1
          .prepare('SELECT * FROM provider_circuit_breakers WHERE provider_name = ? LIMIT 1')
          .bind(providerName)
          .first<any>();
        if (row) {
          return {
            provider_name: row.provider_name,
            state: row.state,
            consecutive_failures: Number(row.consecutive_failures || 0),
            open_until_at: row.open_until_at ?? null,
            last_failure_type: row.last_failure_type ?? null,
            last_reason: row.last_reason ?? null,
            half_open_probe_token: row.half_open_probe_token ?? null,
            updated_at: row.updated_at,
          };
        }
      } catch {
        // Pre-0020 test schemas without provider_circuit_breakers fall through safely
      }
    } else {
      const existing = store.providerCircuitBreakers.get(providerName);
      if (existing) return { ...existing };
    }

    return {
      provider_name: providerName,
      state: 'CLOSED',
      consecutive_failures: 0,
      open_until_at: null,
      last_failure_type: null,
      last_reason: null,
      half_open_probe_token: null,
      updated_at: nowIso,
    };
  }

  static async canExecuteProviderCircuit(
    providerName: string,
    nowMs: number = Date.now()
  ): Promise<{
    allowed: boolean;
    state: 'CLOSED' | 'HALF_OPEN' | 'OPEN';
    retryAfterSeconds?: number;
    reason?: string;
    probeToken?: string;
  }> {
    const current = await this.getProviderCircuitBreaker(providerName);
    if (current.state === 'CLOSED') {
      return { allowed: true, state: 'CLOSED' };
    }

    const openUntilMs = current.open_until_at ? Date.parse(current.open_until_at) : 0;
    if (current.state === 'OPEN') {
      if (openUntilMs > nowMs) {
        const retryAfterSeconds = Math.max(1, Math.ceil((openUntilMs - nowMs) / 1000));
        return {
          allowed: false,
          state: 'OPEN',
          retryAfterSeconds,
          reason: `Provider ${providerName} circuit OPEN until ${current.open_until_at} (${
            current.last_reason || current.last_failure_type || 'cooldown'
          }).`,
        };
      }

      // Transition OPEN -> HALF_OPEN with single probe token across isolates
      const probeToken = `probe_${crypto.randomUUID()}`;
      const nowIso = new Date(nowMs).toISOString();
      const d1 = getD1Database();
      if (d1) {
        try {
          const updated = await d1
            .prepare(`
              UPDATE provider_circuit_breakers
              SET state = 'HALF_OPEN', half_open_probe_token = ?, updated_at = ?
              WHERE provider_name = ? AND state = 'OPEN'
              RETURNING *
            `)
            .bind(probeToken, nowIso, providerName)
            .first<any>();
          if (!updated) {
            return {
              allowed: false,
              state: 'HALF_OPEN',
              retryAfterSeconds: 15,
              reason: `Provider ${providerName} HALF_OPEN trial already claimed by another isolate.`,
            };
          }
        } catch {}
      } else {
        current.state = 'HALF_OPEN';
        current.half_open_probe_token = probeToken;
        current.updated_at = nowIso;
        store.providerCircuitBreakers.set(providerName, current);
      }

      return { allowed: true, state: 'HALF_OPEN', probeToken };
    }

    // HALF_OPEN: block extra concurrent probes while one probe holds token
    if (current.half_open_probe_token) {
      return {
        allowed: false,
        state: 'HALF_OPEN',
        retryAfterSeconds: 15,
        reason: `Provider ${providerName} is in HALF_OPEN verification with an active probe in flight.`,
      };
    }

    return { allowed: true, state: 'HALF_OPEN' };
  }

  static async recordProviderCircuitSuccess(
    providerName: string,
    nowMs: number = Date.now()
  ): Promise<void> {
    const nowIso = new Date(nowMs).toISOString();
    const d1 = getD1Database();
    if (d1) {
      try {
        await d1
          .prepare(`
            INSERT INTO provider_circuit_breakers (
              provider_name, state, consecutive_failures, open_until_at,
              last_failure_type, last_reason, half_open_probe_token, updated_at
            ) VALUES (?, 'CLOSED', 0, NULL, NULL, NULL, NULL, ?)
            ON CONFLICT(provider_name) DO UPDATE SET
              state = 'CLOSED',
              consecutive_failures = 0,
              open_until_at = NULL,
              last_failure_type = NULL,
              last_reason = NULL,
              half_open_probe_token = NULL,
              updated_at = excluded.updated_at
          `)
          .bind(providerName, nowIso)
          .run();
      } catch {}
      return;
    }

    store.providerCircuitBreakers.set(providerName, {
      provider_name: providerName,
      state: 'CLOSED',
      consecutive_failures: 0,
      open_until_at: null,
      last_failure_type: null,
      last_reason: null,
      half_open_probe_token: null,
      updated_at: nowIso,
    });
  }

  static async recordProviderCircuitFailure(
    providerName: string,
    params: {
      failureType: string;
      reason: string;
      retryAfterSeconds?: number;
      failureThreshold?: number;
      nowMs?: number;
    }
  ): Promise<{
    state: 'CLOSED' | 'HALF_OPEN' | 'OPEN';
    consecutiveFailures: number;
    openUntilAt: string | null;
  }> {
    const nowMs = params.nowMs ?? Date.now();
    const nowIso = new Date(nowMs).toISOString();
    const threshold = Math.max(1, params.failureThreshold ?? 3);
    const current = await this.getProviderCircuitBreaker(providerName);
    const nextFailures = current.consecutive_failures + 1;
    const shouldOpen = current.state === 'HALF_OPEN' || nextFailures >= threshold;
    const openUntilAt = shouldOpen
      ? params.retryAfterSeconds && params.retryAfterSeconds > 0
        ? new Date(nowMs + params.retryAfterSeconds * 1000).toISOString()
        : this.computeRetryBackoffIso(Math.max(1, nextFailures - threshold + 1), nowMs)
      : null;
    const nextState: 'CLOSED' | 'HALF_OPEN' | 'OPEN' = shouldOpen ? 'OPEN' : 'CLOSED';

    const d1 = getD1Database();
    if (d1) {
      try {
        await d1
          .prepare(`
            INSERT INTO provider_circuit_breakers (
              provider_name, state, consecutive_failures, open_until_at,
              last_failure_type, last_reason, half_open_probe_token, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, NULL, ?)
            ON CONFLICT(provider_name) DO UPDATE SET
              state = excluded.state,
              consecutive_failures = excluded.consecutive_failures,
              open_until_at = excluded.open_until_at,
              last_failure_type = excluded.last_failure_type,
              last_reason = excluded.last_reason,
              half_open_probe_token = NULL,
              updated_at = excluded.updated_at
          `)
          .bind(
            providerName,
            nextState,
            nextFailures,
            openUntilAt,
            params.failureType,
            params.reason,
            nowIso
          )
          .run();
      } catch {}
    } else {
      store.providerCircuitBreakers.set(providerName, {
        provider_name: providerName,
        state: nextState,
        consecutive_failures: nextFailures,
        open_until_at: openUntilAt,
        last_failure_type: params.failureType,
        last_reason: params.reason,
        half_open_probe_token: null,
        updated_at: nowIso,
      });
    }

    return { state: nextState, consecutiveFailures: nextFailures, openUntilAt };
  }

  /**
   * Acquires a short cross-isolate lease for a Reel shortcode during submission creation
   * so concurrent /api/reels/submit requests cannot create duplicate upload_jobs rows.
   */
  static async tryAcquireSubmissionLease(
    shortcode: string,
    ownerToken: string,
    ttlMs: number = 60000
  ): Promise<boolean> {
    const key = `sub_lock:${shortcode}`;
    const nowMs = Date.now();
    const nowIso = new Date(nowMs).toISOString();
    const openUntilIso = new Date(nowMs + ttlMs).toISOString();
    const d1 = getD1Database();
    if (d1) {
      try {
        const row = await d1
          .prepare(`
            INSERT INTO provider_circuit_breakers (
              provider_name, state, consecutive_failures, open_until_at,
              last_failure_type, last_reason, half_open_probe_token, updated_at
            ) VALUES (?, 'OPEN', 0, ?, 'SUBMISSION_LEASE', 'Concurrent submission lock', ?, ?)
            ON CONFLICT(provider_name) DO UPDATE SET
              state = 'OPEN',
              open_until_at = excluded.open_until_at,
              half_open_probe_token = excluded.half_open_probe_token,
              updated_at = excluded.updated_at
            WHERE provider_circuit_breakers.state = 'CLOSED'
               OR provider_circuit_breakers.open_until_at IS NULL
               OR provider_circuit_breakers.open_until_at <= ?
               OR provider_circuit_breakers.half_open_probe_token = excluded.half_open_probe_token
            RETURNING half_open_probe_token
          `)
          .bind(key, openUntilIso, ownerToken, nowIso, nowIso)
          .first<{ half_open_probe_token: string }>();
        return Boolean(row && row.half_open_probe_token === ownerToken);
      } catch {
        return true; // Fail open only if circuit table is unavailable in legacy test fixtures
      }
    }

    const existing = store.providerCircuitBreakers.get(key);
    if (
      !existing ||
      existing.state === 'CLOSED' ||
      !existing.open_until_at ||
      existing.open_until_at <= nowIso ||
      existing.half_open_probe_token === ownerToken
    ) {
      store.providerCircuitBreakers.set(key, {
        provider_name: key,
        state: 'OPEN',
        consecutive_failures: 0,
        open_until_at: openUntilIso,
        last_failure_type: 'SUBMISSION_LEASE',
        last_reason: 'Concurrent submission lock',
        half_open_probe_token: ownerToken,
        updated_at: nowIso,
      });
      return true;
    }
    return false;
  }

  static async releaseSubmissionLease(shortcode: string, ownerToken: string): Promise<void> {
    const key = `sub_lock:${shortcode}`;
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      try {
        await d1
          .prepare(`
            UPDATE provider_circuit_breakers
            SET state = 'CLOSED', open_until_at = NULL, half_open_probe_token = NULL, updated_at = ?
            WHERE provider_name = ? AND half_open_probe_token = ?
          `)
          .bind(nowIso, key, ownerToken)
          .run();
      } catch {}
    } else {
      const existing = store.providerCircuitBreakers.get(key);
      if (existing && existing.half_open_probe_token === ownerToken) {
        store.providerCircuitBreakers.delete(key);
      }
    }
  }

  // ============================================================================
  // Scoped Source Authorizations (Phase 11I.2) & Atomic Job Leases
  // ============================================================================

  static async listSourceAuthorizations(): Promise<SourceAuthorization[]> {
    const d1 = getD1Database();
    if (d1) {
      try {
        const res = await d1
          .prepare('SELECT * FROM source_authorizations ORDER BY created_at DESC')
          .all<any>();
        return (res.results || []).map((r) => ({
          id: String(r.id),
          source_handle: String(r.source_handle),
          source_id: r.source_id ?? null,
          profile_url: String(r.profile_url),
          authorization_scope: r.authorization_scope as SourceAuthorizationScope,
          authorization_method: r.authorization_method as SourceAuthorizationMethod,
          operator_identity: String(r.operator_identity),
          audit_evidence: String(r.audit_evidence),
          status: (r.status === 'REVOKED' ? 'REVOKED' : 'ACTIVE') as 'ACTIVE' | 'REVOKED',
          expires_at: r.expires_at ?? null,
          created_at: String(r.created_at),
          revoked_at: r.revoked_at ?? null,
          updated_at: String(r.updated_at),
        }));
      } catch (err) {
        if (err instanceof Error && err.message.includes('no such table')) {
          return [];
        }
        throw err;
      }
    }
    return [...store.sourceAuthorizations].sort(
      (a, b) => Date.parse(b.created_at) - Date.parse(a.created_at)
    );
  }

  static async getSourceAuthorizationById(id: string): Promise<SourceAuthorization | null> {
    const d1 = getD1Database();
    if (d1) {
      try {
        const r = await d1
          .prepare('SELECT * FROM source_authorizations WHERE id = ? LIMIT 1')
          .bind(id)
          .first<any>();
        if (!r) return null;
        return {
          id: String(r.id),
          source_handle: String(r.source_handle),
          source_id: r.source_id ?? null,
          profile_url: String(r.profile_url),
          authorization_scope: r.authorization_scope as SourceAuthorizationScope,
          authorization_method: r.authorization_method as SourceAuthorizationMethod,
          operator_identity: String(r.operator_identity),
          audit_evidence: String(r.audit_evidence),
          status: (r.status === 'REVOKED' ? 'REVOKED' : 'ACTIVE') as 'ACTIVE' | 'REVOKED',
          expires_at: r.expires_at ?? null,
          created_at: String(r.created_at),
          revoked_at: r.revoked_at ?? null,
          updated_at: String(r.updated_at),
        };
      } catch {
        return null;
      }
    }
    return store.sourceAuthorizations.find((a) => a.id === id) || null;
  }

  static async upsertSourceAuthorization(input: {
    id?: string;
    sourceHandleOrUrl: string;
    sourceId?: string | null;
    profileUrl?: string | null;
    authorizationScope: SourceAuthorizationScope;
    authorizationMethod: SourceAuthorizationMethod;
    operatorIdentity: string;
    auditEvidence: string;
    expiresAt?: string | null;
  }): Promise<SourceAuthorization> {
    const validated = validateSourceAuthorizationInput(input);
    const nowIso = new Date().toISOString();

    const existingList = await this.listSourceAuthorizations();
    const existingActive = existingList.find(
      (a) =>
        (input.id && a.id === input.id) ||
        (a.status === 'ACTIVE' &&
          normalizeSourceHandle(a.source_handle) === validated.source_handle &&
          a.authorization_scope === validated.authorization_scope)
    );

    const record: SourceAuthorization = {
      id: existingActive?.id || input.id || `srcauth_${crypto.randomUUID()}`,
      source_handle: validated.source_handle,
      source_id: validated.source_id ?? existingActive?.source_id ?? null,
      profile_url: validated.profile_url,
      authorization_scope: validated.authorization_scope,
      authorization_method: validated.authorization_method,
      operator_identity: validated.operator_identity,
      audit_evidence: validated.audit_evidence,
      status: 'ACTIVE',
      expires_at: validated.expires_at,
      created_at: existingActive?.created_at || nowIso,
      revoked_at: null,
      updated_at: nowIso,
    };

    const d1 = getD1Database();
    if (d1) {
      await d1
        .prepare(`
          INSERT INTO source_authorizations (
            id, source_handle, source_id, profile_url, authorization_scope,
            authorization_method, operator_identity, audit_evidence, status,
            expires_at, created_at, revoked_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?, ?, NULL, ?)
          ON CONFLICT(id) DO UPDATE SET
            source_handle = excluded.source_handle,
            source_id = excluded.source_id,
            profile_url = excluded.profile_url,
            authorization_scope = excluded.authorization_scope,
            authorization_method = excluded.authorization_method,
            operator_identity = excluded.operator_identity,
            audit_evidence = excluded.audit_evidence,
            status = 'ACTIVE',
            expires_at = excluded.expires_at,
            revoked_at = NULL,
            updated_at = excluded.updated_at
        `)
        .bind(
          record.id,
          record.source_handle,
          record.source_id,
          record.profile_url,
          record.authorization_scope,
          record.authorization_method,
          record.operator_identity,
          record.audit_evidence,
          record.expires_at,
          record.created_at,
          record.updated_at
        )
        .run();
    } else {
      const idx = store.sourceAuthorizations.findIndex((a) => a.id === record.id);
      if (idx >= 0) {
        store.sourceAuthorizations[idx] = record;
      } else {
        store.sourceAuthorizations.unshift(record);
      }
    }

    await this.logActivity(
      'RIGHTS_DECISION_RECORDED',
      `Source authorization ACTIVE for @${record.source_handle} (${record.authorization_method}, scope=${record.authorization_scope})`,
      record.operator_identity,
      {
        sourceAuthorizationId: record.id,
        sourceHandle: record.source_handle,
        scope: record.authorization_scope,
        method: record.authorization_method,
        expiresAt: record.expires_at,
      }
    );

    return record;
  }

  static async revokeSourceAuthorization(params: {
    id: string;
    operatorIdentity?: string;
    reason?: string;
  }): Promise<SourceAuthorization | null> {
    const existing = await this.getSourceAuthorizationById(params.id);
    if (!existing) return null;

    const nowIso = new Date().toISOString();
    const updated: SourceAuthorization = {
      ...existing,
      status: 'REVOKED',
      revoked_at: nowIso,
      updated_at: nowIso,
    };

    const d1 = getD1Database();
    if (d1) {
      await d1
        .prepare(`
          UPDATE source_authorizations
          SET status = 'REVOKED', revoked_at = ?, updated_at = ?
          WHERE id = ?
        `)
        .bind(nowIso, nowIso, params.id)
        .run();
    } else {
      const idx = store.sourceAuthorizations.findIndex((a) => a.id === params.id);
      if (idx >= 0) {
        store.sourceAuthorizations[idx] = updated;
      }
    }

    await this.logActivity(
      'RIGHTS_DECISION_RECORDED',
      `Source authorization REVOKED for @${existing.source_handle} (${params.reason || 'Operator revoked'})`,
      params.operatorIdentity || 'operator-admin',
      {
        sourceAuthorizationId: existing.id,
        sourceHandle: existing.source_handle,
        reason: params.reason || null,
      }
    );

    return updated;
  }

  static async tryAcquireJobProcessingLease(
    jobId: string,
    leaseToken: string,
    ttlMs: number = 120000,
    nowMs: number = Date.now()
  ): Promise<boolean> {
    const expiresAt = nowMs + ttlMs;
    const nowIso = new Date(nowMs).toISOString();
    const d1 = getD1Database();
    if (d1) {
      try {
        const row = await d1
          .prepare(`
            UPDATE upload_jobs
            SET processing_lease_token = ?, processing_lease_expires_at = ?, updated_at = ?
            WHERE id = ?
              AND (
                processing_lease_token IS NULL
                OR processing_lease_expires_at IS NULL
                OR processing_lease_expires_at <= ?
                OR processing_lease_token = ?
              )
            RETURNING processing_lease_token
          `)
          .bind(leaseToken, expiresAt, nowIso, jobId, nowMs, leaseToken)
          .first<{ processing_lease_token: string }>();
        return Boolean(row && row.processing_lease_token === leaseToken);
      } catch {
        // Fallback if pre-0023 schema
        const job = await this.getUploadJobById(jobId);
        return Boolean(job);
      }
    }

    const job = store.uploadJobs.find((j) => j.id === jobId);
    if (!job) return false;
    if (
      !job.processing_lease_token ||
      !job.processing_lease_expires_at ||
      job.processing_lease_expires_at <= nowMs ||
      job.processing_lease_token === leaseToken
    ) {
      job.processing_lease_token = leaseToken;
      job.processing_lease_expires_at = expiresAt;
      job.updated_at = nowIso;
      return true;
    }
    return false;
  }

  static async releaseJobProcessingLease(jobId: string, leaseToken: string): Promise<void> {
    const nowIso = new Date().toISOString();
    const d1 = getD1Database();
    if (d1) {
      try {
        await d1
          .prepare(`
            UPDATE upload_jobs
            SET processing_lease_token = NULL, processing_lease_expires_at = NULL, updated_at = ?
            WHERE id = ? AND processing_lease_token = ?
          `)
          .bind(nowIso, jobId, leaseToken)
          .run();
      } catch {}
    } else {
      const job = store.uploadJobs.find((j) => j.id === jobId);
      if (job && job.processing_lease_token === leaseToken) {
        job.processing_lease_token = null;
        job.processing_lease_expires_at = null;
        job.updated_at = nowIso;
      }
    }
  }

  /**
   * Single-use, narrowly scoped, auditable claim for a controlled non-Production one-shot test upload.
   * Ensures a one-shot test token/nonce cannot be replayed or applied to other queued jobs.
   */
  static async claimControlledOneShotExecution(params: {
    nonce: string;
    shortcode: string;
    justification: string;
    actor?: string;
    flags?: Record<string, boolean>;
  }): Promise<{ claimed: boolean; reason?: string }> {
    const cleanNonce = params.nonce.trim();
    const cleanShortcode = params.shortcode.trim();
    const cleanReason = params.justification.trim();
    if (!cleanNonce || !cleanShortcode || !cleanReason) {
      return {
        claimed: false,
        reason: 'Controlled one-shot test requires a non-empty nonce, target shortcode, and justification.',
      };
    }

    const marker = `oneshot_nonce:${cleanNonce}`;
    const d1 = getD1Database();
    if (d1) {
      const existing = await d1
        .prepare(
          `SELECT id FROM activity_logs WHERE details LIKE ? LIMIT 1`
        )
        .bind(`%${marker}%`)
        .first<{ id: string }>();
      if (existing) {
        return {
          claimed: false,
          reason: `Controlled one-shot test nonce "${cleanNonce}" has already been consumed.`,
        };
      }
    } else {
      const used = store.activityLogs.some((l) => {
        const serialized =
          typeof l.details === 'string'
            ? l.details
            : l.details
            ? JSON.stringify(l.details)
            : '';
        return serialized.includes(marker);
      });
      if (used) {
        return {
          claimed: false,
          reason: `Controlled one-shot test nonce "${cleanNonce}" has already been consumed.`,
        };
      }
    }

    await this.logActivity(
      'JOB_RETRIED',
      `CONTROLLED_ONESHOT_UPLOAD authorized for Reel #${cleanShortcode}: ${cleanReason}`,
      params.actor || 'operator-admin',
      {
        marker,
        nonce: cleanNonce,
        shortcode: cleanShortcode,
        justification: cleanReason,
        flags: params.flags || {},
        auditableOneShot: true,
      }
    );

    return { claimed: true };
  }
}

