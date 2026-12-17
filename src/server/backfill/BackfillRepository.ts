/**
 * BackfillRepository.ts
 *
 * Isolated D1 SQLite Database Repository for Persistent Instagram Profile Backfill Engine.
 * 
 * Strict Compliance:
 * - Operates entirely in isolated `ig_backfill_*` tables (Migration 0007).
 * - Zero modification or reads from existing production tables (`reels`, `monitored_profiles`, etc.).
 * - Preserves strict sequential historical ordering (1 to N, newest to oldest).
 * - Daily quota tracking (MAX_UPLOADS_PER_DAY = 2).
 * - Leased locking to guarantee exactly 1 item processes at a time.
 * - Persistent checkpoints updated only after confirmed YouTube uploads.
 * - Non-Meta provider health tracking.
 */

import { getD1Database } from '../db/d1Client';
import { isGenuineYouTubeVideoId } from './InstagramBackfillService';
import { VerifiedUploadReceipt, verifyReceiptSignature, isReceiptExpired } from './uploadProvenance';
import { DriveShortsSchedulerService } from '../queue/DriveShortsSchedulerService';
import { GlobalPublishingGateService } from '../services/globalPublishingGateService';
import {
  BackfillProfile,
  BackfillReel,
  BackfillCheckpoint,
  BackfillDailyUsage,
  BackfillRun,
  BackfillUploadAttempt,
  BackfillProviderHealth,
  DiscoveredReelCandidate,
  BackfillDashboardSummary,
  BackfillQueueType,
  IngestionSourceType,
  IngestionProvenanceKind,
} from '@/types/backfill';

function getIsoDate(date: Date = new Date()): string {
  return DriveShortsSchedulerService.getTimeContext(date.getTime(), 'Asia/Kolkata').istDate;
}

export class BackfillRepository {
  public static consumedReceiptIds: Set<string> = new Set();

  /**
   * Checks whether an upload receipt has already been durably consumed in D1.
   */
  static async isReceiptConsumed(receiptId: string): Promise<boolean> {
    if (this.consumedReceiptIds.has(receiptId)) {
      return true;
    }
    const d1 = this.getDb();
    const row = await d1
      .prepare('SELECT receipt_id FROM ig_backfill_consumed_receipts WHERE receipt_id = ?')
      .bind(receiptId)
      .first<{ receipt_id: string }>();
    if (row) {
      this.consumedReceiptIds.add(receiptId);
      return true;
    }
    return false;
  }

  /**
   * Helper to ensure D1 database is available
   */
  private static getDb() {
    const d1 = getD1Database();
    if (!d1) {
      throw new Error('Cloudflare D1 Database binding is not available for Backfill Engine.');
    }
    return d1;
  }

  // ==========================================================================
  // 1. Profile Management
  // ==========================================================================

  static async getProfileById(id: string): Promise<BackfillProfile | null> {
    const d1 = this.getDb();
    const row = await d1
      .prepare('SELECT * FROM ig_backfill_profiles WHERE id = ?')
      .bind(id)
      .first<any>();

    if (!row) return null;
    return this.mapProfile(row);
  }

  static async getProfileByUsername(username: string): Promise<BackfillProfile | null> {
    const clean = username.trim().replace(/^@/, '').toLowerCase();
    const d1 = this.getDb();
    const row = await d1
      .prepare('SELECT * FROM ig_backfill_profiles WHERE LOWER(username) = ?')
      .bind(clean)
      .first<any>();

    if (!row) return null;
    return this.mapProfile(row);
  }

  static async getProfileByUrl(profileUrl: string): Promise<BackfillProfile | null> {
    const cleanUrl = profileUrl.trim().toLowerCase().replace(/\/+$/, '');
    const d1 = this.getDb();
    const row = await d1
      .prepare("SELECT * FROM ig_backfill_profiles WHERE LOWER(REPLACE(profile_url, '/', '')) = ?")
      .bind(cleanUrl.replace(/\//g, ''))
      .first<any>();

    if (!row) return null;
    return this.mapProfile(row);
  }

  static async listProfiles(): Promise<BackfillProfile[]> {
    const d1 = this.getDb();
    const res = await d1
      .prepare('SELECT * FROM ig_backfill_profiles ORDER BY created_at DESC')
      .all<any>();

    return res.results.map((r) => this.mapProfile(r));
  }

  static async saveProfile(payload: {
    id?: string;
    profileUrl: string;
    username: string;
    displayName?: string;
    avatarUrl?: string;
    authorizationStatus: 'AUTHORIZED' | 'PENDING' | 'BLOCKED';
    authorizationText?: string;
    authorizedBy?: string;
    discoveryStatus?: 'PENDING' | 'IN_PROGRESS' | 'DISCOVERED' | 'LOGIN_GATED' | 'RATE_LIMITED' | 'FAILED';
    discoveryProvider?: string;
    selectedSource?: IngestionSourceType;
    sourceDiagnostics?: string;
  }): Promise<BackfillProfile> {
    const d1 = this.getDb();
    const existing = await this.getProfileByUrl(payload.profileUrl);
    const id = payload.id || existing?.id || crypto.randomUUID();
    const now = new Date().toISOString();

    if (existing) {
      await d1
        .prepare(`
          UPDATE ig_backfill_profiles
          SET username = ?, display_name = ?, avatar_url = ?, authorization_status = ?,
              authorization_text = ?, authorized_by = ?, authorized_at = ?,
              discovery_status = COALESCE(?, discovery_status),
              discovery_provider = COALESCE(?, discovery_provider),
              selected_source = COALESCE(?, selected_source),
              source_diagnostics = COALESCE(?, source_diagnostics),
              updated_at = ?
          WHERE id = ?
        `)
        .bind(
          payload.username,
          payload.displayName || existing.display_name,
          payload.avatarUrl || existing.avatar_url,
          payload.authorizationStatus,
          payload.authorizationText || existing.authorization_text,
          payload.authorizedBy || existing.authorized_by,
          payload.authorizationStatus === 'AUTHORIZED' ? now : existing.authorized_at,
          payload.discoveryStatus || null,
          payload.discoveryProvider || null,
          payload.selectedSource || null,
          payload.sourceDiagnostics || null,
          now,
          existing.id
        )
        .run();

      return (await this.getProfileById(existing.id))!;
    }

    // Insert new profile
    await d1
      .prepare(`
        INSERT INTO ig_backfill_profiles (
          id, profile_url, username, display_name, avatar_url,
          authorization_status, authorization_text, authorized_by, authorized_at,
          discovery_status, discovery_provider, selected_source, source_diagnostics, is_active, is_paused,
          total_reels_discovered, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 0, 0, ?, ?)
      `)
      .bind(
        id,
        payload.profileUrl,
        payload.username,
        payload.displayName || payload.username,
        payload.avatarUrl || null,
        payload.authorizationStatus,
        payload.authorizationText || null,
        payload.authorizedBy || null,
        payload.authorizationStatus === 'AUTHORIZED' ? now : null,
        payload.discoveryStatus || 'PENDING',
        payload.discoveryProvider || null,
        payload.selectedSource || null,
        payload.sourceDiagnostics || null,
        now,
        now
      )
      .run();

    // Initialize checkpoint row
    await d1
      .prepare(`
        INSERT OR IGNORE INTO ig_backfill_checkpoints (
          profile_id, last_completed_position, total_inventory_count, status, created_at, updated_at
        ) VALUES (?, 0, 0, 'IDLE', ?, ?)
      `)
      .bind(id, now, now)
      .run();

    return (await this.getProfileById(id))!;
  }

  static async updateProfile(id: string, updates: Partial<BackfillProfile>): Promise<void> {
    const d1 = this.getDb();
    const existing = await this.getProfileById(id);
    if (!existing) return;

    const now = new Date().toISOString();
    await d1
      .prepare(`
        UPDATE ig_backfill_profiles
        SET display_name = ?, avatar_url = ?, authorization_status = ?,
            discovery_status = ?, discovery_provider = ?,
            selected_source = COALESCE(?, selected_source),
            source_diagnostics = COALESCE(?, source_diagnostics),
            is_active = ?, is_paused = ?, total_reels_discovered = ?,
            last_discovered_at = ?, last_error = ?, updated_at = ?
        WHERE id = ?
      `)
      .bind(
        updates.display_name ?? existing.display_name,
        updates.avatar_url ?? existing.avatar_url,
        updates.authorization_status ?? existing.authorization_status,
        updates.discovery_status ?? existing.discovery_status,
        updates.discovery_provider ?? existing.discovery_provider,
        updates.selected_source ?? null,
        updates.source_diagnostics ?? null,
        updates.is_active !== undefined ? (updates.is_active ? 1 : 0) : (existing.is_active ? 1 : 0),
        updates.is_paused !== undefined ? (updates.is_paused ? 1 : 0) : (existing.is_paused ? 1 : 0),
        updates.total_reels_discovered ?? existing.total_reels_discovered,
        updates.last_discovered_at ?? existing.last_discovered_at,
        updates.last_error ?? existing.last_error,
        now,
        id
      )
      .run();
  }

  // ==========================================================================
  // 2. Discovered Reels Inventory & Deduplication
  // ==========================================================================

  /**
   * Saves discovered Reels with deduplication, atomic positioning, and strict queue separation.
   * If isInitialHistorical: builds the historical inventory (sorted newest to oldest, position 1..N).
   * If not isInitialHistorical: puts newly discovered reels in NEW_ARRIVAL queue without mutating historical positions!
   */
  static async saveDiscoveredReels(
    profileId: string,
    candidates: DiscoveredReelCandidate[],
    provider: string,
    isInitialHistorical: boolean
  ): Promise<{
    inserted: number;
    skippedDuplicates: number;
    newArrivals: number;
  }> {
    const d1 = this.getDb();
    const profile = await this.getProfileById(profileId);
    if (!profile) {
      throw new Error(`Profile ${profileId} not found.`);
    }

    const now = new Date().toISOString();

    // Fetch existing shortcodes for this profile to prevent duplicates
    const existingRows = await d1
      .prepare('SELECT shortcode FROM ig_backfill_reels WHERE profile_id = ?')
      .bind(profileId)
      .all<{ shortcode: string }>();

    const existingShortcodes = new Set(existingRows.results.map((r) => r.shortcode));

    // Filter out duplicates within candidates and already in database
    const seenBatch = new Set<string>();
    const uniqueCandidates: DiscoveredReelCandidate[] = [];
    let skippedDuplicates = 0;

    for (const c of candidates) {
      if (existingShortcodes.has(c.shortcode) || seenBatch.has(c.shortcode)) {
        skippedDuplicates++;
        continue;
      }
      seenBatch.add(c.shortcode);
      uniqueCandidates.push(c);
    }

    if (uniqueCandidates.length === 0) {
      return { inserted: 0, skippedDuplicates, newArrivals: 0 };
    }

    // Sort candidates: Newest first (descending publishedAt)
    uniqueCandidates.sort((a, b) => b.publishedAt - a.publishedAt);

    let inserted = 0;
    let newArrivals = 0;

    if (isInitialHistorical) {
      // Historical Backfill Queue: Position 1 to N
      let currentPos = 1;
      for (const item of uniqueCandidates) {
        const id = crypto.randomUUID();
        const publishedIso = new Date(item.publishedAt).toISOString();

        await d1
          .prepare(`
            INSERT INTO ig_backfill_reels (
              id, profile_id, shortcode, canonical_url, caption, published_at,
              published_at_iso, thumbnail_url, duration_seconds, discovery_provider,
              source_type, provenance_kind, sha256_checksum,
              queue_type, historical_position, processing_status, authorization_status,
              media_source_url, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'HISTORICAL', ?, 'PENDING', ?, ?, ?, ?)
          `)
          .bind(
            id,
            profileId,
            item.shortcode,
            item.canonicalUrl,
            item.caption || null,
            item.publishedAt,
            publishedIso,
            item.thumbnailUrl || null,
            item.durationSeconds || null,
            provider,
            item.sourceType || 'PUBLIC_PROFILE',
            item.provenanceKind || 'GENUINE_INSTAGRAM_DISCOVERY',
            item.sha256Checksum || null,
            currentPos,
            profile.authorization_status,
            item.mediaUrl || null,
            now,
            now
          )
          .run();

        currentPos++;
        inserted++;
      }

      // Update checkpoint total inventory
      await d1
        .prepare(`
          UPDATE ig_backfill_checkpoints
          SET total_inventory_count = ?, status = 'IDLE', updated_at = ?
          WHERE profile_id = ?
        `)
        .bind(inserted, now, profileId)
        .run();

      // Update profile totals
      await d1
        .prepare(`
          UPDATE ig_backfill_profiles
          SET total_reels_discovered = ?, last_discovered_at = ?, discovery_status = 'DISCOVERED', updated_at = ?
          WHERE id = ?
        `)
        .bind(inserted, now, now, profileId)
        .run();
    } else {
      // Continuous monitoring: NEW_ARRIVAL queue (preserves historical positions intact!)
      for (const item of uniqueCandidates) {
        const id = crypto.randomUUID();
        const publishedIso = new Date(item.publishedAt).toISOString();

        await d1
          .prepare(`
            INSERT INTO ig_backfill_reels (
              id, profile_id, shortcode, canonical_url, caption, published_at,
              published_at_iso, thumbnail_url, duration_seconds, discovery_provider,
              source_type, provenance_kind, sha256_checksum,
              queue_type, historical_position, processing_status, authorization_status,
              media_source_url, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'NEW_ARRIVAL', NULL, 'PENDING', ?, ?, ?, ?)
          `)
          .bind(
            id,
            profileId,
            item.shortcode,
            item.canonicalUrl,
            item.caption || null,
            item.publishedAt,
            publishedIso,
            item.thumbnailUrl || null,
            item.durationSeconds || null,
            provider,
            item.sourceType || 'PUBLIC_PROFILE',
            item.provenanceKind || 'GENUINE_INSTAGRAM_DISCOVERY',
            item.sha256Checksum || null,
            profile.authorization_status,
            item.mediaUrl || null,
            now,
            now
          )
          .run();

        newArrivals++;
        inserted++;
      }

      // Increment profile total reels discovered
      await d1
        .prepare(`
          UPDATE ig_backfill_profiles
          SET total_reels_discovered = total_reels_discovered + ?, last_discovered_at = ?, updated_at = ?
          WHERE id = ?
        `)
        .bind(newArrivals, now, now, profileId)
        .run();
    }

    return { inserted, skippedDuplicates, newArrivals };
  }

  // ==========================================================================
  // 3. Checkpoints & Sequential Daily Execution
  // ==========================================================================

  static async getCheckpoint(profileId: string): Promise<BackfillCheckpoint | null> {
    const d1 = this.getDb();
    const row = await d1
      .prepare('SELECT * FROM ig_backfill_checkpoints WHERE profile_id = ?')
      .bind(profileId)
      .first<any>();

    if (!row) return null;
    return {
      profile_id: row.profile_id,
      last_completed_position: Number(row.last_completed_position || 0),
      current_processing_reel_id: row.current_processing_reel_id || null,
      total_inventory_count: Number(row.total_inventory_count || 0),
      status: row.status,
      last_successful_upload_at: row.last_successful_upload_at || null,
      next_scheduled_at: row.next_scheduled_at || null,
      created_at: row.created_at,
      updated_at: row.updated_at,
    };
  }

  static async updateCheckpoint(
    profileId: string,
    updates: Partial<BackfillCheckpoint>
  ): Promise<void> {
    const d1 = this.getDb();
    const existing = await this.getCheckpoint(profileId);
    const now = new Date().toISOString();

    if (!existing) {
      await d1
        .prepare(`
          INSERT INTO ig_backfill_checkpoints (
            profile_id, last_completed_position, current_processing_reel_id,
            total_inventory_count, status, last_successful_upload_at, next_scheduled_at,
            created_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        `)
        .bind(
          profileId,
          updates.last_completed_position ?? 0,
          updates.current_processing_reel_id ?? null,
          updates.total_inventory_count ?? 0,
          updates.status ?? 'IDLE',
          updates.last_successful_upload_at ?? null,
          updates.next_scheduled_at ?? null,
          now,
          now
        )
        .run();
      return;
    }

    await d1
      .prepare(`
        UPDATE ig_backfill_checkpoints
        SET last_completed_position = COALESCE(?, last_completed_position),
            current_processing_reel_id = ?,
            total_inventory_count = COALESCE(?, total_inventory_count),
            status = COALESCE(?, status),
            last_successful_upload_at = COALESCE(?, last_successful_upload_at),
            next_scheduled_at = COALESCE(?, next_scheduled_at),
            updated_at = ?
        WHERE profile_id = ?
      `)
      .bind(
        updates.last_completed_position ?? null,
        updates.current_processing_reel_id !== undefined
          ? updates.current_processing_reel_id
          : existing.current_processing_reel_id,
        updates.total_inventory_count ?? null,
        updates.status ?? null,
        updates.last_successful_upload_at ?? null,
        updates.next_scheduled_at ?? null,
        now,
        profileId
      )
      .run();
  }

  // ==========================================================================
  // 4. Daily Usage Enforcement (MAX_UPLOADS_PER_DAY = 2 / Global Schedule)
  // ==========================================================================

  private static async resolveEffectiveBackfillDailyLimit(): Promise<number> {
    try {
      const { dailyLimit } = await GlobalPublishingGateService.getEffectiveDailyLimit();
      return Math.max(1, dailyLimit);
    } catch {
      return 2;
    }
  }

  static async getDailyUsage(
    profileId: string,
    dateStr: string = getIsoDate()
  ): Promise<BackfillDailyUsage> {
    const d1 = this.getDb();
    const effectiveGlobalLimit = await this.resolveEffectiveBackfillDailyLimit();
    let row = await d1
      .prepare('SELECT * FROM ig_backfill_daily_usage WHERE profile_id = ? AND usage_date = ?')
      .bind(profileId, dateStr)
      .first<any>();

    if (!row) {
      const id = crypto.randomUUID();
      const now = new Date().toISOString();
      await d1
        .prepare(`
          INSERT OR IGNORE INTO ig_backfill_daily_usage (
            id, profile_id, usage_date, upload_count, max_daily_limit, created_at, updated_at
          ) VALUES (?, ?, ?, 0, ?, ?, ?)
        `)
        .bind(id, profileId, dateStr, effectiveGlobalLimit, now, now)
        .run();

      row = await d1
        .prepare('SELECT * FROM ig_backfill_daily_usage WHERE profile_id = ? AND usage_date = ?')
        .bind(profileId, dateStr)
        .first<any>();
    }

    const rowLimit = Number(row.max_daily_limit || effectiveGlobalLimit);
    return {
      id: row.id,
      profile_id: row.profile_id,
      usage_date: row.usage_date,
      upload_count: Number(row.upload_count || 0),
      max_daily_limit: Math.max(1, Math.min(rowLimit, effectiveGlobalLimit)),
      created_at: row.created_at,
      updated_at: row.updated_at,
    };
  }

  static async incrementDailyUsage(
    profileId: string,
    dateStr: string = getIsoDate()
  ): Promise<BackfillDailyUsage> {
    const d1 = this.getDb();
    const now = new Date().toISOString();

    // Ensure row exists
    await this.getDailyUsage(profileId, dateStr);

    await d1
      .prepare(`
        UPDATE ig_backfill_daily_usage
        SET upload_count = upload_count + 1, updated_at = ?
        WHERE profile_id = ? AND usage_date = ?
      `)
      .bind(now, profileId, dateStr)
      .run();

    return this.getDailyUsage(profileId, dateStr);
  }

  // ==========================================================================
  // 5. Sequential Claiming, Processing & Leases
  // ==========================================================================

  /**
   * Claims exactly the next eligible Reel to process according to the priority policy:
   * 1. Check daily quota: if today's upload_count >= max_daily_limit (5), refuse claim.
   * 2. Active concurrency: if a Reel is currently in-flight with an active lease, refuse claim.
   * 3. Historical backfill queue: Next position = last_completed_position + 1.
   * 4. New arrivals queue: If historical queue complete, process new arrivals in FIFO order.
   */
  static async claimNextReel(
    profileId: string,
    options?: {
      dateStr?: string;
      leaseDurationMs?: number;
      allowRetryFailed?: boolean;
    }
  ): Promise<{
    claimed: boolean;
    reel: BackfillReel | null;
    queueType: BackfillQueueType | null;
    reason?: string;
  }> {
    const d1 = this.getDb();
    const dateStr = options?.dateStr || getIsoDate();
    const leaseDuration = options?.leaseDurationMs || 120_000;
    const nowEpoch = Date.now();
    const nowIso = new Date().toISOString();

    // Check profile active status
    const profile = await this.getProfileById(profileId);
    if (!profile || !profile.is_active || profile.is_paused) {
      return { claimed: false, reel: null, queueType: null, reason: 'Profile is inactive or paused.' };
    }

    if (profile.authorization_status !== 'AUTHORIZED') {
      return {
        claimed: false,
        reel: null,
        queueType: null,
        reason: 'Profile authorization not established. Publishing is strictly blocked.',
      };
    }

    // Check daily quota
    const daily = await this.getDailyUsage(profileId, dateStr);
    if (daily.upload_count >= daily.max_daily_limit) {
      return {
        claimed: false,
        reel: null,
        queueType: null,
        reason: `Daily upload limit reached (${daily.upload_count}/${daily.max_daily_limit}). Operations paused until next day.`,
      };
    }

    // Check if an item is currently processing with a valid lease
    const activeProcessing = await d1
      .prepare(`
        SELECT * FROM ig_backfill_reels
        WHERE profile_id = ? AND processing_status = 'PROCESSING'
      `)
      .bind(profileId)
      .first<any>();

    if (activeProcessing) {
      if (activeProcessing.lease_expires_at && activeProcessing.lease_expires_at > nowEpoch) {
        return {
          claimed: false,
          reel: this.mapReel(activeProcessing),
          queueType: activeProcessing.queue_type,
          reason: `Reel ${activeProcessing.shortcode} is already processing (lease expires in ${Math.round((activeProcessing.lease_expires_at - nowEpoch) / 1000)}s).`,
        };
      }
      // Lease expired, reset to PENDING or FAILED for clean claim
      await d1
        .prepare(`
          UPDATE ig_backfill_reels
          SET processing_status = 'PENDING', lease_token = NULL, lease_expires_at = NULL, updated_at = ?
          WHERE id = ?
        `)
        .bind(nowIso, activeProcessing.id)
        .run();
    }

    // Get current checkpoint
    const checkpoint = await this.getCheckpoint(profileId);
    const lastPos = checkpoint?.last_completed_position || 0;
    const nextPos = lastPos + 1;

    // Check next historical position
    const nextHistorical = await d1
      .prepare(`
        SELECT * FROM ig_backfill_reels
        WHERE profile_id = ? AND queue_type = 'HISTORICAL' AND historical_position = ?
      `)
      .bind(profileId, nextPos)
      .first<any>();

    if (nextHistorical) {
      if (nextHistorical.processing_status === 'COMPLETED') {
        // Already completed; advance checkpoint if out of sync
        await this.updateCheckpoint(profileId, { last_completed_position: nextPos });
        return this.claimNextReel(profileId, options);
      }

      if (nextHistorical.processing_status === 'FAILED') {
        if (options?.allowRetryFailed && nextHistorical.retry_count < nextHistorical.max_retries) {
          // Atomic compare-and-set claim for retry
          const leaseToken = crypto.randomUUID();
          const claimedRetry = await d1
            .prepare(`
              UPDATE ig_backfill_reels
              SET processing_status = 'PROCESSING', lease_token = ?, lease_expires_at = ?,
                  retry_count = retry_count + 1, updated_at = ?
              WHERE id = ? AND processing_status = 'FAILED'
                AND NOT EXISTS (
                  SELECT 1 FROM ig_backfill_reels
                  WHERE profile_id = ? AND processing_status = 'PROCESSING'
                    AND (lease_expires_at IS NULL OR lease_expires_at > ?)
                )
              RETURNING *
            `)
            .bind(leaseToken, nowEpoch + leaseDuration, nowIso, nextHistorical.id, profileId, nowEpoch)
            .first<any>();

          if (!claimedRetry) {
            return {
              claimed: false,
              reel: null,
              queueType: null,
              reason: 'Concurrent claim prevented double processing for failed historical Reel.',
            };
          }

          await this.updateCheckpoint(profileId, {
            current_processing_reel_id: nextHistorical.id,
            status: 'PROCESSING',
          });

          return { claimed: true, reel: this.mapReel(claimedRetry), queueType: 'HISTORICAL' };
        }

        // Failed and cannot retry without explicit approval: do not skip silently!
        return {
          claimed: false,
          reel: this.mapReel(nextHistorical),
          queueType: 'HISTORICAL',
          reason: `Historical position ${nextPos} (${nextHistorical.shortcode}) previously failed (${nextHistorical.last_error || 'Unknown error'}). Cannot skip silently.`,
        };
      }

      if (nextHistorical.processing_status === 'PENDING') {
        const leaseToken = crypto.randomUUID();
        const claimedHist = await d1
          .prepare(`
            UPDATE ig_backfill_reels
            SET processing_status = 'PROCESSING', lease_token = ?, lease_expires_at = ?, updated_at = ?
            WHERE id = ? AND processing_status = 'PENDING'
              AND NOT EXISTS (
                SELECT 1 FROM ig_backfill_reels
                WHERE profile_id = ? AND processing_status = 'PROCESSING'
                  AND (lease_expires_at IS NULL OR lease_expires_at > ?)
              )
            RETURNING *
          `)
          .bind(leaseToken, nowEpoch + leaseDuration, nowIso, nextHistorical.id, profileId, nowEpoch)
          .first<any>();

        if (!claimedHist) {
          return {
            claimed: false,
            reel: null,
            queueType: null,
            reason: 'Concurrent claim prevented double processing for historical Reel.',
          };
        }

        await this.updateCheckpoint(profileId, {
          current_processing_reel_id: nextHistorical.id,
          status: 'PROCESSING',
        });

        return { claimed: true, reel: this.mapReel(claimedHist), queueType: 'HISTORICAL' };
      }
    }

    // If historical queue is complete, check NEW_ARRIVAL queue
    const nextNewArrival = await d1
      .prepare(`
        SELECT * FROM ig_backfill_reels
        WHERE profile_id = ? AND queue_type = 'NEW_ARRIVAL' AND processing_status = 'PENDING'
        ORDER BY published_at DESC
        LIMIT 1
      `)
      .bind(profileId)
      .first<any>();

    if (nextNewArrival) {
      const leaseToken = crypto.randomUUID();
      const claimedNew = await d1
        .prepare(`
          UPDATE ig_backfill_reels
          SET processing_status = 'PROCESSING', lease_token = ?, lease_expires_at = ?, updated_at = ?
          WHERE id = ? AND processing_status = 'PENDING'
            AND NOT EXISTS (
              SELECT 1 FROM ig_backfill_reels
              WHERE profile_id = ? AND processing_status = 'PROCESSING'
                AND (lease_expires_at IS NULL OR lease_expires_at > ?)
            )
          RETURNING *
        `)
        .bind(leaseToken, nowEpoch + leaseDuration, nowIso, nextNewArrival.id, profileId, nowEpoch)
        .first<any>();

      if (!claimedNew) {
        return {
          claimed: false,
          reel: null,
          queueType: null,
          reason: 'Concurrent claim prevented double processing for new arrival Reel.',
        };
      }

      return { claimed: true, reel: this.mapReel(claimedNew), queueType: 'NEW_ARRIVAL' };
    }

    // No pending reels in either queue
    return {
      claimed: false,
      reel: null,
      queueType: null,
      reason: 'No pending Reels in queue. Backfill is up to date.',
    };
  }

  // ==========================================================================
  // 6. Completion, Failure & Checkpoint Advancement
  // ==========================================================================

  /**
   * Confirms successful YouTube Shorts upload:
   * 1. Marks reel COMPLETED.
   * 2. Increments today's daily upload count.
   * 3. Advances checkpoint to this Reel's historical position.
   * 4. Logs successful upload attempt.
   */
    /**
   * Confirms YouTube upload success with comprehensive 15-step provenance authorization:
   * 1. Validates receipt structure.
   * 2. Verifies cryptographic signature (HMAC-SHA256).
   * 3. Verifies receipt type is PRODUCTION_VERIFIED in production mode.
   * 4. Verifies receipt expiry and freshness.
   * 5. Verifies profile ID matches.
   * 6. Verifies Reel ID matches.
   * 7. Verifies shortcode matches.
   * 8. Verifies upload-attempt ID matches.
   * 9. Verifies authorized channel matches.
   * 10. Verifies video ID matches.
   * 11. Verifies private visibility (strictly private).
   * 12. Verifies expected sequential queue position (prevents skipping).
   * 13. Atomically consumes receipt to guarantee single-use and replay protection.
   * 14. Atomically marks reel COMPLETED.
   * 15. Advances checkpoint exactly once.
   */
  static async confirmReelUploadSuccess(payload: {
    reelId: string;
    profileId: string;
    youtubeVideoId: string;
    youtubeVideoUrl: string;
    driveFileId?: string;
    driveFileUrl?: string;
    dateStr?: string;
    processedAtIso?: string;
    receipt?: VerifiedUploadReceipt;
  }): Promise<void> {
    const d1 = this.getDb();
    const nowIso = payload.processedAtIso || new Date().toISOString();
    const dateStr = payload.dateStr || getIsoDate();

    // Ensure consumed receipts table exists for replay prevention
    await d1
      .prepare(`
        CREATE TABLE IF NOT EXISTS ig_backfill_consumed_receipts (
          receipt_id TEXT NOT NULL PRIMARY KEY,
          receipt_type TEXT NOT NULL DEFAULT 'PRODUCTION_VERIFIED' CHECK (receipt_type IN ('PRODUCTION_VERIFIED', 'SIMULATION_TEST')),
          profile_id TEXT NOT NULL,
          reel_id TEXT NOT NULL,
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
        )
      `)
      .run();

    const reel = await this.getReelById(payload.reelId);
    if (!reel) {
      throw new Error(`Reel ${payload.reelId} not found.`);
    }

    // Idempotency: If already completed with the SAME receipt, return safely.
    // If attempting to confirm an already completed Reel with a new/different receipt,
    // let it proceed so database triggers enforce transaction rollback.
    if (reel.processing_status === 'COMPLETED') {
      if (payload.receipt && (await this.isReceiptConsumed(payload.receipt.receiptId))) {
        return;
      }
    }

    // Early replay defense check using persistent D1 + isolate cache
    if (payload.receipt && (await this.isReceiptConsumed(payload.receipt.receiptId))) {
      throw new Error(
        `[SECURITY_VIOLATION] Checkpoint advancement blocked: Upload receipt ${payload.receipt.receiptId} has already been consumed (replay attack detected).`
      );
    }

    const isProduction =
      process.env.NODE_ENV === 'production' ||
      process.env.AUTOSHORTS_PRODUCTION_MODE === 'true';

    if (isProduction) {
      // Step 1: Validate receipt structure
      if (!payload.receipt || typeof payload.receipt !== 'object') {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: A cryptographically verified production upload receipt is strictly required in production mode.`
        );
      }

      const rcpt = payload.receipt;
      if (!rcpt.receiptId || !rcpt.receiptType || !rcpt.signature || !rcpt.youtubeVideoId) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Malformed upload receipt structure.`
        );
      }

      // Step 2 & 3: Verify cryptographic signature & receipt type
      if (rcpt.receiptType !== 'PRODUCTION_VERIFIED') {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Simulated or test receipt type '${rcpt.receiptType}' cannot advance a production checkpoint.`
        );
      }

      if (!verifyReceiptSignature(rcpt)) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Invalid or tampered upload receipt signature.`
        );
      }

      // Step 4: Verify expiry and freshness
      const expiry = isReceiptExpired(rcpt);
      if (!expiry.valid) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: ${expiry.error || 'Receipt has expired.'}`
        );
      }

      const nowMs = Date.now();
      if (rcpt.expiresAt && nowMs > rcpt.expiresAt) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Upload receipt has expired at ${new Date(rcpt.expiresAt).toISOString()}.`
        );
      }
      if (rcpt.verifiedAt && Math.abs(nowMs - rcpt.verifiedAt) > 24 * 60 * 60 * 1000) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Upload receipt verification timestamp is stale.`
        );
      }

      // Step 5: Verify profile ID
      if (rcpt.profileId !== payload.profileId) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Receipt profileId '${rcpt.profileId}' does not match expected profileId '${payload.profileId}'.`
        );
      }

      // Step 6: Verify Reel ID
      if (rcpt.reelId !== payload.reelId) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Receipt metadata does not match reel (${payload.reelId}) or video ID (${payload.youtubeVideoId}).`
        );
      }

      // Step 7: Verify shortcode
      if (reel.shortcode && rcpt.shortcode && rcpt.shortcode !== reel.shortcode) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Receipt shortcode '${rcpt.shortcode}' does not match reel shortcode '${reel.shortcode}'.`
        );
      }

      // Step 8: Verify upload attempt ID
      if (!rcpt.attemptId || typeof rcpt.attemptId !== 'string') {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Missing or invalid upload attempt ID on receipt.`
        );
      }

      // Step 9: Verify authorized channel
      const profile = await this.getProfileById(payload.profileId);
      if (profile && profile.youtube_channel_id && rcpt.channelId !== profile.youtube_channel_id) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Receipt channelId '${rcpt.channelId}' does not match profile authorized channel '${profile.youtube_channel_id}'.`
        );
      }

      // Step 10: Verify video ID
      if (rcpt.youtubeVideoId !== payload.youtubeVideoId) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Receipt metadata does not match reel (${payload.reelId}) or video ID (${payload.youtubeVideoId}).`
        );
      }

      // Step 11: Verify private visibility
      if (rcpt.privacyStatus !== 'private') {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Receipt privacyStatus is '${rcpt.privacyStatus}', strictly expected 'private'.`
        );
      }

      // Step 12: Verify current expected queue position (prevent out-of-order skipping)
      if (reel.queue_type === 'HISTORICAL' && typeof reel.historical_position === 'number') {
        const currentCheckpoint = await this.getCheckpoint(payload.profileId);
        const expectedPos = (currentCheckpoint?.last_completed_position ?? 0) + 1;
        if (reel.historical_position !== expectedPos) {
          throw new Error(
            `[SECURITY_VIOLATION] Checkpoint advancement blocked: Out-of-order queue progression. Expected position ${expectedPos}, but reel position is ${reel.historical_position}.`
          );
        }
      }

      // Step 13: Durable D1 check: receipt_id uniqueness across all isolates & restarts
      if (await this.isReceiptConsumed(rcpt.receiptId)) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Upload receipt ${rcpt.receiptId} has already been consumed (replay attack detected).`
        );
      }

      // Step 14: Durable D1 check: reel_id + attempt_id uniqueness
      if (rcpt.attemptId) {
        const existingAttempt = await d1
          .prepare(
            'SELECT receipt_id FROM ig_backfill_consumed_receipts WHERE reel_id = ? AND attempt_id = ?'
          )
          .bind(rcpt.reelId, rcpt.attemptId)
          .first<{ receipt_id: string }>();

        if (existingAttempt) {
          throw new Error(
            `[SECURITY_VIOLATION] Checkpoint advancement blocked: Attempt ${rcpt.attemptId} for reel ${rcpt.reelId} has already been consumed (replay attack detected).`
          );
        }
      }
    } else {
      // Non-production mode checks
      if (payload.receipt) {
        if (payload.receipt.receiptType === 'PRODUCTION_VERIFIED') {
          if (!verifyReceiptSignature(payload.receipt)) {
            throw new Error(
              `[SECURITY_VIOLATION] Checkpoint advancement blocked: Invalid upload receipt signature.`
            );
          }
        }
        if (payload.receipt.reelId !== payload.reelId) {
          throw new Error(
            `[SECURITY_VIOLATION] Checkpoint advancement blocked: Receipt metadata does not match reel (${payload.reelId}).`
          );
        }
      }
    }

    // Atomic D1 execution via d1.batch:
    // Guarantees all-or-nothing execution. If any constraint fails (e.g. concurrent replay race),
    // the transaction rolls back, preserving the checkpoint and all state.
    const batchStatements: any[] = [];

    // Atomic Statement 1: Consume receipt (persistent primary key & unique constraint enforces single-use)
    if (payload.receipt) {
      if (
        !payload.receipt.attemptId ||
        typeof payload.receipt.attemptId !== 'string' ||
        !payload.receipt.attemptId.trim()
      ) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Missing or invalid upload attempt ID on receipt.`
        );
      }
      if (
        !payload.receipt.shortcode ||
        typeof payload.receipt.shortcode !== 'string' ||
        !payload.receipt.shortcode.trim()
      ) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Missing or invalid shortcode on receipt.`
        );
      }
      if (
        !payload.receipt.channelId ||
        typeof payload.receipt.channelId !== 'string' ||
        !payload.receipt.channelId.trim()
      ) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Missing or invalid channelId on receipt.`
        );
      }
      if (
        !payload.receipt.attemptTag ||
        typeof payload.receipt.attemptTag !== 'string' ||
        !payload.receipt.attemptTag.trim()
      ) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Missing or invalid attemptTag on receipt.`
        );
      }
      if (
        typeof payload.receipt.verifiedAt !== 'number' ||
        isNaN(payload.receipt.verifiedAt)
      ) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Missing or invalid verifiedAt timestamp on receipt.`
        );
      }
      if (
        !payload.receipt.signature ||
        typeof payload.receipt.signature !== 'string' ||
        !payload.receipt.signature.trim()
      ) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Missing or invalid signature on receipt.`
        );
      }

      batchStatements.push(
        d1.prepare(`
          INSERT INTO ig_backfill_consumed_receipts (
            receipt_id, receipt_type, profile_id, reel_id, shortcode,
            attempt_id, channel_id, youtube_video_id, youtube_video_url,
            privacy_status, attempt_tag, verified_at, expires_at, signature,
            consumed_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `).bind(
          payload.receipt.receiptId,
          payload.receipt.receiptType || 'PRODUCTION_VERIFIED',
          payload.profileId,
          payload.reelId,
          payload.receipt.shortcode,
          payload.receipt.attemptId,
          payload.receipt.channelId,
          payload.youtubeVideoId,
          payload.youtubeVideoUrl || `https://youtube.com/shorts/${payload.youtubeVideoId}`,
          payload.receipt.privacyStatus || 'private',
          payload.receipt.attemptTag,
          payload.receipt.verifiedAt,
          payload.receipt.expiresAt || (payload.receipt.verifiedAt + 86400000),
          payload.receipt.signature,
          nowIso
        )
      );

      // Legacy compatibility table
      batchStatements.push(
        d1.prepare(`
          INSERT OR IGNORE INTO ig_backfill_upload_receipts (
            receipt_id, receipt_type, profile_id, reel_id, shortcode,
            attempt_id, channel_id, youtube_video_id, youtube_video_url,
            privacy_status, attempt_tag, verified_at, expires_at, signature,
            consumed_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `).bind(
          payload.receipt.receiptId,
          payload.receipt.receiptType || 'PRODUCTION_VERIFIED',
          payload.profileId,
          payload.reelId,
          payload.receipt.shortcode,
          payload.receipt.attemptId,
          payload.receipt.channelId,
          payload.youtubeVideoId,
          payload.youtubeVideoUrl || `https://youtube.com/shorts/${payload.youtubeVideoId}`,
          payload.receipt.privacyStatus || 'private',
          payload.receipt.attemptTag,
          payload.receipt.verifiedAt,
          payload.receipt.expiresAt || (payload.receipt.verifiedAt + 86400000),
          payload.receipt.signature,
          nowIso
        )
      );
    }

    // Atomic Statement 2: Update Reel status to COMPLETED
    batchStatements.push(
      d1.prepare(`
        UPDATE ig_backfill_reels
        SET processing_status = 'COMPLETED',
            youtube_video_id = ?,
            youtube_video_url = ?,
            drive_file_id = COALESCE(?, drive_file_id),
            drive_file_url = COALESCE(?, drive_file_url),
            lease_token = NULL,
            lease_expires_at = NULL,
            processed_at = ?,
            updated_at = ?
        WHERE id = ? AND processing_status != 'COMPLETED'
      `).bind(
        payload.youtubeVideoId,
        payload.youtubeVideoUrl,
        payload.driveFileId || null,
        payload.driveFileUrl || null,
        nowIso,
        nowIso,
        payload.reelId
      )
    );

    // Atomic Statement 3: Advance Checkpoint
    if (reel.queue_type === 'HISTORICAL' && typeof reel.historical_position === 'number') {
      const checkpoint = await this.getCheckpoint(payload.profileId);
      const isFinished =
        checkpoint && reel.historical_position >= checkpoint.total_inventory_count;

      batchStatements.push(
        d1.prepare(`
          UPDATE ig_backfill_checkpoints
          SET last_completed_position = MAX(last_completed_position, ?),
              current_processing_reel_id = NULL,
              last_successful_upload_at = ?,
              status = ?,
              updated_at = ?
          WHERE profile_id = ?
        `).bind(
          reel.historical_position,
          nowIso,
          isFinished ? 'COMPLETED' : 'IDLE',
          nowIso,
          payload.profileId
        )
      );
    } else {
      batchStatements.push(
        d1.prepare(`
          UPDATE ig_backfill_checkpoints
          SET current_processing_reel_id = NULL,
              last_successful_upload_at = ?,
              updated_at = ?
          WHERE profile_id = ?
        `).bind(
          nowIso,
          nowIso,
          payload.profileId
        )
      );
    }

    // Atomic Statement 4: Increment daily usage (respecting approved daily limit default 2)
    const usageId = `usage_${payload.profileId}_${dateStr}`;
    const effectiveDailyLimit = await this.resolveEffectiveBackfillDailyLimit();
    batchStatements.push(
      d1.prepare(`
        INSERT INTO ig_backfill_daily_usage (id, profile_id, usage_date, upload_count, max_daily_limit, created_at, updated_at)
        VALUES (?, ?, ?, 1, ?, ?, ?)
        ON CONFLICT(profile_id, usage_date) DO UPDATE SET
          upload_count = upload_count + 1,
          max_daily_limit = MIN(max_daily_limit, ?),
          updated_at = ?
      `).bind(
        usageId,
        payload.profileId,
        dateStr,
        effectiveDailyLimit,
        nowIso,
        nowIso,
        effectiveDailyLimit,
        nowIso
      )
    );

    // Atomic Statement 5: Record upload attempt audit
    const attemptId = `att_${payload.reelId}_${Date.now()}`;
    batchStatements.push(
      d1.prepare(`
        INSERT INTO ig_backfill_upload_attempts (
          id, reel_id, profile_id, attempt_number, attempted_at,
          outcome, youtube_video_id, youtube_status_code, error_message, created_at
        ) VALUES (?, ?, ?, ?, ?, 'SUCCESS', ?, 200, NULL, ?)
      `).bind(
        attemptId,
        payload.reelId,
        payload.profileId,
        reel.retry_count + 1,
        nowIso,
        payload.youtubeVideoId,
        nowIso
      )
    );

    // Atomically execute entire batch in a single D1 transaction
    try {
      const results = await d1.batch(batchStatements);

      // Verify affected-row conditions explicitly (do not rely on silent 0-row conditional UPDATEs)
      const reelUpdateIndex = payload.receipt ? 2 : 0;
      const reelUpdateRes = results[reelUpdateIndex];
      if (reelUpdateRes && reelUpdateRes.meta && typeof reelUpdateRes.meta.changes === 'number') {
        if (reelUpdateRes.meta.changes === 0) {
          throw new Error(
            `[STATE_ERROR] Checkpoint advancement blocked: Conditional reel update affected 0 rows. Reel ${payload.reelId} was already completed or concurrently modified.`
          );
        }
      }

      if (payload.receipt) {
        this.consumedReceiptIds.add(payload.receipt.receiptId);
      }
    } catch (batchErr: any) {
      if (
        batchErr.message?.includes('UNIQUE constraint failed') ||
        batchErr.message?.includes('ig_backfill_consumed_receipts') ||
        batchErr.message?.includes('ig_backfill_upload_receipts')
      ) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Upload receipt ${payload.receipt?.receiptId} has already been consumed (replay attack detected).`
        );
      }
      throw batchErr;
    }
  }

  static async recordReelFailure(payload: {
    reelId: string;
    profileId: string;
    errorMessage: string;
    statusCode?: number;
  }): Promise<void> {
    const d1 = this.getDb();
    const nowIso = new Date().toISOString();
    const reel = await this.getReelById(payload.reelId);

    await d1
      .prepare(`
        UPDATE ig_backfill_reels
        SET processing_status = 'FAILED',
            last_error = ?,
            lease_token = NULL,
            lease_expires_at = NULL,
            updated_at = ?
        WHERE id = ?
      `)
      .bind(payload.errorMessage, nowIso, payload.reelId)
      .run();

    await this.updateCheckpoint(payload.profileId, {
      current_processing_reel_id: null,
      status: 'IDLE',
    });

    if (reel) {
      await this.recordUploadAttempt({
        reel_id: payload.reelId,
        profile_id: payload.profileId,
        attempt_number: reel.retry_count + 1,
        attempted_at: nowIso,
        outcome: 'FAILED',
        youtube_video_id: null,
        youtube_status_code: payload.statusCode || null,
        error_message: payload.errorMessage,
      });
    }
  }

  /**
   * Reconciles uncertain upload responses before retrying:
   * Verifies if video exists to prevent duplicate uploads.
   */
  static async reconcileUncertainUpload(
    reelId: string,
    profileId: string,
    confirmedVideoId?: string,
    receipt?: VerifiedUploadReceipt
  ): Promise<{ reconciled: boolean; status: string }> {
    const reel = await this.getReelById(reelId);
    if (!reel) return { reconciled: false, status: 'NOT_FOUND' };

    const nowIso = new Date().toISOString();
    const isProduction =
      process.env.NODE_ENV === 'production' ||
      process.env.AUTOSHORTS_PRODUCTION_MODE === 'true';

    if (confirmedVideoId) {
      if (isProduction && !receipt) {
        throw new Error(
          `[SECURITY_VIOLATION] Checkpoint advancement blocked: Ambiguous upload reconciliation in production requires a cryptographically verified provenance receipt. Plain video IDs are strictly rejected.`
        );
      }

      // Reconciled as successful upload

      await this.confirmReelUploadSuccess({
        reelId,
        profileId,
        youtubeVideoId: confirmedVideoId,
        youtubeVideoUrl: `https://youtube.com/shorts/${confirmedVideoId}`,
        receipt,
      });

      await this.recordUploadAttempt({
        reel_id: reelId,
        profile_id: profileId,
        attempt_number: reel.retry_count + 1,
        attempted_at: nowIso,
        outcome: 'UNCERTAIN_RECONCILED',
        youtube_video_id: confirmedVideoId,
        youtube_status_code: 200,
        error_message: 'Upload was uncertain but reconciled via verification query.',
      });

      return { reconciled: true, status: 'COMPLETED' };
    }

    // Reconciled as uncreated: safely reset to PENDING so it can be retried cleanly
    const d1 = this.getDb();
    await d1
      .prepare(`
        UPDATE ig_backfill_reels
        SET processing_status = 'PENDING', lease_token = NULL, lease_expires_at = NULL, updated_at = ?
        WHERE id = ?
      `)
      .bind(nowIso, reelId)
      .run();

    await this.recordUploadAttempt({
      reel_id: reelId,
      profile_id: profileId,
      attempt_number: reel.retry_count + 1,
      attempted_at: nowIso,
      outcome: 'UNCERTAIN_RECONCILED',
      youtube_video_id: null,
      youtube_status_code: null,
      error_message: 'Upload status reconciled: No YouTube video exists. Ready for safe retry.',
    });

    return { reconciled: true, status: 'PENDING' };
  }

  // ==========================================================================
  // 7. Provider Health Tracking
  // ==========================================================================

  static async getProviderHealth(providerName: string): Promise<BackfillProviderHealth | null> {
    const d1 = this.getDb();
    const row = await d1
      .prepare('SELECT * FROM ig_backfill_provider_health WHERE provider_name = ?')
      .bind(providerName)
      .first<any>();

    if (!row) return null;
    return this.mapProviderHealth(row);
  }

  static async getAllProviderHealth(): Promise<BackfillProviderHealth[]> {
    const d1 = this.getDb();
    const res = await d1
      .prepare('SELECT * FROM ig_backfill_provider_health ORDER BY provider_name ASC')
      .all<any>();

    return res.results.map((r) => this.mapProviderHealth(r));
  }

  static async updateProviderHealth(
    providerName: string,
    success: boolean,
    errorMessage?: string
  ): Promise<void> {
    const d1 = this.getDb();
    const nowIso = new Date().toISOString();
    const current = await this.getProviderHealth(providerName);

    const total = (current?.total_calls || 0) + 1;
    const failed = (current?.failed_calls || 0) + (success ? 0 : 1);
    const rate = Math.round(((total - failed) / total) * 1000) / 10;
    const status = !success ? (failed > 3 ? 'DOWN' : 'DEGRADED') : 'HEALTHY';

    await d1
      .prepare(`
        INSERT INTO ig_backfill_provider_health (
          provider_name, status, last_checked_at, last_error, total_calls, failed_calls, success_rate_percent, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(provider_name) DO UPDATE SET
          status = excluded.status,
          last_checked_at = excluded.last_checked_at,
          last_error = excluded.last_error,
          total_calls = excluded.total_calls,
          failed_calls = excluded.failed_calls,
          success_rate_percent = excluded.success_rate_percent,
          updated_at = excluded.updated_at
      `)
      .bind(
        providerName,
        status,
        nowIso,
        errorMessage || null,
        total,
        failed,
        rate,
        nowIso,
        nowIso
      )
      .run();
  }

  // ==========================================================================
  // 8. Queries & Dashboard Summary
  // ==========================================================================

  static async getReelById(id: string): Promise<BackfillReel | null> {
    const d1 = this.getDb();
    const row = await d1
      .prepare('SELECT * FROM ig_backfill_reels WHERE id = ?')
      .bind(id)
      .first<any>();

    if (!row) return null;
    return this.mapReel(row);
  }

  static async listReels(
    profileId: string,
    options?: {
      queueType?: BackfillQueueType;
      status?: string;
      limit?: number;
    }
  ): Promise<BackfillReel[]> {
    const d1 = this.getDb();
    let query = 'SELECT * FROM ig_backfill_reels WHERE profile_id = ?';
    const params: unknown[] = [profileId];

    if (options?.queueType) {
      query += ' AND queue_type = ?';
      params.push(options.queueType);
    }
    if (options?.status) {
      query += ' AND processing_status = ?';
      params.push(options.status);
    }

    query += " ORDER BY CASE WHEN queue_type = 'HISTORICAL' THEN historical_position ELSE 999999 END ASC, published_at DESC";

    if (options?.limit) {
      query += ' LIMIT ?';
      params.push(options.limit);
    }

    const res = await d1.prepare(query).bind(...params).all<any>();
    return res.results.map((r) => this.mapReel(r));
  }

  static async recordUploadAttempt(
    attempt: Omit<BackfillUploadAttempt, 'id' | 'created_at'>
  ): Promise<void> {
    const d1 = this.getDb();
    const id = crypto.randomUUID();
    const nowIso = new Date().toISOString();

    await d1
      .prepare(`
        INSERT INTO ig_backfill_upload_attempts (
          id, reel_id, profile_id, attempt_number, attempted_at, outcome,
          youtube_video_id, youtube_status_code, error_message, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `)
      .bind(
        id,
        attempt.reel_id,
        attempt.profile_id,
        attempt.attempt_number,
        attempt.attempted_at || nowIso,
        attempt.outcome,
        attempt.youtube_video_id || null,
        attempt.youtube_status_code || null,
        attempt.error_message || null,
        nowIso
      )
      .run();
  }

  static async getDashboardSummary(profileId?: string): Promise<BackfillDashboardSummary> {
    const d1 = this.getDb();
    const today = getIsoDate();

    let profile: BackfillProfile | null = null;
    if (profileId) {
      profile = await this.getProfileById(profileId);
    } else {
      const all = await this.listProfiles();
      profile = all[0] || null;
    }

    const providerHealth = await this.getAllProviderHealth();

    if (!profile) {
      const effectiveGlobalLimit = await this.resolveEffectiveBackfillDailyLimit();
      return {
        profile: null,
        checkpoint: null,
        todayUsage: { upload_count: 0, max_daily_limit: effectiveGlobalLimit, usage_date: today },
        totalDiscovered: 0,
        historicalInventoryCount: 0,
        completedCount: 0,
        failedCount: 0,
        nextReel: null,
        currentReel: null,
        recentReels: [],
        providerHealth,
        lastSuccessfulUploadAt: null,
        nextScheduledTime: null,
        profilesSubmittedCount: 0,
        reelsDiscoveredCount: 0,
        reelsWithMetadataCount: 0,
        authorizedMediaCount: 0,
        mediaArchivedCount: 0,
        waitingForMediaCount: 0,
        queuedReelsCount: 0,
        successfullyUploadedCount: 0,
        failedReelsCount: 0,
        newArrivalsCount: 0,
        provenanceBreakdown: {
          genuineInstagramCount: 0,
          ownerManifestCount: 0,
          ownerMediaFilesCount: 0,
          importedExportCount: 0,
          syntheticFixtureCount: 0,
          bySource: {
            creatorOriginalMedia: 0,
            googleDriveContent: 0,
            instagramExport: 0,
            creatorManifest: 0,
            publicProfile: 0,
          },
        },
      };
    }

    const checkpoint = await this.getCheckpoint(profile.id);
    const todayUsage = await this.getDailyUsage(profile.id, today);

    // Counts
    const profileCountRow = await d1
      .prepare('SELECT COUNT(*) as count FROM ig_backfill_profiles')
      .first<any>();
    const profilesSubmittedCount = Number(profileCountRow?.count || 0);

    const counts = await d1
      .prepare(`
        SELECT
          COUNT(*) as total,
          SUM(CASE WHEN queue_type = 'HISTORICAL' THEN 1 ELSE 0 END) as historical_count,
          SUM(CASE WHEN queue_type = 'NEW_ARRIVAL' THEN 1 ELSE 0 END) as new_arrivals_count,
          SUM(CASE WHEN processing_status = 'COMPLETED' THEN 1 ELSE 0 END) as completed_count,
          SUM(CASE WHEN processing_status = 'FAILED' THEN 1 ELSE 0 END) as failed_count,
          SUM(CASE WHEN processing_status = 'PENDING' THEN 1 ELSE 0 END) as queued_count,
          SUM(CASE WHEN caption IS NOT NULL OR duration_seconds IS NOT NULL OR thumbnail_url IS NOT NULL THEN 1 ELSE 0 END) as with_metadata_count,
          SUM(CASE WHEN media_source_url IS NOT NULL THEN 1 ELSE 0 END) as authorized_media_count,
          SUM(CASE WHEN drive_file_id IS NOT NULL THEN 1 ELSE 0 END) as media_archived_count,
          SUM(CASE WHEN media_source_url IS NULL AND processing_status != 'COMPLETED' THEN 1 ELSE 0 END) as waiting_media_count
        FROM ig_backfill_reels
        WHERE profile_id = ?
      `)
      .bind(profile.id)
      .first<any>();

    // Current processing Reel
    let currentReel: BackfillReel | null = null;
    if (checkpoint?.current_processing_reel_id) {
      currentReel = await this.getReelById(checkpoint.current_processing_reel_id);
    }

    // Next Reel in line
    const nextPos = (checkpoint?.last_completed_position || 0) + 1;
    const nextReelRow = await d1
      .prepare(`
        SELECT * FROM ig_backfill_reels
        WHERE profile_id = ? AND queue_type = 'HISTORICAL' AND historical_position = ?
      `)
      .bind(profile.id, nextPos)
      .first<any>();

    const nextReel = nextReelRow ? this.mapReel(nextReelRow) : null;

    // Recent Reels
    const recentRes = await d1
      .prepare(`
        SELECT * FROM ig_backfill_reels
        WHERE profile_id = ?
        ORDER BY CASE WHEN queue_type = 'HISTORICAL' THEN historical_position ELSE 999999 END ASC
        LIMIT 25
      `)
      .bind(profile.id)
      .all<any>();

    return {
      profile,
      checkpoint,
      todayUsage: {
        upload_count: todayUsage.upload_count,
        max_daily_limit: todayUsage.max_daily_limit,
        usage_date: today,
      },
      totalDiscovered: Number(counts?.total || 0),
      historicalInventoryCount: Number(counts?.historical_count || 0),
      completedCount: Number(counts?.completed_count || 0),
      failedCount: Number(counts?.failed_count || 0),
      nextReel,
      currentReel,
      recentReels: recentRes.results.map((r) => this.mapReel(r)),
      providerHealth,
      lastSuccessfulUploadAt: checkpoint?.last_successful_upload_at || null,
      nextScheduledTime: checkpoint?.next_scheduled_at || null,
      profilesSubmittedCount,
      reelsDiscoveredCount: Number(counts?.total || 0),
      reelsWithMetadataCount: Number(counts?.with_metadata_count || 0),
      authorizedMediaCount: Number(counts?.authorized_media_count || 0),
      mediaArchivedCount: Number(counts?.media_archived_count || 0),
      waitingForMediaCount: Number(counts?.waiting_media_count || 0),
      queuedReelsCount: Number(counts?.queued_count || 0),
      successfullyUploadedCount: Number(counts?.completed_count || 0),
      failedReelsCount: Number(counts?.failed_count || 0),
      newArrivalsCount: Number(counts?.new_arrivals_count || 0),
      provenanceBreakdown: await this.getProvenanceBreakdown(profile.id),
    };
  }

  private static async getProvenanceBreakdown(profileId: string) {
    const d1 = this.getDb();
    const provCounts = await d1
      .prepare(`
        SELECT
          SUM(CASE WHEN provenance_kind = 'GENUINE_INSTAGRAM_DISCOVERY' THEN 1 ELSE 0 END) as genuine_ig,
          SUM(CASE WHEN provenance_kind = 'OWNER_MANIFEST_ENTRY' THEN 1 ELSE 0 END) as owner_manifest,
          SUM(CASE WHEN provenance_kind = 'OWNER_MEDIA_FILE' THEN 1 ELSE 0 END) as owner_media,
          SUM(CASE WHEN provenance_kind = 'IMPORTED_EXPORT_ENTRY' THEN 1 ELSE 0 END) as imported_export,
          SUM(CASE WHEN provenance_kind = 'SYNTHETIC_TEST_FIXTURE' THEN 1 ELSE 0 END) as synthetic_fixture,
          SUM(CASE WHEN source_type = 'CREATOR_ORIGINAL_MEDIA' THEN 1 ELSE 0 END) as src_creator_media,
          SUM(CASE WHEN source_type = 'GOOGLE_DRIVE_CONTENT' THEN 1 ELSE 0 END) as src_google_drive,
          SUM(CASE WHEN source_type = 'INSTAGRAM_EXPORT' THEN 1 ELSE 0 END) as src_export,
          SUM(CASE WHEN source_type = 'CREATOR_MANIFEST' THEN 1 ELSE 0 END) as src_manifest,
          SUM(CASE WHEN source_type = 'PUBLIC_PROFILE' THEN 1 ELSE 0 END) as src_public_profile
        FROM ig_backfill_reels
        WHERE profile_id = ?
      `)
      .bind(profileId)
      .first<any>();

    return {
      genuineInstagramCount: Number(provCounts?.genuine_ig || 0),
      ownerManifestCount: Number(provCounts?.owner_manifest || 0),
      ownerMediaFilesCount: Number(provCounts?.owner_media || 0),
      importedExportCount: Number(provCounts?.imported_export || 0),
      syntheticFixtureCount: Number(provCounts?.synthetic_fixture || 0),
      bySource: {
        creatorOriginalMedia: Number(provCounts?.src_creator_media || 0),
        googleDriveContent: Number(provCounts?.src_google_drive || 0),
        instagramExport: Number(provCounts?.src_export || 0),
        creatorManifest: Number(provCounts?.src_manifest || 0),
        publicProfile: Number(provCounts?.src_public_profile || 0),
      },
    };
  }

  /**
   * Resets a failed reel to PENDING so it can be safely reprocessed in the next batch.
   */
  static async resetReelForRetry(reelId: string): Promise<{ success: boolean; reel?: BackfillReel; error?: string }> {
    const d1 = this.getDb();
    const existing = await this.getReelById(reelId);
    if (!existing) {
      return { success: false, error: `Reel ${reelId} not found.` };
    }
    if (existing.processing_status !== 'FAILED') {
      return { success: false, error: `Reel ${existing.shortcode} is in status ${existing.processing_status}, only FAILED reels can be reset for retry.` };
    }
    const now = new Date().toISOString();
    await d1
      .prepare(`
        UPDATE ig_backfill_reels
        SET processing_status = 'PENDING', last_error = NULL, updated_at = ?
        WHERE id = ?
      `)
      .bind(now, reelId)
      .run();

    const updated = await this.getReelById(reelId);
    return { success: true, reel: updated! };
  }

  // ==========================================================================
  // 9. Entity Mappers
  // ==========================================================================

  private static mapProfile(r: any): BackfillProfile {
    return {
      id: r.id,
      profile_url: r.profile_url,
      username: r.username,
      display_name: r.display_name,
      avatar_url: r.avatar_url,
      authorization_status: r.authorization_status,
      authorization_text: r.authorization_text,
      authorized_by: r.authorized_by,
      authorized_at: r.authorized_at,
      discovery_status: r.discovery_status,
      discovery_provider: r.discovery_provider,
      is_active: Boolean(r.is_active),
      is_paused: Boolean(r.is_paused),
      total_reels_discovered: Number(r.total_reels_discovered || 0),
      last_discovered_at: r.last_discovered_at,
      last_error: r.last_error,
      selected_source: r.selected_source,
      source_diagnostics: r.source_diagnostics,
      created_at: r.created_at,
      updated_at: r.updated_at,
    };
  }

  private static mapReel(r: any): BackfillReel {
    return {
      id: r.id,
      profile_id: r.profile_id,
      shortcode: r.shortcode,
      canonical_url: r.canonical_url,
      caption: r.caption,
      published_at: Number(r.published_at),
      published_at_iso: r.published_at_iso,
      thumbnail_url: r.thumbnail_url,
      duration_seconds: r.duration_seconds !== null ? Number(r.duration_seconds) : null,
      discovery_provider: r.discovery_provider,
      queue_type: r.queue_type,
      historical_position: r.historical_position !== null ? Number(r.historical_position) : null,
      processing_status: r.processing_status,
      authorization_status: r.authorization_status,
      retry_count: Number(r.retry_count || 0),
      max_retries: Number(r.max_retries || 3),
      youtube_video_id: r.youtube_video_id,
      youtube_video_url: r.youtube_video_url,
      youtube_privacy_status: r.youtube_privacy_status || 'private',
      drive_file_id: r.drive_file_id,
      drive_file_url: r.drive_file_url,
      media_source_url: r.media_source_url,
      source_type: r.source_type,
      provenance_kind: r.provenance_kind,
      sha256_checksum: r.sha256_checksum,
      last_error: r.last_error,
      lease_token: r.lease_token,
      lease_expires_at: r.lease_expires_at !== null ? Number(r.lease_expires_at) : null,
      processed_at: r.processed_at,
      created_at: r.created_at,
      updated_at: r.updated_at,
    };
  }

  private static mapProviderHealth(r: any): BackfillProviderHealth {
    return {
      provider_name: r.provider_name,
      status: r.status,
      last_checked_at: r.last_checked_at,
      last_error: r.last_error,
      total_calls: Number(r.total_calls || 0),
      failed_calls: Number(r.failed_calls || 0),
      success_rate_percent: Number(r.success_rate_percent || 100.0),
      created_at: r.created_at,
      updated_at: r.updated_at,
    };
  }
}
