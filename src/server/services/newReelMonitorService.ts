/**
 * newReelMonitorService.ts
 * AutoShorts NEW_REEL_MONITOR Workflow Orchestrator
 *
 * Capabilities:
 * 1. Schedules / initiates Apify scraper Actor runs for active Instagram profiles.
 * 2. Processes incoming Apify run-completion webhooks idempotently.
 * 3. Enforces SSRF validation on incoming Meta CDN video URLs.
 * 4. Ingests fresh Reels into `master_reels` table with deterministic deduplication.
 * 5. Prepares discovered Reels for immediate Zero-SSD Google Drive archiving.
 */

import { randomUUID } from 'node:crypto';
import { signApifyWebhookToken } from '@/lib/auth';
import { sanitizeErrorMessage } from '@/lib/security';
import { Repository } from '../db/repository';
import { ApifyService, ApifyDatasetItem } from './apifyService';
import { decryptToken } from '@/lib/crypto';
import { MasterReel, InstagramSource, ApifyAccount } from '@/types';
import { GlobalDuplicatePreventionService } from './globalDuplicatePreventionService';

export interface NewReelDiscoveryResult {
  success: boolean;
  sourceUsername: string;
  runId: string;
  totalInDataset: number;
  newlyDiscoveredCount: number;
  alreadyExistedCount: number;
  skippedCount: number;
  items: MasterReel[];
  error?: string;
}

export class NewReelMonitorService {
  /**
   * SSRF Defense: Validates that a video URL strictly targets authorized Meta CDN edge domains.
   */
  static isPermittedMetaCdnUrl(urlStr?: string | null): boolean {
    if (!urlStr || typeof urlStr !== 'string') return false;
    try {
      const parsed = new URL(urlStr);
      if (parsed.protocol !== 'https:') return false;

      const hostname = parsed.hostname.toLowerCase();
      // Only permit official Meta edge domains (*.fbcdn.net)
      const isMetaCdn =
        /^instagram\.[a-z0-9-]+\.fna\.fbcdn\.net$/.test(hostname) ||
        /^[a-z0-9-]+\.fbcdn\.net$/.test(hostname) ||
        hostname.endsWith('.fbcdn.net');

      return isMetaCdn;
    } catch {
      return false;
    }
  }

  /**
   * Initiates a new monitoring scrape run for an active Instagram source.
   */
  static async triggerMonitoringRun(
    sourceId: string,
    options: {
      webhookBaseUrl?: string;
      fetchFn?: typeof fetch;
      nowMs?: number;
    } = {}
  ): Promise<{ success: boolean; runId?: string; error?: string }> {
    const nowMs = options.nowMs ?? Date.now();
    const source = await Repository.getInstagramSource(sourceId);
    if (!source || !source.is_monitoring_enabled) {
      return { success: false, error: 'Source not found or monitoring is paused.' };
    }

    const circuit = await Repository.canExecuteProviderCircuit('APIFY_MONITOR', nowMs);
    if (!circuit.allowed) {
      return {
        success: false,
        error: circuit.reason || 'Apify monitoring provider circuit breaker is currently OPEN.',
      };
    }

    const availability = await ApifyService.getApifyAvailabilityState({ nowMs });
    if (availability.exhausted) {
      return {
        success: false,
        error: `APIFY_BUDGET_EXHAUSTED: ${availability.reason}`,
      };
    }

    const fundedIds = new Set(availability.fundedAccountIds);
    const allAccounts = await Repository.listApifyAccounts();
    let apifyAccount: ApifyAccount | null = null;
    if (source.assigned_apify_account_id) {
      const assigned = allAccounts.find((a) => a.id === source.assigned_apify_account_id) || null;
      if (assigned && (fundedIds.size === 0 || fundedIds.has(assigned.id))) {
        apifyAccount = assigned;
      }
    }
    if (!apifyAccount) {
      const fundedList = allAccounts.filter((a) => fundedIds.has(a.id));
      apifyAccount = fundedList.find((a) => a.is_default) || fundedList[0] || (await Repository.getDefaultApifyAccount());
    }
    if (!apifyAccount) {
      return { success: false, error: 'No active funded Apify account configured for scraping.' };
    }

    const actorId = source.scraper_actor_id || 'apify/instagram-scraper';

    let webhookUrl: string | undefined;
    if (options.webhookBaseUrl) {
      const cleanBase = options.webhookBaseUrl.replace(/\/$/, '');
      const sig = signApifyWebhookToken(source.id, apifyAccount.id);
      if (!sig) {
        return {
          success: false,
          error: 'Cannot sign Apify webhook callback URL: signing secret is not configured.',
        };
      }
      webhookUrl = `${cleanBase}/api/webhooks/apify?sourceId=${encodeURIComponent(source.id)}&accountId=${encodeURIComponent(apifyAccount.id)}&sig=${encodeURIComponent(sig)}`;
    }

    // Atomically reserve budget across concurrent Worker isolates before any paid Apify call
    const reservation = await Repository.reserveApifyBudgetAtomic({
      accountId: apifyAccount.id,
      actorId,
      shortcode: `mon_${source.username}`,
      estimatedChargeUsd: 0.025,
    });
    if (!reservation.reserved) {
      return {
        success: false,
        error: reservation.reason,
      };
    }

    const plainToken = decryptToken(apifyAccount.encrypted_api_token);
    const isInitialScrape = (source.total_reels_discovered || 0) === 0;
    const configuredBatch = Math.max(1, Number(source.max_batch_size) || 50);
    const resultsLimit = isInitialScrape ? Math.min(configuredBatch, 5) : configuredBatch;

    const input = {
      directUrls: [source.profile_url],
      resultsType: 'reels' as const,
      resultsLimit,
    };

    const nowIso = new Date(nowMs).toISOString();
    try {
      const run = await ApifyService.startActorRun(plainToken, actorId, input, {
        webhookUrl,
        fetchFn: options.fetchFn,
      });

      await Repository.finalizeApifyBudgetReservation({
        reservationId: reservation.reservationId,
        accountId: apifyAccount.id,
        runId: run.runId,
        reservedChargeUsd: reservation.reservedChargeUsd,
        actualChargeUsd: 0.025,
        datasetItemsCount: 0,
      });
      await Repository.recordProviderCircuitSuccess('APIFY_MONITOR', nowMs);

      await Repository.updateInstagramSource(source.id, {
        last_monitored_at: nowIso,
        last_attempted_at: nowIso,
        provider_access_status: 'APIFY_FALLBACK_ACTIVE',
        last_error: null,
      });

      if (source.monitored_profile_id) {
        await Repository.updateMonitoredProfile(source.monitored_profile_id, {
          last_attempted_check_at: nowIso,
          current_provider: 'APIFY_MONITOR',
          provider_access_status: 'APIFY_FALLBACK_ACTIVE',
        });
      }

      return { success: true, runId: run.runId };
    } catch (err: any) {
      await ApifyService.markAccountQuotaExhaustedIfMatched(apifyAccount.id, err).catch(() => {});
      await Repository.finalizeApifyBudgetReservation({
        reservationId: reservation.reservationId,
        accountId: apifyAccount.id,
        runId: `failed_${reservation.reservationId}`,
        reservedChargeUsd: reservation.reservedChargeUsd,
        actualChargeUsd: 0,
        datasetItemsCount: 0,
      }).catch(() => {});
      await Repository.recordProviderCircuitFailure('APIFY_MONITOR', {
        failureType: 'APIFY_MONITOR_ERROR',
        reason: err.message,
        nowMs,
      }).catch(() => {});

      const nextFailures = (source.consecutive_failures || 0) + 1;
      const nextRetryAt = Repository.computeRetryBackoffIso(nextFailures, nowMs);
      await Repository.updateInstagramSource(source.id, {
        last_attempted_at: nowIso,
        consecutive_failures: nextFailures,
        next_retry_at: nextRetryAt,
        provider_access_status: 'TRANSIENT_ERROR',
        last_error: err.message,
      });
      if (source.monitored_profile_id) {
        await Repository.updateMonitoredProfile(source.monitored_profile_id, {
          last_attempted_check_at: nowIso,
          current_provider: 'APIFY_MONITOR',
          provider_access_status: 'TRANSIENT_ERROR',
          last_provider_error: err.message,
          consecutive_failures: nextFailures,
          next_retry_at: nextRetryAt,
        });
      }
      return { success: false, error: err.message };
    }
  }

  /**
   * Processes an incoming Apify dataset or completed run webhook idempotently.
   */
  static async processDatasetItems(
    items: ApifyDatasetItem[],
    context: {
      source: InstagramSource;
      apifyAccountId: string;
      runId: string;
      datasetId: string;
      workflow?: 'NEW_REEL_MONITOR' | 'HISTORICAL_BACKFILL';
    }
  ): Promise<NewReelDiscoveryResult> {
    const { source, apifyAccountId, runId, datasetId, workflow = 'NEW_REEL_MONITOR' } = context;

    let newlyDiscoveredCount = 0;
    let alreadyExistedCount = 0;
    let skippedCount = 0;
    const ingestedReels: MasterReel[] = [];
    const nowIso = new Date().toISOString();
    const itemErrors: string[] = [];

    const recordItemError = (entry: any) => {
      if (!entry || typeof entry !== 'object') return;
      const rawErr = entry.errorDescription || entry.error;
      if (!rawErr) return;
      const rawStr = typeof rawErr === 'string' ? rawErr : JSON.stringify(rawErr);
      const clean = sanitizeErrorMessage(rawStr, 'Apify dataset returned an item error.').slice(0, 180);
      if (clean && !itemErrors.includes(clean)) {
        itemErrors.push(clean);
      }
    };

    const flattenedItems: ApifyDatasetItem[] = [];
    for (const rawItem of items) {
      if (!rawItem || typeof rawItem !== 'object') {
        skippedCount++;
        continue;
      }

      const hasTopShortcode = Boolean(
        rawItem.shortcode || (rawItem.url && /(?:reel|p)\/([A-Za-z0-9_-]+)/.test(rawItem.url))
      );
      if (hasTopShortcode) {
        flattenedItems.push(rawItem);
        continue;
      }

      const nestedItems = [
        ...(Array.isArray(rawItem.latestPosts) ? rawItem.latestPosts : []),
        ...(Array.isArray(rawItem.reels) ? rawItem.reels : []),
      ].filter((child) => child && typeof child === 'object');

      if (nestedItems.length > 0) {
        recordItemError(rawItem);
        flattenedItems.push(...nestedItems);
        continue;
      }

      recordItemError(rawItem);
      flattenedItems.push(rawItem);
    }

    for (const item of flattenedItems) {
      if ((item as any).error || (item as any).errorDescription) {
        recordItemError(item);
        skippedCount++;
        continue;
      }

      // 1. Resolve stable shortcode
      let shortcode = item.shortcode;
      if (!shortcode && item.url) {
        const match = item.url.match(/(?:reel|p)\/([A-Za-z0-9_-]+)/);
        if (match) shortcode = match[1];
      }

      if (!shortcode) {
        skippedCount++;
        continue;
      }

      // 2. Global deduplication check across upload_registry, master_reels, and upload_jobs
      const globalDup = await GlobalDuplicatePreventionService.checkGlobalDuplicate(shortcode);
      if (globalDup.isDuplicate) {
        alreadyExistedCount++;
        continue;
      }

      // 2b. Check if already recorded in master_reels
      const existing = await Repository.getMasterReelByShortcode(shortcode);
      if (existing) {
        alreadyExistedCount++;
        // Update views / likes metrics if changed
        if (item.likesCount || item.viewsCount) {
          await Repository.updateMasterReelStatus(shortcode, {
            likes_count: item.likesCount || existing.likes_count,
            views_count: item.viewsCount || existing.views_count,
          });
        }
        continue;
      }

      // 3. Validate video URL & SSRF
      const videoUrl = item.videoUrl;
      const isValidMedia = videoUrl && this.isPermittedMetaCdnUrl(videoUrl);

      const duration = typeof item.duration === 'number' ? item.duration : 0;
      // Skip videos longer than 60 seconds (ineligible for YouTube Shorts)
      if (duration > 60) {
        skippedCount++;
        continue;
      }

      const reel: MasterReel = {
        id: `reel_${randomUUID()}`,
        shortcode,
        media_id: item.id || null,
        source_id: source.id,
        source_username: source.username,
        canonical_url: item.url || `https://www.instagram.com/reel/${shortcode}/`,
        video_url: isValidMedia ? videoUrl : null,
        thumbnail_url: item.thumbnailUrl || item.imageUrl || null,
        caption: item.caption || null,
        duration_seconds: duration,
        original_published_at: item.timestamp || nowIso,
        views_count: item.viewsCount || 0,
        likes_count: item.likesCount || 0,
        comments_count: item.commentsCount || 0,
        discovery_workflow: workflow,
        apify_account_id: apifyAccountId,
        apify_run_id: runId,
        apify_dataset_id: datasetId,
        acquisition_status: isValidMedia ? 'PENDING' : 'URL_EXPIRED',
        publishing_status: 'PENDING',
        rights_confirmed: false,
        rights_status: 'PENDING_RIGHTS_REVIEW',
        rights_decided_at: null,
        rights_operator_identity: null,
        rights_evidence: null,
        retry_count: 0,
        max_retries: 3,
        created_at: nowIso,
        updated_at: nowIso,
      };

      const added = await Repository.addMasterReel(reel);
      if (added) {
        newlyDiscoveredCount++;
        ingestedReels.push(reel);
      } else {
        alreadyExistedCount++;
      }
    }

    // Update total count on the source (reconciled with master_reels to avoid drift)
    if (newlyDiscoveredCount > 0) {
      const counts = await Repository.getMasterReelCountsBySource();
      const uname = (source.username || '').trim().toLowerCase().replace(/^@/, '');
      const reconciledCount =
        (counts.bySourceId[source.id] || 0) + (counts.byUnlinkedUsername[uname] || 0);
      await Repository.updateInstagramSource(source.id, {
        total_reels_discovered: Math.max(
          (source.total_reels_discovered || 0) + newlyDiscoveredCount,
          reconciledCount
        ),
      });
    }

    const hasErrorOnlyDataset =
      itemErrors.length > 0 && newlyDiscoveredCount === 0 && alreadyExistedCount === 0;
    const surfacedError = hasErrorOnlyDataset ? itemErrors.slice(0, 2).join('; ') : undefined;

    return {
      success: !hasErrorOnlyDataset,
      sourceUsername: source.username,
      runId,
      totalInDataset: items.length,
      newlyDiscoveredCount,
      alreadyExistedCount,
      skippedCount,
      items: ingestedReels,
      ...(surfacedError ? { error: surfacedError } : {}),
    };
  }

  /**
   * Processes a webhook payload delivered from an Apify Actor run.
   */
  static async handleWebhookPayload(
    payload: any,
    options: {
      sourceId?: string;
      accountId?: string;
      fetchFn?: typeof fetch;
    } = {}
  ): Promise<{ success: boolean; message: string; result?: NewReelDiscoveryResult }> {
    const eventType = payload.eventType || payload.type || 'ACTOR.RUN.SUCCEEDED';
    const eventData = payload.eventData || payload.data || {};
    const resource = payload.resource || {};
    const runId = eventData.actorRunId || eventData.runId || resource.id || eventData.id;
    const actorId = eventData.actorId || eventData.actId || resource.actId || 'apify/instagram-scraper';
    const datasetId = eventData.defaultDatasetId || eventData.datasetId || resource.defaultDatasetId;

    // Gracefully handle test/template pings from webhook creation
    if (String(eventType).includes('{{') || String(runId).includes('{{')) {
      return { success: true, message: 'Skipped test/template ping from Apify webhook creator.' };
    }

    if (!runId || !datasetId) {
      return { success: false, message: 'Missing actorRunId or defaultDatasetId in webhook payload.' };
    }

    // 1. Idempotency Check in apify_webhook_events
    const eventId = `wh_${runId}`;
    const existingEvent = await Repository.getApifyWebhookEvent(eventId);
    if (existingEvent && existingEvent.processing_status === 'PROCESSED') {
      return { success: true, message: `Webhook for run ${runId} already processed (idempotent skip).` };
    }

    await Repository.recordApifyWebhookEvent({
      id: `evt_${randomUUID()}`,
      event_id: eventId,
      apify_account_id: options.accountId || null,
      event_type: eventType,
      run_id: runId,
      actor_id: actorId,
      dataset_id: datasetId,
      payload_json: JSON.stringify(payload),
      processing_status: 'PENDING',
      reels_discovered_count: 0,
      received_at: new Date().toISOString(),
    });

    if (eventType !== 'ACTOR.RUN.SUCCEEDED') {
      await Repository.updateApifyWebhookStatus(eventId, 'IGNORED', `Ignored eventType ${eventType}`);
      return { success: true, message: `Event ${eventType} recorded and ignored.` };
    }

    // 2. Resolve Apify Account & Token
    let account = options.accountId ? await Repository.getApifyAccount(options.accountId) : null;
    if (!account) {
      account = await Repository.getDefaultApifyAccount();
    }
    if (!account) {
      await Repository.updateApifyWebhookStatus(eventId, 'FAILED', 'No Apify account available to retrieve dataset.');
      return { success: false, message: 'No Apify account found to fetch dataset.' };
    }

    const plainToken = decryptToken(account.encrypted_api_token);

    // 3. Resolve Instagram Source
    let source = options.sourceId ? await Repository.getInstagramSource(options.sourceId) : null;
    if (!source) {
      const sources = await Repository.listInstagramSources();
      source = sources.find((s) => s.is_monitoring_enabled) || sources[0] || null;
    }
    if (!source) {
      await Repository.updateApifyWebhookStatus(eventId, 'FAILED', 'No Instagram source configured.');
      return { success: false, message: 'No configured Instagram source found for webhook.' };
    }

    // 4. Retrieve dataset items
    const items = await ApifyService.getDatasetItems(plainToken, datasetId, {
      limit: 200,
      fetchFn: options.fetchFn,
    });

    // 5. Ingest items into master_reels
    const discoveryResult = await this.processDatasetItems(items, {
      source,
      apifyAccountId: account.id,
      runId,
      datasetId,
      workflow: 'NEW_REEL_MONITOR',
    });

    // 6. Record usage telemetry and reset retry/backoff on source & linked profile
    const completedIso = new Date().toISOString();
    const existingUsage = await Repository.getApifyUsageByRunId(runId);
    if (existingUsage) {
      await Repository.updateApifyUsageByRunId(runId, {
        dataset_items_count: items.length,
      });
    } else {
      await Repository.recordApifyUsage({
        id: `usage_${randomUUID()}`,
        apify_account_id: account.id,
        run_id: runId,
        actor_id: actorId,
        workflow_type: 'NEW_REEL_MONITOR',
        charge_usd: 0.025, // default cost estimation per batch
        dataset_items_count: items.length,
        recorded_at: completedIso,
      });
    }

    if (!discoveryResult.success && discoveryResult.error) {
      const sanitizedErr = sanitizeErrorMessage(
        discoveryResult.error,
        'Apify dataset returned item-level errors without valid Reels.'
      );
      const nextFailures = (source.consecutive_failures || 0) + 1;
      const nextRetryAt = Repository.computeRetryBackoffIso(nextFailures, Date.now());

      await Repository.updateInstagramSource(source.id, {
        consecutive_failures: nextFailures,
        next_retry_at: nextRetryAt,
        provider_access_status: 'TRANSIENT_ERROR',
        last_error: sanitizedErr,
      });

      if (source.monitored_profile_id) {
        await Repository.updateMonitoredProfile(source.monitored_profile_id, {
          provider_access_status: 'TRANSIENT_ERROR',
          current_provider: 'APIFY_MONITOR',
          last_checked_at: completedIso,
          last_provider_error: sanitizedErr,
          consecutive_failures: nextFailures,
          next_retry_at: nextRetryAt,
        });
      }

      await Repository.updateApifyWebhookStatus(eventId, 'FAILED', sanitizedErr, 0);

      return {
        success: false,
        message: sanitizedErr,
        result: discoveryResult,
      };
    }

    await Repository.updateInstagramSource(source.id, {
      last_successful_at: completedIso,
      consecutive_failures: 0,
      next_retry_at: null,
      provider_access_status: 'ACCESSIBLE',
      last_error: null,
    });

    if (source.monitored_profile_id) {
      const linkedProfile = await Repository.getMonitoredProfileById(source.monitored_profile_id);
      await Repository.updateMonitoredProfile(source.monitored_profile_id, {
        status: 'ACTIVE',
        status_reason: `Apify source synchronized cleanly (${discoveryResult.newlyDiscoveredCount} new Reels queued pending rights review).`,
        provider_access_status: 'ACCESSIBLE',
        current_provider: 'APIFY_MONITOR',
        last_successful_check_at: completedIso,
        last_checked_at: completedIso,
        last_provider_error: null,
        consecutive_failures: 0,
        next_retry_at: null,
        reels_detected_count:
          (linkedProfile?.reels_detected_count || 0) + discoveryResult.newlyDiscoveredCount,
      });
    }

    await Repository.updateApifyWebhookStatus(
      eventId,
      'PROCESSED',
      undefined,
      discoveryResult.newlyDiscoveredCount
    );

    return {
      success: true,
      message: `Processed ${items.length} dataset items. ${discoveryResult.newlyDiscoveredCount} newly discovered Reels queued.`,
      result: discoveryResult,
    };
  }

  /**
   * Executes due interval-based monitoring runs across all enabled Instagram sources.
   * Respects paused sources, monitoring_frequency_hours intervals, and $5.00/month budget limits.
   */
  static async runDueMonitoringPolls(
    options: {
      webhookBaseUrl?: string;
      fetchFn?: typeof fetch;
      nowMs?: number;
    } = {}
  ): Promise<{
    sourcesEvaluated: number;
    triggered: number;
    skippedPausedOrRecent: number;
    failed: number;
    skippedDueToApifyExhaustion?: boolean;
    results: Array<{ sourceId: string; username: string; status: 'TRIGGERED' | 'SKIPPED' | 'FAILED'; reason?: string; runId?: string }>;
  }> {
    const nowMs = options.nowMs ?? Date.now();
    const availability = await ApifyService.getApifyAvailabilityState({ nowMs });
    const sources = await Repository.listInstagramSources();
    if (availability.exhausted) {
      return {
        sourcesEvaluated: sources.length,
        triggered: 0,
        skippedPausedOrRecent: sources.length,
        failed: 0,
        skippedDueToApifyExhaustion: true,
        results: sources.map((s) => ({
          sourceId: s.id,
          username: s.username,
          status: 'SKIPPED' as const,
          reason: `Apify exhausted (${availability.reason}); Drive Reserve Mode handles scheduling cleanly.`,
        })),
      };
    }
    const results: Array<{ sourceId: string; username: string; status: 'TRIGGERED' | 'SKIPPED' | 'FAILED'; reason?: string; runId?: string }> = [];
    let triggered = 0;
    let skipped = 0;
    let failed = 0;

    for (const source of sources) {
      if (!source.is_monitoring_enabled) {
        skipped += 1;
        results.push({ sourceId: source.id, username: source.username, status: 'SKIPPED', reason: 'Monitoring paused' });
        continue;
      }

      if (source.next_retry_at && Date.parse(source.next_retry_at) > nowMs) {
        skipped += 1;
        results.push({
          sourceId: source.id,
          username: source.username,
          status: 'SKIPPED',
          reason: `Backoff active until ${source.next_retry_at}`,
        });
        continue;
      }

      const intervalMs = Math.max(1, source.monitoring_frequency_hours || 6) * 3600 * 1000;
      const lastMonitoredMs = source.last_monitored_at ? Date.parse(source.last_monitored_at) : 0;
      if (lastMonitoredMs > 0 && nowMs - lastMonitoredMs < intervalMs) {
        skipped += 1;
        results.push({ sourceId: source.id, username: source.username, status: 'SKIPPED', reason: 'Interval not elapsed' });
        continue;
      }

      const runRes = await this.triggerMonitoringRun(source.id, {
        webhookBaseUrl: options.webhookBaseUrl,
        fetchFn: options.fetchFn,
        nowMs,
      });
      if (runRes.success) {
        triggered += 1;
        results.push({ sourceId: source.id, username: source.username, status: 'TRIGGERED', runId: runRes.runId });
      } else {
        failed += 1;
        results.push({ sourceId: source.id, username: source.username, status: 'FAILED', reason: runRes.error });
      }
    }

    return {
      sourcesEvaluated: sources.length,
      triggered,
      skippedPausedOrRecent: skipped,
      failed,
      results,
    };
  }
}
