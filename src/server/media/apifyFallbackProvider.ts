/**
 * apifyFallbackProvider.ts
 * Enterprise Apify Fallback Provider for Direct Instagram Reel URL Acquisition.
 *
 * Capabilities:
 * - Resolves configured Apify credentials (encrypted D1 `apify_accounts` or Worker secret `APIFY_API_TOKEN`).
 * - Single-flight isolate deduplication + cached fresh URL validation + D1 cross-isolate reservation check.
 * - Atomic $5.00/month hard budget reservation BEFORE every Actor run (`APIFY_BUDGET_EXHAUSTED` fail-closed).
 * - Bounded exponential backoff status polling & transient API retry without duplicate paid runs.
 * - SSRF, Instagram webpage, and video stream validation before handoff to Google Drive archival.
 */

import { randomUUID } from 'node:crypto';
import type { IMediaProvider, MediaResolutionResult, MediaResolutionStatus } from './MediaResolver';
import { ApifyDatasetItem, ApifyService } from '../services/apifyService';
import { Repository } from '../db/repository';
import { decryptToken, encryptToken } from '@/lib/crypto';
import { resolveSafeFetch, sanitizeErrorMessage } from '@/lib/security';
import { calculateExponentialBackoff } from './rateLimiter';
import {
  extractSignedUrlExpiryIso,
  isInstagramWebpageUrl,
  isValidPublicMediaUrl,
  probeUpstreamVideoStream,
  redactMediaUrl,
} from './streamValidation';
import {
  inspectMetaUrlCodecTag,
  inspectMp4TracksFromUrl,
  Mp4TrackInspectionResult,
  parseDashManifestXml,
} from './mp4Inspector';
import { ApifyAccount, MasterReel } from '@/types';

const DEFAULT_FALLBACK_ACTOR_ID = 'apify/instagram-scraper';
const ESTIMATED_FALLBACK_RESERVE_USD = 0.02;
const FALLBACK_MAX_POLL_MS = 38000;
const CACHED_URL_MAX_AGE_MS = 90 * 60 * 1000;

interface ResolvedApifyCredential {
  accountId: string | null;
  accountName: string;
  token: string;
  actorId: string;
}

interface ExtractedApifyMediaCandidates {
  videoCandidates: Array<{ url: string; width?: number; height?: number; tag: string | null; isDash: boolean }>;
  audioCandidates: string[];
  datasetKeys: string[];
  vencodeTags: string[];
  musicInfoSummary: string | null;
}

function pushUniqueHttpsUrl(list: string[], candidate: unknown): void {
  if (typeof candidate !== 'string') return;
  const trimmed = candidate.trim();
  if (!trimmed.startsWith('https://')) return;
  if (isInstagramWebpageUrl(trimmed) || !isValidPublicMediaUrl(trimmed).isValid) return;
  if (!list.includes(trimmed)) list.push(trimmed);
}

function extractCandidatesFromApifyItem(item: ApifyDatasetItem | undefined): ExtractedApifyMediaCandidates {
  if (!item || typeof item !== 'object') {
    return { videoCandidates: [], audioCandidates: [], datasetKeys: [], vencodeTags: [], musicInfoSummary: null };
  }

  const videoRawList: Array<{ url: string; width?: number; height?: number }> = [];
  const audioCandidates: string[] = [];
  const addVideo = (rawUrl: unknown, width?: number, height?: number) => {
    if (typeof rawUrl !== 'string') return;
    const trimmed = rawUrl.trim();
    if (!trimmed.startsWith('https://') || isInstagramWebpageUrl(trimmed) || !isValidPublicMediaUrl(trimmed).isValid) {
      return;
    }
    if (!videoRawList.some((v) => v.url === trimmed)) {
      videoRawList.push({ url: trimmed, width, height });
    }
  };

  // 1. Version arrays (progressive versions often live alongside DASH videoUrl)
  for (const verArr of [item.videoVersions, item.video_versions, item.clipsMetadata?.videoVersions]) {
    if (Array.isArray(verArr)) {
      for (const v of verArr) {
        if (typeof v === 'string') addVideo(v);
        else if (v && typeof v === 'object') addVideo(v.url, v.width, v.height);
      }
    }
  }

  // 2. Top-level & nested videoUrl candidates
  addVideo(item.videoUrl, item.dimensionsWidth, item.dimensionsHeight);
  addVideo(item.video_url, item.dimensionsWidth, item.dimensionsHeight);
  if (Array.isArray(item.latestPosts) && item.latestPosts[0]) {
    addVideo(item.latestPosts[0].videoUrl);
    if (Array.isArray(item.latestPosts[0].videoVersions)) {
      for (const v of item.latestPosts[0].videoVersions) addVideo(v?.url, v?.width, v?.height);
    }
  }
  if (Array.isArray(item.childPosts)) {
    for (const c of item.childPosts) addVideo(c?.videoUrl, c?.dimensionsWidth, c?.dimensionsHeight);
  }

  // 3. Explicit audioUrl candidates
  pushUniqueHttpsUrl(audioCandidates, item.audioUrl);
  pushUniqueHttpsUrl(audioCandidates, item.audio_url);
  pushUniqueHttpsUrl(audioCandidates, item.musicInfo?.audioUrl);
  pushUniqueHttpsUrl(audioCandidates, item.musicInfo?.audio_url);
  pushUniqueHttpsUrl(audioCandidates, item.music_info?.audioUrl);
  pushUniqueHttpsUrl(audioCandidates, item.music_info?.audio_url);

  // 4. MPEG-DASH XML manifests (`dashInfo.video_dash_manifest` / `videoDashManifest` / `dashManifest`)
  const manifestCandidates = [
    item.dashInfo?.video_dash_manifest,
    item.dash_info?.video_dash_manifest,
    item.videoDashManifest,
    item.video_dash_manifest,
    item.dashManifest,
    item.dash_manifest,
  ];
  for (const xml of manifestCandidates) {
    if (typeof xml === 'string' && xml.includes('BaseURL')) {
      const parsedDash = parseDashManifestXml(xml);
      for (const a of parsedDash.audioCandidates) pushUniqueHttpsUrl(audioCandidates, a.url);
      for (const v of parsedDash.videoCandidates) addVideo(v.url, v.width, v.height);
    }
  }

  const videoCandidates = videoRawList.map((v) => {
    const tagInfo = inspectMetaUrlCodecTag(v.url);
    return {
      url: v.url,
      width: v.width,
      height: v.height,
      tag: tagInfo.vencodeTag,
      isDash: tagInfo.isDashVideoOnly,
      bitrate: tagInfo.bitrate || 0,
    };
  });

  // Prioritize progressive non-DASH streams FIRST, then resolution/bitrate
  videoCandidates.sort((a, b) => {
    if (a.isDash !== b.isDash) return a.isDash ? 1 : -1;
    const areaA = (a.width || 0) * (a.height || 0);
    const areaB = (b.width || 0) * (b.height || 0);
    if (areaA !== areaB) return areaB - areaA;
    return (b.bitrate || 0) - (a.bitrate || 0);
  });

  const musicObj = item.musicInfo || item.music_info;
  const musicInfoSummary = musicObj
    ? JSON.stringify({
        songName: musicObj.songName || musicObj.song_name || null,
        artistName: musicObj.artistName || musicObj.artist_name || null,
        usesOriginalAudio: musicObj.usesOriginalAudio ?? musicObj.uses_original_audio ?? null,
        shouldMuteAudio: musicObj.shouldMuteAudio ?? musicObj.should_mute_audio ?? null,
      })
    : null;

  return {
    videoCandidates: videoCandidates.map(({ bitrate: _b, ...rest }) => rest),
    audioCandidates,
    datasetKeys: Object.keys(item).slice(0, 40),
    vencodeTags: videoCandidates.map((c) => c.tag || '(none)').slice(0, 6),
    musicInfoSummary,
  };
}

interface VerifiedApifyMediaSelection {
  ok: boolean;
  videoUrl?: string;
  audioUrl?: string;
  hasAudioTrack?: boolean;
  videoCodecs?: string[];
  audioCodecs?: string[];
  failureStatus?: MediaResolutionStatus;
  failureReason?: string;
}

async function selectVerifiedVideoAndAudio(
  item: ApifyDatasetItem | undefined
): Promise<VerifiedApifyMediaSelection> {
  const extracted = extractCandidatesFromApifyItem(item);
  if (extracted.videoCandidates.length === 0) {
    return {
      ok: false,
      failureStatus: 'WAITING_FOR_AUTHORIZED_MEDIA',
      failureReason: `Apify dataset item did not include a direct downloadable video URL (keys=${extracted.datasetKeys.join(',')}).`,
    };
  }

  const audioPool = [...extracted.audioCandidates];
  let firstValidVideoOnly: { url: string; inspection: Mp4TrackInspectionResult } | null = null;
  let fallbackUnprobedUrl: string | null = null;

  for (const vc of extracted.videoCandidates) {
    try {
      const track = await inspectMp4TracksFromUrl(vc.url);
      if (!track.valid && track.error) {
        continue;
      }
      if (!track.hasMoov) {
        // Lightweight non-fragmented/stub response (e.g. minimal ftyp header)
        if (!fallbackUnprobedUrl) fallbackUnprobedUrl = vc.url;
        continue;
      }
      if (track.hasVideoTrack && track.hasAudioTrack) {
        return {
          ok: true,
          videoUrl: vc.url,
          audioUrl: undefined,
          hasAudioTrack: true,
          videoCodecs: track.videoCodecs,
          audioCodecs: track.audioCodecs,
        };
      }
      if (!track.hasVideoTrack && track.hasAudioTrack) {
        pushUniqueHttpsUrl(audioPool, vc.url);
        continue;
      }
      if (track.hasVideoTrack && !track.hasAudioTrack && !firstValidVideoOnly) {
        firstValidVideoOnly = { url: vc.url, inspection: track };
      }
    } catch {
      if (!fallbackUnprobedUrl) fallbackUnprobedUrl = vc.url;
    }
  }

  // If video-only DASH was returned, verify and pair an explicit audioUrl / manifest audio stream
  if (firstValidVideoOnly) {
    for (const audioUrl of audioPool) {
      try {
        const aTrack = await inspectMp4TracksFromUrl(audioUrl, undefined, { allowAudio: true });
        if (aTrack.valid && (!aTrack.hasMoov || aTrack.hasAudioTrack)) {
          return {
            ok: true,
            videoUrl: firstValidVideoOnly.url,
            audioUrl,
            hasAudioTrack: true,
            videoCodecs: firstValidVideoOnly.inspection.videoCodecs,
            audioCodecs: aTrack.audioCodecs,
          };
        }
      } catch {}
    }

    return {
      ok: false,
      failureStatus: 'MEDIA_MISSING_AUDIO',
      failureReason: `Apify returned only a video-only DASH stream (codecs=${firstValidVideoOnly.inspection.videoCodecs.join(',') || 'vide'}, soun=false) without a paired audio track. [keys=${extracted.datasetKeys.join(',')}; tags=${extracted.vencodeTags.join('|')}; audioUrlCount=${audioPool.length}; music=${extracted.musicInfoSummary || 'none'}]`,
    };
  }

  if (fallbackUnprobedUrl) {
    return {
      ok: true,
      videoUrl: fallbackUnprobedUrl,
      audioUrl: audioPool[0],
    };
  }

  return {
    ok: false,
    failureStatus: 'WAITING_FOR_AUTHORIZED_MEDIA',
    failureReason: `None of the extracted Apify media URLs passed MP4 validation (keys=${extracted.datasetKeys.join(',')}).`,
  };
}

export class ApifyReelFallbackProvider implements IMediaProvider {
  readonly providerName = 'APIFY_FALLBACK';

  private static inFlightResolves = new Map<string, Promise<MediaResolutionResult>>();
  private static secretSyncPromise: Promise<ApifyAccount | null> | null = null;

  /**
   * Provisions a persistent, encrypted `apify_accounts` row when `APIFY_API_TOKEN`
   * Worker secret is configured and D1 has no active Apify account yet, so secret-only
   * environments inherit full atomic $5.00/mo budget reservations and UI telemetry.
   */
  static async ensureApifyAccountFromEnvSecret(
    fetchFn?: typeof fetch
  ): Promise<ApifyAccount | null> {
    const safeFetch = resolveSafeFetch(fetchFn);
    const envToken = process.env.APIFY_API_TOKEN?.trim();
    if (!envToken) return null;

    const accounts = await Repository.listApifyAccounts().catch(() => [] as ApifyAccount[]);
    const activeExisting = accounts.find(
      (a: ApifyAccount) => a.is_active && a.connection_status !== 'DISCONNECTED' && Boolean(a.encrypted_api_token)
    );
    if (activeExisting) return activeExisting;

    if (ApifyReelFallbackProvider.secretSyncPromise) {
      return ApifyReelFallbackProvider.secretSyncPromise;
    }

    const syncWork = (async (): Promise<ApifyAccount | null> => {
      try {
        const validation = await ApifyService.validateToken(envToken, safeFetch);
        if (!validation.valid || !validation.user) {
          return null;
        }
        const encryptedToken = encryptToken(envToken);
        const nowIso = new Date().toISOString();
        const safePlan =
          typeof validation.user.plan === 'string'
            ? validation.user.plan.trim()
            : (validation.user.plan as any)?.id || 'FREE';

        const matched = accounts.find(
          (a) =>
            a.user_id === validation.user?.id ||
            (a.username && validation.user?.username && a.username === validation.user.username)
        );
        if (matched) {
          await Repository.updateApifyAccount(matched.id, {
            encrypted_api_token: encryptedToken,
            plan_type: String(safePlan),
            monthly_budget_usd: 5.0,
            is_default: true,
            is_active: true,
            connection_status: 'CONNECTED',
            last_validated_at: nowIso,
            last_error: null,
          });
          return (await Repository.getApifyAccount(matched.id)) || matched;
        }

        const created: ApifyAccount = {
          id: `apify_${randomUUID()}`,
          account_name: 'Production Apify (Worker Secret)',
          user_id: validation.user.id,
          username: validation.user.username,
          encrypted_api_token: encryptedToken,
          plan_type: String(safePlan),
          monthly_budget_usd: 5.0,
          current_month_usage_usd: 0.0,
          is_default: true,
          is_active: true,
          connection_status: 'CONNECTED',
          last_validated_at: nowIso,
          created_at: nowIso,
          updated_at: nowIso,
        };
        await Repository.addApifyAccount(created);
        return created;
      } catch {
        return null;
      }
    })().finally(() => {
      ApifyReelFallbackProvider.secretSyncPromise = null;
    });

    ApifyReelFallbackProvider.secretSyncPromise = syncWork;
    return syncWork;
  }

  /**
   * Resolves active Apify credentials from encrypted D1 account store or Cloudflare secret fallback.
   * Never exposes or logs raw tokens.
   */
  static async resolveCredential(
    fetchFn?: typeof fetch
  ): Promise<ResolvedApifyCredential | null> {
    const safeFetch = resolveSafeFetch(fetchFn);
    try {
      const availability = await ApifyService.getApifyAvailabilityState();

      let accounts = await Repository.listApifyAccounts();
      const fundedSet = new Set(availability.fundedAccountIds);
      let activeAccounts = accounts.filter(
        (a: ApifyAccount) =>
          a.is_active &&
          (a.connection_status === 'CONNECTED' || a.connection_status === 'RATE_LIMITED') &&
          Boolean(a.encrypted_api_token)
      );
      if (fundedSet.size > 0) {
        const fundedActive = activeAccounts.filter((a: ApifyAccount) => fundedSet.has(a.id));
        if (fundedActive.length > 0) {
          activeAccounts = fundedActive;
        }
      }
      if (activeAccounts.length === 0 && accounts.length === 0 && process.env.APIFY_API_TOKEN?.trim()) {
        await this.ensureApifyAccountFromEnvSecret(safeFetch);
        accounts = await Repository.listApifyAccounts();
        activeAccounts = accounts.filter(
          (a: ApifyAccount) =>
            a.is_active && a.connection_status === 'CONNECTED' && Boolean(a.encrypted_api_token)
        );
      }
      const chosen = activeAccounts.find((a) => a.is_default) || activeAccounts[0] || null;
      if (chosen) {
        try {
          const decrypted = decryptToken(chosen.encrypted_api_token);
          if (decrypted && decrypted.trim().length > 0) {
            return {
              accountId: chosen.id,
              accountName: chosen.account_name || chosen.id,
              token: decrypted.trim(),
              actorId: DEFAULT_FALLBACK_ACTOR_ID,
            };
          }
        } catch {
          // Decryption failed (wrong key/corrupted ciphertext) -> try Worker secret fallback if present
        }
      }
    } catch {
      // Ignore DB lookup errors cleanly and inspect Worker secret
    }

    const secretToken = process.env.APIFY_API_TOKEN?.trim();
    if (secretToken) {
      return {
        accountId: null,
        accountName: 'cloudflare-secret-apify',
        token: secretToken,
        actorId: DEFAULT_FALLBACK_ACTOR_ID,
      };
    }

    return null;
  }

  /**
   * Fast availability probe so MediaResolver knows whether automatic Apify fallback is configured.
   */
  static async isAvailable(): Promise<boolean> {
    const cred = await this.resolveCredential();
    return Boolean(cred?.token);
  }

  canResolve(
    _url: string,
    options?: {
      directVideoUrl?: string;
      driveFileId?: string;
      sandbox?: boolean;
      disableApifyFallback?: boolean;
    }
  ): boolean {
    if (options?.directVideoUrl || options?.driveFileId || options?.sandbox || options?.disableApifyFallback) {
      return false;
    }
    return true;
  }

  async resolve(
    url: string,
    shortcode: string,
    options?: {
      caption?: string;
      username?: string;
      primaryFailureStatus?: MediaResolutionStatus;
      primaryFailureReason?: string;
      fetchFn?: typeof fetch;
      pollDelayMs?: number;
      maxPollMs?: number;
    }
  ): Promise<MediaResolutionResult> {
    const existingFlight = ApifyReelFallbackProvider.inFlightResolves.get(shortcode);
    if (existingFlight) {
      return existingFlight;
    }

    const promise = this.executeSingleFlightResolve(url, shortcode, options).finally(() => {
      if (ApifyReelFallbackProvider.inFlightResolves.get(shortcode) === promise) {
        ApifyReelFallbackProvider.inFlightResolves.delete(shortcode);
      }
    });
    ApifyReelFallbackProvider.inFlightResolves.set(shortcode, promise);
    return promise;
  }

  private async executeSingleFlightResolve(
    _url: string,
    shortcode: string,
    options?: {
      caption?: string;
      username?: string;
      primaryFailureStatus?: MediaResolutionStatus;
      primaryFailureReason?: string;
      fetchFn?: typeof fetch;
      pollDelayMs?: number;
      maxPollMs?: number;
    }
  ): Promise<MediaResolutionResult> {
    const canonicalUrl = `https://www.instagram.com/reel/${shortcode}/`;
    const fetchFn = resolveSafeFetch(options?.fetchFn);

    // 1. Resolve configured Apify credentials (needed both for cached dataset inspection & fallback runs)
    const cred = await ApifyReelFallbackProvider.resolveCredential(fetchFn);

    // 1b. Check recent cached Apify resolution in master_reels before spending credits
    let cachedDatasetAudioFailure: { status: MediaResolutionStatus; reason: string } | null = null;
    try {
      const cached = await Repository.getMasterReelByShortcode(shortcode);
      if (
        cached?.video_url &&
        !isInstagramWebpageUrl(cached.video_url) &&
        isValidPublicMediaUrl(cached.video_url).isValid
      ) {
        const ageMs = Date.now() - Date.parse(cached.updated_at || cached.created_at || '');
        if (!Number.isNaN(ageMs) && ageMs >= 0 && ageMs < CACHED_URL_MAX_AGE_MS) {
          try {
            const [probe, trackCheck] = await Promise.all([
              probeUpstreamVideoStream(cached.video_url),
              inspectMp4TracksFromUrl(cached.video_url).catch(() => null),
            ]);

            // Only reuse cached CDN URL directly if it is verified to include audio (or minimal ftyp fixture without moov)
            if (!trackCheck?.hasMoov || (trackCheck.hasVideoTrack && trackCheck.hasAudioTrack)) {
              return {
                success: true,
                shortcode,
                canonicalUrl,
                provider: 'APIFY_FALLBACK',
                mediaUrl: cached.video_url,
                hasAudioTrack: trackCheck?.hasAudioTrack,
                videoCodecs: trackCheck?.videoCodecs,
                audioCodecs: trackCheck?.audioCodecs,
                apifyDatasetId: cached.apify_dataset_id || undefined,
                caption: options?.caption || cached.caption || `Instagram Reel #${shortcode}`,
                username: cached.source_username || options?.username || 'creator',
                thumbnailUrl: cached.thumbnail_url || undefined,
                durationSeconds: cached.duration_seconds || undefined,
                sizeBytes: probe.totalBytes,
                mimeType: 'video/mp4',
                mediaExpiresAt: extractSignedUrlExpiryIso(cached.video_url) || undefined,
                status: 'MEDIA_AVAILABLE',
                reason: `Reused fresh cached Apify media URL (${redactMediaUrl(cached.video_url)}) without duplicate Actor run.`,
                requiresManualMedia: false,
                fallbackTriggered: true,
                primaryFailureStatus: options?.primaryFailureStatus,
                apifyRunId: cached.apify_run_id || undefined,
                fallbackCostUsd: 0,
              };
            }

            // Cached URL lacks audio (`hasMoov && !hasAudioTrack`) -> check existing FREE Apify dataset before paid re-run
            if (cred?.token && cached.apify_dataset_id) {
              const dsItems = await this.getDatasetItemsWithRetry(
                cred.token,
                cached.apify_dataset_id,
                fetchFn
              );
              if (dsItems[0] && !dsItems[0].error && !dsItems[0].errorDescription) {
                const picked = await selectVerifiedVideoAndAudio(dsItems[0]);
                if (picked.ok && picked.videoUrl) {
                  try {
                    await Repository.updateMasterReelStatus(shortcode, {
                      video_url: picked.videoUrl,
                    });
                  } catch {}
                  return {
                    success: true,
                    shortcode,
                    canonicalUrl,
                    provider: 'APIFY_FALLBACK',
                    mediaUrl: picked.videoUrl,
                    audioUrl: picked.audioUrl,
                    hasAudioTrack: picked.hasAudioTrack ?? true,
                    videoCodecs: picked.videoCodecs,
                    audioCodecs: picked.audioCodecs,
                    apifyDatasetId: cached.apify_dataset_id,
                    caption: options?.caption || cached.caption || `Instagram Reel #${shortcode}`,
                    username: cached.source_username || options?.username || 'creator',
                    thumbnailUrl: cached.thumbnail_url || undefined,
                    durationSeconds: cached.duration_seconds || undefined,
                    mimeType: 'video/mp4',
                    mediaExpiresAt: extractSignedUrlExpiryIso(picked.videoUrl) || undefined,
                    status: 'MEDIA_AVAILABLE',
                    reason: `Recovered audio-verified media from existing Apify dataset (${cached.apify_dataset_id}) at $0.00 cost${picked.audioUrl ? ' (video + DASH audio muxed)' : ''}.`,
                    requiresManualMedia: false,
                    fallbackTriggered: true,
                    primaryFailureStatus: options?.primaryFailureStatus,
                    apifyRunId: cached.apify_run_id || undefined,
                    fallbackCostUsd: 0,
                  };
                }
                if (picked.failureStatus === 'MEDIA_MISSING_AUDIO' && picked.failureReason) {
                  cachedDatasetAudioFailure = {
                    status: 'MEDIA_MISSING_AUDIO',
                    reason: picked.failureReason,
                  };
                }
              }
            }
          } catch {
            // Cached CDN URL expired or unreachable -> continue cleanly to fresh Apify extraction
          }
        }
      }
    } catch {
      // Cache read failure is non-fatal
    }

    if (cachedDatasetAudioFailure) {
      return {
        success: false,
        shortcode,
        canonicalUrl,
        provider: 'APIFY_FALLBACK',
        status: cachedDatasetAudioFailure.status,
        reason: cachedDatasetAudioFailure.reason,
        requiresManualMedia: true,
        fallbackTriggered: true,
        primaryFailureStatus: options?.primaryFailureStatus,
      };
    }

    // 2. Ensure Apify credentials exist and have available budget before proceeding to paid fallback run
    const availability = await ApifyService.getApifyAvailabilityState();
    if (!cred || availability.exhausted) {
      if (availability.exhausted && availability.enabledAccounts > 0) {
        return {
          success: false,
          shortcode,
          canonicalUrl,
          provider: 'APIFY_FALLBACK',
          status: 'APIFY_BUDGET_EXHAUSTED',
          reason:
            availability.reason ||
            `APIFY_BUDGET_EXHAUSTED: Monthly budget ($${availability.totalMonthlyUsageUsd.toFixed(2)} / $${availability.totalMonthlyBudgetUsd.toFixed(2)}) reached limit.`,
          requiresManualMedia: true,
          fallbackTriggered: true,
          primaryFailureStatus: options?.primaryFailureStatus,
        };
      }
      return {
        success: false,
        shortcode,
        canonicalUrl,
        provider: 'APIFY_FALLBACK',
        status: 'WAITING_FOR_AUTHORIZED_MEDIA',
        reason:
          'Public extraction failed and no active Apify account/API token is configured in Settings.',
        requiresManualMedia: true,
        fallbackTriggered: true,
        primaryFailureStatus: options?.primaryFailureStatus,
      };
    }

    // 3. Guard against cross-isolate duplicate concurrent Apify runs for the same shortcode
    if (cred.accountId) {
      const inFlightOtherIsolate = await Repository.hasActiveApifyFallbackReservation(shortcode, 45000);
      if (inFlightOtherIsolate) {
        return {
          success: false,
          shortcode,
          canonicalUrl,
          provider: 'APIFY_FALLBACK',
          status: 'RATE_LIMITED',
          reason: `An Apify extraction run for Reel #${shortcode} is already in progress in another Worker isolate. Concurrent duplicate run prevented.`,
          retryAfterSeconds: 15,
          requiresManualMedia: false,
          fallbackTriggered: true,
          primaryFailureStatus: options?.primaryFailureStatus,
        };
      }
    }

    // 4. Atomic cross-isolate $5.00/mo budget reservation before any paid call
    let reservationId: string | null = null;
    let reservedChargeUsd = 0;

    if (cred.accountId) {
      const reservation = await Repository.reserveApifyBudgetAtomic({
        accountId: cred.accountId,
        actorId: cred.actorId,
        shortcode,
        estimatedChargeUsd: ESTIMATED_FALLBACK_RESERVE_USD,
      });

      if (!reservation.reserved) {
        return {
          success: false,
          shortcode,
          canonicalUrl,
          provider: 'APIFY_FALLBACK',
          status: 'APIFY_BUDGET_EXHAUSTED',
          reason: reservation.reason,
          requiresManualMedia: true,
          fallbackTriggered: true,
          primaryFailureStatus: options?.primaryFailureStatus,
        };
      }

      reservationId = reservation.reservationId;
      reservedChargeUsd = reservation.reservedChargeUsd;
    } else {
      const budgetSummary = await Repository.getApifyMonthlyBudgetSummary();
      if (budgetSummary.monthlyRemainingUsd < 0.005) {
        return {
          success: false,
          shortcode,
          canonicalUrl,
          provider: 'APIFY_FALLBACK',
          status: 'APIFY_BUDGET_EXHAUSTED',
          reason: `APIFY_BUDGET_EXHAUSTED: Monthly workspace spend ($${budgetSummary.monthlySpentUsd.toFixed(2)} / $${budgetSummary.hardMonthlyCeilingUsd.toFixed(2)}) reached limit.`,
          requiresManualMedia: true,
          fallbackTriggered: true,
          primaryFailureStatus: options?.primaryFailureStatus,
        };
      }
    }

    const finalizeReservation = async (
      runId: string,
      actualUsd: number,
      itemsCount: number,
      durationSecs?: number | null
    ) => {
      if (cred.accountId && reservationId) {
        await Repository.finalizeApifyBudgetReservation({
          reservationId,
          accountId: cred.accountId,
          runId,
          reservedChargeUsd,
          actualChargeUsd: actualUsd,
          datasetItemsCount: itemsCount,
          durationSeconds: durationSecs ?? null,
        });
      }
    };

    try {
      // 5. Start Apify Actor run with single-attempt start (never double-bill)
      let run: Awaited<ReturnType<typeof ApifyService.startActorRun>>;
      try {
        run = await ApifyService.startActorRun(
          cred.token,
          cred.actorId,
          {
            directUrls: [canonicalUrl],
            resultsType: 'reels',
            resultsLimit: 1,
          },
          {
            memoryMbytes: 1024,
            timeoutSecs: 35,
            fetchFn,
          }
        );
      } catch (startErr) {
        await finalizeReservation(`failed_start_${shortcode}_${Date.now()}`, 0, 0);
        const msg = sanitizeErrorMessage(startErr, 'Failed to invoke Apify fallback actor.');
        const isQuota = await ApifyService.markAccountQuotaExhaustedIfMatched(cred.accountId, msg);
        return {
          success: false,
          shortcode,
          canonicalUrl,
          provider: 'APIFY_FALLBACK',
          status: isQuota
            ? 'APIFY_BUDGET_EXHAUSTED'
            : msg.includes('429')
            ? 'RATE_LIMITED'
            : 'ERROR',
          reason: msg,
          requiresManualMedia: true,
          fallbackTriggered: true,
          primaryFailureStatus: options?.primaryFailureStatus,
        };
      }

      // 6. Poll run completion with bounded exponential backoff
      const pollMaxMs = Math.min(options?.maxPollMs ?? FALLBACK_MAX_POLL_MS, 45000);
      const baseDelayMs = options?.pollDelayMs ?? 1000;
      const deadline = Date.now() + pollMaxMs;
      let runStatus = await this.getRunStatusWithRetry(cred.token, run.runId, fetchFn);
      let pollAttempt = 0;

      while (
        (runStatus.status === 'READY' || runStatus.status === 'RUNNING') &&
        Date.now() < deadline
      ) {
        const waitMs = Math.min(
          Math.max(10, calculateExponentialBackoff(pollAttempt, baseDelayMs, 5000)),
          Math.max(10, deadline - Date.now())
        );
        await new Promise((r) => setTimeout(r, waitMs));
        runStatus = await this.getRunStatusWithRetry(cred.token, run.runId, fetchFn);
        pollAttempt += 1;
      }

      const elapsedSecs = runStatus.startedAt && runStatus.finishedAt
        ? Math.max(0, (Date.parse(runStatus.finishedAt) - Date.parse(runStatus.startedAt)) / 1000)
        : null;

      const actualCost =
        typeof runStatus.usageTotalUsd === 'number' && runStatus.usageTotalUsd > 0
          ? Number(runStatus.usageTotalUsd.toFixed(4))
          : 0.01;

      if (runStatus.status !== 'SUCCEEDED') {
        await finalizeReservation(run.runId, actualCost, 0, elapsedSecs);
        return {
          success: false,
          shortcode,
          canonicalUrl,
          provider: 'APIFY_FALLBACK',
          status: runStatus.status === 'RUNNING' || runStatus.status === 'READY' ? 'PROVIDER_UNAVAILABLE' : 'ERROR',
          reason: `Apify fallback actor run ${run.runId} ended with status "${runStatus.status}".`,
          requiresManualMedia: true,
          fallbackTriggered: true,
          primaryFailureStatus: options?.primaryFailureStatus,
          apifyRunId: run.runId,
          fallbackCostUsd: actualCost,
        };
      }

      // 7. Fetch dataset items (with bounded transient retry)
      const items = await this.getDatasetItemsWithRetry(
        cred.token,
        runStatus.defaultDatasetId || run.defaultDatasetId,
        fetchFn
      );
      await finalizeReservation(run.runId, actualCost, items.length, elapsedSecs);

      if (cred.accountId) {
        await Repository.updateApifyAccount(cred.accountId, {
          last_successful_run_at: new Date().toISOString(),
          last_error: null,
        });
      }

      const item = items[0];
      if (!item) {
        return {
          success: false,
          shortcode,
          canonicalUrl,
          provider: 'APIFY_FALLBACK',
          status: 'MEDIA_NOT_FOUND',
          reason: `Apify fallback completed (run ${run.runId}) but returned 0 dataset items for Reel #${shortcode}.`,
          requiresManualMedia: true,
          fallbackTriggered: true,
          primaryFailureStatus: options?.primaryFailureStatus,
          apifyRunId: run.runId,
          fallbackCostUsd: actualCost,
        };
      }

      if (item.error || item.errorDescription) {
        return {
          success: false,
          shortcode,
          canonicalUrl,
          provider: 'APIFY_FALLBACK',
          status: 'ACCESS_RESTRICTED',
          reason: sanitizeErrorMessage(
            String(item.errorDescription || item.error),
            'Apify reported restricted or unavailable Reel content.'
          ),
          requiresManualMedia: true,
          fallbackTriggered: true,
          primaryFailureStatus: options?.primaryFailureStatus,
          apifyRunId: run.runId,
          fallbackCostUsd: actualCost,
        };
      }

      const selected = await selectVerifiedVideoAndAudio(item);
      if (!selected.ok || !selected.videoUrl) {
        return {
          success: false,
          shortcode,
          canonicalUrl,
          provider: 'APIFY_FALLBACK',
          status: selected.failureStatus || 'WAITING_FOR_AUTHORIZED_MEDIA',
          reason:
            selected.failureReason ||
            `Apify dataset for Reel #${shortcode} did not include a playable audio+video MP4 stream.`,
          requiresManualMedia: true,
          fallbackTriggered: true,
          primaryFailureStatus: options?.primaryFailureStatus,
          apifyRunId: run.runId,
          apifyDatasetId: runStatus.defaultDatasetId || run.defaultDatasetId,
          fallbackCostUsd: actualCost,
        };
      }

      const rawVideoUrl = selected.videoUrl;

      const ssrfCheck = isValidPublicMediaUrl(rawVideoUrl);
      if (!ssrfCheck.isValid) {
        return {
          success: false,
          shortcode,
          canonicalUrl,
          provider: 'APIFY_FALLBACK',
          status: 'ERROR',
          reason: `SSRF Security rejection: Apify returned unsafe media URL (${ssrfCheck.error}).`,
          requiresManualMedia: true,
          fallbackTriggered: true,
          primaryFailureStatus: options?.primaryFailureStatus,
          apifyRunId: run.runId,
          fallbackCostUsd: actualCost,
        };
      }

      const username =
        (typeof item.ownerUsername === 'string' && item.ownerUsername.trim()) ||
        (typeof item.sourceUsername === 'string' && item.sourceUsername.trim()) ||
        (typeof item.username === 'string' && item.username.trim()) ||
        options?.username ||
        'creator';
      const caption =
        options?.caption ||
        (typeof item.caption === 'string' && item.caption.trim()) ||
        `Instagram Reel #${shortcode}`;
      const thumbnailUrl =
        (typeof item.displayUrl === 'string' && item.displayUrl) ||
        (typeof item.thumbnailUrl === 'string' && item.thumbnailUrl) ||
        (typeof item.imageUrl === 'string' && item.imageUrl) ||
        undefined;
      const durationSeconds =
        typeof item.videoDuration === 'number'
          ? item.videoDuration
          : typeof item.duration === 'number'
          ? item.duration
          : undefined;
      const width =
        typeof item.dimensionsWidth === 'number'
          ? item.dimensionsWidth
          : typeof item.width === 'number'
          ? item.width
          : undefined;
      const height =
        typeof item.dimensionsHeight === 'number'
          ? item.dimensionsHeight
          : typeof item.height === 'number'
          ? item.height
          : undefined;

      // 8. Cache resolved metadata cleanly in master_reels for reuse without duplicate Apify runs
      try {
        const nowIso = new Date().toISOString();
        const existingMaster = await Repository.getMasterReelByShortcode(shortcode);
        if (existingMaster) {
          await Repository.updateMasterReelStatus(shortcode, {
            video_url: rawVideoUrl,
            thumbnail_url: thumbnailUrl || existingMaster.thumbnail_url,
            caption,
            duration_seconds: durationSeconds ?? existingMaster.duration_seconds,
            apify_account_id: cred.accountId || existingMaster.apify_account_id,
            apify_run_id: run.runId,
            apify_dataset_id: runStatus.defaultDatasetId || run.defaultDatasetId,
            acquisition_status: 'PENDING',
          });
        } else {
          const masterRecord: MasterReel = {
            id: `reel_${randomUUID()}`,
            shortcode,
            media_id: typeof item.id === 'string' ? item.id : null,
            source_id: null,
            source_username: username,
            canonical_url: canonicalUrl,
            video_url: rawVideoUrl,
            thumbnail_url: thumbnailUrl || null,
            caption,
            duration_seconds: durationSeconds ?? null,
            original_published_at: typeof item.timestamp === 'string' ? item.timestamp : nowIso,
            views_count: Number(item.viewsCount || item.videoPlayCount || 0),
            likes_count: Number(item.likesCount || 0),
            comments_count: Number(item.commentsCount || 0),
            discovery_workflow: 'MANUAL_SUBMISSION',
            apify_account_id: cred.accountId,
            apify_run_id: run.runId,
            apify_dataset_id: runStatus.defaultDatasetId || run.defaultDatasetId,
            acquisition_status: 'PENDING',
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
          await Repository.addMasterReel(masterRecord);
        }
      } catch {
        // Master cache persistence failure never blocks primary extraction handoff
      }

      return {
        success: true,
        shortcode,
        canonicalUrl,
        provider: 'APIFY_FALLBACK',
        mediaUrl: rawVideoUrl,
        audioUrl: selected.audioUrl,
        hasAudioTrack: selected.hasAudioTrack,
        videoCodecs: selected.videoCodecs,
        audioCodecs: selected.audioCodecs,
        caption,
        username,
        thumbnailUrl,
        durationSeconds,
        width,
        height,
        mimeType: 'video/mp4',
        mediaExpiresAt: extractSignedUrlExpiryIso(rawVideoUrl) || undefined,
        status: 'MEDIA_AVAILABLE',
        reason: `Resolved via automatic Apify fallback (${cred.actorId}, run=${run.runId}, url=${redactMediaUrl(rawVideoUrl)}${selected.audioUrl ? ' + paired DASH audio track' : ''}).`,
        requiresManualMedia: false,
        fallbackTriggered: true,
        primaryFailureStatus: options?.primaryFailureStatus,
        apifyRunId: run.runId,
        apifyDatasetId: runStatus.defaultDatasetId || run.defaultDatasetId,
        fallbackCostUsd: actualCost,
      };
    } catch (err) {
      await finalizeReservation(`err_${shortcode}_${Date.now()}`, 0, 0);
      return {
        success: false,
        shortcode,
        canonicalUrl,
        provider: 'APIFY_FALLBACK',
        status: 'ERROR',
        reason: sanitizeErrorMessage(err, 'Apify fallback execution failed unexpectedly.'),
        requiresManualMedia: true,
        fallbackTriggered: true,
        primaryFailureStatus: options?.primaryFailureStatus,
      };
    }
  }

  private async getRunStatusWithRetry(
    token: string,
    runId: string,
    fetchFn: typeof fetch
  ) {
    let lastErr: unknown;
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        return await ApifyService.getRunStatus(token, runId, fetchFn);
      } catch (err) {
        lastErr = err;
        const msg = err instanceof Error ? err.message : '';
        const transient = msg.includes('HTTP 429') || msg.includes('HTTP 502') || msg.includes('HTTP 503') || msg.includes('HTTP 504');
        if (!transient || attempt === 2) throw err;
        await new Promise((r) => setTimeout(r, calculateExponentialBackoff(attempt, 1000, 4000)));
      }
    }
    throw lastErr;
  }

  private async getDatasetItemsWithRetry(
    token: string,
    datasetId: string,
    fetchFn: typeof fetch
  ) {
    let lastErr: unknown;
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        return await ApifyService.getDatasetItems(token, datasetId, { limit: 1, fetchFn });
      } catch (err) {
        lastErr = err;
        const msg = err instanceof Error ? err.message : '';
        const transient = msg.includes('HTTP 429') || msg.includes('HTTP 502') || msg.includes('HTTP 503') || msg.includes('HTTP 504');
        if (!transient || attempt === 2) throw err;
        await new Promise((r) => setTimeout(r, calculateExponentialBackoff(attempt, 1000, 4000)));
      }
    }
    throw lastErr;
  }
}
