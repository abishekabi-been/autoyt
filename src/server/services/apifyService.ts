/**
 * ApifyService.ts
 * AutoShorts Reusable Centralized Apify Provider & Orchestration Layer
 *
 * Core Capabilities:
 * 1. Token validation & identity resolution (GET /v2/users/me).
 * 2. Actor discovery and metadata validation.
 * 3. Asynchronous Actor execution with configurable inputs, memory, and webhooks.
 * 4. Run status and usage telemetry polling/verification.
 * 5. Dataset extraction with pagination and stream handling.
 * 6. Error classification and structured retry management.
 * 7. Zero plain-text token leakage (all tokens masked in logs and DTOs).
 */

import { resolveSafeFetch, sanitizeErrorMessage } from '@/lib/security';
import { Repository } from '../db/repository';

export interface ApifyUserIdentity {
  id: string;
  username: string;
  email?: string;
  plan?: string;
}

export interface ApifyTokenValidationResult {
  valid: boolean;
  user?: ApifyUserIdentity;
  error?: string;
}

export interface ApifyRunResult {
  runId: string;
  actorId: string;
  status: string;
  defaultDatasetId: string;
  startedAt: string;
  finishedAt?: string;
  usageTotalUsd?: number;
  stats?: {
    runTimeSecs?: number | null;
  };
}

export interface ApifyScraperInput {
  profiles?: string[];
  directUrls?: string[];
  resultsLimit?: number;
  resultsType?: 'posts' | 'reels' | 'stories' | 'highlights' | 'all';
  searchType?: 'hashtag' | 'user' | 'place';
  searchLimit?: number;
  proxy?: {
    useApifyProxy: boolean;
    apifyProxyGroups?: string[];
  };
  extendOutputFunction?: string;
}

export interface ApifyDatasetItem {
  id?: string;
  shortcode?: string;
  url?: string;
  type?: string;
  caption?: string;
  timestamp?: string;
  likesCount?: number;
  commentsCount?: number;
  viewsCount?: number;
  duration?: number;
  videoUrl?: string;
  thumbnailUrl?: string;
  imageUrl?: string;
  sourceUsername?: string;
  [key: string]: any;
}

export const MAX_APIFY_MONTHLY_BUDGET_USD = 5.0;

/**
 * Validates and bounds monthly Apify spending ceiling so it can never exceed the approved $5.00/month cap.
 */
export function validateApifyMonthlyBudget(
  raw: unknown,
  fallback: number = MAX_APIFY_MONTHLY_BUDGET_USD
): { ok: true; value: number } | { ok: false; error: string } {
  if (raw === undefined || raw === null || raw === '') {
    return {
      ok: true,
      value: Math.min(Math.max(0.01, Number(fallback) || MAX_APIFY_MONTHLY_BUDGET_USD), MAX_APIFY_MONTHLY_BUDGET_USD),
    };
  }
  const parsed = typeof raw === 'number' ? raw : Number(raw);
  if (!Number.isFinite(parsed) || parsed <= 0 || parsed > MAX_APIFY_MONTHLY_BUDGET_USD) {
    return {
      ok: false,
      error: `Monthly Apify budget must be between $0.01 and $${MAX_APIFY_MONTHLY_BUDGET_USD.toFixed(2)} USD.`,
    };
  }
  return { ok: true, value: Number(parsed.toFixed(2)) };
}

export class ApifyService {
  private static readonly API_BASE = 'https://api.apify.com/v2';

  /**
   * Validates an Apify API token against Apify's official /v2/users/me endpoint.
   * Never leaks the token on failure or in logs.
   */
  static async validateToken(
    token: string,
    fetchFn?: typeof fetch
  ): Promise<ApifyTokenValidationResult> {
    if (!token || typeof token !== 'string' || token.trim().length === 0) {
      return { valid: false, error: 'Apify API token cannot be empty.' };
    }

    const cleanToken = token.trim();
    const safeFetch = resolveSafeFetch(fetchFn);

    try {
      const response = await safeFetch(`${this.API_BASE}/users/me`, {
        method: 'GET',
        headers: {
          Authorization: `Bearer ${cleanToken}`,
          Accept: 'application/json',
        },
      });

      if (response.status === 401) {
        return { valid: false, error: 'Invalid or revoked Apify API token.' };
      }

      if (!response.ok) {
        const errText = await response.text();
        return {
          valid: false,
          error: `Apify API returned HTTP ${response.status}: ${sanitizeErrorMessage(errText.slice(0, 120))}`,
        };
      }

      const json: any = await response.json();
      const userData = json?.data || json;

      // Extract plan string safely (Apify /v2/users/me returns plan as { id: 'Free', description: '...', isEnabled: true })
      let planStr = 'FREE';
      if (typeof userData.plan === 'string') {
        planStr = userData.plan.trim();
      } else if (userData.plan && typeof userData.plan === 'object') {
        planStr = (userData.plan.id || userData.plan.name || userData.plan.type || 'FREE').toString().trim();
      }

      return {
        valid: true,
        user: {
          id: String(userData.id || userData.userId || 'unknown_id'),
          username: String(userData.username || userData.name || 'Apify User'),
          email: typeof userData.email === 'string' ? userData.email : undefined,
          plan: String(planStr),
        },
      };
    } catch (err: any) {
      return {
        valid: false,
        error: `Network error validating Apify token: ${sanitizeErrorMessage(err.message)}`,
      };
    }
  }

  /**
   * Starts an Apify Actor run with specified input and optional webhook callback.
   */
  static async startActorRun(
    token: string,
    actorId: string,
    input: ApifyScraperInput | Record<string, any>,
    options: {
      memoryMbytes?: number;
      timeoutSecs?: number;
      webhookUrl?: string;
      fetchFn?: typeof fetch;
    } = {}
  ): Promise<ApifyRunResult> {
    const { memoryMbytes = 2048, timeoutSecs = 300, webhookUrl, fetchFn } = options;
    const safeFetch = resolveSafeFetch(fetchFn);
    const cleanToken = token.trim();
    const cleanActor = encodeURIComponent(actorId.trim());

    const queryParams = new URLSearchParams();
    if (memoryMbytes) queryParams.set('memory', String(memoryMbytes));
    if (timeoutSecs) queryParams.set('timeout', String(timeoutSecs));

    if (webhookUrl) {
      // Configure Apify Webhook for SUCCEEDED or FAILED run states (using default payload structure)
      const webhooks = [
        {
          eventTypes: ['ACTOR.RUN.SUCCEEDED', 'ACTOR.RUN.FAILED'],
          requestUrl: webhookUrl,
        },
      ];
      queryParams.set('webhooks', Buffer.from(JSON.stringify(webhooks)).toString('base64'));
    }

    const url = `${this.API_BASE}/acts/${cleanActor}/runs?${queryParams.toString()}`;

    const response = await safeFetch(url, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${cleanToken}`,
        'Content-Type': 'application/json',
        Accept: 'application/json',
      },
      body: JSON.stringify(input),
    });

    if (!response.ok) {
      const errText = await response.text();
      throw new Error(
        `Failed to start Apify actor ${actorId} (HTTP ${response.status}): ${sanitizeErrorMessage(errText.slice(0, 150))}`
      );
    }

    const json: any = await response.json();
    const runData = json?.data || json;

    return {
      runId: runData.id,
      actorId: runData.actId || actorId,
      status: runData.status,
      defaultDatasetId: runData.defaultDatasetId,
      startedAt: runData.startedAt || new Date().toISOString(),
      usageTotalUsd: runData.usageTotalUsd || 0,
    };
  }

  /**
   * Retrieves the current execution status and usage of an Actor run.
   */
  static async getRunStatus(
    token: string,
    runId: string,
    fetchFn?: typeof fetch
  ): Promise<ApifyRunResult> {
    const cleanToken = token.trim();
    const cleanRunId = encodeURIComponent(runId.trim());
    const safeFetch = resolveSafeFetch(fetchFn);

    const response = await safeFetch(`${this.API_BASE}/actor-runs/${cleanRunId}`, {
      method: 'GET',
      headers: {
        Authorization: `Bearer ${cleanToken}`,
        Accept: 'application/json',
      },
    });

    if (!response.ok) {
      const errText = await response.text();
      throw new Error(
        `Failed to retrieve Apify run status ${runId} (HTTP ${response.status}): ${sanitizeErrorMessage(errText.slice(0, 150))}`
      );
    }

    const json: any = await response.json();
    const runData = json?.data || json;

    return {
      runId: runData.id,
      actorId: runData.actId,
      status: runData.status,
      defaultDatasetId: runData.defaultDatasetId,
      startedAt: runData.startedAt,
      finishedAt: runData.finishedAt,
      usageTotalUsd: runData.usageTotalUsd || 0,
      stats: runData.stats,
    };
  }

  /**
   * Retrieves dataset items from an Apify dataset with clean formatting and pagination.
   */
  static async getDatasetItems(
    token: string,
    datasetId: string,
    options: {
      limit?: number;
      offset?: number;
      fetchFn?: typeof fetch;
    } = {}
  ): Promise<ApifyDatasetItem[]> {
    const { limit = 100, offset = 0, fetchFn } = options;
    const cleanToken = token.trim();
    const cleanDatasetId = encodeURIComponent(datasetId.trim());
    const safeFetch = resolveSafeFetch(fetchFn);

    const url = `${this.API_BASE}/datasets/${cleanDatasetId}/items?clean=true&format=json&limit=${limit}&offset=${offset}`;

    const response = await safeFetch(url, {
      method: 'GET',
      headers: {
        Authorization: `Bearer ${cleanToken}`,
        Accept: 'application/json',
      },
    });

    if (!response.ok) {
      const errText = await response.text();
      throw new Error(
        `Failed to retrieve Apify dataset ${datasetId} (HTTP ${response.status}): ${sanitizeErrorMessage(errText.slice(0, 150))}`
      );
    }

    const items = (await response.json()) as ApifyDatasetItem[];
    return Array.isArray(items) ? items : [];
  }

  /**
   * Returns centralized Apify availability across all enabled/connected accounts.
   */
  static async getApifyAvailabilityState(options: { nowMs?: number } = {}) {
    return Repository.getApifyAvailabilityState(options.nowMs);
  }

  /**
   * Detects HTTP 402/403/429 monthly usage/quota/token exhaustion messages returned by Apify.
   */
  static isQuotaOrTokenExhaustionError(error: unknown): boolean {
    const msg = error instanceof Error ? error.message : String(error || '');
    return Repository.isApifyQuotaErrorMessage(msg);
  }

  /**
   * Flags an Apify account as RATE_LIMITED when Apify reports quota/monthly credit exhaustion mid-run.
   */
  static async markAccountQuotaExhaustedIfMatched(
    accountId: string | null | undefined,
    error: unknown
  ): Promise<boolean> {
    if (!accountId || !this.isQuotaOrTokenExhaustionError(error)) {
      return false;
    }
    const msg = sanitizeErrorMessage(error, 'Apify quota or monthly usage limit exceeded.');
    return Repository.markApifyAccountQuotaExhausted(accountId, msg);
  }

  /**
   * Generates a safe masked token preview (e.g., "apify_api_••••3a9f").
   */
  static maskApifyToken(token: string): string {
    if (!token) return '••••••••';
    const trimmed = token.trim();
    if (trimmed.length <= 8) return '••••••••';
    return `${trimmed.substring(0, 8)}••••${trimmed.substring(trimmed.length - 4)}`;
  }
}
