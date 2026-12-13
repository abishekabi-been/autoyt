/**
 * tests/profile-apify-promotion.test.ts
 *
 * Offline regression suite verifying:
 * 1. Login-gated profile (@thedrizzleshow) with stale PUBLIC_IG_NATIVE error & paused Apify link
 *    is promoted cleanly to APIFY_MONITOR on `Check Now`, unpaused, cleared of login-wall error,
 *    and populates `Apify Discovered` + `ACCESSIBLE` status from Apify dataset ingestion.
 * 2. `toggleProfileMonitoring` (Pause/Resume) syncs `instagram_sources.is_monitoring_enabled`.
 * 3. Newly added login-gated profile auto-promotes to `APIFY_MONITOR` when funded Apify exists.
 * 4. Apify exhaustion surfaces real Apify/Drive Reserve status rather than regressing to PUBLIC_IG_NATIVE.
 */

import assert from 'node:assert';
import fs from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { NextRequest } from 'next/server';

import {
  CSRF_COOKIE_NAME,
  CSRF_HEADER_NAME,
  SESSION_COOKIE_NAME,
  createSessionToken,
} from '../src/lib/auth';
import { encryptToken } from '../src/lib/crypto';
import { createSqliteD1Adapter, setD1Database } from '../src/server/db/d1Client';
import { Repository } from '../src/server/db/repository';
import { NewReelMonitorService } from '../src/server/services/newReelMonitorService';
import { POST as checkProfilePost, GET as checkProfileGet } from '../src/app/api/profiles/[id]/check/route';
import { GET as listProfilesGet } from '../src/app/api/profiles/route';
import { ApifyAccount } from '../src/types';

function setupFreshDb() {
  const raw = new DatabaseSync(':memory:');
  const schema = fs.readFileSync(path.join(__dirname, '..', 'db', 'd1-schema.sql'), 'utf8');
  raw.exec(schema);
  const d1 = createSqliteD1Adapter(raw as any);
  Repository.resetDemo();
  setD1Database(d1);
  return { raw, d1 };
}

function makeAdminRequest(url: string, method: 'GET' | 'POST'): NextRequest {
  const { token, payload } = createSessionToken();
  const csrf = payload.csrf;
  return new NextRequest(url, {
    method,
    headers: {
      origin: 'https://autoshorts.example.com',
      cookie: `${SESSION_COOKIE_NAME}=${token}; ${CSRF_COOKIE_NAME}=${csrf}`,
      [CSRF_HEADER_NAME]: csrf,
    },
  });
}

async function seedFundedApifyAccount(usageUsd = 0.45, budgetUsd = 5.0): Promise<ApifyAccount> {
  const nowIso = new Date().toISOString();
  const acc: ApifyAccount = {
    id: 'apify_tfilm',
    account_name: 'tfilm-apify',
    encrypted_api_token: encryptToken('apify_api_test_token_promo'),
    plan_type: 'FREE',
    monthly_budget_usd: budgetUsd,
    current_month_usage_usd: usageUsd,
    is_default: true,
    is_active: true,
    connection_status: 'CONNECTED',
    created_at: nowIso,
    updated_at: nowIso,
  };
  await Repository.addApifyAccount(acc);
  return acc;
}

async function runTests() {
  process.env.ADMIN_ACCESS_KEY = 'test-admin-key-promo';
  process.env.ADMIN_SESSION_SECRET = 'test-admin-session-secret-promo-32';
  const originalFetch = globalThis.fetch;

  try {
    // =========================================================================
    // Test 1: Stuck @thedrizzleshow heals & discovers via Check Now (POST + GET poll)
    // =========================================================================
    console.log('[Test 1] Healing stuck login-walled profile via APIFY_MONITOR Check Now...');
    const { raw } = setupFreshDb();
    await seedFundedApifyAccount(0.45, 5.0);

    // Simulate exact broken D1 state observed for @thedrizzleshow
    const profId = 'prof-thedrizzleshow-broken';
    const srcId = 'source_thedrizzleshow_broken';
    const nowIso = new Date().toISOString();
    raw.prepare(`
      INSERT INTO monitored_profiles (
        id, profile_url, username, display_name, avatar_url,
        status, status_reason, account_privacy, provider_access_status,
        current_provider, last_provider_error, consecutive_failures, next_retry_at,
        linked_instagram_source_id, is_active_source, last_checked_at,
        last_attempted_check_at, last_successful_check_at, reels_detected_count,
        created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      profId,
      'https://www.instagram.com/thedrizzleshow/',
      'thedrizzleshow',
      '@thedrizzleshow',
      'https://example.com/avatar.jpg',
      'RESTRICTED',
      'Instagram redirected to login wall. Public unauthenticated access is gated by the platform.',
      'UNKNOWN',
      'LOGIN_GATED',
      'PUBLIC_IG_NATIVE',
      'Instagram redirected to login wall. Public unauthenticated access is gated by the platform.',
      3,
      '2026-12-13T14:00:00.000Z',
      srcId,
      1,
      nowIso,
      nowIso,
      nowIso,
      0,
      nowIso,
      nowIso
    );

    raw.prepare(`
      INSERT INTO instagram_sources (
        id, profile_url, username, display_name, assigned_apify_account_id,
        scraper_actor_id, monitoring_frequency_hours, max_batch_size,
        is_monitoring_enabled, is_backfill_enabled, total_reels_discovered,
        last_error, monitored_profile_id, account_privacy, provider_access_status,
        consecutive_failures, next_retry_at, created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      srcId,
      'https://www.instagram.com/thedrizzleshow/',
      'thedrizzleshow',
      '@thedrizzleshow',
      'apify_tfilm',
      'apify/instagram-scraper',
      12,
      50,
      0,
      0,
      0,
      'Instagram redirected to login wall. Public unauthenticated access is gated by the platform.',
      profId,
      'UNKNOWN',
      'APIFY_FALLBACK_ACTIVE',
      1,
      '2026-12-13T14:00:00.000Z',
      nowIso,
      nowIso
    );

    let igWebCalls = 0;
    let statusPollCalls = 0;
    globalThis.fetch = (async (input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('instagram.com')) {
        igWebCalls += 1;
        return new Response('', {
          status: 302,
          headers: { location: 'https://www.instagram.com/accounts/login/' },
        });
      }
      if (url.includes('/acts/') && url.includes('/runs')) {
        return new Response(
          JSON.stringify({ data: { id: 'run_drizzle_1', actId: 'apify/instagram-scraper', status: 'RUNNING', defaultDatasetId: 'ds_drizzle_1' } }),
          { status: 201, headers: { 'Content-Type': 'application/json' } }
        );
      }
      if (url.includes('/actor-runs/run_drizzle_1')) {
        statusPollCalls += 1;
        // First 2 polls inside POST return RUNNING; 3rd poll (GET /check?runId=...) returns SUCCEEDED
        const status = statusPollCalls >= 3 ? 'SUCCEEDED' : 'RUNNING';
        return new Response(
          JSON.stringify({ data: { id: 'run_drizzle_1', actId: 'apify/instagram-scraper', status, defaultDatasetId: 'ds_drizzle_1' } }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      if (url.includes('/datasets/ds_drizzle_1/items')) {
        return new Response(
          JSON.stringify([
            {
              id: 'item_1',
              shortCode: 'DrizzleReel1',
              shortcode: 'DrizzleReel1',
              url: 'https://www.instagram.com/reel/DrizzleReel1/',
              videoUrl: 'https://scontent.cdninstagram.com/v/t50.2886-16/drizzle1.mp4',
              caption: 'Why lightning heats air hotter than the sun surface',
              duration: 28,
              timestamp: '2026-12-13T06:00:00.000Z',
            },
            {
              id: 'item_2',
              shortCode: 'DrizzleReel2',
              shortcode: 'DrizzleReel2',
              url: 'https://www.instagram.com/reel/DrizzleReel2/',
              videoUrl: 'https://scontent.cdninstagram.com/v/t50.2886-16/drizzle2.mp4',
              caption: 'How deep sea pressure shapes glass spheres',
              duration: 34,
              timestamp: '2026-12-12T12:00:00.000Z',
            },
          ]),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    }) as typeof fetch;

    const outcome = await NewReelMonitorService.checkProfileWithApifyFallback(profId, {
      webhookBaseUrl: 'https://autoshorts.example.com',
      skipPollDelay: true,
      maxPollAttempts: 2,
    });
    assert.ok(outcome);
    assert.strictEqual(igWebCalls, 0, 'Already-linked APIFY_MONITOR profile must NEVER retry PUBLIC_IG_NATIVE');
    assert.strictEqual(outcome?.apifyTriggered, true, `Expected apifyTriggered=true, got error=${outcome?.error} reason=${outcome?.profile?.status_reason}`);
    assert.strictEqual(outcome?.apifyRunStatus, 'RUNNING');
    assert.strictEqual(outcome?.profile.status, 'ACTIVE');
    assert.strictEqual(outcome?.profile.current_provider, 'APIFY_MONITOR');
    assert.strictEqual(outcome?.profile.last_provider_error, null);
    assert.strictEqual(outcome?.profile.consecutive_failures, 0);

    // Poll via GET /api/profiles/[id]/check?runId=run_drizzle_1
    const pollReq = makeAdminRequest(`https://autoshorts.example.com/api/profiles/${profId}/check?runId=run_drizzle_1`, 'GET');
    const pollRes = await checkProfileGet(pollReq, { params: Promise.resolve({ id: profId }) });
    const pollJson = (await pollRes.json()) as any;
    assert.strictEqual(pollRes.status, 200);
    assert.strictEqual(pollJson.completed, true);
    assert.strictEqual(pollJson.apifyRunStatus, 'SUCCEEDED');
    assert.strictEqual(pollJson.newlyDiscoveredCount, 2);
    assert.strictEqual(pollJson.profile.status, 'ACTIVE');
    assert.strictEqual(pollJson.profile.current_provider, 'APIFY_MONITOR');
    assert.strictEqual(pollJson.profile.provider_access_status, 'ACCESSIBLE');
    assert.strictEqual(pollJson.profile.reels_detected_count, 2);
    assert.strictEqual(pollJson.profile.last_provider_error, null);
    assert.strictEqual(pollJson.profile.consecutive_failures, 0);
    assert.strictEqual(pollJson.profile.next_retry_at, null);

    // GET /api/profiles returns real apify_availability ($4.53 remaining instead of hardcoded budget-capped)
    const listRes = await listProfilesGet(makeAdminRequest('https://autoshorts.example.com/api/profiles', 'GET'));
    const listJson = (await listRes.json()) as any;
    assert.strictEqual(listRes.status, 200);
    assert.strictEqual(listJson.apify_availability.exhausted, false);
    assert.ok(listJson.apify_availability.remainingMonthlyBudgetUsd > 4.0);
    console.log('✓ Test 1 passed.');

    // =========================================================================
    // Test 2: Pause / Resume syncs instagram_sources.is_monitoring_enabled
    // =========================================================================
    console.log('[Test 2] Verifying Pause/Resume syncs instagram_sources.is_monitoring_enabled...');
    const paused = await Repository.toggleProfileMonitoring(profId, true);
    assert.strictEqual(paused?.status, 'PAUSED');
    const srcPaused = await Repository.getInstagramSource(srcId);
    assert.strictEqual(srcPaused?.is_monitoring_enabled, false);

    const resumed = await Repository.toggleProfileMonitoring(profId, false);
    assert.strictEqual(resumed?.status, 'ACTIVE');
    assert.strictEqual(resumed?.last_provider_error, null);
    const srcResumed = await Repository.getInstagramSource(srcId);
    assert.strictEqual(srcResumed?.is_monitoring_enabled, true);
    console.log('✓ Test 2 passed.');

    // =========================================================================
    // Test 3: New + Add Profile URL hitting login wall auto-promotes to APIFY_MONITOR
    // =========================================================================
    console.log('[Test 3] Verifying new login-gated profile auto-promotes to APIFY_MONITOR...');
    const newProf = await Repository.addMonitoredProfile('https://www.instagram.com/newcreator/');
    assert.strictEqual(newProf.status, 'ACTIVE');
    assert.strictEqual(newProf.current_provider, 'APIFY_MONITOR');
    assert.strictEqual(newProf.last_provider_error, null);
    assert.ok(newProf.linked_instagram_source_id, 'Must auto-link instagram_sources row');
    const newSrc = await Repository.getInstagramSource(newProf.linked_instagram_source_id!);
    assert.strictEqual(newSrc?.is_monitoring_enabled, true);
    console.log('✓ Test 3 passed.');

    // =========================================================================
    // Test 4: Exhausted Apify keeps APIFY_MONITOR & surfaces real Apify/Reserve state
    // =========================================================================
    console.log('[Test 4] Verifying Apify exhaustion behavior in Check Now...');
    await Repository.updateApifyAccount('apify_tfilm', { current_month_usage_usd: 5.0 });
    const exhOutcome = await NewReelMonitorService.checkProfileWithApifyFallback(profId, {
      webhookBaseUrl: 'https://autoshorts.example.com',
      skipPollDelay: true,
    });
    assert.strictEqual(exhOutcome?.apifyTriggered, false);
    assert.strictEqual(exhOutcome?.apifyRunStatus, 'BUDGET_EXHAUSTED');
    assert.strictEqual(exhOutcome?.profile.current_provider, 'APIFY_MONITOR');
    assert.ok(
      !/Instagram redirected to login wall/i.test(exhOutcome?.profile.last_provider_error || ''),
      'Must NOT overwrite with stale Instagram login-wall error when Apify is exhausted'
    );
    console.log('✓ Test 4 passed.');

    // Ensure POST /api/profiles/[id]/check handler returns clean JSON shape
    const postCheckRes = await checkProfilePost(
      makeAdminRequest(`https://autoshorts.example.com/api/profiles/${profId}/check`, 'POST'),
      { params: Promise.resolve({ id: profId }) }
    );
    assert.strictEqual(postCheckRes.status, 200);

    console.log('\n================================================================');
    console.log('ALL 4 PROFILE APIFY PROMOTION & LOGIN-WALL RECOVERY TESTS PASSED');
    console.log('================================================================');
  } finally {
    globalThis.fetch = originalFetch;
  }
}

runTests().catch((err) => {
  console.error('✗ Profile Apify promotion test failure:', err);
  process.exit(1);
});
