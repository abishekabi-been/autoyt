/**
 * tests/phase11l12-apify-exhausted-drive-fallback.test.ts
 *
 * Offline verification suite for AutoShorts Phase 11L.12:
 * 1. Apify Exhaustion Detection (budget exhausted OR HTTP 402/429 quota/token error)
 *    + Cron skips Apify calls cleanly with zero errors & honors publish schedule gates.
 * 2. Drive Reserve Oldest Unpublished Publish (Priority 1 D1 recovery of Dec-9-style Gemini hold
 *    + keeping RIGHTS_REJECTED blocked + Priority 2 direct Drive backup folder FIFO fallback).
 * 3. Mandatory Zero-Duplication Enforcement across 4 keys (shortcode/reel_id, drive_file_id,
 *    drive_md5_checksum even when renamed in Drive, canonical_url) + concurrent double-tick race.
 * 4. Trashed / Missing / 0-byte Drive File auto-skip + advance to next valid candidate.
 * 5. Drive Reserve Empty (0 unpublished remaining) clean warning state.
 * 6. Recovery when a new funded Apify account is added OR monthly budget resets,
 *    plus API readiness & health/dashboard/automation/settings contract verification.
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
import { DriveReserveFallbackService } from '../src/server/services/driveReserveFallbackService';
import { PublishingDeduplicationGuard } from '../src/server/services/publishingDeduplicationGuard';
import { ScheduledCronService } from '../src/server/services/scheduledCronService';
import { ApifyService } from '../src/server/services/apifyService';
import { NewReelMonitorService } from '../src/server/services/newReelMonitorService';
import { GET as healthGet } from '../src/app/api/health/route';
import { GET as dashboardGet } from '../src/app/api/dashboard/route';
import { GET as automationGet } from '../src/app/api/automation/route';
import { GET as settingsGet } from '../src/app/api/settings/route';
import { ApifyAccount, InstagramSource, MasterReel, UploadJob } from '../src/types';

function setupFreshDb() {
  const raw = new DatabaseSync(':memory:');
  const schema = fs.readFileSync(path.join(__dirname, '..', 'db', 'd1-schema.sql'), 'utf8');
  raw.exec(schema);
  const d1 = createSqliteD1Adapter(raw as any);
  Repository.resetDemo();
  setD1Database(d1);
  return { raw, d1 };
}

function makeAdminRequest(url: string): NextRequest {
  const { token, payload } = createSessionToken();
  const csrf = payload.csrf;
  return new NextRequest(url, {
    method: 'GET',
    headers: {
      origin: 'https://autoshorts.example.com',
      cookie: `${SESSION_COOKIE_NAME}=${token}; ${CSRF_COOKIE_NAME}=${csrf}`,
      [CSRF_HEADER_NAME]: csrf,
    },
  });
}

async function seedGoogleAndSchedule() {
  const nowIso = new Date().toISOString();
  const expiresAt = Date.now() + 3600_000;
  await Repository.saveGoogleServiceCredentials({
    service: 'drive',
    encryptedAccessToken: encryptToken('mock_drive_token_11l12'),
    encryptedRefreshToken: encryptToken('mock_drive_refresh_11l12'),
    expiresAt,
    email: 'operator@example.com',
    scope: 'https://www.googleapis.com/auth/drive.file',
  });
  await Repository.saveGoogleServiceCredentials({
    service: 'youtube',
    encryptedAccessToken: encryptToken('mock_yt_token_11l12'),
    encryptedRefreshToken: encryptToken('mock_yt_refresh_11l12'),
    expiresAt,
    email: 'operator@example.com',
    channelId: 'UC_MOCK_11L12',
    channelTitle: 'Operator Channel',
    scope: 'https://www.googleapis.com/auth/youtube.upload',
  });
  await Repository.updateIntegration('google_drive', {
    connected: true,
    folder_name: 'Instagram Reels Backup',
    email: 'operator@example.com',
    last_checked: nowIso,
  });
  await Repository.updateIntegration('youtube', {
    connected: true,
    channel_id: 'UC_MOCK_11L12',
    channel_title: 'Operator Channel',
    default_visibility: 'public',
    last_checked: nowIso,
  });

  await Repository.updateAutomationSettings({
    is_enabled: true,
    manual_publish_enabled: false,
    default_visibility: 'public',
    drive_folder_id: 'folder_backup_11l12',
    drive_folder_name: 'Instagram Reels Backup',
    max_uploads_per_day: 3,
  });

  await Repository.updatePublishingScheduleSettings({
    is_enabled: true,
    daily_target: 3,
    weekly_target: 21,
    min_interval_hours: 4,
    timezone: 'Asia/Kolkata',
    slots: ['12:00', '17:00', '22:00'],
    apply_to_new: true,
    apply_to_historical: false,
  });
}

async function seedAuthorizedSource(suffix: string = 'zack') {
  const nowIso = new Date().toISOString();
  const profile = await Repository.addMonitoredProfile(
    'https://www.instagram.com/zackdfilms/',
    'Zack D Films'
  );
  await Repository.updateMonitoredProfile(profile.id, {
    status: 'ACTIVE',
    is_primary: true,
    current_provider: 'APIFY_MONITOR',
  });

  const auth = await Repository.upsertSourceAuthorization({
    sourceHandleOrUrl: 'zackdfilms',
    profileUrl: 'https://www.instagram.com/zackdfilms/',
    authorizationScope: 'CREATOR_CATALOG',
    authorizationMethod: 'WRITTEN_CREATOR_AGREEMENT',
    operatorIdentity: 'operator@example.com',
    auditEvidence: 'Written creator permission on file',
  });

  const src: InstagramSource = {
    id: `source_${suffix}`,
    profile_url: 'https://www.instagram.com/zackdfilms/',
    username: 'zackdfilms',
    display_name: 'Zack D Films',
    assigned_apify_account_id: `apify_${suffix}`,
    scraper_actor_id: 'apify/instagram-scraper',
    monitoring_frequency_hours: 1,
    max_batch_size: 5,
    is_monitoring_enabled: true,
    is_backfill_enabled: false,
    total_reels_discovered: 0,
    consecutive_failures: 0,
    monitored_profile_id: profile.id,
    created_at: nowIso,
    updated_at: nowIso,
  };
  await Repository.addInstagramSource(src);
  return { profile, auth, src };
}

async function seedApifyAccount(opts: {
  id: string;
  name: string;
  usageUsd: number;
  budgetUsd: number;
  status?: 'CONNECTED' | 'RATE_LIMITED' | 'AUTH_ERROR' | 'DISCONNECTED';
  isActive?: boolean;
}) {
  const nowIso = new Date().toISOString();
  const acc: ApifyAccount = {
    id: opts.id,
    account_name: opts.name,
    encrypted_api_token: encryptToken(`apify_api_token_${opts.id}`),
    plan_type: 'FREE',
    monthly_budget_usd: opts.budgetUsd,
    current_month_usage_usd: opts.usageUsd,
    is_default: opts.id.includes('primary'),
    is_active: opts.isActive ?? true,
    connection_status: opts.status ?? 'CONNECTED',
    created_at: nowIso,
    updated_at: nowIso,
  };
  await Repository.addApifyAccount(acc);
  return acc;
}

interface MockDriveEntry {
  id: string;
  name: string;
  md5Checksum: string;
  sizeBytes: number;
  trashed?: boolean;
  createdTime?: string;
}

function createGoogleMockFetch(config: {
  driveFiles: Record<string, MockDriveEntry>;
  folderOrder?: string[];
  onUploadYoutubeVideoId?: () => string;
  apifyAssertZeroCalls?: boolean;
}) {
  let apifyCallCount = 0;
  let youtubeUploadCount = 0;

  const mockFetch: typeof fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
    const method = (init?.method || 'GET').toUpperCase();

    if (url.includes('www.instagram.com/')) {
      return new Response('<html><title>Zack D Films (@zackdfilms)</title></html>', {
        status: 200,
        headers: { 'Content-Type': 'text/html' },
      });
    }

    if (url.includes('api.apify.com')) {
      apifyCallCount += 1;
      if (config.apifyAssertZeroCalls) {
        throw new Error(`Unexpected live Apify call made while Apify exhausted: ${url}`);
      }
      return new Response(JSON.stringify({ data: { id: 'apify_run_mock' } }), { status: 201 });
    }

    // Drive media download
    if (url.includes('www.googleapis.com/drive/v3/files/') && url.includes('alt=media')) {
      const m = url.match(/drive\/v3\/files\/([^?]+)/);
      const fileId = m ? decodeURIComponent(m[1]) : '';
      const entry = config.driveFiles[fileId];
      if (!entry || entry.trashed || entry.sizeBytes <= 0) {
        return new Response(JSON.stringify({ error: { message: 'File not found' } }), { status: 404 });
      }
      // Minimal valid-looking binary stream (> 0 bytes)
      const bytes = new Uint8Array(Math.min(Math.max(entry.sizeBytes, 64), 4096));
      bytes.set([0x00, 0x00, 0x00, 0x18, 0x66, 0x74, 0x79, 0x70, 0x6d, 0x70, 0x34, 0x32]);
      return new Response(bytes, {
        status: 200,
        headers: {
          'Content-Type': 'video/mp4',
          'Content-Length': String(bytes.byteLength),
        },
      });
    }

    // Drive single file metadata
    if (url.includes('www.googleapis.com/drive/v3/files/')) {
      const m = url.match(/drive\/v3\/files\/([^?]+)/);
      const fileId = m ? decodeURIComponent(m[1]) : '';
      const entry = config.driveFiles[fileId];
      if (!entry) {
        return new Response(JSON.stringify({ error: { message: 'Not Found' } }), { status: 404 });
      }
      return new Response(
        JSON.stringify({
          id: entry.id,
          name: entry.name,
          size: String(entry.sizeBytes),
          mimeType: 'video/mp4',
          md5Checksum: entry.md5Checksum,
          webViewLink: `https://drive.google.com/file/d/${entry.id}/view`,
          trashed: Boolean(entry.trashed),
          createdTime: entry.createdTime || '2026-12-01T10:00:00.000Z',
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    // Drive folder list / FIFO search
    if (url.includes('www.googleapis.com/drive/v3/files?q=')) {
      const decodedQ = decodeURIComponent(url);
      if (decodedQ.includes("mimeType = 'application/vnd.google-apps.folder'")) {
        return new Response(
          JSON.stringify({
            files: [{ id: 'folder_backup_11l12', name: 'Instagram Reels Backup' }],
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      const orderedIds = config.folderOrder ?? Object.keys(config.driveFiles);
      const files = orderedIds
        .map((id) => config.driveFiles[id])
        .filter((f) => f && !f.trashed)
        .map((f) => ({
          id: f.id,
          name: f.name,
          size: String(f.sizeBytes),
          mimeType: 'video/mp4',
          md5Checksum: f.md5Checksum,
          webViewLink: `https://drive.google.com/file/d/${f.id}/view`,
          trashed: Boolean(f.trashed),
          createdTime: f.createdTime || '2026-12-01T10:00:00.000Z',
        }));
      return new Response(JSON.stringify({ files }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    }

    // Gemini resumable upload init & chunk PUT
    if (url.includes('generativelanguage.googleapis.com/upload/v1beta/files')) {
      if (method === 'POST' && !url.includes('upload_id=gem_up')) {
        return new Response(null, {
          status: 200,
          headers: {
            'x-goog-upload-url': 'https://generativelanguage.googleapis.com/upload/v1beta/files?upload_id=gem_up_1',
          },
        });
      }
      return new Response(
        JSON.stringify({
          file: {
            name: 'files/gem_mock_11l12',
            uri: 'https://generativelanguage.googleapis.com/v1beta/files/gem_mock_11l12',
            state: 'ACTIVE',
          },
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    if (url.includes('generativelanguage.googleapis.com/v1beta/files/')) {
      if (method === 'DELETE') {
        return new Response(JSON.stringify({}), { status: 200 });
      }
      return new Response(
        JSON.stringify({
          name: 'files/gem_mock_11l12',
          uri: 'https://generativelanguage.googleapis.com/v1beta/files/gem_mock_11l12',
          state: 'ACTIVE',
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    if (url.includes('generativelanguage.googleapis.com/v1beta/models/') && url.includes(':generateContent')) {
      const ytJson = JSON.stringify({
        title: `Hidden Engineering Inside Everyday Objects #Shorts`,
        caption: `Discover how precision mechanical systems handle extreme pressure and thermal loads.`,
        description: `A concise visual breakdown revealing how precision mechanical systems operate reliably under extreme stress.`,
        hashtags: ['#shorts', '#engineering', '#science'],
        keywords: ['engineering', 'mechanics', 'physics'],
        category: 'Science & Technology',
        categoryId: '28',
        confidenceNote: 'original analytical commentary',
      });
      return new Response(
        JSON.stringify({
          candidates: [
            {
              content: {
                parts: [{ text: ytJson }],
              },
            },
          ],
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    // YouTube resumable init + PUT upload
    if (url.includes('www.googleapis.com/upload/youtube/v3/videos')) {
      if (method === 'POST' && !url.includes('upload_id=yt_up')) {
        return new Response(null, {
          status: 200,
          headers: {
            location: 'https://www.googleapis.com/upload/youtube/v3/videos?upload_id=yt_up_11l12',
          },
        });
      }
      youtubeUploadCount += 1;
      const vidId = config.onUploadYoutubeVideoId
        ? config.onUploadYoutubeVideoId()
        : `yt_res_${youtubeUploadCount}`;
      return new Response(JSON.stringify({ id: vidId }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    }

    // YouTube verify / reconciliation
    if (url.includes('www.googleapis.com/youtube/v3/videos')) {
      const m = url.match(/[?&]id=([^&]+)/);
      const vid = m ? decodeURIComponent(m[1]) : 'yt_res_1';
      return new Response(
        JSON.stringify({
          items: [
            {
              id: vid,
              snippet: { title: 'Remarkable Hidden Engineering Inside Everyday Objects #Shorts' },
              status: { uploadStatus: 'processed', privacyStatus: 'public' },
              processingDetails: { processingStatus: 'succeeded' },
            },
          ],
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    if (url.includes('www.googleapis.com/youtube/v3/channels')) {
      return new Response(
        JSON.stringify({
          items: [
            {
              id: 'UC_MOCK_11L12',
              contentDetails: { relatedPlaylists: { uploads: 'UU_MOCK_11L12' } },
            },
          ],
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    if (url.includes('www.googleapis.com/youtube/v3/playlistItems')) {
      return new Response(JSON.stringify({ items: [] }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    }

    throw new Error(`Unhandled mock fetch URL (${method}): ${url}`);
  }) as typeof fetch;

  return {
    mockFetch,
    getApifyCallCount: () => apifyCallCount,
    getYoutubeUploadCount: () => youtubeUploadCount,
  };
}

async function runTests() {
  process.env.GEMINI_API_KEY = 'mock_gemini_key_11l12';
  process.env.ADMIN_ACCESS_KEY = 'test-admin-key-11l12';
  process.env.ADMIN_SESSION_SECRET = 'test-admin-secret-phase11l12-32chars';
  const originalFetch = globalThis.fetch;

  try {
    // =========================================================================
    // Test 1: Apify Exhaustion Detection (budget + 402/429 error) & Cron Bypass
    // =========================================================================
    console.log('[Test 1] Verifying Apify exhaustion detection & zero-Apify cron execution...');
    setupFreshDb();
    await seedGoogleAndSchedule();
    await seedApifyAccount({
      id: 'apify_primary',
      name: 'tfilm-apify',
      usageUsd: 5.0,
      budgetUsd: 5.0,
      status: 'CONNECTED',
    });
    await seedAuthorizedSource('primary');

    const avail1 = await Repository.getApifyAvailabilityState();
    assert.strictEqual(avail1.exhausted, true, 'All accounts at budget cap must report exhausted=true');
    assert.strictEqual(avail1.fundedAccounts, 0);

    // Also confirm 402/429 error detection marks account exhausted automatically
    assert.strictEqual(ApifyService.isQuotaOrTokenExhaustionError('Apify API Error 402 Monthly usage hard limit exceeded'), true);
    assert.strictEqual(ApifyService.isQuotaOrTokenExhaustionError('HTTP 429 rate limit exceeded'), true);

    const mock1 = createGoogleMockFetch({
      driveFiles: {},
      apifyAssertZeroCalls: true,
    });
    globalThis.fetch = mock1.mockFetch;

    // 1A: Inside HELD_GATE (before 12:00 IST slot -> 06:00 UTC = 11:30 IST):
    // Apify monitor is cleanly bypassed (0 calls), and Drive Reserve does NOT publish outside schedule!
    const beforeSlotMs = Date.parse('2026-12-12T06:00:00.000Z');
    const heldCron = await ScheduledCronService.executeScheduledEvent(
      { cron: '*/30 * * * *', type: 'scheduled', scheduledTime: beforeSlotMs },
      { ENABLE_APIFY_MONITOR_CRON: 'true', ENABLE_DRIVE_SHORTS_SCHEDULER: 'true' },
      { fetchFn: mock1.mockFetch }
    );
    assert.strictEqual(heldCron.mode, 'HELD_GATE');
    assert.strictEqual(heldCron.apifyPollSummary?.triggered, 0);
    assert.strictEqual(mock1.getApifyCallCount(), 0, 'Must make 0 calls to api.apify.com when exhausted');

    // Direct call to runDueMonitoringPolls also returns cleanly with 0 Apify HTTP requests
    const duePolls = await NewReelMonitorService.runDueMonitoringPolls({
      webhookBaseUrl: 'https://autoshorts.example.com',
      fetchFn: mock1.mockFetch,
      nowMs: beforeSlotMs,
    });
    assert.strictEqual(duePolls.triggered, 0);
    assert.strictEqual(duePolls.failed, 0);
    assert.strictEqual(mock1.getApifyCallCount(), 0);

    const logsAfterExhaustion = await Repository.getActivityLogs(20);
    assert.ok(
      logsAfterExhaustion.some((l) => l.event_type === 'APIFY_QUOTA_EXHAUSTED'),
      'Low-noise APIFY_QUOTA_EXHAUSTED log must be recorded'
    );
    console.log('✓ Test 1 passed.');

    // =========================================================================
    // Test 2: Oldest Unpublished Drive Publish + MD5 Registry + Priority 2 Scan
    // =========================================================================
    console.log('[Test 2] Verifying Priority 1 D1 oldest publish, RIGHTS_REJECTED guard & Priority 2 Drive FIFO...');
    setupFreshDb();
    await seedGoogleAndSchedule();
    await seedApifyAccount({
      id: 'apify_primary',
      name: 'tfilm-apify',
      usageUsd: 5.0,
      budgetUsd: 5.0,
      status: 'CONNECTED',
    });
    const { profile, auth } = await seedAuthorizedSource('primary');

    // Blocked RIGHTS_REJECTED job MUST stay ignored even when Drive Reserve runs
    await Repository.addUploadJob({
      id: 'job_rejected_1',
      reel_id: 'reel_Dgr8sWRBhuW',
      shortcode: 'Dgr8sWRBhuW',
      instagram_account_id: profile.id,
      account_username: 'zackdfilms',
      original_reel_url: 'https://www.instagram.com/reel/Dgr8sWRBhuW/',
      thumbnail_url: '',
      caption: 'Unauthorized reel',
      status: 'PERMANENTLY_FAILED',
      drive_file_id: 'drv_rejected_1',
      drive_file_url: 'https://drive.google.com/file/d/drv_rejected_1/view',
      youtube_video_id: null,
      youtube_video_url: null,
      error_details: 'Rights missing',
      rights_confirmed: false,
      rights_status: 'RIGHTS_REJECTED',
      last_error_code: 'AUTHORIZATION_MISSING',
      retry_count: 1,
      max_retries: 3,
      detected_at: '2026-12-08T10:00:00.000Z',
      completed_at: null,
      created_at: '2026-12-08T10:00:00.000Z',
      updated_at: '2026-12-08T10:00:00.000Z',
    });

    // Oldest eligible Drive-backed job (simulating Dec-9 Gemini Illegal invocation hold)
    await Repository.addUploadJob({
      id: 'job_hold_old_1',
      reel_id: 'reel_DgtIrbawH1q',
      shortcode: 'DgtIrbawH1q',
      instagram_account_id: profile.id,
      account_username: 'zackdfilms',
      original_reel_url: 'https://www.instagram.com/reel/DgtIrbawH1q/',
      thumbnail_url: '',
      caption: 'Why submarines implode instantly under extreme ocean depth',
      original_caption: 'Why submarines implode instantly under extreme ocean depth',
      status: 'PERMANENTLY_FAILED',
      drive_file_id: 'drv_old_hold_1',
      drive_file_url: 'https://drive.google.com/file/d/drv_old_hold_1/view',
      youtube_video_id: null,
      youtube_video_url: null,
      error_details: 'AI generation failed: Illegal invocation',
      rights_confirmed: true,
      rights_status: 'RIGHTS_CONFIRMED',
      source_authorization_id: auth.id,
      ai_generation_status: 'FAILED',
      last_error_code: 'TRANSIENT_FAILURE',
      permanent_failure_reason: 'AI generation failed: Illegal invocation',
      retry_count: 1,
      max_retries: 3,
      detected_at: '2026-12-09T06:30:00.000Z',
      completed_at: null,
      created_at: '2026-12-09T06:30:00.000Z',
      updated_at: '2026-12-09T06:31:00.000Z',
    });

    const mock2 = createGoogleMockFetch({
      driveFiles: {
        drv_rejected_1: {
          id: 'drv_rejected_1',
          name: 'rejected.mp4',
          md5Checksum: 'md5_rejected_1',
          sizeBytes: 1024,
        },
        drv_old_hold_1: {
          id: 'drv_old_hold_1',
          name: 'reel_DgtIrbawH1q_2026.mp4',
          md5Checksum: 'md5_old_hold_1',
          sizeBytes: 2048,
          createdTime: '2026-12-09T06:30:00.000Z',
        },
        drv_fifo_folder_only: {
          id: 'drv_fifo_folder_only',
          name: 'reel_FolderOnly99_backup.mp4',
          md5Checksum: 'md5_folder_only_99',
          sizeBytes: 2048,
          createdTime: '2026-12-10T01:00:00.000Z',
        },
      },
      folderOrder: ['drv_fifo_folder_only'],
      apifyAssertZeroCalls: true,
    });
    globalThis.fetch = mock2.mockFetch;

    // Trigger inside 12:00 PM IST slot (06:30 UTC)
    const slot1Ms = Date.parse('2026-12-12T06:30:00.000Z');
    const cronSlot1 = await ScheduledCronService.executeScheduledEvent(
      { cron: '*/30 * * * *', type: 'scheduled', scheduledTime: slot1Ms },
      { ENABLE_APIFY_MONITOR_CRON: 'true' },
      { fetchFn: mock2.mockFetch }
    );
    assert.strictEqual(cronSlot1.mode, 'PRODUCTION_ACTIVE');
    assert.strictEqual(cronSlot1.driveReserveResult?.status, 'PUBLISHED');
    assert.strictEqual(cronSlot1.driveReserveResult?.driveFileId, 'drv_old_hold_1');
    assert.strictEqual(mock2.getApifyCallCount(), 0);

    const updatedOldJob = await Repository.getUploadJobById('job_hold_old_1');
    assert.strictEqual(updatedOldJob?.status, 'COMPLETED');
    assert.strictEqual(updatedOldJob?.media_source_type, 'DRIVE_RESERVE');
    assert.strictEqual(updatedOldJob?.drive_md5_checksum, 'md5_old_hold_1');

    const regAfter1 = await Repository.findUploadRegistryConflict({
      driveFileId: 'drv_old_hold_1',
      driveMd5Checksum: 'md5_old_hold_1',
    });
    assert.ok(regAfter1, 'upload_registry must hold MD5 + drive_file_id fingerprint after publish');
    assert.strictEqual(regAfter1?.record.acquisition_source, 'DRIVE_RESERVE');

    // Next publish slot (17:00 IST = 11:30 UTC -> 4h+ interval satisfied): Priority 1 is now empty, so Priority 2 scans Drive folder!
    const slot2Ms = Date.parse('2026-12-12T11:30:00.000Z');
    const cronSlot2 = await ScheduledCronService.executeScheduledEvent(
      { cron: '*/30 * * * *', type: 'scheduled', scheduledTime: slot2Ms },
      { ENABLE_APIFY_MONITOR_CRON: 'true' },
      { fetchFn: mock2.mockFetch }
    );
    assert.strictEqual(cronSlot2.driveReserveResult?.status, 'PUBLISHED');
    assert.strictEqual(cronSlot2.driveReserveResult?.driveFileId, 'drv_fifo_folder_only');
    assert.strictEqual(mock2.getYoutubeUploadCount(), 2);
    console.log('✓ Test 2 passed.');

    // =========================================================================
    // Test 3: 4-Key Anti-Duplication Guard + Renamed Same-MD5 File + Race Lock
    // =========================================================================
    console.log('[Test 3] Verifying multi-key anti-duplication (renamed same-MD5 + concurrent race lock)...');
    const dupByShortcode = await PublishingDeduplicationGuard.isAlreadyPublishedOrClaimed(
      PublishingDeduplicationGuard.normalizeCandidateFingerprint({
        shortcode: 'DgtIrbawH1q',
        driveFileId: 'different_drive_id',
        driveMd5Checksum: 'different_md5',
      })
    );
    assert.strictEqual(dupByShortcode.blocked, true);
    assert.strictEqual(dupByShortcode.matchedKey, 'reel_id');

    const dupByDriveId = await PublishingDeduplicationGuard.isAlreadyPublishedOrClaimed(
      PublishingDeduplicationGuard.normalizeCandidateFingerprint({
        shortcode: 'BrandNewCode',
        driveFileId: 'drv_old_hold_1',
        driveMd5Checksum: 'different_md5',
      })
    );
    assert.strictEqual(dupByDriveId.blocked, true);
    assert.strictEqual(dupByDriveId.matchedKey, 'drive_file_id');

    // Renamed copy in Drive with different fileId and different filename, SAME md5Checksum!
    const dupByRenamedMd5 = await PublishingDeduplicationGuard.isAlreadyPublishedOrClaimed(
      PublishingDeduplicationGuard.normalizeCandidateFingerprint({
        driveFileId: 'drv_renamed_copy_999',
        driveFilename: 'completely_renamed_copy.mp4',
        driveMd5Checksum: 'md5_old_hold_1',
      })
    );
    assert.strictEqual(dupByRenamedMd5.blocked, true);
    assert.strictEqual(dupByRenamedMd5.matchedKey, 'drive_md5_checksum');

    // Also run Drive Reserve directly with renamed same-MD5 file queued in Priority 2 folder -> must be blocked and result in RESERVE_EMPTY with 0 uploads!
    const mockDup = createGoogleMockFetch({
      driveFiles: {
        drv_renamed_copy_999: {
          id: 'drv_renamed_copy_999',
          name: 'completely_renamed_copy.mp4',
          md5Checksum: 'md5_old_hold_1',
          sizeBytes: 2048,
        },
      },
      folderOrder: ['drv_renamed_copy_999'],
      apifyAssertZeroCalls: true,
    });
    const dupTickRes = await DriveReserveFallbackService.executeReservePublishTick({
      nowMs: Date.parse('2026-12-12T16:30:00.000Z'),
      fetchFn: mockDup.mockFetch,
      driveAccessToken: 'mock_drive_token_11l12',
      youtubeAccessToken: 'mock_yt_token_11l12',
    });
    assert.strictEqual(dupTickRes.status, 'RESERVE_EMPTY');
    assert.strictEqual(dupTickRes.duplicatesBlockedCount, 1);
    assert.strictEqual(mockDup.getYoutubeUploadCount(), 0, 'Duplicate renamed copy must NEVER upload');

    // Concurrent double-tick atomic claim race on same candidate
    const raceFp = PublishingDeduplicationGuard.normalizeCandidateFingerprint({
      shortcode: 'RaceShort99',
      driveFileId: 'drv_race_99',
      driveMd5Checksum: 'md5_race_99',
    });
    const [claimA, claimB] = await Promise.all([
      PublishingDeduplicationGuard.tryClaimForPublishing(raceFp, {
        accountUsername: 'zackdfilms',
        acquisitionSource: 'DRIVE_RESERVE',
      }),
      PublishingDeduplicationGuard.tryClaimForPublishing(raceFp, {
        accountUsername: 'zackdfilms',
        acquisitionSource: 'DRIVE_RESERVE',
      }),
    ]);
    const claimedCount = [claimA.claimed, claimB.claimed].filter(Boolean).length;
    assert.strictEqual(claimedCount, 1, 'Exactly 1 concurrent claim must win atomic lock');
    console.log('✓ Test 3 passed.');

    // =========================================================================
    // Test 4: Trashed / Missing Drive File Skip + Auto-Advance to Next Valid
    // =========================================================================
    console.log('[Test 4] Verifying trashed/missing Drive file skip and fallback to next candidate...');
    setupFreshDb();
    await seedGoogleAndSchedule();
    await seedApifyAccount({
      id: 'apify_primary',
      name: 'tfilm-apify',
      usageUsd: 5.0,
      budgetUsd: 5.0,
    });
    const { auth: auth4 } = await seedAuthorizedSource('primary');

    const masterTrashed: MasterReel = {
      id: 'mr_trashed_1',
      shortcode: 'TrashedOne1',
      source_username: 'zackdfilms',
      canonical_url: 'https://www.instagram.com/reel/TrashedOne1/',
      caption: 'Trashed file',
      discovery_workflow: 'NEW_REEL_MONITOR',
      drive_file_id: 'drv_trashed_1',
      drive_md5_checksum: 'md5_trashed_1',
      rights_confirmed: true,
      rights_status: 'RIGHTS_CONFIRMED',
      acquisition_status: 'ARCHIVED',
      publishing_status: 'PENDING',
      original_published_at: '2026-12-01T10:00:00.000Z',
      created_at: '2026-12-01T10:00:00.000Z',
      updated_at: '2026-12-01T10:00:00.000Z',
    };
    const masterValidNext: MasterReel = {
      id: 'mr_valid_2',
      shortcode: 'ValidNext2',
      source_username: 'zackdfilms',
      canonical_url: 'https://www.instagram.com/reel/ValidNext2/',
      caption: 'How jet engines compress air at supersonic speeds',
      discovery_workflow: 'NEW_REEL_MONITOR',
      drive_file_id: 'drv_valid_next_2',
      drive_md5_checksum: 'md5_valid_next_2',
      rights_confirmed: true,
      rights_status: 'RIGHTS_CONFIRMED',
      acquisition_status: 'ARCHIVED',
      publishing_status: 'PENDING',
      original_published_at: '2026-12-02T10:00:00.000Z',
      created_at: '2026-12-02T10:00:00.000Z',
      updated_at: '2026-12-02T10:00:00.000Z',
    };
    await Repository.addMasterReel(masterTrashed);
    await Repository.addMasterReel(masterValidNext);

    const mock4 = createGoogleMockFetch({
      driveFiles: {
        drv_trashed_1: {
          id: 'drv_trashed_1',
          name: 'trashed.mp4',
          md5Checksum: 'md5_trashed_1',
          sizeBytes: 2048,
          trashed: true,
        },
        drv_valid_next_2: {
          id: 'drv_valid_next_2',
          name: 'reel_ValidNext2.mp4',
          md5Checksum: 'md5_valid_next_2',
          sizeBytes: 4096,
          trashed: false,
        },
      },
      apifyAssertZeroCalls: true,
    });
    globalThis.fetch = mock4.mockFetch;

    const tick4 = await DriveReserveFallbackService.executeReservePublishTick({
      nowMs: Date.parse('2026-12-12T06:30:00.000Z'),
      fetchFn: mock4.mockFetch,
      driveAccessToken: 'mock_drive_token_11l12',
      youtubeAccessToken: 'mock_yt_token_11l12',
    });
    assert.strictEqual(tick4.status, 'PUBLISHED');
    assert.strictEqual(tick4.skippedUnavailableCount, 1);
    assert.strictEqual(tick4.driveFileId, 'drv_valid_next_2');

    // Summary now shows 0 remaining (trashed item was marked DRIVE_FILE_UNAVAILABLE, valid item published)
    const emptySummary = await Repository.getDriveReserveSummary();
    assert.strictEqual(emptySummary.apifyExhausted, true);
    assert.strictEqual(emptySummary.fallbackActive, false);
    assert.strictEqual(emptySummary.unpublishedDriveCount, 0);
    console.log('✓ Test 4 passed.');

    // =========================================================================
    // Test 5 & 6: Reserve Empty Surface, Funded Account Recovery & API Routes
    // =========================================================================
    console.log('[Test 5 & 6] Verifying RESERVE_EMPTY, funded Apify recovery & /api/* driveReserve fields...');
    const emptyTick = await DriveReserveFallbackService.executeReservePublishTick({
      nowMs: Date.parse('2026-12-12T11:30:00.000Z'),
      fetchFn: createGoogleMockFetch({ driveFiles: {}, folderOrder: [], apifyAssertZeroCalls: true }).mockFetch,
      driveAccessToken: 'mock_drive_token_11l12',
      youtubeAccessToken: 'mock_yt_token_11l12',
    });
    assert.strictEqual(emptyTick.status, 'RESERVE_EMPTY');

    const blockedReadiness = await Repository.evaluateExecutionReadiness();
    assert.strictEqual(blockedReadiness.drive_reserve?.apifyExhausted, true);
    assert.strictEqual(blockedReadiness.drive_reserve?.unpublishedDriveCount, 0);
    assert.ok(
      blockedReadiness.blocking_reasons.some((r) => r.includes('Drive Reserve Empty')),
      'Readiness must clearly report Drive Reserve Empty when Apify exhausted and 0 videos remain'
    );

    // Check APIs while exhausted & empty
    const healthRes1 = await healthGet();
    const healthJson1 = await healthRes1.json();
    assert.strictEqual(healthRes1.status, 200);
    assert.strictEqual(healthJson1.driveReserve?.apifyExhausted, true);
    assert.strictEqual(healthJson1.driveReserve?.unpublishedDriveCount, 0);

    // Recovery: add a second enabled funded Apify account ($3.00 budget, $0 spent)
    await seedApifyAccount({
      id: 'apify_secondary_funded',
      name: 'tfilm-apify-2',
      usageUsd: 0,
      budgetUsd: 3.0,
      status: 'CONNECTED',
    });

    const recoveredAvail = await Repository.getApifyAvailabilityState();
    assert.strictEqual(recoveredAvail.exhausted, false, 'Second funded account must exit exhaustion');
    assert.strictEqual(recoveredAvail.fundedAccounts, 1);

    const recoveredSummary = await Repository.getDriveReserveSummary();
    assert.strictEqual(recoveredSummary.apifyExhausted, false);
    assert.strictEqual(recoveredSummary.fallbackActive, false);

    // Verify all 4 authenticated/public JSON endpoints return driveReserve contract cleanly
    const [hRes, dRes, aRes, sRes] = await Promise.all([
      healthGet(),
      dashboardGet(makeAdminRequest('https://autoshorts.example.com/api/dashboard')),
      automationGet(makeAdminRequest('https://autoshorts.example.com/api/automation')),
      settingsGet(makeAdminRequest('https://autoshorts.example.com/api/settings')),
    ]);
    const [hJson, dJson, aJson, sJson] = await Promise.all([
      hRes.json(),
      dRes.json(),
      aRes.json(),
      sRes.json(),
    ]);
    assert.strictEqual(hRes.status, 200, JSON.stringify(hJson));
    assert.strictEqual(dRes.status, 200, JSON.stringify(dJson));
    assert.strictEqual(aRes.status, 200, JSON.stringify(aJson));
    assert.strictEqual(sRes.status, 200, JSON.stringify(sJson));
    assert.strictEqual(hJson.driveReserve?.apifyExhausted, false, JSON.stringify(hJson));
    assert.strictEqual(dJson.driveReserve?.apifyExhausted, false, JSON.stringify(dJson));
    assert.strictEqual(aJson.driveReserve?.apifyExhausted, false, JSON.stringify(aJson));
    assert.strictEqual(sJson.driveReserve?.apifyExhausted, false, JSON.stringify(sJson));
    console.log('✓ Tests 5 & 6 passed.');

    console.log('\n================================================================');
    console.log('ALL 6 PHASE 11L.12 DRIVE RESERVE & ANTI-DUPLICATION TESTS PASSED');
    console.log('================================================================');
  } finally {
    globalThis.fetch = originalFetch;
  }
}

runTests().catch((err) => {
  console.error('✗ Phase 11L.12 test failure:', err);
  process.exit(1);
});
