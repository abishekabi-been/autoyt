import { NextResponse } from 'next/server';
import { Repository } from '@/server/db/repository';
import { getEffectiveDailyLimitFromSettings } from '@/lib/publishingSchedule';
import {
  isDriveConnected,
  isYouTubeConnected,
  isGoogleConnected,
} from '@/server/services/googleAuthService';
import { NO_STORE_HEADERS, sanitizeErrorMessage } from '@/lib/security';

export async function GET() {
  try {
    const [automation, schedule, profiles, driveConnected, youtubeConnected, googleConnected, integrations, driveReserve] =
      await Promise.all([
        Repository.getAutomationSettings(),
        Repository.getPublishingScheduleSettings(),
        Repository.getMonitoredProfiles(),
        isDriveConnected(),
        isYouTubeConnected(),
        isGoogleConnected(),
        Repository.getIntegrations(),
        Repository.getDriveReserveSummary().catch(() => undefined),
      ]);
    const effectiveDailyLimit = getEffectiveDailyLimitFromSettings(schedule, automation);

    const uptime = process.uptime ? Math.round(process.uptime()) : 0;
    const memory = process.memoryUsage ? process.memoryUsage() : null;

    const isPassive =
      process.env.PASSIVE_STAGING_MODE === 'true' ||
      process.env.DISABLE_SCHEDULED_POLLING === 'true' ||
      process.env.PUBLISHING_PAUSED === 'true' ||
      Boolean(automation.publishing_paused) ||
      process.env.ENVIRONMENT === 'staging' ||
      process.env.POLLING_INTERVAL_MINUTES === '0';

    return NextResponse.json(
      {
        status: 'healthy',
        version: '2.0.0',
        timestamp: new Date().toISOString(),
        runtime: {
          nodeVersion: process.version || 'serverless-edge',
          uptimeSeconds: uptime,
          memoryUsageMb: memory
            ? Math.round(memory.rss / (1024 * 1024))
            : 'N/A',
        },
        database: {
          mode: Repository.isD1Active() ? 'Cloudflare D1 (Bound)' : 'Local Development Store',
          connected: true,
        },
        monitoring: {
          totalProfiles: profiles.length,
          activeProfiles: profiles.filter((p) => p.status === 'ACTIVE').length,
          zeroOAuthMode: true,
        },
        integrations: {
          googleDriveConnected: integrations.google_drive.connected,
          youtubeConnected: integrations.youtube.connected,
          googleDriveTokensAvailable: driveConnected,
          youtubeTokensAvailable: youtubeConnected,
          googleOAuthTokensAvailable: googleConnected,
        },
        automation: {
          enabled: isPassive ? false : automation.is_enabled,
          publishingPaused: Boolean(automation.publishing_paused) || process.env.PUBLISHING_PAUSED === 'true',
          defaultVisibility: automation.default_visibility,
          isRunning: isPassive ? false : automation.is_running,
          lastSuccessfulCheck: automation.last_successful_check,
          pollingIntervalMinutes: isPassive ? 0 : automation.polling_interval_minutes,
          dailyTarget: effectiveDailyLimit,
        },
        publishing: {
          scheduleEnabled: schedule.is_enabled,
          dailyTarget: effectiveDailyLimit,
          slots: schedule.slots,
          minIntervalHours: schedule.min_interval_hours,
        },
        driveReserve,
      },
      {
        headers: {
          ...NO_STORE_HEADERS,
          'X-Robots-Tag': 'noindex, nofollow',
        },
      }
    );
  } catch (error) {
    return NextResponse.json(
      {
        status: 'unhealthy',
        error: sanitizeErrorMessage(error, 'Health check failed.'),
        timestamp: new Date().toISOString(),
      },
      { status: 500, headers: NO_STORE_HEADERS }
    );
  }
}
