import { NextRequest, NextResponse } from 'next/server';
import { requireAdminApi } from '@/lib/auth';
import { NO_STORE_HEADERS, sanitizeErrorMessage } from '@/lib/security';
import { Repository } from '@/server/db/repository';
import {
  getGoogleOAuthHealthSummary,
  getValidDriveAccessToken,
} from '@/server/services/googleAuthService';
import { GoogleDriveService } from '@/server/services/googleDriveService';
import { AutomationSettings, IntegrationName, IntegrationData } from '@/types';

interface SettingsPayload {
  integrations?: Record<string, IntegrationData>;
  automation?: Partial<AutomationSettings>;
}

export async function GET(request: NextRequest) {
  const authError = requireAdminApi(request);
  if (authError) return authError;

  try {
    const [integrations, automation, accounts, readiness] = await Promise.all([
      Repository.getIntegrations(),
      Repository.getAutomationSettings(),
      Repository.getAccounts(),
      Repository.evaluateExecutionReadiness(),
    ]);
    integrations.youtube.default_visibility = automation.default_visibility;

    let driveQuotaError: string | null = null;
    if (integrations.google_drive.connected) {
      try {
        const driveToken = await getValidDriveAccessToken();
        const quota = await GoogleDriveService.getStorageQuota(driveToken);
        if (quota.available && quota.usedBytes !== null && quota.totalBytes !== null && quota.totalBytes > 0) {
          integrations.google_drive.quota_used_gb = Number((quota.usedBytes / (1024 * 1024 * 1024)).toFixed(2));
          integrations.google_drive.quota_total_gb = Number((quota.totalBytes / (1024 * 1024 * 1024)).toFixed(2));
        } else if (!quota.available && quota.note) {
          driveQuotaError = sanitizeErrorMessage(quota.note);
        }
      } catch (err) {
        driveQuotaError = sanitizeErrorMessage(
          err,
          'Google Drive OAuth token verification failed.'
        );
      }
    }

    const oauthHealth = await getGoogleOAuthHealthSummary({
      driveError: driveQuotaError,
    });

    const isStaging =
      process.env.ENVIRONMENT === 'staging' ||
      process.env.PASSIVE_STAGING_MODE === 'true';

    const isPassive =
      isStaging ||
      process.env.DISABLE_SCHEDULED_POLLING === 'true' ||
      process.env.POLLING_INTERVAL_MINUTES === '0';

    const environmentName =
      process.env.ENVIRONMENT ||
      (process.env.NODE_ENV === 'production' ? 'production' : 'development');

    const databaseBinding = isStaging
      ? 'DB (autoshorts-db-staging)'
      : Repository.isD1Active()
      ? 'DB (autoshorts-db)'
      : 'Local SQLite / In-Memory';

    const cronSchedule = isPassive
      ? '0 triggers (Disabled / Passive Staging)'
      : '*/30 * * * * (Every 30m)';

    return NextResponse.json(
      {
        success: true,
        integrations,
        automation,
        readiness,
        driveReserve: readiness.drive_reserve,
        oauth_health: oauthHealth,
        drive_quota_error: driveQuotaError,
        is_production: process.env.NODE_ENV === 'production',
        accounts_count: accounts.length,
        environment: environmentName,
        database_binding: databaseBinding,
        cron_schedule: cronSchedule,
        is_passive: isPassive,
      },
      { headers: NO_STORE_HEADERS }
    );
  } catch (error) {
    return NextResponse.json(
      { success: false, error: sanitizeErrorMessage(error, 'Failed to load settings.') },
      { status: 500, headers: NO_STORE_HEADERS }
    );
  }
}

export async function POST(request: NextRequest) {
  const authError = requireAdminApi(request);
  if (authError) return authError;

  try {
    const body = (await request.json()) as SettingsPayload;
    const { integrations: updatedIntegrations, automation: updatedAutomation } = body;

    if (updatedAutomation) {
      await Repository.updateAutomationSettings(updatedAutomation);
    }

    if (updatedIntegrations) {
      for (const [key, val] of Object.entries(updatedIntegrations)) {
        await Repository.updateIntegration(key as IntegrationName, val);
      }
    }

    const [currentIntegrations, currentAutomation, readiness] = await Promise.all([
      Repository.getIntegrations(),
      Repository.getAutomationSettings(),
      Repository.evaluateExecutionReadiness(),
    ]);

    return NextResponse.json(
      {
        success: true,
        message: 'Settings updated successfully',
        integrations: currentIntegrations,
        automation: currentAutomation,
        readiness,
        driveReserve: readiness.drive_reserve,
      },
      { headers: NO_STORE_HEADERS }
    );
  } catch (error) {
    const msg = sanitizeErrorMessage(error, 'Failed to update settings.');
    const status = /must be|invalid/i.test(msg) ? 400 : 500;
    return NextResponse.json(
      { success: false, error: msg },
      { status, headers: NO_STORE_HEADERS }
    );
  }
}
