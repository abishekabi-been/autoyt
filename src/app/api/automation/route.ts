import { NextRequest, NextResponse } from 'next/server';
import { requireAdminApi } from '@/lib/auth';
import { getEffectiveDailyLimitFromSettings } from '@/lib/publishingSchedule';
import { NO_STORE_HEADERS, sanitizeAccountForApi, sanitizeErrorMessage } from '@/lib/security';
import { Repository } from '@/server/db/repository';
import { AutomationSettings } from '@/types';

export async function GET(request: NextRequest) {
  const authError = requireAdminApi(request);
  if (authError) return authError;

  try {
    const [automation, schedule, activeAccount, profiles, readiness] = await Promise.all([
      Repository.getAutomationSettings(),
      Repository.getPublishingScheduleSettings(),
      Repository.getActiveAccount(),
      Repository.getMonitoredProfiles(),
      Repository.evaluateExecutionReadiness(),
    ]);
    const activeProfile = profiles.find((p) => p.is_active_source) || profiles[0] || null;
    const effectiveDailyLimit = getEffectiveDailyLimitFromSettings(schedule, automation);
    return NextResponse.json(
      {
        success: true,
        automation,
        publishing_schedule: schedule,
        effective_daily_limit: effectiveDailyLimit,
        last_apify_poll_at:
          activeProfile?.last_successful_check_at ||
          activeProfile?.last_attempted_check_at ||
          null,
        readiness,
        driveReserve: readiness.drive_reserve,
        is_production: process.env.NODE_ENV === 'production',
        is_staging:
          process.env.ENVIRONMENT === 'staging' ||
          process.env.PASSIVE_STAGING_MODE === 'true',
        active_account: activeAccount ? sanitizeAccountForApi(activeAccount) : null,
      },
      { headers: NO_STORE_HEADERS }
    );
  } catch (error) {
    return NextResponse.json(
      { success: false, error: sanitizeErrorMessage(error, 'Failed to load automation settings.') },
      { status: 500, headers: NO_STORE_HEADERS }
    );
  }
}

export async function POST(request: NextRequest) {
  const authError = requireAdminApi(request);
  if (authError) return authError;

  try {
    const body = (await request.json()) as Partial<AutomationSettings>;

    const isStaging =
      process.env.ENVIRONMENT === 'staging' ||
      process.env.PASSIVE_STAGING_MODE === 'true';

    if (isStaging && body.default_visibility && body.default_visibility !== 'private') {
      return NextResponse.json(
        {
          success: false,
          error:
            'Staging environment strictly requires default_visibility to be "private". Public or unlisted publishing is prohibited.',
        },
        { status: 400, headers: NO_STORE_HEADERS }
      );
    }

    const updated = await Repository.updateAutomationSettings(body);
    const readiness = await Repository.evaluateExecutionReadiness();
    return NextResponse.json(
      {
        success: true,
        message: 'Automation settings updated',
        automation: updated,
        readiness,
      },
      { headers: NO_STORE_HEADERS }
    );
  } catch (error) {
    const msg = sanitizeErrorMessage(error, 'Failed to update automation settings.');
    const status = /must be|invalid/i.test(msg) ? 400 : 500;
    return NextResponse.json(
      { success: false, error: msg },
      { status, headers: NO_STORE_HEADERS }
    );
  }
}
