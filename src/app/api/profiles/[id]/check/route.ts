import { NextRequest, NextResponse } from 'next/server';
import { requireAdminApi } from '@/lib/auth';
import { NO_STORE_HEADERS, sanitizeErrorMessage } from '@/lib/security';
import { Repository } from '@/server/db/repository';
import { NewReelMonitorService } from '@/server/services/newReelMonitorService';

export async function GET(
  request: NextRequest,
  context: { params: Promise<{ id: string }> }
) {
  const authError = requireAdminApi(request);
  if (authError) return authError;

  try {
    const { id } = await context.params;
    const runId = new URL(request.url).searchParams.get('runId');
    if (!runId) {
      return NextResponse.json(
        { success: false, error: 'Missing runId query parameter.' },
        { status: 400, headers: NO_STORE_HEADERS }
      );
    }

    const profile = await Repository.getMonitoredProfileById(id);
    if (!profile || !profile.linked_instagram_source_id) {
      return NextResponse.json(
        { success: false, error: 'Linked Apify source not found for profile.' },
        { status: 404, headers: NO_STORE_HEADERS }
      );
    }

    const collected = await NewReelMonitorService.collectMonitoringRunResult(
      profile.linked_instagram_source_id,
      runId
    );
    const updatedProfile = (await Repository.getMonitoredProfileById(id)) || profile;

    return NextResponse.json(
      {
        success: !collected.error,
        completed: collected.completed,
        apifyRunStatus: collected.status,
        newlyDiscoveredCount: collected.newlyDiscoveredCount ?? 0,
        message:
          collected.error ||
          collected.message ||
          `Apify run ${runId} status: ${collected.status}`,
        error: collected.error,
        profile: updatedProfile,
      },
      { headers: NO_STORE_HEADERS }
    );
  } catch (error) {
    return NextResponse.json(
      { success: false, error: sanitizeErrorMessage(error, 'Failed to poll profile Apify run.') },
      { status: 500, headers: NO_STORE_HEADERS }
    );
  }
}

export async function POST(
  request: NextRequest,
  context: { params: Promise<{ id: string }> }
) {
  const authError = requireAdminApi(request);
  if (authError) return authError;

  if (
    process.env.DISABLE_SCHEDULED_POLLING === 'true' ||
    process.env.PASSIVE_STAGING_MODE === 'true' ||
    process.env.PUBLISHING_PAUSED === 'true' ||
    process.env.ENVIRONMENT === 'staging'
  ) {
    return NextResponse.json(
      { success: false, error: 'Publishing and profile polling are currently paused.' },
      { status: 403, headers: NO_STORE_HEADERS }
    );
  }
  const automationCfg = await Repository.getAutomationSettings().catch(() => null);
  if (automationCfg?.publishing_paused) {
    return NextResponse.json(
      { success: false, error: 'Publishing and profile polling are currently paused (PUBLISHING_PAUSED).' },
      { status: 403, headers: NO_STORE_HEADERS }
    );
  }

  try {
    const { id } = await context.params;
    const origin = new URL(request.url).origin;
    const outcome = await NewReelMonitorService.checkProfileWithApifyFallback(id, {
      webhookBaseUrl: origin,
    });
    if (!outcome) {
      return NextResponse.json(
        { success: false, error: 'Monitored profile not found' },
        { status: 404, headers: NO_STORE_HEADERS }
      );
    }
    const { profile } = outcome;
    return NextResponse.json(
      {
        success: !outcome.error,
        message: outcome.error
          ? `@${profile.username}: ${outcome.error}`
          : outcome.apifyTriggered && outcome.apifyRunStatus === 'SUCCEEDED'
          ? `Apify discovered ${outcome.newlyDiscoveredCount ?? 0} new Reels for @${profile.username} (${profile.reels_detected_count} total).`
          : outcome.apifyTriggered
          ? `Promoted & triggered Apify discovery for @${profile.username} (Run ${outcome.runId}, status: ${outcome.apifyRunStatus}).`
          : `Checked @${profile.username}: ${profile.status_reason}`,
        error: outcome.error,
        apifyTriggered: outcome.apifyTriggered,
        runId: outcome.runId,
        apifyRunStatus: outcome.apifyRunStatus,
        newlyDiscoveredCount: outcome.newlyDiscoveredCount,
        profile,
      },
      { headers: NO_STORE_HEADERS }
    );
  } catch (error) {
    return NextResponse.json(
      { success: false, error: sanitizeErrorMessage(error, 'Failed to check profile.') },
      { status: 500, headers: NO_STORE_HEADERS }
    );
  }
}
