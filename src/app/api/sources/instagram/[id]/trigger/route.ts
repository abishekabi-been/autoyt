import { NextRequest, NextResponse } from 'next/server';
import { requireAdminApi } from '@/lib/auth';
import { NO_STORE_HEADERS, evaluatePassiveSafetyPolicy, sanitizeErrorMessage } from '@/lib/security';
import { Repository } from '@/server/db/repository';
import { NewReelMonitorService } from '@/server/services/newReelMonitorService';

export const runtime = 'nodejs';

/**
 * POST /api/sources/instagram/[id]/trigger
 * Manually triggers an immediate scrape run for the specified source.
 */
export async function POST(
  req: NextRequest,
  { params }: { params: Promise<{ id: string }> }
) {
  const authError = requireAdminApi(req);
  if (authError) return authError;

  const safety = evaluatePassiveSafetyPolicy();
  const automation = await Repository.getAutomationSettings().catch(() => null);
  if (safety.scheduledPollingDisabled || automation?.publishing_paused) {
    return NextResponse.json(
      { success: false, error: 'Automation and source polling are currently paused (PUBLISHING_PAUSED).' },
      { status: 403, headers: NO_STORE_HEADERS }
    );
  }

  try {
    const { id } = await params;
    const url = new URL(req.url);
    const origin = url.origin;

    const result = await NewReelMonitorService.triggerMonitoringRun(id, {
      webhookBaseUrl: origin,
    });

    if (result.success) {
      return NextResponse.json(
        {
          success: true,
          message: `Scrape run initiated successfully (Run ID: ${result.runId}).`,
          runId: result.runId,
        },
        { headers: NO_STORE_HEADERS }
      );
    } else {
      return NextResponse.json(
        { success: false, error: sanitizeErrorMessage(result.error, 'Failed to trigger run') },
        { status: 400, headers: NO_STORE_HEADERS }
      );
    }
  } catch (err: unknown) {
    return NextResponse.json(
      { success: false, error: sanitizeErrorMessage(err, 'Trigger error') },
      { status: 500, headers: NO_STORE_HEADERS }
    );
  }
}
