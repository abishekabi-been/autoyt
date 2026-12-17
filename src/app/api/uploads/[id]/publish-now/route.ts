import { NextRequest, NextResponse } from 'next/server';
import { requireAdminApi } from '@/lib/auth';
import { NO_STORE_HEADERS, sanitizeErrorMessage, sanitizeUploadJobForApi } from '@/lib/security';
import { Repository } from '@/server/db/repository';
import { PipelineService } from '@/server/services/pipelineService';
import { PublishingVisibility } from '@/types';

export async function POST(
  request: NextRequest,
  context: { params: Promise<{ id: string }> }
) {
  const authError = requireAdminApi(request);
  if (authError) return authError;

  const automationSettings = await Repository.getAutomationSettings().catch(() => null);
  if (
    process.env.PUBLISHING_PAUSED === 'true' ||
    automationSettings?.publishing_paused
  ) {
    return NextResponse.json(
      {
        success: false,
        mode: 'MANUAL_IMMEDIATE',
        code: 'PUBLISHING_PAUSED',
        manualPublishEnabled: false,
        error: 'Global publishing kill-switch is active (PUBLISHING_PAUSED). All uploads are blocked.',
      },
      { status: 403, headers: NO_STORE_HEADERS }
    );
  }
  if (!automationSettings?.manual_publish_enabled) {
    return NextResponse.json(
      {
        success: false,
        mode: 'MANUAL_IMMEDIATE',
        code: 'MANUAL_PUBLISH_AUTHORIZATION_REQUIRED',
        manualPublishEnabled: false,
        error:
          'Manual Immediate Publishing (Publish Now) authorization is OFF. Explicitly authorize manual publishing in Automation Controls before triggering Publish Now.',
      },
      { status: 403, headers: NO_STORE_HEADERS }
    );
  }

  let body: {
    confirmed?: boolean;
    visibility?: PublishingVisibility;
  } = {};

  try {
    body = (await request.json()) as typeof body;
  } catch {
    // Expect JSON payload with confirmed: true
  }

  if (body.confirmed !== true) {
    return NextResponse.json(
      {
        success: false,
        error:
          'Explicit final confirmation is required before Manual Immediate Publishing (Publish Now).',
      },
      { status: 400, headers: NO_STORE_HEADERS }
    );
  }

  const { id } = await context.params;

  try {
    const isStagingEnv =
      process.env.ENVIRONMENT === 'staging' ||
      process.env.PASSIVE_STAGING_MODE === 'true';

    const requestedVisibility: PublishingVisibility | undefined = isStagingEnv
      ? 'private'
      : body.visibility;

    const result = await PipelineService.publishJobNow(id, {
      confirmed: true,
      visibility: requestedVisibility,
    });

    const job = result.job;
    return NextResponse.json(
      {
        success: true,
        mode: result.mode,
        duplicatePrevented: Boolean(result.duplicatePrevented),
        message: result.duplicatePrevented
          ? `Reel #${job.shortcode || job.reel_id} was already published to YouTube (${job.youtube_video_id}). Duplicate upload prevented.`
          : `Reel #${job.shortcode || job.reel_id} published immediately via Manual Publish Now (${job.youtube_privacy_status || 'private'}) without modifying the automated schedule.`,
        youtube_video_id: job.youtube_video_id,
        youtube_video_url: job.youtube_video_url,
        youtube_privacy_status: job.youtube_privacy_status,
        drive_file_id: job.drive_file_id,
        drive_file_url: job.drive_file_url,
        job: sanitizeUploadJobForApi(job),
      },
      { headers: NO_STORE_HEADERS }
    );
  } catch (err) {
    const latestJob = await Repository.getUploadJobById(id).catch(() => null);
    const safeMsg = sanitizeErrorMessage(err, 'Manual immediate publishing failed.');

    const status = /MANUAL_PUBLISH_AUTHORIZATION_REQUIRED/i.test(safeMsg)
      ? 403
      : /not found/i.test(safeMsg)
      ? 404
      : /CONCURRENT_PUBLISH_LOCKED|already actively uploading|locked|AI_METADATA_REQUIRED|Compliance block|must be archived/i.test(safeMsg)
      ? 409
      : /Daily publishing limit|Weekly publishing limit/i.test(safeMsg)
      ? 429
      : 500;

    return NextResponse.json(
      {
        success: false,
        mode: 'MANUAL_IMMEDIATE',
        error: safeMsg,
        job: latestJob ? sanitizeUploadJobForApi(latestJob) : null,
      },
      { status, headers: NO_STORE_HEADERS }
    );
  }
}
