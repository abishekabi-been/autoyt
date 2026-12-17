import { NextRequest, NextResponse } from 'next/server';
import { requireAdminApi } from '@/lib/auth';
import {
  NO_STORE_HEADERS,
  evaluatePassiveSafetyPolicy,
  isProductionRuntime,
  sanitizeErrorMessage,
  sanitizeUploadJobForApi,
} from '@/lib/security';
import { Repository } from '@/server/db/repository';
import { PipelineService } from '@/server/services/pipelineService';
import { isGoogleConnected } from '@/server/services/googleAuthService';
import { isValidPublicMediaUrl } from '@/server/media/MediaResolver';
import { redactMediaUrl } from '@/server/media/streamValidation';

export async function POST(
  request: NextRequest,
  context: { params: Promise<{ id: string }> }
) {
  const authError = requireAdminApi(request);
  if (authError) return authError;

  let body: {
    directVideoUrl?: string;
    captionOverride?: string;
    visibility?: 'public' | 'unlisted' | 'private';
    controlledOneTimeUpload?: boolean;
  } = {};

  try {
    body = (await request.json()) as typeof body;
  } catch {
    // Empty body is acceptable for standard retry
  }

  if (isProductionRuntime() && body.controlledOneTimeUpload) {
    return NextResponse.json(
      { success: false, error: 'Controlled one-time upload bypass is strictly forbidden in production.' },
      { status: 403, headers: NO_STORE_HEADERS }
    );
  }

  const safety = evaluatePassiveSafetyPolicy();
  const automationCfg = await Repository.getAutomationSettings().catch(() => null);
  const isStagingRestricted =
    safety.automaticUploadsRestricted ||
    Boolean(automationCfg?.publishing_paused) ||
    process.env.ENVIRONMENT === 'staging';

  if (isStagingRestricted && !body.controlledOneTimeUpload) {
    return NextResponse.json(
      { success: false, error: 'Publishing and job retries initiating external uploads are currently paused.' },
      { status: 403, headers: NO_STORE_HEADERS }
    );
  }

  try {
    const { id } = await context.params;
    const existingJob = await Repository.getUploadJobById(id);
    if (!existingJob) {
      return NextResponse.json(
        { success: false, error: 'Job not found' },
        { status: 404, headers: NO_STORE_HEADERS }
      );
    }

    const effectiveVisibility = isStagingRestricted ? 'private' : body.visibility;

    if (body.controlledOneTimeUpload) {
      await Repository.logActivity(
        'JOB_RETRIED',
        `Controlled one-time upload triggered from UI for existing job ${id} (${existingJob.shortcode || existingJob.reel_id}) with schedule remaining paused`,
        existingJob.account_username,
        {
          jobId: id,
          shortcode: existingJob.shortcode || null,
          visibility: effectiveVisibility || 'private',
          controlledOneTimeUpload: true,
        }
      );
    }

    if (body.directVideoUrl) {
      const urlCheck = isValidPublicMediaUrl(body.directVideoUrl);
      if (!urlCheck.isValid) {
        return NextResponse.json(
          { success: false, error: `Invalid media URL: ${urlCheck.error}` },
          { status: 400, headers: NO_STORE_HEADERS }
        );
      }
      await Repository.logActivity(
        'JOB_RETRIED',
        `Authorized direct media stream attached to existing job ${id} (${existingJob.shortcode || existingJob.reel_id})`,
        existingJob.account_username,
        {
          jobId: id,
          shortcode: existingJob.shortcode || null,
          mediaSource: redactMediaUrl(body.directVideoUrl),
          visibility: effectiveVisibility || 'private',
        }
      );
    }

    const connected = await isGoogleConnected();
    if (connected && (existingJob.original_reel_url?.startsWith('http') || body.directVideoUrl)) {
      try {
        const completedJob = await PipelineService.retryJob(id, {
          directVideoUrl: body.directVideoUrl,
          captionOverride: body.captionOverride,
          visibility: effectiveVisibility,
          controlledOneTimeUpload: Boolean(body.controlledOneTimeUpload),
          requireAiMetadata: true,
        });
        return NextResponse.json(
          {
            success: true,
            controlledOneTimeUpload: Boolean(body.controlledOneTimeUpload),
            message: body.controlledOneTimeUpload
              ? `Controlled one-time upload completed for Reel #${completedJob.shortcode || id} (schedule remains paused).`
              : `Job ${id} retried and completed successfully.`,
            drive_file_id: completedJob.drive_file_id,
            drive_file_url: completedJob.drive_file_url,
            youtube_video_id: completedJob.youtube_video_id,
            youtube_video_url: completedJob.youtube_video_url,
            youtube_privacy_status: completedJob.youtube_privacy_status,
            job: sanitizeUploadJobForApi(completedJob),
          },
          { headers: NO_STORE_HEADERS }
        );
      } catch (uploadErr) {
        // Updated by retryJob on failure
        const failedJob = await Repository.getUploadJobById(id);
        return NextResponse.json(
          {
            success: false,
            error: sanitizeErrorMessage(uploadErr, 'Upload retry failed.'),
            job: failedJob ? sanitizeUploadJobForApi(failedJob) : null,
          },
          { status: 500, headers: NO_STORE_HEADERS }
        );
      }
    }

    // Default fallback retry registration
    const job = await Repository.retryUploadJob(id);

    return NextResponse.json(
      {
        success: true,
        message: `Retrying upload job for reel on @${job?.account_username}`,
        job: job ? sanitizeUploadJobForApi(job) : null,
      },
      { headers: NO_STORE_HEADERS }
    );
  } catch (error) {
    return NextResponse.json(
      { success: false, error: sanitizeErrorMessage(error, 'Failed to retry upload job.') },
      { status: 500, headers: NO_STORE_HEADERS }
    );
  }
}
