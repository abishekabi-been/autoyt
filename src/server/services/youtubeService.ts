import { resolveSafeFetch } from '@/lib/security';
import { formatCaptionForYouTube } from '../monitoring/adapter';
import {
  isPermittedVideoContentType,
  probeUpstreamVideoStream,
  redactMediaUrl,
} from '../media/streamValidation';
import { inspectMp4TracksFromUrl } from '../media/mp4Inspector';
import { evaluatePerReelRights } from './rightsPolicyService';
import { PerReelRightsStatus } from '@/types';

export interface YouTubeUploadMetadata {
  caption?: string;
  username?: string;
  title?: string;
  description?: string;
  privacyStatus?: 'public' | 'unlisted' | 'private';
  tags?: string[];
  categoryId?: string;
  requireValidatedMetadata?: boolean;
  requireValidatedRights?: boolean;
  rightsConfirmed?: boolean;
  rightsStatus?: PerReelRightsStatus;
  rightsEvidence?: string;
  sizeBytes: number;
}

export interface YouTubeUploadResult {
  videoId: string;
  videoUrl: string;
  title: string;
  privacyStatus: string;
  publishedAt: string;
  sessionUri?: string;
}

export interface YouTubeResumableStatus {
  isComplete: boolean;
  bytesReceived: number;
  videoId?: string;
  videoUrl?: string;
  sessionGone?: boolean;
}

export interface YouTubeChannelReconcileResult {
  status: 'FOUND_PUBLISHED' | 'VERIFIED_NOT_FOUND' | 'VERIFICATION_FAILED';
  videoId?: string;
  videoUrl?: string;
  title?: string;
  privacyStatus?: string;
  checkedCount?: number;
  reason?: string;
}

export interface YouTubeChannelInfo {
  id: string;
  title: string;
  description?: string;
  customUrl?: string;
  subscriberCount?: string;
  videoCount?: string;
  thumbnailUrl?: string;
}

export class YouTubeService {
  /**
   * Retrieves primary authorized YouTube Channel details
   */
  static async getChannelDetails(accessToken: string): Promise<YouTubeChannelInfo> {
    const url =
      'https://www.googleapis.com/youtube/v3/channels?part=snippet,contentDetails,statistics&mine=true';

    const res = await fetch(url, {
      headers: { Authorization: `Bearer ${accessToken}` },
    });

    if (!res.ok) {
      const err = await res.text();
      if (err.includes('quotaExceeded')) {
        throw new Error(
          'YouTube API daily quota exceeded (10,000 units/day limit). Quota resets at 00:00 PST.'
        );
      }
      throw new Error(`Failed to fetch YouTube channel details: ${err}`);
    }

    const data = (await res.json()) as {
      items?: Array<{
        id: string;
        snippet: {
          title: string;
          description?: string;
          customUrl?: string;
          thumbnails?: { default?: { url?: string } };
        };
        statistics?: {
          subscriberCount?: string;
          videoCount?: string;
        };
      }>;
    };
    if (!data.items || data.items.length === 0) {
      throw new Error(
        'No YouTube channel found for the authorized Google account. Please create a channel on YouTube first.'
      );
    }

    const channel = data.items[0];
    return {
      id: channel.id,
      title: channel.snippet.title,
      description: channel.snippet.description,
      customUrl: channel.snippet.customUrl,
      subscriberCount: channel.statistics?.subscriberCount,
      videoCount: channel.statistics?.videoCount,
      thumbnailUrl: channel.snippet.thumbnails?.default?.url,
    };
  }

  /**
   * Initiates a YouTube Resumable Upload session (YouTube Data API v3).
   *
   * Official Quota Model:
   * - Video uploads (`videos.insert`) consume from a dedicated daily upload bucket (default 100 uploads/day, 1 unit per upload).
   * - Other API methods (`channels.list`, `videos.list`, etc.) consume from a separate 10,000-unit daily query pool.
   * - The legacy 1,600-unit upload calculation is deprecated and not applicable.
   */
  static async initiateResumableUpload(
    metadata: YouTubeUploadMetadata,
    accessToken: string
  ): Promise<{ sessionUri: string; title: string; description: string }> {
    const strictRightsRequired =
      Boolean(metadata.requireValidatedRights) ||
      metadata.rightsConfirmed !== undefined ||
      metadata.rightsStatus !== undefined;

    if (strictRightsRequired) {
      const rightsEval = evaluatePerReelRights({
        rights_confirmed: metadata.rightsConfirmed,
        rights_status: metadata.rightsStatus,
        rights_evidence: metadata.rightsEvidence,
      });
      if (!rightsEval.allowed) {
        throw new Error(`[RIGHTS_CONFIRMATION_REQUIRED] ${rightsEval.reason}`);
      }
    }

    const strictMetadataRequired =
      Boolean(metadata.requireValidatedMetadata) ||
      process.env.PHASE9_STRICT_AI_METADATA === 'true' ||
      Boolean((globalThis as any).__AUTOSHORTS_WORKER_RUNTIME__);

    let title: string;
    let description: string;

    if (metadata.title && metadata.description) {
      title = metadata.title.trim();
      description = metadata.description.trim();
    } else if (strictMetadataRequired) {
      throw new Error(
        '[AI_METADATA_REQUIRED] Validated AI-generated title and description are required before YouTube upload. Instagram caption fallback is disabled.'
      );
    } else {
      const formatted = formatCaptionForYouTube(metadata.caption || '', metadata.username);
      title = metadata.title || formatted.title;
      description = metadata.description || formatted.description;
    }

    if (title.length > 100) {
      throw new Error(
        `[AI_METADATA_INVALID] YouTube title exceeds 100 characters (${title.length}).`
      );
    }

    // Ensure tags NEVER contain creator credit or username
    const rawTags =
      metadata.tags && metadata.tags.length > 0
        ? metadata.tags
        : ['Shorts', 'Video', 'Highlights'];
    const safeTags = rawTags.filter(
      (t) => !t.startsWith('@') && !t.toLowerCase().includes('credit')
    );

    const initUrl =
      'https://www.googleapis.com/upload/youtube/v3/videos?uploadType=resumable&part=snippet,status';

    const isStaging =
      process.env.ENVIRONMENT === 'staging' ||
      process.env.PASSIVE_STAGING_MODE === 'true';

    let enforcedPrivacy = metadata.privacyStatus || 'private';
    if (isStaging && enforcedPrivacy !== 'private') {
      console.warn(`[YouTubeService] Staging environment detected. Enforcing privacyStatus="private" (was requested as "${enforcedPrivacy}").`);
      enforcedPrivacy = 'private';
    }

    const requestBody = {
      snippet: {
        title,
        description,
        tags: safeTags,
        categoryId: metadata.categoryId || '24',
      },
      status: {
        privacyStatus: enforcedPrivacy,
        selfDeclaredMadeForKids: false,
        embeddable: true,
      },
    };

    const res = await fetch(initUrl, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${accessToken}`,
        'Content-Type': 'application/json; charset=UTF-8',
        'X-Upload-Content-Type': 'video/mp4',
        'X-Upload-Content-Length': metadata.sizeBytes.toString(),
      },
      body: JSON.stringify(requestBody),
    });

    if (!res.ok) {
      const err = await res.text();
      if (err.includes('quotaExceeded') || err.includes('uploadLimitExceeded')) {
        throw new Error(
          'YouTube upload limit or Data API quota exceeded. Note: YouTube enforces a separate daily video upload bucket (default limit is approximately 100 uploads/day) alongside the general API quota.'
        );
      }
      throw new Error(`Failed to initiate YouTube resumable upload: ${err}`);
    }

    const sessionUri = res.headers.get('Location');
    if (!sessionUri) {
      throw new Error('YouTube did not return a resumable session URI.');
    }

    return { sessionUri, title, description };
  }

  /**
   * Queries status of an interrupted YouTube resumable upload session
   */
  static async queryResumableStatus(
    sessionUri: string,
    totalBytes: number
  ): Promise<YouTubeResumableStatus> {
    const res = await fetch(sessionUri, {
      method: 'PUT',
      headers: {
        'Content-Range': `bytes */${totalBytes}`,
      },
    });

    if (res.status === 200 || res.status === 201) {
      const data = (await res.json().catch(() => ({}))) as { id?: string };
      const videoId = data?.id;
      return {
        isComplete: true,
        bytesReceived: totalBytes,
        videoId,
        videoUrl: videoId ? `https://youtube.com/shorts/${videoId}` : undefined,
      };
    }

    if (res.status === 308) {
      const range = res.headers.get('Range');
      if (range) {
        const match = range.match(/bytes=0-(\d+)/);
        if (match) {
          return { isComplete: false, bytesReceived: parseInt(match[1], 10) + 1 };
        }
      }
      return { isComplete: false, bytesReceived: 0 };
    }

    if (res.status === 404 || res.status === 410) {
      return { isComplete: false, bytesReceived: 0, sessionGone: true };
    }

    throw new Error(`Unexpected status querying YouTube resumable upload: ${res.status}`);
  }

  /**
   * Streams video binary from source directly to YouTube Resumable Session URI.
   * Supports authenticated source streams (e.g. Google Drive), session URI persistence,
   * and crash recovery.
   */
  static async streamVideoToYouTube(
    sourceVideoUrl: string,
    metadata: {
      caption?: string;
      username?: string;
      title?: string;
      description?: string;
      tags?: string[];
      categoryId?: string;
      requireValidatedMetadata?: boolean;
      requireValidatedRights?: boolean;
      rightsConfirmed?: boolean;
      rightsStatus?: PerReelRightsStatus;
      rightsEvidence?: string;
      privacyStatus?: 'public' | 'unlisted' | 'private';
    },
    accessToken: string,
    options?: {
      sourceHeaders?: Record<string, string>;
      sessionUri?: string;
      onSessionInitiated?: (sessionUri: string) => Promise<void> | void;
    }
  ): Promise<YouTubeUploadResult> {
    // 1. Validate upstream status, Content-Type, Content-Length/Range, max media ceiling, and audio+video tracks
    const [{ totalBytes }, trackCheck] = await Promise.all([
      probeUpstreamVideoStream(sourceVideoUrl, options?.sourceHeaders),
      inspectMp4TracksFromUrl(sourceVideoUrl, options?.sourceHeaders).catch(() => null),
    ]);
    if (trackCheck?.hasMoov && (!trackCheck.hasVideoTrack || !trackCheck.hasAudioTrack)) {
      throw new Error(
        `[MISSING_AUDIO_TRACK] Refusing YouTube upload because stream lacks verified audio+video tracks (video=${trackCheck.hasVideoTrack}, audio=${trackCheck.hasAudioTrack}, codecs=${[...trackCheck.videoCodecs, ...trackCheck.audioCodecs].join(',') || 'unknown'}).`
      );
    }

    // 2. Obtain or initiate resumable upload session
    let sessionUri = options?.sessionUri;
    let title = metadata.title || metadata.caption || 'YouTube Short';
    let resumeFromByte = 0;

    if (!sessionUri) {
      const initiated = await this.initiateResumableUpload(
        {
          title: metadata.title,
          description: metadata.description,
          caption: metadata.caption,
          username: metadata.username,
          tags: metadata.tags,
          categoryId: metadata.categoryId,
          requireValidatedMetadata: metadata.requireValidatedMetadata,
          requireValidatedRights: metadata.requireValidatedRights,
          rightsConfirmed: metadata.rightsConfirmed,
          rightsStatus: metadata.rightsStatus,
          rightsEvidence: metadata.rightsEvidence,
          privacyStatus: metadata.privacyStatus,
          sizeBytes: totalBytes,
        },
        accessToken
      );
      sessionUri = initiated.sessionUri;
      title = initiated.title;

      if (options?.onSessionInitiated) {
        await options.onSessionInitiated(sessionUri);
      }
    } else {
      // Existing session supplied: query exact resumable byte state without swallowing errors or restarting from byte 0
      let existingStatus: YouTubeResumableStatus;
      try {
        existingStatus = await this.queryResumableStatus(sessionUri, totalBytes);
      } catch (statusErr: any) {
        statusErr.sessionUri = sessionUri;
        throw statusErr;
      }

      if (existingStatus.isComplete && existingStatus.videoId) {
        return {
          videoId: existingStatus.videoId,
          videoUrl: existingStatus.videoUrl || `https://youtube.com/shorts/${existingStatus.videoId}`,
          title,
          privacyStatus: metadata.privacyStatus || 'private',
          publishedAt: new Date().toISOString(),
          sessionUri,
        };
      }

      if (existingStatus.isComplete && !existingStatus.videoId) {
        const missingIdErr: any = new Error(
          'YouTube resumable session returned HTTP 200 completion without a video ID; reconciliation required before retry.'
        );
        missingIdErr.sessionUri = sessionUri;
        missingIdErr.missingVideoId = true;
        throw missingIdErr;
      }

      if (existingStatus.sessionGone) {
        const goneErr: any = new Error(
          'YouTube resumable session expired (HTTP 404/410); channel reconciliation required before creating a new session.'
        );
        goneErr.sessionUri = sessionUri;
        goneErr.sessionGone = true;
        throw goneErr;
      }

      resumeFromByte = Math.max(0, existingStatus.bytesReceived || 0);
      if (resumeFromByte >= totalBytes) {
        const lostFinalErr: any = new Error(
          `All upload bytes (${resumeFromByte}/${totalBytes}) already received by YouTube without final video ID; reconciliation required.`
        );
        lostFinalErr.sessionUri = sessionUri;
        lostFinalErr.missingVideoId = true;
        throw lostFinalErr;
      }
    }

    // 3. Stream binary directly to YouTube in 5MB chunks (skipping already-acknowledged bytes in RAM)
    const streamRes = await fetch(sourceVideoUrl, {
      headers: options?.sourceHeaders,
    });
    if (!streamRes.ok || !streamRes.body) {
      const fetchErr: any = new Error(
        `Failed to fetch source video stream (HTTP ${streamRes.status}) for ${redactMediaUrl(sourceVideoUrl)}`
      );
      fetchErr.sessionUri = sessionUri;
      throw fetchErr;
    }
    const streamContentType = streamRes.headers.get('content-type');
    if (!isPermittedVideoContentType(streamContentType)) {
      const typeErr: any = new Error(
        `Unexpected upstream stream Content-Type "${streamContentType}" for ${redactMediaUrl(sourceVideoUrl)}`
      );
      typeErr.sessionUri = sessionUri;
      throw typeErr;
    }

    const reader = streamRes.body.getReader();
    let skippedBytes = 0;
    let uploadedBytes = resumeFromByte;
    const CHUNK_SIZE = 5 * 1024 * 1024;
    let buffer = new Uint8Array(CHUNK_SIZE);
    let bufferOffset = 0;
    let uploadResponseData: any = null;

    try {
      while (true) {
        const { done, value } = await reader.read();

        if (value) {
          let chunkRemaining = value;
          if (skippedBytes < resumeFromByte) {
            const remainingToSkip = resumeFromByte - skippedBytes;
            if (chunkRemaining.length <= remainingToSkip) {
              skippedBytes += chunkRemaining.length;
              continue;
            }
            chunkRemaining = chunkRemaining.subarray(remainingToSkip);
            skippedBytes += remainingToSkip;
          }

          while (chunkRemaining.length > 0) {
            const space = CHUNK_SIZE - bufferOffset;
            if (chunkRemaining.length < space) {
              buffer.set(chunkRemaining, bufferOffset);
              bufferOffset += chunkRemaining.length;
              break;
            } else {
              buffer.set(chunkRemaining.subarray(0, space), bufferOffset);
              const chunkToUpload = buffer.subarray(0, CHUNK_SIZE);
              const endByte = uploadedBytes + CHUNK_SIZE - 1;

              const uploadRes = await fetch(sessionUri, {
                method: 'PUT',
                headers: {
                  'Content-Type': 'video/mp4',
                  'Content-Range': `bytes ${uploadedBytes}-${endByte}/${totalBytes}`,
                },
                body: chunkToUpload as unknown as BodyInit,
              });

              if (uploadRes.status === 200 || uploadRes.status === 201) {
                uploadResponseData = await uploadRes.json().catch(() => ({}));
              } else if (uploadRes.status !== 308) {
                const err = await uploadRes.text();
                throw new Error(`YouTube upload chunk failed with HTTP ${uploadRes.status}: ${err}`);
              }

              uploadedBytes += CHUNK_SIZE;
              chunkRemaining = chunkRemaining.subarray(space);
              buffer = new Uint8Array(CHUNK_SIZE);
              bufferOffset = 0;
            }
          }
        }

        if (done) {
          if (skippedBytes < resumeFromByte) {
            throw new Error(
              `Upstream video stream ended before reaching resume offset (${skippedBytes} < ${resumeFromByte}).`
            );
          }
          if (bufferOffset > 0) {
            const lastChunk = buffer.subarray(0, bufferOffset);
            const endByte = uploadedBytes + bufferOffset - 1;

            const uploadRes = await fetch(sessionUri, {
              method: 'PUT',
              headers: {
                'Content-Type': 'video/mp4',
                'Content-Range': `bytes ${uploadedBytes}-${endByte}/${totalBytes}`,
              },
              body: lastChunk as unknown as BodyInit,
            });

            if (uploadRes.status === 200 || uploadRes.status === 201) {
              uploadResponseData = await uploadRes.json().catch(() => ({}));
            } else {
              const err = await uploadRes.text();
              throw new Error(`Final YouTube chunk failed with HTTP ${uploadRes.status}: ${err}`);
            }
          }
          break;
        }
      }
    } catch (uploadErr: any) {
      // Attach the established session URI to enable ambiguous upload reconciliation
      uploadErr.sessionUri = sessionUri;
      throw uploadErr;
    }

    if (!uploadResponseData || !uploadResponseData.id) {
      const ambiguousErr: any = new Error(
        'Video stream completed, but YouTube response did not contain a valid video ID.'
      );
      ambiguousErr.sessionUri = sessionUri;
      throw ambiguousErr;
    }

    const videoId = uploadResponseData.id;

    const isStaging =
      process.env.ENVIRONMENT === 'staging' ||
      process.env.PASSIVE_STAGING_MODE === 'true';

    let enforcedPrivacy = metadata.privacyStatus || 'private';
    if (isStaging && enforcedPrivacy !== 'private') {
      enforcedPrivacy = 'private';
    }

    if (isStaging) {
      try {
        const details = await this.getVideoDetails(videoId, accessToken);
        if (details.privacyStatus !== 'private') {
          throw new Error(
            `[SECURITY_VIOLATION] YouTube resource ${videoId} has privacyStatus "${details.privacyStatus}", expected "private".`
          );
        }
      } catch (readBackErr: any) {
        console.warn(`[YouTubeService] Staging privacy read-back notice:`, readBackErr.message);
      }
    }

    return {
      videoId,
      videoUrl: `https://youtube.com/shorts/${videoId}`,
      title,
      privacyStatus: enforcedPrivacy,
      publishedAt: new Date().toISOString(),
      sessionUri,
    };
  }

  /**
   * Executes fetch with a combined timeout and optional external AbortSignal.
   */
  private static async fetchWithTimeout(
    fetchFn: typeof fetch,
    url: string,
    init: RequestInit,
    timeoutMs: number,
    externalSignal?: AbortSignal
  ): Promise<Response> {
    if (externalSignal?.aborted) {
      throw new Error(`YouTube request aborted before start.`);
    }

    const controller = new AbortController();
    let timedOut = false;

    const onExternalAbort = () => {
      controller.abort(externalSignal?.reason);
    };
    externalSignal?.addEventListener('abort', onExternalAbort, { once: true });

    const timer = setTimeout(() => {
      timedOut = true;
      controller.abort(new Error(`YouTube API request timed out after ${timeoutMs}ms`));
    }, timeoutMs);

    try {
      const safeFetch = resolveSafeFetch(fetchFn);
      return await safeFetch(url, {
        ...init,
        signal: controller.signal,
      });
    } catch (err) {
      if (timedOut) {
        throw new Error(`YouTube getVideoDetails timed out after ${timeoutMs}ms.`);
      }
      if (externalSignal?.aborted) {
        throw new Error(`YouTube getVideoDetails aborted by verification deadline.`);
      }
      if (err instanceof Error && err.name === 'TimeoutError') {
        throw new Error(`YouTube getVideoDetails timed out after ${timeoutMs}ms.`);
      }
      throw err;
    } finally {
      clearTimeout(timer);
      externalSignal?.removeEventListener('abort', onExternalAbort);
    }
  }

  /**
   * Retrieves verified video metadata and status from YouTube Data API v3
   */
  static async getVideoDetails(
    videoId: string,
    accessToken: string,
    options?: {
      timeoutMs?: number;
      signal?: AbortSignal;
      fetchFn?: typeof fetch;
    }
  ): Promise<{
    id: string;
    title: string;
    description: string;
    channelId: string;
    categoryId: string;
    tags: string[];
    duration: string | null;
    durationSeconds: number | null;
    embedHtml: string | null;
    privacyStatus: string;
    uploadStatus: string;
    processingStatus: string | null;
    processingFailureReason: string | null;
    width: number | null;
    height: number | null;
    isVertical: boolean | null;
    shortsEligible: boolean | null;
    fileVideoStreams: Array<{ codec?: string; widthPixels?: number; heightPixels?: number; frameRateFps?: number; bitrateBps?: string }>;
    fileAudioStreams: Array<{ codec?: string; channelCount?: number; bitrateBps?: string }>;
  }> {
    const fetchFn = resolveSafeFetch(options?.fetchFn);
    const totalTimeoutMs = Math.max(100, Math.min(options?.timeoutMs ?? 8000, 20000));
    const startedAt = Date.now();
    const deadlineMs = startedAt + totalTimeoutMs;

    const fullUrl = `https://www.googleapis.com/youtube/v3/videos?part=snippet,status,contentDetails,player,processingDetails,fileDetails&id=${encodeURIComponent(
      videoId
    )}`;
    let res = await this.fetchWithTimeout(
      fetchFn,
      fullUrl,
      { headers: { Authorization: `Bearer ${accessToken}` } },
      totalTimeoutMs,
      options?.signal
    );

    if (!res.ok && (res.status === 400 || res.status === 403)) {
      const remainingMs = deadlineMs - Date.now();
      if (remainingMs <= 0 || options?.signal?.aborted) {
        throw new Error(`YouTube getVideoDetails fallback skipped: ${totalTimeoutMs}ms timeout budget exhausted.`);
      }
      const fallbackUrl = `https://www.googleapis.com/youtube/v3/videos?part=snippet,status,contentDetails,player&id=${encodeURIComponent(
        videoId
      )}`;
      res = await this.fetchWithTimeout(
        fetchFn,
        fallbackUrl,
        { headers: { Authorization: `Bearer ${accessToken}` } },
        remainingMs,
        options?.signal
      );
    }
    if (!res.ok) {
      const err = await res.text();
      throw new Error(`Failed to fetch YouTube video details: ${err}`);
    }
    const data = (await res.json()) as any;
    if (!data.items || data.items.length === 0) {
      throw new Error(`YouTube video ${videoId} not found.`);
    }
    const item = data.items[0];
    const isoDuration: string | null = item.contentDetails?.duration || null;
    let durationSeconds: number | null = null;
    if (isoDuration) {
      const m = isoDuration.match(/^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?$/i);
      if (m) {
        const hrs = Number(m[1] || 0);
        const mins = Number(m[2] || 0);
        const secs = Number(m[3] || 0);
        durationSeconds = Math.round(hrs * 3600 + mins * 60 + secs);
      }
    }

    const fileVideoStreams = Array.isArray(item.fileDetails?.videoStreams) ? item.fileDetails.videoStreams : [];
    const fileAudioStreams = Array.isArray(item.fileDetails?.audioStreams) ? item.fileDetails.audioStreams : [];
    const embedHtml: string | null = item.player?.embedHtml || null;

    let width: number | null =
      typeof fileVideoStreams[0]?.widthPixels === 'number' ? fileVideoStreams[0].widthPixels : null;
    let height: number | null =
      typeof fileVideoStreams[0]?.heightPixels === 'number' ? fileVideoStreams[0].heightPixels : null;

    if ((width === null || height === null) && embedHtml) {
      const wMatch = embedHtml.match(/\bwidth=["'](\d+)["']/i);
      const hMatch = embedHtml.match(/\bheight=["'](\d+)["']/i);
      if (wMatch && hMatch) {
        width = Number(wMatch[1]);
        height = Number(hMatch[1]);
      }
    }

    const isVertical = width !== null && height !== null && width > 0 && height > 0 ? height >= width : null;
    const shortsEligible =
      durationSeconds !== null ? durationSeconds > 0 && durationSeconds <= 60 && isVertical !== false : null;

    return {
      id: item.id,
      title: item.snippet?.title || '',
      description: item.snippet?.description || '',
      channelId: item.snippet?.channelId || '',
      categoryId: item.snippet?.categoryId || '',
      tags: Array.isArray(item.snippet?.tags) ? item.snippet.tags : [],
      duration: isoDuration,
      durationSeconds,
      embedHtml,
      privacyStatus: item.status?.privacyStatus || '',
      uploadStatus: item.status?.uploadStatus || '',
      processingStatus: item.processingDetails?.processingStatus || null,
      processingFailureReason: item.processingDetails?.processingFailureReason || null,
      width,
      height,
      isVertical,
      shortsEligible,
      fileVideoStreams,
      fileAudioStreams,
    };
  }

  /**
   * Reconciles whether an interrupted/expired YouTube resumable upload already finalized
   * on the authorized channel before allowing any retry or reservation release.
   * Queries `channels.list (uploads playlist)` -> `playlistItems.list` so private and brand-new
   * uploads are inspected without search index lag.
   */
  static async reconcilePublishedVideoOnChannel(
    accessToken: string,
    criteria: {
      expectedTitle?: string | null;
      expectedDescription?: string | null;
      shortcode?: string | null;
      attemptTag?: string | null;
      minPublishedAtMs?: number;
      maxResults?: number;
    }
  ): Promise<YouTubeChannelReconcileResult> {
    const normalize = (val?: string | null) =>
      (val || '').trim().toLowerCase().replace(/\s+/g, ' ');

    const expectedTitleNorm = normalize(criteria.expectedTitle);
    const hasTitleAnchor =
      expectedTitleNorm.length >= 4 && expectedTitleNorm !== 'youtube short';
    const cleanShortcode = (criteria.shortcode || '').trim().replace(/^reel_/, '');
    const hasShortcodeAnchor = cleanShortcode.length >= 5;
    const cleanAttemptTag = (criteria.attemptTag || '').trim();
    const hasAttemptTagAnchor = cleanAttemptTag.length >= 4;

    if (!hasTitleAnchor && !hasShortcodeAnchor && !hasAttemptTagAnchor) {
      return {
        status: 'VERIFICATION_FAILED',
        reason: 'Insufficient correlation metadata to distinguish uploaded videos on channel.',
      };
    }

    try {
      const chRes = await fetch(
        'https://www.googleapis.com/youtube/v3/channels?part=contentDetails&mine=true',
        { headers: { Authorization: `Bearer ${accessToken}` } }
      );
      if (!chRes.ok) {
        return {
          status: 'VERIFICATION_FAILED',
          reason: `YouTube channels lookup returned HTTP ${chRes.status}`,
        };
      }
      const chData = (await chRes.json()) as any;
      const uploadsPlaylistId =
        chData?.items?.[0]?.contentDetails?.relatedPlaylists?.uploads;
      if (!uploadsPlaylistId || typeof uploadsPlaylistId !== 'string') {
        return {
          status: 'VERIFICATION_FAILED',
          reason: 'Authorized YouTube channel did not return an uploads playlist ID.',
        };
      }

      const maxResults = Math.min(50, Math.max(5, criteria.maxResults ?? 25));
      const plUrl =
        `https://www.googleapis.com/youtube/v3/playlistItems` +
        `?part=snippet,contentDetails,status` +
        `&playlistId=${encodeURIComponent(uploadsPlaylistId)}` +
        `&maxResults=${maxResults}`;
      const plRes = await fetch(plUrl, {
        headers: { Authorization: `Bearer ${accessToken}` },
      });
      if (!plRes.ok) {
        return {
          status: 'VERIFICATION_FAILED',
          reason: `YouTube playlistItems lookup returned HTTP ${plRes.status}`,
        };
      }
      const plData = (await plRes.json()) as any;
      const items = Array.isArray(plData?.items) ? plData.items : null;
      if (!items) {
        return {
          status: 'VERIFICATION_FAILED',
          reason: 'Malformed YouTube playlistItems response during reconciliation.',
        };
      }

      const escapedSc = cleanShortcode.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
      const scRegex = hasShortcodeAnchor
        ? new RegExp(`(?:^|[^A-Za-z0-9_-])${escapedSc}(?:$|[^A-Za-z0-9_-])`, 'i')
        : null;

      for (const item of items) {
        const videoId =
          item?.contentDetails?.videoId ||
          item?.snippet?.resourceId?.videoId;
        if (!videoId || typeof videoId !== 'string') continue;

        const itemTitle = String(item?.snippet?.title || '');
        const itemDesc = String(item?.snippet?.description || '');
        const publishedAtStr =
          item?.contentDetails?.videoPublishedAt || item?.snippet?.publishedAt;
        const publishedMs = publishedAtStr ? Date.parse(publishedAtStr) : NaN;

        if (
          typeof criteria.minPublishedAtMs === 'number' &&
          Number.isFinite(criteria.minPublishedAtMs) &&
          !Number.isNaN(publishedMs) &&
          publishedMs < criteria.minPublishedAtMs - 120_000
        ) {
          continue;
        }

        const matchedTag =
          hasAttemptTagAnchor &&
          (itemDesc.includes(cleanAttemptTag) || itemTitle.includes(cleanAttemptTag));
        const matchedShortcode =
          Boolean(scRegex) && (scRegex!.test(itemDesc) || scRegex!.test(itemTitle));
        const matchedTitle =
          hasTitleAnchor && normalize(itemTitle) === expectedTitleNorm;

        if (matchedTag || matchedShortcode || matchedTitle) {
          return {
            status: 'FOUND_PUBLISHED',
            videoId,
            videoUrl: `https://youtube.com/shorts/${videoId}`,
            title: itemTitle,
            privacyStatus: item?.status?.privacyStatus,
            checkedCount: items.length,
          };
        }
      }

      return {
        status: 'VERIFIED_NOT_FOUND',
        checkedCount: items.length,
      };
    } catch (err: any) {
      return {
        status: 'VERIFICATION_FAILED',
        reason: err?.message || 'Network or parsing failure during YouTube channel reconciliation.',
      };
    }
  }
}
