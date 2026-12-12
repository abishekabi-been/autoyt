'use client';

import React, { useState, useEffect, useMemo } from 'react';
import {
  UploadJob,
  InstagramAccount,
} from '@/types';
import {
  HardDrive,
  UploadCloud,
  ExternalLink,
  RotateCcw,
  Search,
  Info,
  Film,
  AlertCircle,
  Sparkles,
  Rocket,
  Lock,
} from 'lucide-react';
import { Instagram } from '@/components/ui/Icons';
import { getJobStatusBadge, formatRelativeTime, formatHumanReadableJobError } from '@/lib/utils';
import { authFetch } from '@/lib/clientAuthFetch';
import {
  MetadataPublishModal,
  MetadataPreviewTarget,
} from './MetadataPublishModal';

interface UploadHistoryTableProps {
  jobs: UploadJob[];
  accounts: InstagramAccount[];
  isProduction?: boolean;
  manualPublishEnabled?: boolean;
  onJobRetried: () => void;
  onNotice?: (notice: { type: 'success' | 'error' | 'warning'; message: string }) => void;
}

function isLikelyExpiredCdnUrl(src: string): boolean {
  try {
    const parsed = new URL(src);
    const host = parsed.hostname.toLowerCase();
    const isMetaCdn =
      host.includes('cdninstagram.com') ||
      host.includes('fbcdn.net') ||
      host.includes('instagram.f');
    if (!isMetaCdn) return false;
    const oeHex = parsed.searchParams.get('oe');
    if (oeHex) {
      const expiresSec = parseInt(oeHex, 16);
      if (Number.isFinite(expiresSec) && expiresSec * 1000 < Date.now()) {
        return true;
      }
    }
    return false;
  } catch {
    return false;
  }
}

function ThumbnailImage({
  src,
  alt,
  skipExpiredCheck,
}: {
  src?: string | null;
  alt: string;
  skipExpiredCheck?: boolean;
}) {
  const [failed, setFailed] = useState(false);
  const preExpired = Boolean(src && !skipExpiredCheck && isLikelyExpiredCdnUrl(src));

  if (!src || failed || preExpired) {
    return (
      <div
        role="img"
        aria-label={alt}
        className="w-full h-full flex flex-col items-center justify-center bg-zinc-900 text-zinc-500 gap-1"
      >
        <Film className="w-4 h-4" />
        <span className="text-[9px] uppercase tracking-wider font-semibold">Reel</span>
      </div>
    );
  }

  return (
    // eslint-disable-next-line @next/next/no-img-element
    <img
      src={src}
      alt={alt}
      onError={() => setFailed(true)}
      className="w-full h-full object-cover"
    />
  );
}

export function UploadHistoryTable({
  jobs,
  accounts,
  isProduction = false,
  manualPublishEnabled = false,
  onJobRetried,
  onNotice,
}: UploadHistoryTableProps) {
  const [search, setSearch] = useState('');
  const [statusFilter, setStatusFilter] = useState<string>('ALL');
  const [accountFilter, setAccountFilter] = useState<string>('ALL');
  const [retryingId, setRetryingId] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const [selectedJob, setSelectedJob] = useState<UploadJob | null>(null);
  const [metadataModalState, setMetadataModalState] = useState<{
    target: MetadataPreviewTarget;
    initialMode: 'preview' | 'confirm_publish';
  } | null>(null);
  const [attachJob, setAttachJob] = useState<UploadJob | null>(null);
  const [attachDirectUrl, setAttachDirectUrl] = useState('');
  const [attachCaption, setAttachCaption] = useState('');
  const [attachVisibility, setAttachVisibility] = useState<'public' | 'unlisted' | 'private'>('private');
  const [attachError, setAttachError] = useState<string | null>(null);
  const [attaching, setAttaching] = useState(false);

  const toPreviewTarget = (job: UploadJob): MetadataPreviewTarget => {
    const parseArr = (raw?: string | null): string[] => {
      if (!raw) return [];
      try {
        const parsed = JSON.parse(raw);
        return Array.isArray(parsed) ? parsed.map((v) => String(v)) : [];
      } catch {
        return [];
      }
    };
    return {
      id: job.id,
      shortcode: job.shortcode || job.reel_id.replace(/^reel_/, ''),
      accountUsername: job.account_username,
      status: job.status,
      originalReelUrl: job.original_reel_url,
      thumbnailUrl: job.thumbnail_url,
      driveFileId: job.drive_file_id,
      driveFileUrl: job.drive_file_url,
      youtubeVideoId: job.youtube_video_id,
      youtubeVideoUrl: job.youtube_video_url,
      youtubePrivacyStatus: job.youtube_privacy_status,
      rightsConfirmed: Boolean(job.rights_confirmed),
      rightsStatus: job.rights_status ?? undefined,
      rightsDecidedAt: job.rights_decided_at ?? null,
      rightsOperatorIdentity: job.rights_operator_identity ?? null,
      rightsEvidence: job.rights_evidence ?? null,
      originalCaption: job.original_caption ?? job.caption ?? null,
      aiYoutubeTitle: job.ai_youtube_title ?? null,
      aiYoutubeDescription: job.ai_youtube_description ?? null,
      aiHashtags: parseArr(job.ai_hashtags_json),
      aiKeywords: parseArr(job.ai_keywords_json),
      aiYoutubeCategory: job.ai_youtube_category ?? null,
      aiModel: job.ai_model ?? null,
      aiGeneratedAt: job.ai_generated_at ?? null,
      aiGenerationStatus: job.ai_generation_status ?? null,
      aiOriginalityStatus: job.ai_originality_status ?? null,
      aiOriginalityReason: job.ai_originality_reason ?? null,
      aiSimilarityScore: job.ai_similarity_score ?? null,
      publishingMode: job.publishing_mode ?? null,
      errorDetails: job.error_details ?? null,
    };
  };

  useEffect(() => {
    if (!selectedJob && !attachJob) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        if (attachJob && !attaching) setAttachJob(null);
        else if (selectedJob) setSelectedJob(null);
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [selectedJob, attachJob, attaching]);

  const creatorFilterOptions = useMemo(() => {
    const map = new Map<string, { value: string; label: string }>();
    for (const acc of accounts) {
      map.set(acc.id, { value: acc.id, label: `@${acc.username}` });
    }
    const knownUsernames = new Set(accounts.map((a) => a.username.toLowerCase()));
    for (const job of jobs) {
      const uname = (job.account_username || '').trim();
      if (!uname) continue;
      if (!knownUsernames.has(uname.toLowerCase())) {
        const key = `username:${uname.toLowerCase()}`;
        if (!map.has(key)) {
          map.set(key, { value: key, label: `@${uname}` });
        }
      }
    }
    return Array.from(map.values());
  }, [accounts, jobs]);

  const openAttachModal = (job: UploadJob) => {
    setAttachJob(job);
    setAttachDirectUrl('');
    setAttachCaption(job.caption || '');
    setAttachVisibility('private');
    setAttachError(null);
  };

  const inspectDirectUrlInput = (raw: string): {
    status: 'empty' | 'invalid' | 'webpage' | 'valid';
    host?: string;
    isMp4Path?: boolean;
    message?: string;
  } => {
    const trimmed = raw.trim();
    if (!trimmed) return { status: 'empty' };
    try {
      const parsed = new URL(trimmed);
      if (parsed.protocol !== 'https:') {
        return { status: 'invalid', message: 'Direct media URL must use HTTPS.' };
      }
      const host = parsed.hostname.toLowerCase();
      const isMp4Path = parsed.pathname.toLowerCase().endsWith('.mp4');
      if (
        (host === 'instagram.com' || host === 'www.instagram.com' || host.endsWith('.instagram.com')) &&
        !isMp4Path
      ) {
        return {
          status: 'webpage',
          host,
          isMp4Path: false,
          message:
            'Instagram webpage URL detected (instagram.com/reel/...). Paste the direct Meta CDN .mp4 stream URL instead.',
        };
      }
      return { status: 'valid', host, isMp4Path };
    } catch {
      return { status: 'invalid', message: 'Enter a valid HTTPS direct MP4 stream URL.' };
    }
  };

  const directUrlCheck = inspectDirectUrlInput(attachDirectUrl);

  const handleAttachAndResume = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!attachJob) return;
    const trimmedUrl = attachDirectUrl.trim();
    const check = inspectDirectUrlInput(trimmedUrl);
    if (check.status !== 'valid') {
      setAttachError(
        check.message || 'Please provide a creator-authorized HTTPS direct MP4 stream URL.'
      );
      return;
    }

    try {
      setAttaching(true);
      setAttachError(null);
      const res = await authFetch(`/api/uploads/${attachJob.id}/retry`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          directVideoUrl: trimmedUrl,
          captionOverride: attachCaption.trim() || undefined,
          visibility: attachVisibility,
        }),
      });
      const data = (await res.json()) as { success: boolean; error?: string };
      if (data.success) {
        setAttachJob(null);
        setAttachDirectUrl('');
        onJobRetried();
      } else {
        setAttachError(data.error || 'Failed to resume job with attached media stream.');
      }
    } catch {
      setAttachError('Network error resuming job.');
    } finally {
      setAttaching(false);
    }
  };

  const filteredJobs = jobs.filter((job) => {
    if (statusFilter !== 'ALL' && job.status !== statusFilter) return false;
    if (accountFilter !== 'ALL') {
      if (accountFilter.startsWith('username:')) {
        const target = accountFilter.slice('username:'.length);
        if ((job.account_username || '').toLowerCase() !== target) return false;
      } else if (job.instagram_account_id !== accountFilter) {
        return false;
      }
    }
    if (search.trim()) {
      const q = search.toLowerCase();
      return (
        (job.ai_youtube_title || '').toLowerCase().includes(q) ||
        (job.shortcode || '').toLowerCase().includes(q) ||
        (job.youtube_video_id || '').toLowerCase().includes(q) ||
        job.caption.toLowerCase().includes(q) ||
        job.account_username.toLowerCase().includes(q) ||
        job.reel_id.toLowerCase().includes(q)
      );
    }
    return true;
  });

  const handleRetry = async (jobId: string, controlledOneTimeUpload = false) => {
    try {
      setRetryingId(jobId);
      setActionError(null);
      const res = await authFetch(`/api/uploads/${jobId}/retry`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(controlledOneTimeUpload ? { controlledOneTimeUpload: true } : {}),
      });
      const data = (await res.json()) as { success: boolean; error?: string };
      if (res.ok && data.success) {
        onJobRetried();
      } else {
        setActionError(data.error || 'Failed to retry job.');
      }
    } catch {
      setActionError('Network error retrying job.');
    } finally {
      setRetryingId(null);
    }
  };

  const handleRecoverMedia = async (jobId: string) => {
    try {
      setRetryingId(jobId);
      setActionError(null);
      const res = await authFetch(`/api/uploads/${jobId}/recover`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({}),
      });
      const data = (await res.json()) as { success: boolean; message?: string; error?: string };
      onJobRetried();
      if (!data.success) {
        setActionError(data.message || data.error || 'Pending job requires Apify/authorized media to recover.');
      }
    } catch {
      setActionError('Network error diagnosing pending job.');
    } finally {
      setRetryingId(null);
    }
  };

  return (
    <div className="space-y-4">
      {actionError && (
        <div
          role="alert"
          className="p-3.5 rounded-2xl bg-rose-500/10 border border-rose-500/30 text-rose-200 text-xs flex items-center justify-between gap-3"
        >
          <div className="flex items-center gap-2">
            <AlertCircle className="w-4 h-4 shrink-0 text-rose-400" />
            <span>{actionError}</span>
          </div>
          <button
            type="button"
            onClick={() => setActionError(null)}
            className="text-zinc-400 hover:text-zinc-200 shrink-0"
          >
            Dismiss
          </button>
        </div>
      )}
      {/* Search and Filters Bar */}
      <div className="bg-zinc-900/60 border border-zinc-800 rounded-2xl p-4 flex flex-col md:flex-row gap-3 items-center justify-between">
        {/* Search */}
        <div className="relative w-full md:w-80">
          <Search className="w-4 h-4 text-zinc-500 absolute left-3.5 top-1/2 -translate-y-1/2" />
          <input
            type="text"
            placeholder="Search caption, username or reel ID..."
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            className="w-full bg-zinc-950 border border-zinc-800 rounded-xl pl-9 pr-4 py-2 text-xs text-white placeholder-zinc-500 focus:outline-none focus:border-rose-500"
          />
        </div>

        {/* Filter dropdowns */}
        <div className="flex flex-wrap items-center gap-2.5 w-full md:w-auto">
          <span
            className={`px-2.5 py-1.5 rounded-xl text-[11px] font-semibold border inline-flex items-center gap-1.5 ${
              manualPublishEnabled
                ? 'bg-emerald-500/10 text-emerald-300 border-emerald-500/25'
                : 'bg-rose-500/10 text-rose-300 border-rose-500/25'
            }`}
          >
            <Lock className="w-3 h-3" />
            {manualPublishEnabled ? 'Manual Publish: Authorized' : 'Manual Publish: Locked (OFF)'}
          </span>
          {/* Account Filter */}
          <select
            aria-label="Filter by creator account"
            value={accountFilter}
            onChange={(e) => setAccountFilter(e.target.value)}
            className="bg-zinc-950 border border-zinc-800 rounded-xl px-3 py-2 text-xs text-white focus:outline-none focus:border-rose-500"
          >
            <option value="ALL">All Creator Accounts</option>
            {creatorFilterOptions.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))}
          </select>

          {/* Status Filter */}
          <select
            value={statusFilter}
            onChange={(e) => setStatusFilter(e.target.value)}
            className="bg-zinc-950 border border-zinc-800 rounded-xl px-3 py-2 text-xs text-white focus:outline-none focus:border-rose-500"
          >
            <option value="ALL">All Statuses</option>
            <option value="COMPLETED">Live on Shorts</option>
            <option value="MEDIA_AVAILABLE">Media Ready (Paused)</option>
            <option value="UPLOADING_YOUTUBE">Uploading YouTube</option>
            <option value="STORED_IN_DRIVE">Saved to Drive</option>
            <option value="WAITING_FOR_AUTHORIZED_MEDIA">Waiting for Media</option>
            <option value="FAILED">Failed</option>
            <option value="RETRYING">Retrying</option>
          </select>
        </div>
      </div>

      {/* Desktop Table View */}
      <div className="hidden lg:block bg-zinc-900/60 border border-zinc-800 rounded-2xl">
        <div className="overflow-x-auto rounded-2xl">
          <table className="w-full text-left text-xs text-zinc-300">
            <thead className="bg-zinc-950/80 text-[11px] uppercase tracking-wider text-zinc-400 border-b border-zinc-800">
              <tr>
                <th className="py-3 px-3 font-semibold">Reel Video</th>
                <th className="py-3 px-3 font-semibold whitespace-nowrap">Account</th>
                <th className="py-3 px-3 font-semibold whitespace-nowrap">Pipeline Status</th>
                <th className="py-3 px-3 font-semibold whitespace-nowrap">Drive File</th>
                <th className="py-3 px-3 font-semibold whitespace-nowrap">YouTube Short</th>
                <th className="py-3 px-3 font-semibold text-right whitespace-nowrap w-[1%]">Actions</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-zinc-800/80">
              {filteredJobs.length === 0 ? (
                <tr>
                  <td colSpan={6} className="py-12 text-center text-zinc-500">
                    No upload jobs match your current filter.
                  </td>
                </tr>
              ) : (
                filteredJobs.map((job) => {
                  const badge = getJobStatusBadge(job.status, job.error_details);
                  const isRetrying = retryingId === job.id;
                  const jobShortcode = job.shortcode || job.reel_id.replace(/^reel_/, '');
                  const ytVisibility = (job.youtube_privacy_status || '').toUpperCase();

                  return (
                    <tr key={job.id} className="hover:bg-zinc-800/30 transition-colors">
                      {/* Reel Thumbnail & Caption */}
                      <td className="py-3.5 px-3">
                        <div className="flex items-center gap-2.5 max-w-[250px] xl:max-w-sm">
                          <div className="relative w-12 h-16 rounded-lg overflow-hidden bg-zinc-950 shrink-0 border border-zinc-800">
                            <ThumbnailImage
                              src={job.thumbnail_url}
                              alt={`@${job.account_username} Reel thumbnail`}
                            />
                          </div>
                          <div className="min-w-0">
                            {job.ai_youtube_title && (
                              <p className="font-semibold text-white line-clamp-1 leading-snug" title={job.ai_youtube_title}>
                                {job.ai_youtube_title}
                              </p>
                            )}
                            <p className="text-[11px] text-zinc-400 line-clamp-1 leading-snug">
                              IG: {job.original_caption || job.caption || 'No caption available'}
                            </p>
                            <div className="flex flex-wrap items-center gap-2 mt-1">
                              {jobShortcode && (
                                <span className="px-1.5 py-0.5 rounded bg-zinc-800/90 border border-zinc-700 text-zinc-200 font-mono text-[10px] font-semibold">
                                  #{jobShortcode}
                                </span>
                              )}
                              <a
                                href={job.original_reel_url}
                                target="_blank"
                                rel="noreferrer"
                                className="inline-flex items-center gap-1 text-[11px] text-pink-400 hover:text-pink-300"
                              >
                                <Instagram className="w-3 h-3" />
                                <span>Original Reel</span>
                                <ExternalLink className="w-2.5 h-2.5" />
                              </a>
                              {job.ai_originality_status === 'PASSED' && (
                                <span className="px-1.5 py-0.5 rounded bg-cyan-500/10 border border-cyan-500/20 text-cyan-300 text-[10px] font-semibold">
                                  AI Verified
                                </span>
                              )}
                              {job.ai_originality_status === 'FAILED' && (
                                <span className="px-1.5 py-0.5 rounded bg-rose-500/10 border border-rose-500/20 text-rose-300 text-[10px] font-semibold">
                                  Metadata Held
                                </span>
                              )}
                              {job.publishing_mode && (
                                <span className="px-1.5 py-0.5 rounded bg-zinc-800 border border-zinc-700 text-zinc-300 text-[10px] font-medium">
                                  {job.publishing_mode === 'MANUAL_IMMEDIATE' ? 'Manual Immediate' : 'Scheduled Auto'}
                                </span>
                              )}
                              {job.media_source_type === 'DRIVE_RESERVE' && (
                                <span className="px-1.5 py-0.5 rounded bg-cyan-500/15 border border-cyan-500/30 text-cyan-300 text-[10px] font-semibold">
                                  Drive Reserve
                                </span>
                              )}
                            </div>
                          </div>
                        </div>
                      </td>

                      {/* Source Account */}
                      <td className="py-3.5 px-3 whitespace-nowrap">
                        <span className="font-semibold text-zinc-200">
                          @{job.account_username}
                        </span>
                        <span className="text-[11px] text-zinc-400 block">
                          {formatRelativeTime(job.created_at)}
                        </span>
                      </td>

                      {/* Pipeline Status */}
                      <td className="py-3.5 px-3 whitespace-nowrap">
                        <span
                          className={`inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full text-[11px] font-semibold border ${badge.bg} ${badge.text} ${badge.border}`}
                        >
                          <span
                            className={`w-1.5 h-1.5 rounded-full ${
                              job.status === 'COMPLETED'
                                ? 'bg-emerald-400'
                                : job.status === 'FAILED'
                                ? 'bg-rose-400'
                                : 'bg-blue-400 animate-pulse'
                            }`}
                          />
                          {badge.label}
                        </span>
                        {job.error_details && (() => {
                          const readable = formatHumanReadableJobError(job.error_details);
                          return (
                            <p
                              className={`text-[10px] mt-1 max-w-[155px] xl:max-w-[200px] truncate ${
                                job.status === 'MEDIA_AVAILABLE'
                                  ? 'text-amber-300/90'
                                  : 'text-rose-400/90'
                              }`}
                              title={readable.summary}
                            >
                              {readable.summary}
                            </p>
                          );
                        })()}
                      </td>

                      {/* Google Drive Link */}
                      <td className="py-3.5 px-3 whitespace-nowrap">
                        {job.drive_file_url ? (
                          <a
                            href={job.drive_file_url}
                            target="_blank"
                            rel="noreferrer"
                            className="inline-flex items-center gap-1 text-xs text-cyan-400 hover:text-cyan-300 font-medium"
                          >
                            <HardDrive className="w-3.5 h-3.5 shrink-0" />
                            <span>Drive</span>
                            <ExternalLink className="w-2.5 h-2.5 shrink-0" />
                          </a>
                        ) : (
                          <span className="text-zinc-500 text-[11px]">—</span>
                        )}
                      </td>

                      {/* YouTube Shorts Link */}
                      <td className="py-3.5 px-3 whitespace-nowrap">
                        {job.youtube_video_url ? (
                          <div className="flex flex-wrap items-center gap-1">
                            <a
                              href={job.youtube_video_url}
                              target="_blank"
                              rel="noreferrer"
                              className="inline-flex items-center gap-1 text-xs text-red-400 hover:text-red-300 font-semibold"
                            >
                              <UploadCloud className="w-3.5 h-3.5 shrink-0" />
                              <span>Short</span>
                              <ExternalLink className="w-2.5 h-2.5 shrink-0" />
                            </a>
                            {ytVisibility && (
                              <span
                                className={`px-1.5 py-0.5 rounded border text-[10px] font-bold uppercase ${
                                  ytVisibility === 'PRIVATE'
                                    ? 'bg-amber-500/10 border-amber-500/30 text-amber-300'
                                    : ytVisibility === 'UNLISTED'
                                    ? 'bg-blue-500/10 border-blue-500/30 text-blue-300'
                                    : 'bg-emerald-500/10 border-emerald-500/30 text-emerald-300'
                                }`}
                              >
                                {ytVisibility}
                              </span>
                            )}
                          </div>
                        ) : (
                          <span className="text-zinc-500 text-[11px]">Not uploaded</span>
                        )}
                      </td>

                      {/* Actions */}
                      <td className="py-3.5 px-3 whitespace-nowrap text-right">
                        <div className="flex items-center justify-end gap-1.5">
                          {job.status === 'WAITING_FOR_AUTHORIZATION' && (
                            <>
                              <button
                                type="button"
                                disabled={isRetrying}
                                onClick={async () => {
                                  setRetryingId(job.id);
                                  try {
                                    const res = await authFetch('/api/sources/authorizations', {
                                      method: 'PATCH',
                                      headers: { 'Content-Type': 'application/json' },
                                      body: JSON.stringify({
                                        jobId: job.id,
                                        action:
                                          job.account_username && job.account_username !== 'creator'
                                            ? 'APPROVE_JOB_AND_SOURCE'
                                            : 'APPROVE_JOB_ONLY',
                                        autoAdvance: false,
                                      }),
                                    });
                                    const data = (await res.json().catch(() => ({}))) as any;
                                    if (res.ok && data.success) {
                                      onNotice?.({
                                        type: 'success',
                                        message: data.message || 'Authorization approved and queued.',
                                      });
                                      onJobRetried();
                                    } else {
                                      onNotice?.({
                                        type: 'error',
                                        message: data.error || 'Failed to authorize source.',
                                      });
                                    }
                                  } finally {
                                    setRetryingId(null);
                                  }
                                }}
                                className="px-2.5 py-1 bg-emerald-600/20 hover:bg-emerald-600/30 text-emerald-300 border border-emerald-500/35 rounded-lg text-[11px] font-semibold transition-colors disabled:opacity-50"
                              >
                                Approve Source
                              </button>
                              <button
                                type="button"
                                disabled={isRetrying}
                                onClick={async () => {
                                  setRetryingId(job.id);
                                  try {
                                    const res = await authFetch('/api/sources/authorizations', {
                                      method: 'PATCH',
                                      headers: { 'Content-Type': 'application/json' },
                                      body: JSON.stringify({ jobId: job.id, action: 'REJECT_JOB' }),
                                    });
                                    if (res.ok) onJobRetried();
                                  } finally {
                                    setRetryingId(null);
                                  }
                                }}
                                className="px-2 py-1 bg-rose-500/15 hover:bg-rose-500/25 text-rose-300 border border-rose-500/30 rounded-lg text-[11px] font-semibold transition-colors disabled:opacity-50"
                              >
                                Reject
                              </button>
                            </>
                          )}
                          <button
                            type="button"
                            onClick={() => setSelectedJob(job)}
                            aria-label="View job details"
                            className="p-1.5 text-zinc-400 hover:text-zinc-200 hover:bg-zinc-800 rounded-lg transition-colors"
                            title="View Details"
                          >
                            <Info className="w-4 h-4" />
                          </button>
                          <details className="relative text-left">
                            <summary className="list-none cursor-pointer px-2 py-1 rounded-lg bg-zinc-900 hover:bg-zinc-800 border border-zinc-700 text-[11px] font-medium text-zinc-300">
                              Tools
                            </summary>
                            <div className="absolute right-0 mt-1 z-20 w-44 rounded-xl bg-zinc-950 border border-zinc-800 p-2 shadow-xl space-y-1.5">
                              <button
                                type="button"
                                onClick={() =>
                                  setMetadataModalState({
                                    target: toPreviewTarget(job),
                                    initialMode: 'preview',
                                  })
                                }
                                aria-label="Preview AI metadata"
                                className="w-full px-2 py-1.5 text-cyan-300 hover:bg-cyan-500/15 border border-cyan-500/25 rounded-lg text-[11px] font-semibold flex items-center gap-1.5 transition-colors"
                              >
                                <Sparkles className="w-3 h-3" />
                                <span>Preview Metadata</span>
                              </button>
                              {Boolean(job.drive_file_id) &&
                                job.status !== 'COMPLETED' &&
                                !job.youtube_video_id && (
                                  <button
                                    type="button"
                                    disabled={!manualPublishEnabled}
                                    onClick={() =>
                                      setMetadataModalState({
                                        target: toPreviewTarget(job),
                                        initialMode: 'confirm_publish',
                                      })
                                    }
                                    className={`w-full px-2 py-1.5 border rounded-lg text-[11px] font-semibold flex items-center gap-1.5 transition-colors ${
                                      manualPublishEnabled
                                        ? 'bg-emerald-600/20 hover:bg-emerald-600/30 text-emerald-300 border-emerald-500/35'
                                        : 'bg-zinc-900 text-zinc-500 border-zinc-800 cursor-not-allowed opacity-60'
                                    }`}
                                  >
                                    {manualPublishEnabled ? (
                                      <Rocket className="w-3 h-3" />
                                    ) : (
                                      <Lock className="w-3 h-3" />
                                    )}
                                    <span>{manualPublishEnabled ? 'Manual Publish' : 'Publish Locked'}</span>
                                  </button>
                                )}
                              {(job.status === 'WAITING_FOR_AUTHORIZED_MEDIA' ||
                                job.status === 'MEDIA_AVAILABLE' ||
                                job.status === 'FAILED' ||
                                job.status === 'FAILED_RETRYING') && (
                                <button
                                  type="button"
                                  onClick={() => handleRecoverMedia(job.id)}
                                  disabled={isRetrying}
                                  className="w-full px-2 py-1.5 bg-cyan-600/15 hover:bg-cyan-600/25 text-cyan-300 border border-cyan-500/30 rounded-lg text-[11px] font-semibold transition-colors disabled:opacity-50"
                                >
                                  {isRetrying ? 'Checking...' : 'Recover Media'}
                                </button>
                              )}
                              {(job.status === 'WAITING_FOR_AUTHORIZED_MEDIA' ||
                                job.status === 'MEDIA_AVAILABLE' ||
                                job.status === 'FAILED' ||
                                job.status === 'FAILED_RETRYING' ||
                                job.status === 'PERMANENTLY_FAILED' ||
                                job.status === 'AMBIGUOUS_UPLOAD') && (
                                <button
                                  type="button"
                                  onClick={() => handleRetry(job.id, job.status === 'MEDIA_AVAILABLE')}
                                  disabled={isRetrying}
                                  className="w-full px-2 py-1.5 bg-rose-600/20 hover:bg-rose-600/30 text-rose-300 border border-rose-500/30 rounded-lg text-[11px] font-semibold flex items-center justify-center gap-1 transition-colors disabled:opacity-50"
                                >
                                  <RotateCcw className={`w-3 h-3 ${isRetrying ? 'animate-spin' : ''}`} />
                                  <span>
                                    {isRetrying
                                      ? 'Processing...'
                                      : job.status === 'AMBIGUOUS_UPLOAD'
                                      ? 'Reconcile'
                                      : 'Manual Retry'}
                                  </span>
                                </button>
                              )}
                            </div>
                          </details>
                        </div>
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </div>

      {/* Mobile Card View */}
      <div className="lg:hidden space-y-3">
        {filteredJobs.length === 0 ? (
          <div className="bg-zinc-900/60 border border-zinc-800 rounded-2xl p-8 text-center text-zinc-500 text-xs">
            No upload jobs found.
          </div>
        ) : (
          filteredJobs.map((job) => {
            const badge = getJobStatusBadge(job.status, job.error_details);
            const isRetrying = retryingId === job.id;
            const jobShortcode = job.shortcode || job.reel_id.replace(/^reel_/, '');
            const ytVisibility = (job.youtube_privacy_status || '').toUpperCase();

            return (
              <div
                key={job.id}
                className="bg-zinc-900/60 border border-zinc-800 rounded-2xl p-4 space-y-3"
              >
                <div className="flex items-start gap-3">
                  <div className="relative w-16 h-20 rounded-xl overflow-hidden bg-zinc-950 shrink-0 border border-zinc-800">
                    <ThumbnailImage
                      src={job.thumbnail_url}
                      alt={`@${job.account_username} Reel thumbnail`}
                    />
                  </div>
                  <div className="flex-1 min-w-0">
                    <div className="flex items-center justify-between gap-2 mb-1">
                      <div className="flex items-center gap-1.5 min-w-0">
                        <span className="font-bold text-xs text-white truncate">@{job.account_username}</span>
                        {jobShortcode && (
                          <span className="px-1.5 py-0.5 rounded bg-zinc-800 border border-zinc-700 text-zinc-200 font-mono text-[10px]">
                            #{jobShortcode}
                          </span>
                        )}
                      </div>
                      <span
                        className={`inline-flex items-center px-2 py-0.5 rounded-full text-[10px] font-semibold border ${badge.bg} ${badge.text} ${badge.border}`}
                      >
                        {badge.label}
                      </span>
                    </div>
                    {job.ai_youtube_title && (
                      <p className="text-xs font-semibold text-white line-clamp-1">
                        {job.ai_youtube_title}
                      </p>
                    )}
                    <p className="text-[11px] text-zinc-400 line-clamp-2 leading-relaxed">
                      IG: {job.original_caption || job.caption || 'No caption'}
                    </p>
                    <div className="flex flex-wrap items-center gap-1.5 mt-1">
                      <span className="text-[10px] text-zinc-400">
                        {formatRelativeTime(job.created_at)}
                      </span>
                      {ytVisibility && job.youtube_video_url && (
                        <span className="px-1.5 py-0.5 rounded bg-amber-500/10 border border-amber-500/30 text-amber-300 text-[9px] font-bold uppercase">
                          {ytVisibility}
                        </span>
                      )}
                      {job.media_source_type === 'DRIVE_RESERVE' && (
                        <span className="px-1.5 py-0.5 rounded bg-cyan-500/15 border border-cyan-500/30 text-cyan-300 text-[9px] font-semibold">
                          Drive Reserve
                        </span>
                      )}
                    </div>
                  </div>
                </div>

                {job.error_details && (
                  <div
                    className={`p-2.5 rounded-xl border text-[11px] ${
                      job.status === 'MEDIA_AVAILABLE'
                        ? 'bg-amber-500/10 border-amber-500/20 text-amber-200'
                        : 'bg-rose-500/10 border-rose-500/20 text-rose-300'
                    }`}
                  >
                    <span className="font-semibold block">
                      {job.status === 'MEDIA_AVAILABLE' ? 'Hold Notice:' : 'Issue:'}
                    </span>
                    <span>{formatHumanReadableJobError(job.error_details).summary}</span>
                  </div>
                )}

                <div className="pt-2 border-t border-zinc-800/80 flex items-center justify-between gap-2 flex-wrap">
                  <div className="flex items-center gap-3 text-xs">
                    <a
                      href={job.original_reel_url}
                      target="_blank"
                      rel="noreferrer"
                      className="text-pink-400 hover:underline flex items-center gap-1"
                    >
                      <Instagram className="w-3.5 h-3.5" /> Reel
                    </a>
                    {job.drive_file_url && (
                      <a
                        href={job.drive_file_url}
                        target="_blank"
                        rel="noreferrer"
                        className="text-cyan-400 hover:underline flex items-center gap-1"
                      >
                        <HardDrive className="w-3.5 h-3.5" /> Drive
                      </a>
                    )}
                    {job.youtube_video_url && (
                      <a
                        href={job.youtube_video_url}
                        target="_blank"
                        rel="noreferrer"
                        className="text-red-400 hover:underline flex items-center gap-1 font-semibold"
                      >
                        <UploadCloud className="w-3.5 h-3.5" /> Shorts
                      </a>
                    )}
                  </div>

                  <div className="flex items-center gap-2 flex-wrap">
                    <button
                      type="button"
                      onClick={() =>
                        setMetadataModalState({
                          target: toPreviewTarget(job),
                          initialMode: 'preview',
                        })
                      }
                      className="px-2.5 py-1 bg-cyan-600/15 hover:bg-cyan-600/25 text-cyan-200 border border-cyan-500/30 rounded-lg text-xs font-semibold flex items-center gap-1"
                    >
                      <Sparkles className="w-3 h-3" />
                      <span>Metadata</span>
                    </button>

                    {Boolean(job.drive_file_id) &&
                      job.status !== 'COMPLETED' &&
                      !job.youtube_video_id && (
                        <button
                          type="button"
                          disabled={!manualPublishEnabled}
                          title={
                            manualPublishEnabled
                              ? 'Manual Immediate Publishing without modifying schedule'
                              : 'Manual Publishing Authorization is LOCKED (OFF) on the server'
                          }
                          onClick={() =>
                            setMetadataModalState({
                              target: toPreviewTarget(job),
                              initialMode: 'confirm_publish',
                            })
                          }
                          className={`px-2.5 py-1 border rounded-lg text-xs font-semibold flex items-center gap-1 ${
                            manualPublishEnabled
                              ? 'bg-emerald-600/20 hover:bg-emerald-600/30 text-emerald-200 border-emerald-500/35'
                              : 'bg-zinc-900 text-zinc-500 border-zinc-800 cursor-not-allowed opacity-60'
                          }`}
                        >
                          {manualPublishEnabled ? (
                            <Rocket className="w-3 h-3" />
                          ) : (
                            <Lock className="w-3 h-3" />
                          )}
                          <span>{manualPublishEnabled ? 'Publish Now' : 'Publish Locked'}</span>
                        </button>
                      )}

                    <button
                      type="button"
                      onClick={() => setSelectedJob(job)}
                      className="px-2.5 py-1 bg-zinc-800 hover:bg-zinc-700 text-zinc-200 rounded-lg text-xs font-medium flex items-center gap-1"
                    >
                      <Info className="w-3.5 h-3.5" />
                      <span>Details</span>
                    </button>

                    {(job.status === 'WAITING_FOR_AUTHORIZED_MEDIA' ||
                      job.status === 'MEDIA_AVAILABLE' ||
                      job.status === 'FAILED') && (
                      <button
                        type="button"
                        onClick={() => handleRecoverMedia(job.id)}
                        disabled={isRetrying}
                        className="px-2.5 py-1 bg-cyan-600/20 text-cyan-200 border border-cyan-500/30 rounded-lg text-xs font-semibold disabled:opacity-50"
                      >
                        {isRetrying ? 'Checking...' : 'Recover'}
                      </button>
                    )}

                    {(job.status === 'WAITING_FOR_AUTHORIZED_MEDIA' ||
                      job.status === 'MEDIA_AVAILABLE' ||
                      job.status === 'FAILED' ||
                      job.status === 'AMBIGUOUS_UPLOAD') && (
                      <button
                        type="button"
                        onClick={() => handleRetry(job.id, job.status === 'MEDIA_AVAILABLE')}
                        disabled={isRetrying}
                        className="px-3 py-1 bg-rose-600 text-white rounded-lg text-xs font-semibold flex items-center gap-1 shadow-sm disabled:opacity-50"
                      >
                        <RotateCcw className={`w-3 h-3 ${isRetrying ? 'animate-spin' : ''}`} />
                        <span>
                          {isRetrying
                            ? 'Processing...'
                            : job.status === 'MEDIA_AVAILABLE'
                            ? 'Continue Upload'
                            : job.status === 'AMBIGUOUS_UPLOAD'
                            ? 'Reconcile'
                            : 'Retry Auto'}
                        </span>
                      </button>
                    )}
                  </div>
                </div>
              </div>
            );
          })
        )}
      </div>

      {/* Details Modal */}
      {selectedJob && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="Upload Job Details"
          className="fixed inset-0 z-50 bg-black/80 backdrop-blur-sm flex items-center justify-center p-4 overflow-y-auto"
        >
          <div className="bg-zinc-950 border border-zinc-800 rounded-3xl w-full max-w-lg p-6 shadow-2xl relative space-y-4 my-auto">
            <div className="flex items-center justify-between">
              <div>
                <h3 className="text-base font-bold text-white">Upload Job Details</h3>
                <span className="text-[11px] font-mono text-zinc-500">{selectedJob.id}</span>
              </div>
              <button
                type="button"
                aria-label="Close job details modal"
                onClick={() => setSelectedJob(null)}
                className="text-zinc-400 hover:text-white p-1"
              >
                ✕
              </button>
            </div>

            <div className="space-y-3 text-xs text-zinc-300">
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-3 bg-zinc-900/60 p-3 rounded-2xl border border-zinc-800/80">
                <div>
                  <span className="text-zinc-400 block text-[10px] uppercase font-bold">
                    Submission Timestamp
                  </span>
                  <span className="text-white font-medium block mt-0.5">
                    {new Date(selectedJob.created_at).toLocaleString()}
                  </span>
                  <span className="text-[10px] text-zinc-500">
                    ({formatRelativeTime(selectedJob.created_at)})
                  </span>
                </div>
                <div>
                  <span className="text-zinc-400 block text-[10px] uppercase font-bold">
                    Source Account
                  </span>
                  <span className="text-white font-semibold block mt-0.5">
                    @{selectedJob.account_username}
                  </span>
                </div>
                <div>
                  <span className="text-zinc-400 block text-[10px] uppercase font-bold">
                    Media Source
                  </span>
                  <span className="text-zinc-200 font-mono text-[11px] block mt-0.5">
                    {selectedJob.media_source_type || 'PUBLIC_PROBE'}
                  </span>
                </div>
                <div>
                  <span className="text-zinc-400 block text-[10px] uppercase font-bold">
                    Pipeline Status
                  </span>
                  <span className="text-white font-semibold block mt-0.5">{selectedJob.status}</span>
                </div>
                <div>
                  <span className="text-zinc-400 block text-[10px] uppercase font-bold">
                    Google Drive Archival
                  </span>
                  {selectedJob.drive_file_id ? (
                    <a
                      href={
                        selectedJob.drive_file_url ||
                        `https://drive.google.com/file/d/${selectedJob.drive_file_id}/view`
                      }
                      target="_blank"
                      rel="noreferrer"
                      className="text-cyan-400 hover:underline font-medium inline-block mt-0.5"
                    >
                      Archived ({selectedJob.drive_file_id.slice(0, 12)}…)
                    </a>
                  ) : (
                    <span className="text-zinc-400 block mt-0.5">Not archived</span>
                  )}
                </div>
                <div>
                  <span className="text-zinc-400 block text-[10px] uppercase font-bold">
                    YouTube Publishing Status
                  </span>
                  {selectedJob.youtube_video_id ? (
                    <a
                      href={
                        selectedJob.youtube_video_url ||
                        `https://youtube.com/shorts/${selectedJob.youtube_video_id}`
                      }
                      target="_blank"
                      rel="noreferrer"
                      className="text-rose-400 hover:underline font-semibold inline-block mt-0.5"
                    >
                      Published ({selectedJob.youtube_video_id})
                    </a>
                  ) : (
                    <span className="text-zinc-400 block mt-0.5">Not published</span>
                  )}
                </div>
                <div>
                  <span className="text-zinc-400 block text-[10px] uppercase font-bold">
                    Retry Information
                  </span>
                  <span className="text-zinc-200 font-medium block mt-0.5">
                    {selectedJob.retry_count} of {selectedJob.max_retries} attempts used
                  </span>
                </div>
                <div>
                  <span className="text-zinc-400 block text-[10px] uppercase font-bold">
                    Completed At
                  </span>
                  <span className="text-zinc-200 block mt-0.5">
                    {selectedJob.completed_at
                      ? new Date(selectedJob.completed_at).toLocaleString()
                      : 'Pending'}
                  </span>
                </div>
              </div>

              <div>
                <span className="text-zinc-400 block text-[10px] uppercase font-bold">
                  Original Reel URL
                </span>
                <a
                  href={selectedJob.original_reel_url}
                  target="_blank"
                  rel="noreferrer"
                  className="mt-1 block bg-zinc-900 p-2.5 rounded-xl border border-zinc-800 font-mono text-[11px] text-pink-400 hover:underline break-all"
                >
                  {selectedJob.original_reel_url}
                </a>
              </div>

              <div>
                <span className="text-zinc-400 block text-[10px] uppercase font-bold">
                  Original Instagram Caption
                </span>
                <p className="mt-1 bg-zinc-900 p-2.5 rounded-xl border border-zinc-800 whitespace-pre-wrap max-h-24 overflow-y-auto">
                  {selectedJob.original_caption || selectedJob.caption || 'No caption provided'}
                </p>
              </div>

              <div className="p-3 rounded-2xl bg-cyan-500/5 border border-cyan-500/20 space-y-2">
                <div className="flex items-center justify-between gap-2">
                  <span className="text-[10px] font-bold uppercase tracking-wider text-cyan-300">
                    AI YouTube Metadata Preview
                  </span>
                  <div className="flex items-center gap-1.5 text-[10px]">
                    <span className="px-1.5 py-0.5 rounded bg-zinc-900 border border-zinc-700 text-zinc-200">
                      Gen: {selectedJob.ai_generation_status || 'PENDING'}
                    </span>
                    <span className="px-1.5 py-0.5 rounded bg-zinc-900 border border-zinc-700 text-zinc-200">
                      Orig: {selectedJob.ai_originality_status || 'PENDING'}
                    </span>
                    {selectedJob.publishing_mode && (
                      <span className="px-1.5 py-0.5 rounded bg-zinc-900 border border-zinc-700 text-emerald-300">
                        {selectedJob.publishing_mode === 'MANUAL_IMMEDIATE' ? 'Manual Immediate' : 'Scheduled Auto'}
                      </span>
                    )}
                  </div>
                </div>
                <div>
                  <span className="text-zinc-400 block text-[10px] uppercase font-bold">
                    AI YouTube Title
                  </span>
                  <p className="text-white font-semibold mt-0.5">
                    {selectedJob.ai_youtube_title || 'Not generated yet'}
                  </p>
                </div>
                {selectedJob.ai_youtube_description && (
                  <div>
                    <span className="text-zinc-400 block text-[10px] uppercase font-bold">
                      AI YouTube Description
                    </span>
                    <p className="text-zinc-300 whitespace-pre-wrap max-h-20 overflow-y-auto mt-0.5">
                      {selectedJob.ai_youtube_description}
                    </p>
                  </div>
                )}
                <div className="flex flex-wrap items-center justify-between gap-2 pt-1">
                  <span className="text-[10px] text-zinc-400 font-mono">
                    {selectedJob.ai_youtube_category || 'No category'} • {selectedJob.ai_model || 'gemini-3.8-flash'}
                  </span>
                  <button
                    type="button"
                    onClick={() => {
                      const target = toPreviewTarget(selectedJob);
                      setSelectedJob(null);
                      setMetadataModalState({ target, initialMode: 'preview' });
                    }}
                    className="px-2.5 py-1 rounded-lg bg-cyan-600/20 hover:bg-cyan-600/30 border border-cyan-500/30 text-cyan-200 text-[11px] font-semibold"
                  >
                    Open Metadata &amp; Publish Now
                  </button>
                </div>
              </div>

              {selectedJob.error_details && (() => {
                const readable = formatHumanReadableJobError(selectedJob.error_details);
                return (
                  <div>
                    <span className="text-rose-400 block text-[10px] uppercase font-bold">
                      Failure / Blocking Reason
                    </span>
                    <div className="mt-1 bg-rose-500/10 text-rose-200 p-2.5 rounded-xl border border-rose-500/20 text-[11px] break-words space-y-1">
                      <p>{readable.summary}</p>
                      {readable.recoveryAction && (
                        <p className="text-amber-300/90 text-[10px]">
                          Next step: {readable.recoveryAction}
                        </p>
                      )}
                    </div>
                  </div>
                );
              })()}
            </div>

            <div className="pt-2 border-t border-zinc-800 flex items-center justify-end gap-2">
              {(selectedJob.status === 'WAITING_FOR_AUTHORIZED_MEDIA' ||
                (selectedJob.status === 'FAILED' && !selectedJob.drive_file_id)) && (
                <button
                  type="button"
                  onClick={() => {
                    const target = selectedJob;
                    setSelectedJob(null);
                    openAttachModal(target);
                  }}
                  className="px-4 py-2 bg-amber-600 hover:bg-amber-500 text-white rounded-xl text-xs font-semibold"
                >
                  Attach Direct Media &amp; Resume
                </button>
              )}
              {((selectedJob.status === 'FAILED' && Boolean(selectedJob.drive_file_id)) ||
                selectedJob.status === 'MEDIA_AVAILABLE' ||
                selectedJob.status === 'AMBIGUOUS_UPLOAD') && (
                <button
                  type="button"
                  onClick={() => {
                    const id = selectedJob.id;
                    const controlled = selectedJob.status === 'MEDIA_AVAILABLE';
                    setSelectedJob(null);
                    handleRetry(id, controlled);
                  }}
                  className="px-4 py-2 bg-rose-600 hover:bg-rose-500 text-white rounded-xl text-xs font-semibold"
                >
                  {selectedJob.status === 'MEDIA_AVAILABLE'
                    ? 'Continue Controlled Upload (Keep Schedule Paused)'
                    : selectedJob.status === 'AMBIGUOUS_UPLOAD'
                    ? 'Reconcile Upload'
                    : 'Retry Job'}
                </button>
              )}
              <button
                type="button"
                onClick={() => setSelectedJob(null)}
                className="px-4 py-2 bg-zinc-800 hover:bg-zinc-700 text-white rounded-xl text-xs font-semibold"
              >
                Close
              </button>
            </div>
          </div>
        </div>
      )}

      {/* Attach Authorized Media & Resume Existing Job Modal */}
      {attachJob && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="Attach Authorized Media and Resume"
          className="fixed inset-0 z-50 bg-black/80 backdrop-blur-sm flex items-center justify-center p-4 overflow-y-auto"
        >
          <form
            onSubmit={handleAttachAndResume}
            className="bg-zinc-950 border border-zinc-800 rounded-3xl w-full max-w-lg p-6 shadow-2xl relative space-y-4 my-auto"
          >
            <div className="flex items-center justify-between">
              <div>
                <h3 className="text-base font-bold text-white">Attach Authorized Media &amp; Resume</h3>
                <span className="text-[11px] font-mono text-zinc-400">
                  Existing Job: {attachJob.id} ({attachJob.shortcode || attachJob.reel_id})
                </span>
              </div>
              <button
                type="button"
                aria-label="Close attach media modal"
                onClick={() => setAttachJob(null)}
                className="text-zinc-400 hover:text-white p-1"
              >
                ✕
              </button>
            </div>

            <p className="text-xs text-zinc-400 leading-relaxed">
              Attach a verified HTTPS direct MP4 stream to resume this exact job without creating a duplicate record.
              The URL is masked in the UI and never persisted in the database.
            </p>

            <div className="space-y-3 text-xs">
              <div>
                <label className="block text-zinc-300 font-semibold mb-1">
                  Creator-Authorized Direct MP4 Stream URL (Masked)
                </label>
                <input
                  type="password"
                  required
                  value={attachDirectUrl}
                  onChange={(e) => {
                    setAttachDirectUrl(e.target.value);
                    setAttachError(null);
                  }}
                  placeholder="https://...fbcdn.net/...mp4"
                  autoComplete="off"
                  className="w-full bg-zinc-900 border border-zinc-800 rounded-xl px-3 py-2 text-xs text-white placeholder-zinc-500 focus:outline-none focus:border-amber-500"
                />
                {directUrlCheck.status === 'valid' && (
                  <p className="mt-1.5 text-[11px] text-emerald-400">
                    Direct media host detected: <span className="font-mono">{directUrlCheck.host}</span>
                    {directUrlCheck.isMp4Path ? ' (.mp4)' : ''} — query parameters remain masked.
                  </p>
                )}
                {(directUrlCheck.status === 'webpage' || directUrlCheck.status === 'invalid') && (
                  <p className="mt-1.5 text-[11px] text-rose-400">
                    {directUrlCheck.message}
                  </p>
                )}
              </div>

              <div>
                <label className="block text-zinc-300 font-semibold mb-1">
                  YouTube Shorts Caption / Title
                </label>
                <input
                  type="text"
                  value={attachCaption}
                  onChange={(e) => setAttachCaption(e.target.value)}
                  placeholder="Caption | Credit: @creator"
                  className="w-full bg-zinc-900 border border-zinc-800 rounded-xl px-3 py-2 text-xs text-white placeholder-zinc-500 focus:outline-none focus:border-amber-500"
                />
              </div>

              <div>
                <label className="block text-zinc-300 font-semibold mb-1">
                  YouTube Publishing Visibility
                </label>
                <select
                  value={attachVisibility}
                  onChange={(e) => setAttachVisibility(e.target.value as 'public' | 'unlisted' | 'private')}
                  className="w-full bg-zinc-900 border border-zinc-800 rounded-xl px-3 py-2 text-xs text-white focus:outline-none focus:border-amber-500"
                >
                  <option value="private">Private (Recommended)</option>
                  <option value="unlisted">Unlisted</option>
                  <option value="public">Public</option>
                </select>
              </div>

              {attachError && (
                <div className="p-2.5 rounded-xl bg-rose-500/10 border border-rose-500/20 text-rose-300 text-[11px]">
                  {attachError}
                </div>
              )}
            </div>

            <div className="pt-2 border-t border-zinc-800 flex items-center justify-end gap-2">
              <button
                type="button"
                disabled={attaching}
                onClick={() => setAttachJob(null)}
                className="px-4 py-2 bg-zinc-800 hover:bg-zinc-700 text-white rounded-xl text-xs font-semibold disabled:opacity-50"
              >
                Cancel
              </button>
              <button
                type="submit"
                disabled={attaching || directUrlCheck.status !== 'valid'}
                className="px-4 py-2 bg-amber-600 hover:bg-amber-500 text-white rounded-xl text-xs font-semibold disabled:opacity-50"
              >
                {attaching ? 'Streaming to Drive & YouTube...' : 'Attach & Resume Job'}
              </button>
            </div>
          </form>
        </div>
      )}

      {metadataModalState && (
        <MetadataPublishModal
          target={metadataModalState.target}
          initialMode={metadataModalState.initialMode}
          isProduction={isProduction}
          manualPublishEnabled={manualPublishEnabled}
          onClose={() => setMetadataModalState(null)}
          onUpdated={(notice) => {
            if (notice) onNotice?.(notice);
            onJobRetried();
          }}
        />
      )}
    </div>
  );
}
