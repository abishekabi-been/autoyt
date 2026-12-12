'use client';

import React, { useState, useEffect } from 'react';
import {
  HardDrive,
  CheckCircle2,
  AlertCircle,
  AlertTriangle,
  ExternalLink,
  Shield,
  ShieldCheck,
  RotateCcw,
  Save,
  LogIn,
  LogOut,
  Play,
  Cloud,
  UploadCloud,
  RefreshCw,
  Clock,
} from 'lucide-react';
import { Instagram } from '@/components/ui/Icons';
import { authFetch } from '@/lib/clientAuthFetch';
import { fetchJsonWithTimeout } from '@/lib/apiClient';
import type { OAuthBannerFeedback } from '@/lib/oauthFeedback';
import { OAuthRenewalManager } from '@/components/settings/OAuthRenewalManager';
import { DriveReserveStatusBanner } from '@/components/common/DriveReserveStatusBanner';
import { formatIstTimestamp } from '@/lib/utils';
import {
  IntegrationStatus,
  AutomationSettings,
  PublishingVisibility,
  ExecutionReadiness,
  GoogleOAuthHealthSummary,
  GoogleOAuthServiceHealth,
} from '@/types';
import Link from 'next/link';

interface IntegrationsPanelProps {
  integrations: IntegrationStatus;
  automation: AutomationSettings;
  readiness?: ExecutionReadiness;
  oauthHealth?: GoogleOAuthHealthSummary;
  driveQuotaError?: string | null;
  isProduction?: boolean;
  accountsCount: number;
  databaseBinding?: string;
  cronSchedule?: string;
  isPassive?: boolean;
  oauthBanner?: OAuthBannerFeedback | null;
  reauthBothStep?: string | null;
  onDismissReauthFlow?: () => void;
  onDismissOAuthBanner?: () => void;
  onUpdate: () => void;
}

function formatShortTimestamp(iso?: string | null): string {
  return formatIstTimestamp(iso);
}

function renderTestingModeBadge(health?: GoogleOAuthServiceHealth | null) {
  if (!health || health.testingModeStatus === 'DISCONNECTED') {
    return null;
  }

  if (health.testingModeStatus === 'EXPIRED' || health.diagnosticStatus === 'INVALID_GRANT') {
    return (
      <span className="px-2 py-0.5 rounded-full text-[10px] font-bold bg-rose-500/15 text-rose-300 border border-rose-500/30">
        Expired — Reauth Required
      </span>
    );
  }

  if (health.warningStage === '24H') {
    const hours = health.testingModeHoursRemaining ?? 0;
    return (
      <span className="px-2 py-0.5 rounded-full text-[10px] font-bold bg-rose-500/15 text-rose-300 border border-rose-500/30">
        Critical (&lt;24h): {hours > 0 ? `${hours}h` : '&lt;1h'} left
      </span>
    );
  }

  if (health.testingModeStatus === 'EXPIRING_SOON' || health.warningStage === '48H') {
    const hours = health.testingModeHoursRemaining ?? 0;
    return (
      <span className="px-2 py-0.5 rounded-full text-[10px] font-bold bg-amber-500/15 text-amber-300 border border-amber-500/30">
        48h Urgent ({hours > 0 ? `${hours}h` : '&lt;1h'} left)
      </span>
    );
  }

  if (health.warningStage === '5D') {
    const days = health.testingModeDaysRemaining ?? 0;
    return (
      <span className="px-2 py-0.5 rounded-full text-[10px] font-bold bg-amber-500/15 text-amber-300 border border-amber-500/30">
        5-Day Warning ({days}d left)
      </span>
    );
  }

  if (health.testingModeStatus === 'OK') {
    const days = health.testingModeDaysRemaining ?? 0;
    return (
      <span className="px-2 py-0.5 rounded-full text-[10px] font-bold bg-emerald-500/10 text-emerald-300 border border-emerald-500/20">
        Testing Window: {days}d left
      </span>
    );
  }

  return (
    <span className="px-2 py-0.5 rounded-full text-[10px] font-bold bg-zinc-800 text-zinc-300 border border-zinc-700">
      Grant Date Unknown
    </span>
  );
}

export function IntegrationsPanel({
  integrations,
  automation,
  readiness,
  oauthHealth,
  driveQuotaError,
  isProduction = false,
  accountsCount,
  databaseBinding,
  cronSchedule,
  isPassive,
  oauthBanner,
  reauthBothStep,
  onDismissReauthFlow,
  onDismissOAuthBanner,
  onUpdate,
}: IntegrationsPanelProps) {
  const [driveFolder, setDriveFolder] = useState(automation.drive_folder_name);
  const [youtubeVisibility, setYoutubeVisibility] = useState(automation.default_visibility);
  const [saving, setSaving] = useState(false);
  const [saved, setSaved] = useState(false);
  const [syncing, setSyncing] = useState(false);
  const [syncMessage, setSyncMessage] = useState<string | null>(null);
  const [actionBanner, setActionBanner] = useState<{
    type: 'success' | 'warning' | 'error';
    message: string;
  } | null>(null);
  const [liveHealth, setLiveHealth] = useState<GoogleOAuthHealthSummary | null>(oauthHealth || null);
  const [checkingService, setCheckingService] = useState<'drive' | 'youtube' | 'all' | null>(null);
  const [diagnosticResults, setDiagnosticResults] = useState<
    Partial<Record<'drive' | 'youtube', GoogleOAuthServiceHealth>> | null
  >(null);

  useEffect(() => {
    setDriveFolder(automation.drive_folder_name);
    setYoutubeVisibility(automation.default_visibility);
  }, [automation.drive_folder_name, automation.default_visibility]);

  useEffect(() => {
    setLiveHealth(oauthHealth || null);
  }, [oauthHealth]);

  const isDriveConnected =
    integrations.google_drive.connected &&
    integrations.google_drive.email !== 'Not connected' &&
    integrations.google_drive.email !== '';

  const isDriveScopeMissing = Boolean(
    !isDriveConnected &&
      (integrations.google_drive.scope_missing ||
        integrations.google_drive.status === 'scope_missing' ||
        (integrations.google_drive.email &&
          integrations.google_drive.email !== 'Not connected' &&
          integrations.google_drive.email !== 'Not Authorized'))
  );

  const isYouTubeConnected =
    integrations.youtube.connected &&
    integrations.youtube.channel_title !== 'Not connected' &&
    integrations.youtube.channel_title !== '';

  const handleSave = async (e: React.FormEvent) => {
    e.preventDefault();
    try {
      setSaving(true);
      setSaved(false);
      setActionBanner(null);
      const res = await authFetch('/api/settings', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          automation: {
            drive_folder_name: driveFolder,
            default_visibility: youtubeVisibility,
          },
        }),
      });
      const data = (await res.json()) as { success: boolean; error?: string };
      if (res.ok && data.success) {
        setSaved(true);
        setActionBanner({ type: 'success', message: 'Integration settings saved.' });
        setTimeout(() => setSaved(false), 2500);
        onUpdate();
      } else {
        setActionBanner({ type: 'error', message: data.error || 'Error saving settings.' });
      }
    } catch {
      setActionBanner({ type: 'error', message: 'Network error saving settings.' });
    } finally {
      setSaving(false);
    }
  };

  const handleRunDiagnostics = async (service: 'drive' | 'youtube' | 'all'): Promise<boolean> => {
    try {
      setCheckingService(service);
      setActionBanner(null);
      const res = await fetchJsonWithTimeout<{
        success: boolean;
        oauth_health?: GoogleOAuthHealthSummary;
        results?: Partial<Record<'drive' | 'youtube', GoogleOAuthServiceHealth>>;
        error?: string;
      }>(
        '/api/auth/google/diagnostics',
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ service, forceRefresh: true }),
        },
        20000
      );

      if (res.data?.oauth_health) {
        setLiveHealth(res.data.oauth_health);
      }
      if (res.data?.results) {
        setDiagnosticResults((prev) => ({ ...(prev || {}), ...res.data?.results }));
      }

      if (res.ok && res.data?.success) {
        const label =
          service === 'all'
            ? 'Google Drive & YouTube'
            : service === 'drive'
            ? 'Google Drive'
            : 'YouTube';
        setActionBanner({
          type: 'success',
          message: `Read-only OAuth refresh and API check succeeded for ${label}. No videos or settings were modified.`,
        });
        onUpdate();
        return true;
      } else {
        const driveErr = res.data?.results?.drive?.diagnosticMessage;
        const ytErr = res.data?.results?.youtube?.diagnosticMessage;
        setActionBanner({
          type: 'error',
          message:
            [driveErr, ytErr].filter(Boolean).join(' • ') ||
            res.error ||
            res.data?.error ||
            'OAuth diagnostic verification failed. Stored credentials were preserved.',
        });
        return false;
      }
    } finally {
      setCheckingService(null);
    }
  };

  const handleDisconnectDrive = async () => {
    if (confirm('Disconnect your Google Drive account? Video archiving in Drive will be paused.')) {
      try {
        const res = await authFetch('/api/auth/google/drive/disconnect', { method: 'POST' });
        const data = (await res.json()) as { success: boolean; error?: string };
        if (res.ok && data.success) {
          onUpdate();
        } else {
          setActionBanner({ type: 'error', message: data.error || 'Failed to disconnect Google Drive.' });
        }
      } catch (err) {
        setActionBanner({
          type: 'error',
          message: `Failed to disconnect Google Drive: ${(err as Error).message}`,
        });
      }
    }
  };

  const handleDisconnectYouTube = async () => {
    if (confirm('Disconnect your YouTube channel? Automated Shorts publishing will be paused.')) {
      try {
        const res = await authFetch('/api/auth/google/youtube/disconnect', { method: 'POST' });
        const data = (await res.json()) as { success: boolean; error?: string };
        if (res.ok && data.success) {
          onUpdate();
        } else {
          setActionBanner({ type: 'error', message: data.error || 'Failed to disconnect YouTube channel.' });
        }
      } catch (err) {
        setActionBanner({
          type: 'error',
          message: `Failed to disconnect YouTube channel: ${(err as Error).message}`,
        });
      }
    }
  };

  const handleTriggerSync = async () => {
    try {
      setSyncing(true);
      setSyncMessage(null);
      const res = await authFetch('/api/automation/sync-now', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sandbox: false }),
      });
      const data = (await res.json()) as { success: boolean; message?: string; error?: string };
      if (data.success) {
        setSyncMessage(data.message || 'Sync completed successfully.');
        onUpdate();
      } else {
        setSyncMessage(`Sync failed: ${data.error}`);
      }
    } catch (err) {
      setSyncMessage(`Sync error: ${(err as Error).message}`);
    } finally {
      setSyncing(false);
    }
  };

  const handleResetDemo = async () => {
    if (isProduction) {
      setSyncMessage('Demo reset is disabled in production Cloudflare D1 environments.');
      return;
    }
    if (
      confirm(
        'Reset local non-production development data back to sample records? This affects local memory only and is permanently disabled in production D1.'
      )
    ) {
      const res = await authFetch('/api/demo/reset', { method: 'POST' });
      const data = (await res.json()) as { success?: boolean; error?: string };
      if (!res.ok || !data.success) {
        setSyncMessage(`Reset blocked: ${data.error || 'Demo reset is unavailable.'}`);
        return;
      }
      onUpdate();
    }
  };

  return (
    <div className="space-y-6">
      <DriveReserveStatusBanner
        driveReserve={readiness?.drive_reserve}
        showWhenStandbyZero
        compact
      />
      {oauthBanner && (
        <div
          role="status"
          className={`p-4 rounded-2xl border flex items-start justify-between gap-4 text-xs ${
            oauthBanner.variant === 'success'
              ? 'bg-emerald-500/10 border-emerald-500/30 text-emerald-200'
              : oauthBanner.variant === 'warning'
              ? 'bg-amber-500/10 border-amber-500/30 text-amber-200'
              : 'bg-rose-500/10 border-rose-500/30 text-rose-200'
          }`}
        >
          <div className="flex items-start gap-2.5">
            {oauthBanner.variant === 'success' ? (
              <CheckCircle2 className="w-4 h-4 text-emerald-400 shrink-0 mt-0.5" />
            ) : (
              <AlertCircle
                className={`w-4 h-4 shrink-0 mt-0.5 ${
                  oauthBanner.variant === 'warning' ? 'text-amber-400' : 'text-rose-400'
                }`}
              />
            )}
            <div>
              <p className="font-bold">{oauthBanner.title}</p>
              <p className="mt-0.5 opacity-90">{oauthBanner.message}</p>
            </div>
          </div>
          {onDismissOAuthBanner && (
            <button
              type="button"
              onClick={onDismissOAuthBanner}
              className="text-zinc-400 hover:text-zinc-200 shrink-0"
            >
              Dismiss
            </button>
          )}
        </div>
      )}

      {syncMessage && (
        <div className="p-4 rounded-2xl bg-zinc-900 border border-zinc-800 flex items-center justify-between text-xs">
          <div className="flex items-center gap-2 text-zinc-200">
            <CheckCircle2 className="w-4 h-4 text-emerald-400" />
            <span>{syncMessage}</span>
          </div>
          <button
            type="button"
            onClick={() => setSyncMessage(null)}
            className="text-zinc-500 hover:text-zinc-300"
          >
            Dismiss
          </button>
        </div>
      )}

      {actionBanner && (
        <div
          role="status"
          className={`p-4 rounded-2xl border flex items-start justify-between gap-3 text-xs ${
            actionBanner.type === 'success'
              ? 'bg-emerald-500/10 border-emerald-500/30 text-emerald-200'
              : actionBanner.type === 'warning'
              ? 'bg-amber-500/10 border-amber-500/30 text-amber-200'
              : 'bg-rose-500/10 border-rose-500/30 text-rose-200'
          }`}
        >
          <div className="flex items-start gap-2.5">
            {actionBanner.type === 'success' ? (
              <CheckCircle2 className="w-4 h-4 text-emerald-400 shrink-0 mt-0.5" />
            ) : (
              <AlertTriangle className="w-4 h-4 shrink-0 mt-0.5" />
            )}
            <span>{actionBanner.message}</span>
          </div>
          <button
            type="button"
            onClick={() => setActionBanner(null)}
            className="text-zinc-400 hover:text-zinc-200 shrink-0"
          >
            Dismiss
          </button>
        </div>
      )}

      <OAuthRenewalManager
        oauthHealth={liveHealth}
        reauthBothStep={reauthBothStep}
        checkingService={checkingService}
        diagnosticResults={diagnosticResults}
        onRunDiagnostics={handleRunDiagnostics}
        onDismissReauthFlow={onDismissReauthFlow}
      />

      {driveQuotaError && (
        <div
          role="alert"
          className="p-4 rounded-2xl border bg-amber-500/10 border-amber-500/30 text-amber-200 text-xs flex items-start gap-2.5"
        >
          <Clock className="w-4 h-4 shrink-0 mt-0.5" />
          <div>
            <p className="font-bold">Google Drive API Verification Warning</p>
            <p className="mt-0.5 opacity-90">{driveQuotaError} Stored credentials remain intact.</p>
          </div>
        </div>
      )}

      <form onSubmit={handleSave} className="grid grid-cols-1 md:grid-cols-2 gap-6">
        {/* 1. Google Drive Backup */}
        <div className="bg-zinc-900/60 border border-zinc-800 rounded-3xl p-6 flex flex-col justify-between space-y-4">
          <div>
            <div className="flex items-center justify-between mb-3">
              <div className="flex items-center gap-3">
                <div className="w-10 h-10 rounded-2xl bg-cyan-500/10 text-cyan-400 flex items-center justify-center">
                  <HardDrive className="w-5 h-5" />
                </div>
                <div>
                  <h4 className="text-base font-bold text-white">Google Drive Backup</h4>
                  <span className="text-xs text-zinc-400">Cloud Archival Storage</span>
                </div>
              </div>
              {isDriveConnected ? (
                <span className="px-2.5 py-1 rounded-full text-[10px] font-bold bg-emerald-500/10 text-emerald-400 border border-emerald-500/20 flex items-center gap-1">
                  <CheckCircle2 className="w-3 h-3" /> Connected
                </span>
              ) : isDriveScopeMissing ? (
                <span className="px-2.5 py-1 rounded-full text-[10px] font-bold bg-amber-500/10 text-amber-400 border border-amber-500/20 flex items-center gap-1">
                  <AlertCircle className="w-3 h-3" /> Drive Permission Missing
                </span>
              ) : (
                <span className="px-2.5 py-1 rounded-full text-[10px] font-bold bg-amber-500/10 text-amber-400 border border-amber-500/20 flex items-center gap-1">
                  <AlertCircle className="w-3 h-3" /> Authorization Needed
                </span>
              )}
            </div>

            <p className="text-xs text-zinc-400 leading-relaxed mb-4">
              Connect your Google Drive storage to automatically archive downloaded Instagram Reels before processing.
            </p>

            <div className="space-y-3 bg-zinc-950/60 p-4 rounded-2xl border border-zinc-800/80 text-xs">
              <div className="flex justify-between items-center">
                <span className="text-zinc-400">Google Account:</span>
                <span className="text-zinc-200 font-semibold font-mono text-[11px]">
                  {isDriveConnected
                    ? integrations.google_drive.email
                    : isDriveScopeMissing
                    ? `${integrations.google_drive.email} (Permission Missing)`
                    : 'Not Authorized'}
                </span>
              </div>
              {isDriveScopeMissing && (
                <div className="p-2.5 rounded-xl bg-amber-500/10 border border-amber-500/20 text-[11px] text-amber-300">
                  Google account authenticated, but Google Drive file permission (drive.file) was not granted. Please re-authorize and ensure the Google Drive box is checked on Google&apos;s consent screen.
                </div>
              )}
              <div className="flex justify-between items-center gap-2">
                <span className="text-zinc-400">Storage Quota:</span>
                <span className="text-zinc-200 font-semibold text-right">
                  {driveQuotaError
                    ? 'Unavailable (Reauth/Verify)'
                    : isDriveConnected
                    ? `${integrations.google_drive.quota_used_gb} GB / ${
                        integrations.google_drive.quota_total_gb >= 1024
                          ? `${(integrations.google_drive.quota_total_gb / 1024).toFixed(0)} TB`
                          : `${integrations.google_drive.quota_total_gb} GB`
                      }`
                    : 'N/A'}
                </span>
              </div>
              {liveHealth && (
                <>
                  <div className="flex justify-between items-center gap-2">
                    <span className="text-zinc-400">Last Authorized:</span>
                    <span className="text-zinc-300 font-mono text-[11px] text-right">
                      {formatShortTimestamp(liveHealth.drive.lastAuthorizedAt)}
                    </span>
                  </div>
                  <div className="flex justify-between items-center gap-2">
                    <span className="text-zinc-400">Grant Expires (IST):</span>
                    <span className="text-zinc-200 font-mono text-[11px] text-right">
                      {formatShortTimestamp(liveHealth.drive.testingModeRenewalDeadline)}
                    </span>
                  </div>
                  <div className="flex justify-between items-center gap-2">
                    <span className="text-zinc-400">7-Day Renewal:</span>
                    <div className="flex items-center gap-1.5 flex-wrap justify-end">
                      {renderTestingModeBadge(liveHealth.drive)}
                    </div>
                  </div>
                </>
              )}
              {diagnosticResults?.drive?.diagnosticMessage && (
                <div
                  className={`p-2 rounded-xl text-[11px] border ${
                    diagnosticResults.drive.diagnosticStatus === 'HEALTHY' ||
                    diagnosticResults.drive.diagnosticStatus === 'REFRESH_SUCCESS'
                      ? 'bg-emerald-500/10 border-emerald-500/20 text-emerald-300'
                      : 'bg-rose-500/10 border-rose-500/20 text-rose-300'
                  }`}
                >
                  {diagnosticResults.drive.diagnosticMessage}
                </div>
              )}
              <div>
                <label className="text-zinc-400 block mb-1.5 font-medium">Drive Archive Folder:</label>
                <input
                  type="text"
                  value={driveFolder}
                  onChange={(e) => setDriveFolder(e.target.value)}
                  placeholder="Instagram Reels Backup"
                  className="w-full bg-zinc-900 border border-zinc-800 rounded-xl px-3 py-2 text-xs text-white focus:outline-none focus:border-cyan-500"
                />
              </div>
            </div>
          </div>

          <div className="pt-2 space-y-2">
            {isDriveConnected ? (
              <>
                <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
                  <a
                    href="/api/auth/google/drive/authorize"
                    className="py-2 px-3 rounded-xl text-xs font-semibold bg-cyan-500/10 hover:bg-cyan-500/20 text-cyan-300 border border-cyan-500/30 flex items-center justify-center gap-1.5 transition-colors"
                  >
                    <LogIn className="w-3.5 h-3.5" />
                    <span>Reauthorize Drive</span>
                  </a>
                  <button
                    type="button"
                    disabled={checkingService !== null}
                    onClick={() => handleRunDiagnostics('drive')}
                    className="py-2 px-3 rounded-xl text-xs font-semibold bg-zinc-900 hover:bg-zinc-800 text-zinc-200 border border-zinc-700 flex items-center justify-center gap-1.5 transition-colors disabled:opacity-50"
                  >
                    <RefreshCw className={`w-3.5 h-3.5 ${checkingService === 'drive' ? 'animate-spin' : ''}`} />
                    <span>{checkingService === 'drive' ? 'Verifying...' : 'Verify Drive'}</span>
                  </button>
                </div>
                <button
                  type="button"
                  onClick={handleDisconnectDrive}
                  className="w-full py-2 px-4 rounded-xl text-xs font-semibold bg-zinc-900 hover:bg-red-500/10 text-red-400 border border-zinc-800 hover:border-red-500/30 flex items-center justify-center gap-2 transition-colors"
                >
                  <LogOut className="w-3.5 h-3.5" />
                  <span>Disconnect Google Drive</span>
                </button>
              </>
            ) : isDriveScopeMissing ? (
              <a
                href="/api/auth/google/drive/authorize"
                className="w-full py-2.5 px-4 rounded-xl text-xs font-bold bg-amber-600 hover:bg-amber-500 text-white flex items-center justify-center gap-2 transition-all shadow-md shadow-amber-600/30"
              >
                <LogIn className="w-4 h-4" />
                <span>Grant Drive Permission</span>
              </a>
            ) : (
              <a
                href="/api/auth/google/drive/authorize"
                className="w-full py-2.5 px-4 rounded-xl text-xs font-bold bg-cyan-600 hover:bg-cyan-500 text-white flex items-center justify-center gap-2 transition-all shadow-md shadow-cyan-600/30"
              >
                <LogIn className="w-4 h-4" />
                <span>Connect Google Drive</span>
              </a>
            )}
          </div>
        </div>

        {/* 2. YouTube Shorts Publishing */}
        <div className="bg-zinc-900/60 border border-zinc-800 rounded-3xl p-6 flex flex-col justify-between space-y-4">
          <div>
            <div className="flex items-center justify-between mb-3">
              <div className="flex items-center gap-3">
                <div className="w-10 h-10 rounded-2xl bg-rose-500/10 text-rose-400 flex items-center justify-center">
                  <UploadCloud className="w-5 h-5" />
                </div>
                <div>
                  <h4 className="text-base font-bold text-white">YouTube Shorts Publishing</h4>
                  <span className="text-xs text-zinc-400">Video Upload & Metadata</span>
                </div>
              </div>
              {isYouTubeConnected ? (
                <span className="px-2.5 py-1 rounded-full text-[10px] font-bold bg-emerald-500/10 text-emerald-400 border border-emerald-500/20 flex items-center gap-1">
                  <CheckCircle2 className="w-3 h-3" /> Connected
                </span>
              ) : (
                <span className="px-2.5 py-1 rounded-full text-[10px] font-bold bg-amber-500/10 text-amber-400 border border-amber-500/20 flex items-center gap-1">
                  <AlertCircle className="w-3 h-3" /> Authorization Needed
                </span>
              )}
            </div>

            <p className="text-xs text-zinc-400 leading-relaxed mb-4">
              Authorize YouTube to publish archived videos as Shorts to your connected channel with compliant metadata.
            </p>

            <div className="space-y-3 bg-zinc-950/60 p-4 rounded-2xl border border-zinc-800/80 text-xs">
              <div className="flex justify-between items-center">
                <span className="text-zinc-400">YouTube Channel:</span>
                <span className="text-zinc-200 font-semibold">
                  {isYouTubeConnected ? integrations.youtube.channel_title : 'Not Connected'}
                </span>
              </div>
              <div className="flex justify-between items-center">
                <span className="text-zinc-400">Channel ID:</span>
                <span className="text-zinc-200 font-semibold font-mono text-[11px]">
                  {isYouTubeConnected && integrations.youtube.channel_id ? integrations.youtube.channel_id : 'N/A'}
                </span>
              </div>
              {liveHealth && (
                <>
                  <div className="flex justify-between items-center gap-2">
                    <span className="text-zinc-400">Last Authorized:</span>
                    <span className="text-zinc-300 font-mono text-[11px] text-right">
                      {formatShortTimestamp(liveHealth.youtube.lastAuthorizedAt)}
                    </span>
                  </div>
                  <div className="flex justify-between items-center gap-2">
                    <span className="text-zinc-400">Grant Expires (IST):</span>
                    <span className="text-zinc-200 font-mono text-[11px] text-right">
                      {formatShortTimestamp(liveHealth.youtube.testingModeRenewalDeadline)}
                    </span>
                  </div>
                  <div className="flex justify-between items-center gap-2">
                    <span className="text-zinc-400">7-Day Renewal:</span>
                    <div className="flex items-center gap-1.5 flex-wrap justify-end">
                      {renderTestingModeBadge(liveHealth.youtube)}
                    </div>
                  </div>
                </>
              )}
              {diagnosticResults?.youtube?.diagnosticMessage && (
                <div
                  className={`p-2 rounded-xl text-[11px] border ${
                    diagnosticResults.youtube.diagnosticStatus === 'HEALTHY' ||
                    diagnosticResults.youtube.diagnosticStatus === 'REFRESH_SUCCESS'
                      ? 'bg-emerald-500/10 border-emerald-500/20 text-emerald-300'
                      : 'bg-rose-500/10 border-rose-500/20 text-rose-300'
                  }`}
                >
                  {diagnosticResults.youtube.diagnosticMessage}
                </div>
              )}
              <div>
                <label className="text-zinc-400 block mb-1.5 font-medium">Default YouTube Visibility:</label>
                <select
                  value={youtubeVisibility}
                  onChange={(e) => setYoutubeVisibility(e.target.value as PublishingVisibility)}
                  className="w-full bg-zinc-900 border border-zinc-800 rounded-xl px-3 py-2 text-xs text-white focus:outline-none focus:border-rose-500"
                >
                  <option value="public">Public (Immediate Live Shorts)</option>
                  <option value="unlisted">Unlisted (Review First)</option>
                  <option value="private">Private (Only You)</option>
                </select>
              </div>
            </div>
          </div>

          <div className="pt-2 space-y-2">
            {isYouTubeConnected ? (
              <>
                <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
                  <a
                    href="/api/auth/google/youtube/authorize"
                    className="py-2 px-3 rounded-xl text-xs font-semibold bg-rose-500/10 hover:bg-rose-500/20 text-rose-300 border border-rose-500/30 flex items-center justify-center gap-1.5 transition-colors"
                  >
                    <LogIn className="w-3.5 h-3.5" />
                    <span>Reauthorize YouTube</span>
                  </a>
                  <button
                    type="button"
                    disabled={checkingService !== null}
                    onClick={() => handleRunDiagnostics('youtube')}
                    className="py-2 px-3 rounded-xl text-xs font-semibold bg-zinc-900 hover:bg-zinc-800 text-zinc-200 border border-zinc-700 flex items-center justify-center gap-1.5 transition-colors disabled:opacity-50"
                  >
                    <RefreshCw className={`w-3.5 h-3.5 ${checkingService === 'youtube' ? 'animate-spin' : ''}`} />
                    <span>{checkingService === 'youtube' ? 'Verifying...' : 'Verify YouTube'}</span>
                  </button>
                </div>
                <button
                  type="button"
                  onClick={handleDisconnectYouTube}
                  className="w-full py-2 px-4 rounded-xl text-xs font-semibold bg-zinc-900 hover:bg-red-500/10 text-red-400 border border-zinc-800 hover:border-red-500/30 flex items-center justify-center gap-2 transition-colors"
                >
                  <LogOut className="w-3.5 h-3.5" />
                  <span>Disconnect YouTube Channel</span>
                </button>
              </>
            ) : (
              <a
                href="/api/auth/google/youtube/authorize"
                className="w-full py-2.5 px-4 rounded-xl text-xs font-bold bg-rose-600 hover:bg-rose-500 text-white flex items-center justify-center gap-2 transition-all shadow-md shadow-rose-600/30"
              >
                <LogIn className="w-4 h-4" />
                <span>Connect YouTube Channel</span>
              </a>
            )}
          </div>
        </div>

        {/* 2. Instagram Public Profile Monitoring (Phase 1.1 + Phase 2) */}
        <div className="bg-zinc-900/60 border border-zinc-800 rounded-3xl p-6 flex flex-col justify-between space-y-4">
          <div>
            <div className="flex items-center justify-between mb-3">
              <div className="flex items-center gap-3">
                <div className="w-10 h-10 rounded-2xl bg-pink-500/10 text-pink-400 flex items-center justify-center">
                  <Instagram className="w-5 h-5" />
                </div>
                <div>
                  <h4 className="text-base font-bold text-white">Public Profile Monitoring</h4>
                  <span className="text-xs text-zinc-400">Zero-OAuth Web Adapter</span>
                </div>
              </div>
              <span className="px-2.5 py-1 rounded-full text-[10px] font-bold bg-purple-500/10 text-purple-400 border border-purple-500/20">
                {accountsCount} Profiles
              </span>
            </div>

            <p className="text-xs text-zinc-400 leading-relaxed mb-4">
              Monitors public Instagram Creator profiles using terms-compliant public web requests. No account login, cookies, or passwords required.
            </p>

            <div className="space-y-2.5 bg-zinc-950/60 p-4 rounded-2xl border border-zinc-800/80 text-xs">
              <div className="flex justify-between">
                <span className="text-zinc-400">Authentication Mode:</span>
                <span className="text-emerald-400 font-semibold">Zero-OAuth (Public URLs)</span>
              </div>
              <div className="flex justify-between">
                <span className="text-zinc-400">Deduplication Store:</span>
                <span className="text-emerald-400 font-semibold">Persistent D1 / SQLite</span>
              </div>
              <div className="flex justify-between">
                <span className="text-zinc-400">Compliance Status:</span>
                <span className="text-zinc-300 font-medium">Standard GET Probes (No Bypasses)</span>
              </div>
            </div>
          </div>

          <div className="pt-2">
            <Link
              href="/accounts"
              className="w-full py-2.5 px-4 rounded-xl text-xs font-semibold bg-zinc-900 hover:bg-zinc-800 text-zinc-200 border border-zinc-800 flex items-center justify-center gap-2 transition-colors"
            >
              <span>Manage Monitored Profiles</span>
              <ExternalLink className="w-3.5 h-3.5 text-zinc-400" />
            </Link>
          </div>
        </div>

        {/* 3. Serverless Cloud Architecture (Cloudflare Workers / D1 / Cron) */}
        <div className="bg-zinc-900/60 border border-zinc-800 rounded-3xl p-6 flex flex-col justify-between space-y-4">
          <div>
            <div className="flex items-center justify-between mb-3">
              <div className="flex items-center gap-3">
                <div className="w-10 h-10 rounded-2xl bg-amber-500/10 text-amber-400 flex items-center justify-center">
                  <Cloud className="w-5 h-5" />
                </div>
                <div>
                  <h4 className="text-base font-bold text-white">Cloudflare Serverless</h4>
                  <span className="text-xs text-zinc-400">Workers + D1 + Cron</span>
                </div>
              </div>
              {readiness?.ready_for_live_upload ? (
                <span className="px-2.5 py-1 rounded-full text-[10px] font-bold bg-emerald-500/10 text-emerald-400 border border-emerald-500/20 flex items-center gap-1">
                  <CheckCircle2 className="w-3 h-3" /> {isPassive ? 'Staging Ready' : 'Live Ready'}
                </span>
              ) : readiness?.integrations_ready && readiness?.daily_quota_reached ? (
                <span className="px-2.5 py-1 rounded-full text-[10px] font-bold bg-cyan-500/10 text-cyan-300 border border-cyan-500/25 flex items-center gap-1 whitespace-nowrap">
                  <CheckCircle2 className="w-3 h-3" /> Ready (Quota Met {readiness.daily_uploads_used}/{readiness.daily_upload_limit})
                </span>
              ) : (
                <span className="px-2.5 py-1 rounded-full text-[10px] font-bold bg-amber-500/10 text-amber-300 border border-amber-500/20 flex items-center gap-1">
                  <AlertCircle className="w-3 h-3" /> Setup Incomplete
                </span>
              )}
            </div>

            <p className="text-xs text-zinc-400 leading-relaxed mb-4">
              Executes on Cloudflare Workers with Cloudflare D1 persistence and scheduled Cron triggers. Live upload execution remains blocked until required integrations and a monitored profile pass readiness checks.
            </p>

            <div className="space-y-2.5 bg-zinc-950/60 p-4 rounded-2xl border border-zinc-800/80 text-xs">
              <div className="flex justify-between gap-2">
                <span className="text-zinc-400">Cron Schedule:</span>
                <span className="font-mono text-zinc-300">
                  {cronSchedule || (isPassive ? '0 triggers (Disabled / Passive Staging)' : (isProduction ? '*/30 * * * * (Every 30m)' : '0 triggers (Disabled)'))}
                </span>
              </div>
              <div className="flex justify-between gap-2">
                <span className="text-zinc-400">Database Binding:</span>
                <span className="font-mono text-zinc-300">
                  {databaseBinding || (isProduction ? 'DB (autoshorts-db)' : 'DB (autoshorts-db-staging)')}
                </span>
              </div>
              <div className="flex justify-between gap-2">
                <span className="text-zinc-400">Concurrency Lock:</span>
                <span className="text-emerald-400 font-semibold">D1 Atomic Mutex</span>
              </div>
            </div>
          </div>

          <div className="pt-2 space-y-2">
            {readiness && !readiness.ready_for_live_upload && (
              <div
                className={`text-[11px] rounded-xl px-3 py-2 leading-relaxed space-y-1 border ${
                  readiness.integrations_ready && readiness.daily_quota_reached
                    ? 'text-cyan-200 bg-cyan-500/10 border-cyan-500/20'
                    : 'text-amber-300 bg-amber-500/10 border-amber-500/20'
                }`}
              >
                <p>
                  {readiness.integrations_ready && readiness.daily_quota_reached
                    ? `Daily publishing target met (${readiness.daily_uploads_used}/${readiness.daily_upload_limit} today). Integrations & Cloudflare Workers are healthy.`
                    : `Readiness blocked: ${readiness.blocking_reasons.join(' ')}`}
                </p>
                {readiness.google_drive_connected &&
                  readiness.youtube_connected &&
                  !readiness.active_profile_configured && (
                    <p className="text-zinc-300">
                      Google Drive &amp; YouTube OAuth are ready for direct submissions and Drive FIFO queues.{' '}
                      <Link href="/accounts" className="text-amber-300 underline font-semibold">
                        Add a public Instagram profile
                      </Link>{' '}
                      if you want scheduled polling enabled.
                    </p>
                  )}
              </div>
            )}
            <button
              type="button"
              disabled={syncing || (readiness ? !readiness.ready_for_live_upload : false)}
              onClick={handleTriggerSync}
              className="w-full py-2.5 px-4 rounded-xl text-xs font-semibold bg-emerald-600/10 hover:bg-emerald-600/20 text-emerald-400 border border-emerald-500/30 flex items-center justify-center gap-2 transition-colors disabled:opacity-50 disabled:cursor-not-allowed"
            >
              <Play className="w-3.5 h-3.5" />
              <span>{syncing ? 'Running Sync Pipeline...' : 'Run Pipeline Sync Now'}</span>
            </button>
          </div>
        </div>

        {/* 4. Security, AutoShorts Limits, Cloudflare & Google Quotas */}
        <div className="bg-zinc-900/60 border border-zinc-800 rounded-3xl p-6 flex flex-col justify-between space-y-4">
          <div>
            <div className="flex items-center justify-between mb-3">
              <div className="flex items-center gap-3">
                <div className="w-10 h-10 rounded-2xl bg-purple-500/10 text-purple-400 flex items-center justify-center">
                  <Shield className="w-5 h-5" />
                </div>
                <div>
                  <h4 className="text-base font-bold text-white">Limits, Platform & API Quotas</h4>
                  <span className="text-xs text-zinc-400">App, Cloudflare & Google Boundaries</span>
                </div>
              </div>
              <span className="px-2.5 py-1 rounded-full text-[10px] font-bold bg-blue-500/10 text-blue-400 border border-blue-500/20">
                AES-256-GCM
              </span>
            </div>

            <p className="text-xs text-zinc-400 leading-relaxed mb-4">
              AutoShorts application ceilings are configured in D1 independently from Cloudflare Workers execution limits and upstream Google OAuth API quotas.
            </p>

            <div className="space-y-2.5 bg-zinc-950/60 p-4 rounded-2xl border border-zinc-800/80 text-xs">
              <div className="flex justify-between gap-2">
                <span className="text-zinc-400">AutoShorts Daily Cap:</span>
                <span className="font-semibold text-zinc-200">
                  {readiness ? `${readiness.daily_uploads_used} / ` : ''}
                  {readiness?.daily_upload_limit ?? automation.max_uploads_per_day} uploads/day
                </span>
              </div>
              <div className="flex justify-between gap-2">
                <span className="text-zinc-400">Cloudflare Chunk Streaming:</span>
                <span className="text-zinc-300 font-mono text-[11px]">5 MB resumable buffers</span>
              </div>
              <div className="flex justify-between gap-2">
                <span className="text-zinc-400">Google API Quota State:</span>
                <span
                  className={
                    liveHealth?.hasExpired || driveQuotaError
                      ? 'text-rose-400 font-semibold text-right'
                      : liveHealth?.hasExpiringSoon
                      ? 'text-amber-300 font-semibold text-right'
                      : integrations.youtube.connected && integrations.google_drive.connected
                      ? 'text-emerald-400 font-semibold text-right'
                      : 'text-amber-300 font-semibold text-right'
                  }
                >
                  {liveHealth?.hasExpired
                    ? 'OAuth Refresh Expired — Reauth Required'
                    : driveQuotaError
                    ? 'Drive Check Warning — Verify OAuth'
                    : liveHealth?.hasExpiringSoon
                    ? 'Expiring Soon (7-Day Testing Mode)'
                    : integrations.youtube.connected && integrations.google_drive.connected
                    ? 'Connected (OAuth Active)'
                    : 'Not Connected (N/A)'}
                </span>
              </div>
            </div>
          </div>

          <div className="pt-2 space-y-2">
            <button
              type="button"
              disabled={checkingService !== null}
              onClick={() => handleRunDiagnostics('all')}
              className="w-full py-2 px-4 rounded-xl text-xs font-semibold bg-purple-500/10 hover:bg-purple-500/20 text-purple-300 border border-purple-500/30 flex items-center justify-center gap-2 transition-colors disabled:opacity-50"
            >
              <ShieldCheck className={`w-3.5 h-3.5 ${checkingService === 'all' ? 'animate-pulse' : ''}`} />
              <span>
                {checkingService === 'all'
                  ? 'Running Non-Publishing OAuth Check...'
                  : 'Verify & Refresh Both OAuth Tokens (Read-Only)'}
              </span>
            </button>
            <p className="text-center text-[11px] text-zinc-500">
              Encrypted Google credentials are never returned in API payloads.
            </p>
          </div>
        </div>

        {/* Submit & Production-Safe Dev Reset Bar */}
        <div className="md:col-span-2 flex flex-col sm:flex-row items-center justify-between gap-4 pt-4 border-t border-zinc-800">
          {!isProduction ? (
            <div className="flex flex-col sm:flex-row sm:items-center gap-2.5">
              <button
                type="button"
                onClick={handleResetDemo}
                className="flex items-center gap-2 text-xs text-zinc-400 hover:text-zinc-200 px-4 py-2 rounded-xl bg-zinc-900 border border-zinc-800 hover:bg-zinc-800 transition-colors"
              >
                <RotateCcw className="w-3.5 h-3.5" />
                <span>Reset Local Dev Store</span>
              </button>
              <span className="text-[11px] text-zinc-500">
                Resets local non-production memory only (disabled on production D1).
              </span>
            </div>
          ) : (
            <span className="text-[11px] text-zinc-500">
              {isPassive
                ? 'Staging safeguard active: demo reset is disabled on Cloudflare D1.'
                : 'Production safeguard active: demo reset is disabled on Cloudflare D1.'}
            </span>
          )}

          <button
            type="submit"
            disabled={saving}
            className="w-full sm:w-auto px-6 py-2.5 rounded-xl text-xs font-bold bg-rose-600 hover:bg-rose-500 text-white flex items-center justify-center gap-2 transition-all shadow-md shadow-rose-600/30 disabled:opacity-50"
          >
            <Save className="w-4 h-4" />
            <span>{saving ? 'Saving Changes...' : saved ? 'Saved!' : 'Save Integration Settings'}</span>
          </button>
        </div>
      </form>
    </div>
  );
}
