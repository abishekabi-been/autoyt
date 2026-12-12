'use client';

import React, { useEffect, useState, useCallback } from 'react';
import Link from 'next/link';
import { DashboardMetrics, InstagramAccount } from '@/types';
import { TopHeader } from '@/components/layout/TopHeader';
import { MetricsGrid } from '@/components/dashboard/MetricsGrid';
import { ActiveSourceCard } from '@/components/dashboard/ActiveSourceCard';
import { QuickControls } from '@/components/dashboard/QuickControls';
import { BulkQueueSection } from '@/components/dashboard/BulkQueueSection';
import { SequentialBatchCard } from '@/components/dashboard/SequentialBatchCard';
import { DriveQueueOverview } from '@/components/dashboard/DriveQueueOverview';
import { UnifiedIngestionPanel } from '@/components/dashboard/UnifiedIngestionPanel';
import { RecentActivityFeed } from '@/components/dashboard/RecentActivityFeed';
import { DriveReserveStatusBanner } from '@/components/common/DriveReserveStatusBanner';
import { fetchJsonWithTimeout } from '@/lib/apiClient';
import {
  PageLoadingSkeleton,
  PageErrorBanner,
  InlineNoticeBanner,
} from '@/components/ui/PageStateCard';
import { formatRelativeTime, formatIstTimestamp } from '@/lib/utils';
import { RefreshCw, ShieldAlert, Database, Clock, AlertTriangle, KeyRound } from 'lucide-react';

export default function DashboardPage() {
  const [metrics, setMetrics] = useState<DashboardMetrics | null>(null);
  const [allAccounts, setAllAccounts] = useState<InstagramAccount[]>([]);
  const [loading, setLoading] = useState(true);
  const [retrying, setRetrying] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [notice, setNotice] = useState<{
    type: 'success' | 'error' | 'warning';
    message: string;
  } | null>(null);

  const fetchData = useCallback(async () => {
    try {
      setRetrying(true);
      const [dashRes, accRes] = await Promise.all([
        fetchJsonWithTimeout<{ success: boolean; metrics?: DashboardMetrics; error?: string }>(
          '/api/dashboard'
        ),
        fetchJsonWithTimeout<{ success: boolean; accounts?: InstagramAccount[]; error?: string }>(
          '/api/accounts'
        ),
      ]);

      if (dashRes.ok && dashRes.data?.success && dashRes.data.metrics) {
        setMetrics(dashRes.data.metrics);
        setLoadError(null);
      } else {
        setLoadError(dashRes.error || dashRes.data?.error || 'Failed to load dashboard metrics.');
      }

      if (accRes.ok && accRes.data?.success && accRes.data.accounts) {
        setAllAccounts(accRes.data.accounts);
      }
    } finally {
      setLoading(false);
      setRetrying(false);
    }
  }, []);

  useEffect(() => {
    fetchData();
  }, [fetchData]);

  if (loading) {
    return <PageLoadingSkeleton label="Loading Automation Dashboard..." />;
  }

  if (!metrics) {
    return (
      <PageErrorBanner
        message={loadError || 'Dashboard metrics could not be loaded.'}
        onRetry={fetchData}
        retrying={retrying}
      />
    );
  }

  return (
    <div className="flex flex-col min-h-full">
      {/* Top Header */}
      <TopHeader
        activeAccount={metrics.active_account}
        automation={metrics.automation}
        readiness={metrics.readiness}
        isProduction={metrics.is_production}
        onRefresh={fetchData}
        onNotice={setNotice}
      />

      {/* Main Container */}
      <div className="p-4 sm:p-8 space-y-6 max-w-7xl w-full mx-auto">
        {notice && (
          <InlineNoticeBanner
            type={notice.type}
            message={notice.message}
            onDismiss={() => setNotice(null)}
          />
        )}

        {loadError && (
          <InlineNoticeBanner
            type="warning"
            message={`Last background refresh failed: ${loadError}`}
            onDismiss={() => setLoadError(null)}
          />
        )}

        {/* Welcome Banner & Data Freshness */}
        <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-3">
          <div>
            <h1 className="text-2xl sm:text-3xl font-extrabold text-white tracking-tight">
              Automation Overview
            </h1>
            <p className="text-xs sm:text-sm text-zinc-400 mt-1">
              Public Instagram profile monitoring and creator-authorized Shorts pipeline on Cloudflare D1.
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2 text-[11px] text-zinc-400">
            <span className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-lg bg-zinc-900 border border-zinc-800">
              <Database className="w-3.5 h-3.5 text-cyan-400" />
              <span>
                {metrics.data_source === 'cloudflare_d1' ? 'Cloudflare D1 (Live)' : 'Local Dev Store'}
              </span>
            </span>
            <span
              className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-lg bg-zinc-900 border border-zinc-800"
              title={metrics.generated_at}
            >
              <Clock className="w-3.5 h-3.5 text-zinc-400" />
              <span>Updated {formatRelativeTime(metrics.generated_at)}</span>
            </span>
            <button
              type="button"
              onClick={fetchData}
              disabled={retrying}
              className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-lg bg-zinc-900 hover:bg-zinc-800 border border-zinc-800 text-zinc-300 font-medium transition-colors disabled:opacity-50"
            >
              <RefreshCw className={`w-3 h-3 ${retrying ? 'animate-spin' : ''}`} />
              <span>Refresh</span>
            </button>
          </div>
        </div>

        {/* Drive Reserve Failover Status */}
        <DriveReserveStatusBanner
          driveReserve={metrics.drive_reserve ?? metrics.readiness?.drive_reserve}
          compact
        />

        {/* Execution Readiness Guard Banner */}
        {!metrics.readiness.ready_for_live_upload &&
          (metrics.readiness.integrations_ready && metrics.readiness.daily_quota_reached ? (
            <div className="p-4 rounded-2xl bg-cyan-500/10 border border-cyan-500/20 flex flex-col sm:flex-row sm:items-center justify-between gap-3 text-xs">
              <div className="flex items-start gap-2.5 text-cyan-100">
                <ShieldAlert className="w-4 h-4 text-cyan-400 shrink-0 mt-0.5" />
                <div>
                  <span className="font-semibold text-cyan-300 block">
                    Daily Publishing Target Met ({metrics.readiness.daily_uploads_used}/
                    {metrics.readiness.daily_upload_limit} today) — Integrations Healthy
                  </span>
                  <span className="text-cyan-100/80">
                    All Google Drive, YouTube, Apify, and profile monitoring connections are healthy. Next scheduled Short publishes tomorrow.
                  </span>
                </div>
              </div>
              <Link
                href="/automation"
                className="self-start sm:self-auto px-3 py-1.5 rounded-xl bg-zinc-900 hover:bg-zinc-800 text-zinc-200 border border-zinc-700 font-semibold shrink-0"
              >
                Review Schedule
              </Link>
            </div>
          ) : (
            <div className="p-4 rounded-2xl bg-amber-500/10 border border-amber-500/20 flex flex-col sm:flex-row sm:items-center justify-between gap-3 text-xs">
              <div className="flex items-start gap-2.5 text-amber-200">
                <ShieldAlert className="w-4 h-4 text-amber-400 shrink-0 mt-0.5" />
                <div>
                  <span className="font-semibold text-amber-300 block">
                    Live Automated Uploads Blocked Until Integrations Are Ready
                  </span>
                  <span className="text-amber-200/80">
                    {metrics.readiness.blocking_reasons.join(' ')}
                  </span>
                </div>
              </div>
              <Link
                href="/settings"
                className="self-start sm:self-auto px-3 py-1.5 rounded-xl bg-zinc-900 hover:bg-zinc-800 text-zinc-200 border border-zinc-700 font-semibold shrink-0"
              >
                Review Integrations
              </Link>
            </div>
          ))}

        {/* OAuth Testing-Mode Renewal Countdown & Monitor Warning Banner */}
        {metrics.oauth_health &&
          (metrics.oauth_health.lastMonitorCheck?.ok === false ||
            metrics.oauth_health.overallUrgency !== 'NONE') && (
            <div
              role="alert"
              className={`p-4 rounded-2xl border flex flex-col lg:flex-row lg:items-center justify-between gap-3 text-xs ${
                metrics.oauth_health.lastMonitorCheck?.ok === false ||
                metrics.oauth_health.overallUrgency === 'EXPIRED' ||
                metrics.oauth_health.overallUrgency === '24H' ||
                metrics.oauth_health.overallUrgency === 'DISCONNECTED'
                  ? 'bg-rose-500/10 border-rose-500/30 text-rose-200'
                  : metrics.oauth_health.overallUrgency === '48H' ||
                    metrics.oauth_health.overallUrgency === '5D'
                  ? 'bg-amber-500/10 border-amber-500/30 text-amber-200'
                  : 'bg-cyan-500/10 border-cyan-500/20 text-cyan-100'
              }`}
            >
              <div className="flex items-start gap-2.5">
                <AlertTriangle className="w-4 h-4 shrink-0 mt-0.5" />
                <div className="space-y-0.5">
                  <span className="font-bold block">
                    {metrics.oauth_health.lastMonitorCheck?.ok === false
                      ? 'Scheduled Google OAuth Monitoring Alert'
                      : metrics.oauth_health.overallUrgency === 'EXPIRED' ||
                        metrics.oauth_health.overallUrgency === '24H'
                      ? 'Urgent: Google OAuth Reauthorization Required'
                      : 'Google OAuth Testing-Mode Renewal Countdown'}
                  </span>
                  <span className="block opacity-90">
                    Drive ({metrics.oauth_health.drive.email || 'Not connected'}):{' '}
                    <strong>{metrics.oauth_health.drive.countdownText}</strong>
                    {metrics.oauth_health.drive.testingModeRenewalDeadline &&
                      ` (expires ${formatIstTimestamp(metrics.oauth_health.drive.testingModeRenewalDeadline)})`}{' '}
                    • YouTube ({metrics.oauth_health.youtube.channelTitle || 'Not connected'}):{' '}
                    <strong>{metrics.oauth_health.youtube.countdownText}</strong>
                    {metrics.oauth_health.youtube.testingModeRenewalDeadline &&
                      ` (expires ${formatIstTimestamp(metrics.oauth_health.youtube.testingModeRenewalDeadline)})`}
                    {metrics.oauth_health.lastMonitorCheck?.ok === false &&
                      metrics.oauth_health.lastMonitorCheck.error &&
                      ` — ${metrics.oauth_health.lastMonitorCheck.error}`}
                  </span>
                </div>
              </div>
              <div className="flex flex-wrap items-center gap-2 shrink-0">
                <a
                  href="/api/auth/google/drive/authorize?flow=both"
                  className="px-3 py-1.5 rounded-xl bg-cyan-600 hover:bg-cyan-500 text-white font-semibold"
                >
                  Reauthorize Both Google Accounts
                </a>
                <Link
                  href="/settings"
                  className="px-3 py-1.5 rounded-xl bg-zinc-900 hover:bg-zinc-800 text-zinc-200 border border-zinc-700 font-semibold"
                >
                  OAuth Renewal Manager
                </Link>
              </div>
            </div>
          )}

        {/* Apify Production Setup Alert when 0 active Apify accounts configured */}
        {metrics.ingestion && metrics.ingestion.apifyBudget.activeAccountsCount === 0 && (
          <div className="p-4 rounded-2xl bg-amber-500/10 border border-amber-500/30 flex flex-col sm:flex-row sm:items-center justify-between gap-3 text-xs">
            <div className="flex items-start gap-2.5 text-amber-200">
              <KeyRound className="w-4 h-4 text-amber-400 shrink-0 mt-0.5" />
              <div>
                <span className="font-bold text-amber-300 block">
                  Apify Fallback &amp; Recovery Not Connected
                </span>
                <span className="text-amber-100/80">
                  Enter your Apify API token once in Settings (capped at $5.00/mo) so rate-limited Instagram Reels and pending expired jobs can recover automatically.
                </span>
              </div>
            </div>
            <Link
              href="/settings"
              className="self-start sm:self-auto px-3 py-1.5 rounded-xl bg-amber-500 hover:bg-amber-400 text-zinc-950 font-bold shrink-0"
            >
              Connect Apify Token
            </Link>
          </div>
        )}

        {/* 1. KPI Metrics Grid */}
        <MetricsGrid metrics={metrics} />

        {/* 1b. Unified 3-Source Ingestion Telemetry & Apify Budget Panel */}
        <UnifiedIngestionPanel
          ingestion={metrics.ingestion}
          automation={metrics.automation}
          isProduction={metrics.is_production}
          onRefresh={fetchData}
          onNotice={setNotice}
        />

        {/* 2. Active Instagram Source Account Card (with 1-click switcher) */}
        <ActiveSourceCard
          activeAccount={metrics.active_account}
          allAccounts={allAccounts}
          lastApifyPollAt={metrics.last_apify_poll_at}
          onAccountSwitched={fetchData}
        />

        {/* 3. Automation Controls Card */}
        <QuickControls
          automation={metrics.automation}
          readiness={metrics.readiness}
          lastApifyPollAt={metrics.last_apify_poll_at}
          onUpdate={fetchData}
          onNotice={setNotice}
        />

        {/* 3b. Google Drive -> YouTube Shorts FIFO Daily Scheduler */}
        <DriveQueueOverview />

        {/* 3c. Bulk Reel Queue Section */}
        <BulkQueueSection />

        {/* 3d. Sequential 5-Reel Automation Scheduler */}
        <SequentialBatchCard />

        {/* 4. Recent Activity Event Feed */}
        <RecentActivityFeed activities={metrics.recent_activity} />
      </div>
    </div>
  );
}
