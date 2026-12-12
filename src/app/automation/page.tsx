'use client';

import React, { useEffect, useState, useCallback } from 'react';
import { AutomationSettings, InstagramAccount, ExecutionReadiness } from '@/types';
import { AutomationSettingsForm } from '@/components/automation/AutomationSettingsForm';
import { PublishingSchedulePanel } from '@/components/automation/PublishingSchedulePanel';
import { WorkflowEndpointsCard } from '@/components/automation/WorkflowEndpointsCard';
import { DriveReserveStatusBanner } from '@/components/common/DriveReserveStatusBanner';
import { fetchJsonWithTimeout } from '@/lib/apiClient';
import {
  PageLoadingSkeleton,
  PageErrorBanner,
  InlineNoticeBanner,
} from '@/components/ui/PageStateCard';
import { Cpu } from 'lucide-react';

export default function AutomationPage() {
  const [automation, setAutomation] = useState<AutomationSettings | null>(null);
  const [readiness, setReadiness] = useState<ExecutionReadiness | null>(null);
  const [lastApifyPollAt, setLastApifyPollAt] = useState<string | null>(null);
  const [isStaging, setIsStaging] = useState<boolean>(false);
  const [accounts, setAccounts] = useState<InstagramAccount[]>([]);
  const [loading, setLoading] = useState(true);
  const [retrying, setRetrying] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);

  const fetchData = useCallback(async () => {
    try {
      setRetrying(true);
      const [autoRes, accRes] = await Promise.all([
        fetchJsonWithTimeout<{
          success: boolean;
          automation?: AutomationSettings;
          readiness?: ExecutionReadiness;
          last_apify_poll_at?: string | null;
          is_staging?: boolean;
          error?: string;
        }>('/api/automation'),
        fetchJsonWithTimeout<{ success: boolean; accounts?: InstagramAccount[]; error?: string }>(
          '/api/accounts'
        ),
      ]);

      if (autoRes.ok && autoRes.data?.success && autoRes.data.automation) {
        setAutomation(autoRes.data.automation);
        setReadiness(autoRes.data.readiness || null);
        setLastApifyPollAt(autoRes.data.last_apify_poll_at ?? null);
        setIsStaging(Boolean(autoRes.data.is_staging));
        setLoadError(null);
      } else {
        setLoadError(autoRes.error || autoRes.data?.error || 'Failed to load automation settings.');
      }

      if (accRes.ok && accRes.data?.success && accRes.data.accounts) {
        setAccounts(accRes.data.accounts);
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
    return <PageLoadingSkeleton label="Loading automation settings..." />;
  }

  if (!automation) {
    return (
      <PageErrorBanner
        message={loadError || 'Automation settings are temporarily unavailable.'}
        onRetry={fetchData}
        retrying={retrying}
      />
    );
  }

  return (
    <div className="p-4 sm:p-8 space-y-8 max-w-7xl w-full mx-auto">
      {loadError && (
        <InlineNoticeBanner
          type="warning"
          message={`Refresh warning: ${loadError}`}
          onDismiss={() => setLoadError(null)}
        />
      )}

      {/* Page Title */}
      <div>
        <div className="flex items-center gap-2.5 mb-1">
          <div className="w-8 h-8 rounded-xl bg-purple-500/10 text-purple-400 flex items-center justify-center">
            <Cpu className="w-4 h-4" />
          </div>
          <h1 className="text-2xl sm:text-3xl font-extrabold text-white tracking-tight">
            Automation Controls & Engine
          </h1>
        </div>
        <p className="text-xs text-zinc-400">
          Manage Cloudflare D1 polling configuration, execution locks, active monitored source, and optional webhook endpoints.
        </p>
      </div>

      {readiness && !readiness.ready_for_live_upload && (
        <InlineNoticeBanner
          type={readiness.integrations_ready && readiness.daily_quota_reached ? 'success' : 'warning'}
          message={
            readiness.integrations_ready && readiness.daily_quota_reached
              ? `Daily publishing target met (${readiness.daily_uploads_used}/${readiness.daily_upload_limit} today) — all integrations are healthy; next scheduled slot runs tomorrow.`
              : `Live upload execution readiness is blocked: ${readiness.blocking_reasons.join(' ')}`
          }
        />
      )}

      <DriveReserveStatusBanner
        driveReserve={readiness?.drive_reserve}
        showWhenStandbyZero
        compact
      />

      {/* Configurable Publishing Schedule Panel */}
      <PublishingSchedulePanel onUpdate={fetchData} />

      {/* Settings Form */}
      <AutomationSettingsForm
        automation={automation}
        accounts={accounts}
        lastApifyPollAt={lastApifyPollAt}
        isStaging={isStaging}
        onUpdate={fetchData}
      />

      {/* n8n Endpoints & Integration Architecture Card */}
      <WorkflowEndpointsCard />
    </div>
  );
}
