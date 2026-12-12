'use client';

import Link from 'next/link';
import { HardDrive, AlertTriangle, CheckCircle2 } from 'lucide-react';
import { DriveReserveStatus } from '@/types';

interface DriveReserveStatusBannerProps {
  driveReserve?: DriveReserveStatus | null;
  showWhenStandbyZero?: boolean;
  compact?: boolean;
}

export function DriveReserveStatusBanner({
  driveReserve,
  showWhenStandbyZero = false,
  compact = false,
}: DriveReserveStatusBannerProps) {
  if (!driveReserve) return null;

  const {
    apifyExhausted,
    fallbackActive,
    unpublishedDriveCount,
    remainingMonthlyBudgetUsd,
    totalMonthlyBudgetUsd,
  } = driveReserve;

  if (!apifyExhausted && unpublishedDriveCount === 0 && !showWhenStandbyZero) {
    return null;
  }

  if (apifyExhausted && unpublishedDriveCount === 0) {
    return (
      <div
        role="status"
        className={`${compact ? 'p-3' : 'p-4'} rounded-2xl bg-rose-500/10 border border-rose-500/25 flex flex-col sm:flex-row sm:items-center justify-between gap-3 text-xs`}
      >
        <div className="flex items-start gap-2.5 text-rose-100">
          <AlertTriangle className="w-4 h-4 text-rose-400 shrink-0 mt-0.5" />
          <div>
            <span className="font-semibold text-rose-300 block">
              Apify Exhausted • Drive Reserve Empty (0 unpublished videos remaining)
            </span>
            <span className="text-rose-100/80">
              All enabled Apify accounts have reached their monthly quota/budget and no unpublished Google Drive backup videos remain. Add a funded Apify account or upload new backup videos to resume scheduled publishing.
            </span>
          </div>
        </div>
        <Link
          href="/settings"
          className="self-start sm:self-auto px-3 py-1.5 rounded-xl bg-zinc-900 hover:bg-zinc-800 text-zinc-200 border border-zinc-700 font-semibold shrink-0 whitespace-nowrap"
        >
          Manage Apify / Drive
        </Link>
      </div>
    );
  }

  if (fallbackActive || (apifyExhausted && unpublishedDriveCount > 0)) {
    return (
      <div
        role="status"
        className={`${compact ? 'p-3' : 'p-4'} rounded-2xl bg-amber-500/10 border border-amber-500/25 flex flex-col sm:flex-row sm:items-center justify-between gap-3 text-xs`}
      >
        <div className="flex items-start gap-2.5 text-amber-100">
          <HardDrive className="w-4 h-4 text-amber-400 shrink-0 mt-0.5" />
          <div>
            <span className="font-semibold text-amber-300 block">
              Apify Credits Exhausted — Drive Reserve Mode Active ({unpublishedDriveCount} unpublished{' '}
              {unpublishedDriveCount === 1 ? 'video' : 'videos'} ready)
            </span>
            <span className="text-amber-100/80">
              Live Apify scraping is automatically bypassed without errors. Scheduled publishing continues seamlessly from Google Drive with strict anti-duplication locks.
            </span>
          </div>
        </div>
        <Link
          href="/uploads"
          className="self-start sm:self-auto px-3 py-1.5 rounded-xl bg-zinc-900 hover:bg-zinc-800 text-zinc-200 border border-zinc-700 font-semibold shrink-0 whitespace-nowrap"
        >
          View Reserve Queue
        </Link>
      </div>
    );
  }

  return (
    <div
      role="status"
      className={`${compact ? 'p-3' : 'p-3.5'} rounded-2xl bg-cyan-500/10 border border-cyan-500/20 flex flex-col sm:flex-row sm:items-center justify-between gap-2.5 text-xs`}
    >
      <div className="flex items-start gap-2.5 text-cyan-100">
        <CheckCircle2 className="w-4 h-4 text-cyan-400 shrink-0 mt-0.5" />
        <div>
          <span className="font-semibold text-cyan-300 block">
            Drive Reserve Standby ({unpublishedDriveCount} unpublished backup{' '}
            {unpublishedDriveCount === 1 ? 'video' : 'videos'} ready)
          </span>
          <span className="text-cyan-100/80">
            Apify funded (${remainingMonthlyBudgetUsd.toFixed(2)} of ${totalMonthlyBudgetUsd.toFixed(2)} remaining). Automatic Drive failover engages seamlessly if Apify credits run out.
          </span>
        </div>
      </div>
    </div>
  );
}
