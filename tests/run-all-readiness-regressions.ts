/**
 * tests/run-all-readiness-regressions.ts
 *
 * Runs all readiness gate regression test suites sequentially and outputs a summary.
 */

import { spawn } from 'node:child_process';
import path from 'node:path';

const suites = [
  'tests/production-build-guard.test.ts',
  'tests/encryption-security.test.ts',
  'tests/atomic-deduplication.test.ts',
  'tests/safe-retry-and-recovery.test.ts',
  'tests/staging-readiness.test.ts',
  'tests/phase9-6-ui-and-data-integrity.test.ts',
  'tests/phase9-1-security-hardening.test.ts',
  'tests/master-apify-pipeline.test.ts',
  'tests/phase11-zero-manual-work.test.ts',
  'tests/pre-production-duplicate-and-publishing.test.ts',
  'tests/readiness-gate-duplicate-prevention.test.ts',
  'tests/readiness-gate-scheduler.test.ts',
  'tests/readiness-gate-isolation.test.ts',
  'tests/readiness-gate-security-and-cost.test.ts',
  'tests/readiness-gate-paused-mode.test.ts',
  'tests/rollback-sequence-verification.test.ts',
  'tests/final-production-gate-hardening.test.ts',
  'tests/final-production-safety-remediation.test.ts',
  'tests/global-quota-dedup-and-concurrency.test.ts',
  'tests/cross-isolate-quota-concurrency.test.ts',
  'tests/production-migration-rehearsal.test.ts',
  'tests/oauth-maintenance-and-ui-stabilization.test.ts',
  'tests/phase8-combined-ingestion.test.ts',
  'tests/phase8-1-apify-fallback.test.ts',
  'tests/mp4-audio-inspector-and-muxer.test.ts',
  'tests/production-recovery-and-oauth-renewal.test.ts',
  'tests/phase9-ai-metadata-and-manual-publish.test.ts',
  'tests/phase11e-ingestion-and-rights.test.ts',
  'tests/phase11g-reliability-audit.test.ts',
  'tests/phase11i1-rights-migration-and-enforcement.test.ts',
  'tests/phase11i2-zero-manual-workflow.test.ts',
  'tests/phase11i4-post-test-fixes.test.ts',
  'tests/phase11k2-hygiene-and-verify-timeout.test.ts',
  'tests/phase11l1-engine-wiring.test.ts',
  'tests/phase11l8a-ui-accuracy.test.ts',
  'tests/phase11l9-daily-target-switch.test.ts',
  'tests/phase11l10b-ui-truth.test.ts',
  'tests/phase11l11-async-backfill-poll.test.ts',
  'tests/phase11l12-apify-exhausted-drive-fallback.test.ts',
  'tests/profile-apify-promotion.test.ts',
];

async function runCommand(file: string): Promise<{ file: string; code: number; stdout: string; stderr: string }> {
  return new Promise((resolve) => {
    const proc = spawn('npx.cmd', ['tsx', file], {
      shell: true,
      stdio: ['ignore', 'pipe', 'pipe'],
    });

    let stdout = '';
    let stderr = '';

    proc.stdout.on('data', (d) => (stdout += d.toString()));
    proc.stderr.on('data', (d) => (stderr += d.toString()));

    proc.on('close', (code) => {
      resolve({ file, code: code || 0, stdout, stderr });
    });
  });
}

async function runAll() {
  console.log('================================================================');
  console.log('MASTER READINESS GATE CONSOLIDATED REGRESSION RUNNER');
  console.log(`Executing ${suites.length} test suites sequentially...`);
  console.log('================================================================\n');

  let passedSuites = 0;
  const failures: string[] = [];

  for (let i = 0; i < suites.length; i++) {
    const s = suites[i];
    process.stdout.write(`[${i + 1}/${suites.length}] Running ${s}... `);
    const result = await runCommand(s);
    if (result.code === 0) {
      console.log('✓ PASSED');
      passedSuites++;
    } else {
      console.log(`✗ FAILED (Code: ${result.code})`);
      failures.push(s);
      console.error(result.stderr || result.stdout);
    }
  }

  console.log('\n================================================================');
  console.log(`CONSOLIDATED REGRESSION SUMMARY: ${passedSuites}/${suites.length} SUITES PASSED`);
  console.log('================================================================');

  if (failures.length > 0) {
    console.error('Failed suites:', failures);
    process.exit(1);
  } else {
    console.log('🎉 100% SUCCESS: All suites passed cleanly.');
  }
}

runAll().catch((err) => {
  console.error('Runner failed:', err);
  process.exit(1);
});
