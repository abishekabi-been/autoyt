export type ProfileMonitoringStatus =
  | 'ACTIVE'
  | 'PAUSED'
  | 'RESTRICTED'
  | 'NOT_FOUND'
  | 'ERROR';

export type AccountPrivacyStatus = 'PUBLIC' | 'PRIVATE' | 'UNKNOWN';

export type ProviderAccessStatus =
  | 'ACCESSIBLE'
  | 'LOGIN_GATED'
  | 'RATE_LIMITED'
  | 'TRANSIENT_ERROR'
  | 'APIFY_FALLBACK_ACTIVE'
  | 'NOT_FOUND'
  | 'PRIVATE';

export type PerReelRightsStatus =
  | 'PENDING_RIGHTS_REVIEW'
  | 'RIGHTS_CONFIRMED'
  | 'RIGHTS_REJECTED';

// Retained for backward compatibility during migration
export type AccountStatus = 'ACTIVE' | 'EXPIRED' | 'DISCONNECTED' | 'ERROR';

export type SourceAuthorizationScope =
  | 'CREATOR_CATALOG'
  | 'EXPLICIT_SOURCE_HANDLE'
  | 'LICENSED_CATALOG';

export type SourceAuthorizationMethod =
  | 'CREATOR_OWNED_CHANNEL'
  | 'WRITTEN_CREATOR_AGREEMENT'
  | 'LICENSE_CONTRACT'
  | 'OPERATOR_ATTESTED_CATALOG_SCOPE';

export interface SourceAuthorization {
  id: string;
  source_handle: string;
  source_id?: string | null;
  profile_url: string;
  authorization_scope: SourceAuthorizationScope;
  authorization_method: SourceAuthorizationMethod;
  operator_identity: string;
  audit_evidence: string;
  status: 'ACTIVE' | 'REVOKED';
  expires_at?: string | null;
  created_at: string;
  revoked_at?: string | null;
  updated_at: string;
}

export type JobStatus =
  // Phase 11I.2 Complete Automatic State Machine
  | 'SUBMITTED'
  | 'RIGHTS_VALIDATED'
  | 'WAITING_FOR_AUTHORIZATION'
  | 'MEDIA_RETRIEVED'
  | 'DRIVE_ARCHIVED'
  | 'METADATA_VALIDATED'
  | 'QUEUED_FOR_UPLOAD'
  | 'UPLOADING'
  | 'YOUTUBE_PROCESSING'
  | 'COMPLETED'
  | 'FAILED_RETRYING'
  | 'PERMANENTLY_FAILED'
  // Phase 11.0 / 11E Durable Stage-Based Pipeline
  | 'RECEIVED'
  | 'VALIDATING_URL'
  | 'CHECKING_RIGHTS_POLICY'
  | 'RESOLVING_CREATOR'
  | 'RESOLVING_MEDIA'
  | 'VALIDATING_MEDIA'
  | 'MEDIA_AVAILABLE'
  | 'ARCHIVING_TO_DRIVE'
  | 'VERIFYING_DRIVE_ARCHIVE'
  | 'STORED_IN_DRIVE'
  | 'PREPARING_YOUTUBE_METADATA'
  | 'UPLOADING_TO_YOUTUBE'
  | 'VERIFYING_YOUTUBE_PUBLICATION'
  | 'FAILED'
  | 'AMBIGUOUS_UPLOAD'
  | 'WAITING_FOR_AUTHORIZED_MEDIA'
  // Legacy aliases retained for compatibility
  | 'VALIDATING'
  | 'VERIFYING_UPLOAD'
  | 'DETECTED'
  | 'DOWNLOADING'
  | 'STORED_DRIVE'
  | 'RETRYING';

export type PublishingVisibility = 'public' | 'unlisted' | 'private';

export interface ReelSubmissionPayload {
  reelUrl: string;
  directVideoUrl?: string;
  driveFileId?: string;
  acquisitionProvider?: MediaAcquisitionProviderChoice;
  idempotencyKey?: string;
  captionOverride?: string;
  visibility?: PublishingVisibility;
  confirmedRights?: boolean;
  rightsEvidence?: string;
  rightsOperatorIdentity?: string;
  sourceHandle?: string;
  prepareForManualPublish?: boolean;
  autoQueueWhenScheduleActive?: boolean;
  controlledOneTimeUpload?: boolean;
  oneShotTestJustification?: string;
  sandbox?: boolean;
}

export interface OperatorRightsDeclaration {
  id: string;
  operator_identity: string;
  policy_version: string;
  status: 'ACTIVE' | 'REVOKED';
  declaration_text: string;
  declared_at: string;
  revoked_at: string | null;
  updated_at: string;
}

/**
 * Public Monitored Instagram Profile (Phase 1.1)
 * No OAuth, no passwords, no tokens.
 */
export interface MonitoredProfile {
  id: string; // Internal UUID
  profile_url: string; // e.g. https://www.instagram.com/example_creator/
  username: string; // Extracted clean username
  display_name: string;
  avatar_url: string;
  status: ProfileMonitoringStatus;
  status_reason: string; // Explains accessibility state honestly (e.g. "Public profile accessible", "Login wall encountered")
  account_privacy?: AccountPrivacyStatus;
  provider_access_status?: ProviderAccessStatus;
  privacy_source?: string | null;
  last_attempted_check_at?: string | null;
  last_successful_check_at?: string | null;
  current_provider?: string | null;
  last_provider_error?: string | null;
  consecutive_failures?: number;
  next_retry_at?: string | null;
  linked_instagram_source_id?: string | null;
  is_active_source: boolean; // Currently selected active source for automation pipeline
  last_checked_at: string | null;
  reels_detected_count: number;
  created_at: string;
  updated_at: string;
}

/**
 * Legacy InstagramAccount structure (maintained for non-breaking compatibility)
 */
export interface InstagramAccount {
  id: string;
  instagram_user_id: string;
  username: string;
  name: string;
  profile_picture_url: string;
  access_token_encrypted?: string;
  token_expires_at: string;
  status: AccountStatus;
  is_active: boolean;
  last_synced_at: string | null;
  followers_count: number;
  media_count: number;
  created_at: string;
  updated_at: string;
}

export interface AutomationSettings {
  id: string;
  is_enabled: boolean;
  active_account_id: string | null; // Profile / Account ID selected for active processing
  polling_interval_minutes: number;
  last_successful_check: string | null;
  is_running: boolean;
  lock_acquired_at: string | null;
  max_uploads_per_day: number;
  default_visibility: PublishingVisibility;
  publishing_paused?: boolean;
  drive_folder_id: string;
  drive_folder_name: string;
  manual_publish_enabled?: boolean;
  manual_publish_updated_at?: string | null;
  created_at: string;
  updated_at: string;
}

export interface Reel {
  id: string;
  profile_id?: string;
  instagram_account_id?: string;
  instagram_media_id: string;
  caption: string;
  permalink: string;
  media_url: string;
  thumbnail_url: string;
  duration_seconds?: number;
  timestamp: string;
  created_at: string;
}

export interface UploadJob {
  id: string;
  reel_id: string;
  instagram_account_id: string; // Links to monitored profile or account
  account_username: string;
  caption: string;
  thumbnail_url: string;
  original_reel_url: string;
  drive_file_id: string | null;
  drive_file_url: string | null;
  drive_md5_checksum?: string | null;
  youtube_video_id: string | null;
  youtube_video_url: string | null;
  encrypted_youtube_upload_session_uri?: string | null;
  status: JobStatus;
  error_details: string | null;
  retry_count: number;
  max_retries: number;
  detected_at: string;
  completed_at: string | null;
  shortcode?: string;
  rights_confirmed?: boolean;
  rights_status?: PerReelRightsStatus | null;
  rights_decided_at?: string | null;
  rights_operator_identity?: string | null;
  rights_evidence?: string | null;
  source_authorization_id?: string | null;
  next_retry_at?: string | null;
  last_error_code?: string | null;
  last_error_message?: string | null;
  permanent_failure_reason?: string | null;
  auto_recovered?: boolean;
  processing_lease_token?: string | null;
  processing_lease_expires_at?: number | null;
  media_source_type?: string;
  resolved_provider?: string | null;
  media_duration_seconds?: number | null;
  media_size_bytes?: number | null;
  youtube_privacy_status?: string | null;
  stage_retries_json?: string | null;
  youtube_title?: string | null;
  youtube_description?: string | null;
  youtube_tags_json?: string | null;
  original_caption?: string | null;
  ai_youtube_title?: string | null;
  ai_youtube_description?: string | null;
  ai_hashtags_json?: string | null;
  ai_keywords_json?: string | null;
  ai_youtube_category?: string | null;
  ai_youtube_category_id?: string | null;
  ai_model?: string | null;
  ai_generated_at?: string | null;
  ai_generation_status?: 'PENDING' | 'COMPLETED' | 'VALIDATION_FAILED' | 'FAILED' | null;
  ai_originality_status?: 'PENDING' | 'PASSED' | 'FAILED' | null;
  ai_originality_reason?: string | null;
  ai_similarity_score?: number | null;
  publishing_mode?: 'SCHEDULED' | 'MANUAL_IMMEDIATE' | null;
  bulk_batch_id?: string | null;
  bulk_item_id?: string | null;
  created_at: string;
  updated_at: string;
}

export type ActivityEventType =
  | 'PROFILE_ADDED'
  | 'PROFILE_PAUSED'
  | 'PROFILE_RESUMED'
  | 'PROFILE_CHECKED'
  | 'PROFILE_REMOVED'
  | 'ACCOUNT_CONNECTED'
  | 'ACCOUNT_SWITCHED'
  | 'ACCOUNT_DISCONNECTED'
  | 'SYNC_TRIGGERED'
  | 'REEL_DETECTED'
  | 'DRIVE_UPLOAD'
  | 'YOUTUBE_UPLOAD'
  | 'UPLOAD_FAILED'
  | 'JOB_RETRIED'
  | 'TOKEN_EXPIRING'
  | 'SETTINGS_UPDATED'
  | 'PIPELINE_PAUSED'
  | 'OAUTH_RENEWAL_WARNING'
  | 'OAUTH_MONITOR_CHECK'
  | 'OAUTH_MONITOR_FAILED'
  | 'JOB_DIAGNOSED'
  | 'AI_METADATA_GENERATED'
  | 'AI_METADATA_HELD'
  | 'MANUAL_PUBLISH_TRIGGERED'
  | 'MANUAL_PUBLISH_AUTHORIZATION_UPDATED'
  | 'RIGHTS_DECISION_RECORDED'
  | 'APIFY_QUOTA_EXHAUSTED'
  | 'DRIVE_RESERVE_ACTIVATED'
  | 'DRIVE_RESERVE_PUBLISHED'
  | 'DRIVE_RESERVE_EMPTY'
  | 'DUPLICATE_PUBLISH_PREVENTED';

export interface ActivityLog {
  id: string;
  event_type: ActivityEventType;
  message: string;
  account_username?: string;
  details?: Record<string, unknown>;
  created_at: string;
}

export interface StoredGoogleCredentials {
  encryptedAccessToken: string;
  encryptedRefreshToken?: string;
  expiresAt: number;
  email: string;
  channelId?: string;
  channelTitle?: string;
  updatedAt?: string;
}

export type GoogleOAuthService = 'drive' | 'youtube';

export interface StoredGoogleServiceCredentials {
  service: GoogleOAuthService;
  encryptedAccessToken: string;
  encryptedRefreshToken?: string;
  expiresAt: number;
  email: string;
  channelId?: string;
  channelTitle?: string;
  scope?: string;
  createdAt?: string;
  updatedAt?: string;
}

export interface StorageMetrics {
  connected: boolean;
  available: boolean;
  used_bytes: number | null;
  total_bytes: number | null;
  used_formatted: string;
  total_formatted: string;
  percentage: number | null;
  reels_stored: number | null;
  folder_name: string;
  source?: 'google_drive_api' | 'unavailable';
  note?: string;
}

export interface DriveReserveStatus {
  apifyExhausted: boolean;
  fallbackActive: boolean;
  unpublishedDriveCount: number;
  enabledApifyAccounts: number;
  fundedApifyAccounts: number;
  totalMonthlyBudgetUsd: number;
  totalMonthlyUsageUsd: number;
  remainingMonthlyBudgetUsd: number;
  reason?: string;
}

export interface ExecutionReadiness {
  ready_for_live_upload: boolean;
  integrations_ready?: boolean;
  daily_quota_reached?: boolean;
  google_drive_connected: boolean;
  youtube_connected: boolean;
  google_oauth_tokens_available: boolean;
  active_profile_configured: boolean;
  automation_enabled: boolean;
  daily_uploads_used: number;
  daily_upload_limit: number;
  drive_reserve?: DriveReserveStatus;
  blocking_reasons: string[];
}

export interface DashboardMetrics {
  total_profiles: number;
  active_profiles_count: number;
  active_profile: MonitoredProfile | null;
  // Legacy aliases for backward compatibility
  total_accounts: number;
  active_accounts_count: number;
  active_account: InstagramAccount | null;
  total_reels_detected: number;
  reels_detected_today: number;
  total_videos_uploaded: number;
  failed_uploads: number;
  in_progress_uploads: number;
  success_rate: number | null;
  pipeline_metrics?: {
    reels_submitted: number;
    archived_in_drive: number;
    metadata_generated: number;
    uploads_in_progress: number;
    youtube_processing: number;
    shorts_completed: number;
    auto_recovered_failures: number;
    requiring_authorization: number;
    permanently_failed: number;
  };
  generated_at: string;
  data_source: 'cloudflare_d1' | 'local_memory';
  is_production: boolean;
  readiness: ExecutionReadiness;
  storage: StorageMetrics;
  automation: AutomationSettings;
  last_apify_poll_at?: string | null;
  recent_activity: ActivityLog[];
  ingestion?: UnifiedIngestionOverview;
  oauth_health?: GoogleOAuthHealthSummary;
  drive_reserve?: DriveReserveStatus;
}

export interface IntegrationStatus {
  meta: {
    connected: boolean;
    app_id: string;
    has_secret: boolean;
  };
  google_drive: {
    connected: boolean;
    email: string;
    target_folder: string;
    quota_used_gb: number;
    quota_total_gb: number;
    scope_missing?: boolean;
    status?: 'connected' | 'scope_missing' | 'disconnected';
  };
  youtube: {
    connected: boolean;
    channel_title: string;
    channel_id: string;
    default_visibility: PublishingVisibility;
  };
  n8n: {
    configured: boolean;
    webhook_url: string;
    last_ping: string | null;
  };
}

export type IntegrationName = keyof IntegrationStatus;
export type IntegrationData = Partial<IntegrationStatus[keyof IntegrationStatus]>;

export type OAuthTestingModeStatus =
  | 'OK'
  | 'EXPIRING_SOON'
  | 'EXPIRED'
  | 'DISCONNECTED'
  | 'UNKNOWN';

export type OAuthDiagnosticStatus =
  | 'HEALTHY'
  | 'REFRESH_SUCCESS'
  | 'INVALID_GRANT'
  | 'SCOPE_MISSING'
  | 'CHANNEL_MISSING'
  | 'CREDENTIALS_MISSING'
  | 'ERROR';

export interface GoogleOAuthServiceLiveCheck {
  ok: boolean;
  kind: 'drive_about' | 'youtube_channels';
  quotaUsedGb?: number | null;
  quotaTotalGb?: number | null;
  channelId?: string | null;
  channelTitle?: string | null;
  error?: string;
}

export type OAuthWarningStage =
  | 'DISCONNECTED'
  | 'EXPIRED'
  | '24H'
  | '48H'
  | '5D'
  | '7D'
  | 'NONE'
  | 'UNKNOWN';

export interface OAuthMonitorCheckStatus {
  checkedAt: string;
  ok: boolean;
  error?: string | null;
}

export interface GoogleOAuthServiceHealth {
  service: 'drive' | 'youtube';
  connected: boolean;
  hasRefreshToken: boolean;
  email: string | null;
  channelId?: string | null;
  channelTitle?: string | null;
  scopeGranted: string | null;
  hasRequiredScope: boolean;
  accessTokenExpiresAt: number | null;
  accessTokenExpired: boolean;
  lastAuthorizedAt: string | null;
  lastAuthorizedSource: 'oauth_callback' | 'credential_record' | 'none';
  lastTokenRefreshAt: string | null;
  testingModeRenewalDeadline: string | null;
  testingModeDaysRemaining: number | null;
  testingModeHoursRemaining: number | null;
  testingModeRemainingMs?: number | null;
  testingModeStatus: OAuthTestingModeStatus;
  warningStage: OAuthWarningStage;
  countdownText: string;
  warningMessage?: string;
  diagnosticStatus?: OAuthDiagnosticStatus;
  diagnosticMessage?: string;
  checkedAt?: string;
  liveCheck?: GoogleOAuthServiceLiveCheck;
}

export interface GoogleOAuthHealthSummary {
  consentScreenMode: 'testing' | 'production';
  testingModeWindowDays: 7;
  warningThresholdDays: 2;
  drive: GoogleOAuthServiceHealth;
  youtube: GoogleOAuthServiceHealth;
  overallUrgency: OAuthWarningStage;
  hasExpiringSoon: boolean;
  hasExpired: boolean;
  needsReauthorization: boolean;
  lastMonitorCheck?: OAuthMonitorCheckStatus | null;
}

/**
 * Monitoring Adapter Protocol
 */
export interface ProfileCheckResult {
  accessible: boolean;
  username: string;
  profile_url: string;
  status: ProfileMonitoringStatus;
  status_reason: string;
  account_privacy?: AccountPrivacyStatus;
  provider_access_status?: ProviderAccessStatus;
  privacy_source?: string;
  status_code?: number;
  avatar_url?: string;
  display_name?: string;
  checked_at: string;
}

export interface DiscoveredReel {
  reel_id: string;
  permalink: string;
  caption: string;
  thumbnail_url: string;
  video_source_url?: string;
  published_at: string;
}

export interface ReelsDiscoveryResult {
  profile_id: string;
  new_reels: DiscoveredReel[];
  total_discovered: number;
  checked_at: string;
  notes?: string;
}

export interface IMonitoringAdapter {
  readonly name: string;
  checkProfile(profileUrl: string): Promise<ProfileCheckResult>;
  discoverReels(profile: MonitoredProfile, since?: string | null): Promise<ReelsDiscoveryResult>;
}

// =========================================================================
// Bulk Reel URL Submission and Sequential Processing Queue Types
// =========================================================================

export type BulkBatchStatus =
  | 'PENDING'
  | 'PROCESSING'
  | 'PAUSED'
  | 'COMPLETED'
  | 'FAILED'
  | 'CANCELLED';

export type BulkQueueItemStatus =
  | 'PENDING'
  | 'PROCESSING'
  | 'COMPLETED'
  | 'FAILED'
  | 'SKIPPED';

export interface BulkBatch {
  id: string;
  name: string | null;
  total_count: number;
  valid_count: number;
  invalid_count: number;
  pending_count: number;
  processing_count: number;
  completed_count: number;
  failed_count: number;
  skipped_count: number;
  status: BulkBatchStatus;
  is_paused: boolean;
  created_at: string;
  updated_at: string;
}

export interface BulkQueueItem {
  id: string;
  batch_id: string;
  position: number;
  original_url: string;
  shortcode: string;
  job_id: string | null;
  status: BulkQueueItemStatus;
  lease_token: string | null;
  lease_expires_at: number | null;
  attempts: number;
  max_attempts: number;
  rights_confirmed?: boolean;
  rights_status?: PerReelRightsStatus | null;
  rights_decided_at?: string | null;
  rights_operator_identity?: string | null;
  rights_evidence?: string | null;
  error_details: string | null;
  result_summary: string | null;
  started_at: string | null;
  completed_at: string | null;
  created_at: string;
  updated_at: string;
  // Hydrated associated UploadJob for UI display
  job?: UploadJob | null;
}

export interface BulkValidationItem {
  line: number;
  originalUrl: string;
  normalizedUrl: string;
  shortcode: string;
}

export interface BulkInvalidItem {
  line: number;
  rawText: string;
  reason: string;
}

export interface BulkDuplicateItem {
  line: number;
  rawText: string;
  shortcode: string;
  reason: string;
}

export interface BulkValidationResult {
  rawCount: number;
  validCount: number;
  invalidCount: number;
  duplicateCount: number;
  validItems: BulkValidationItem[];
  invalidItems: BulkInvalidItem[];
  duplicateItems: BulkDuplicateItem[];
}

export interface BulkSubmissionPayload {
  rawUrlsText: string;
  batchName?: string;
  confirmedRights?: boolean;
  rightsEvidence?: string;
  rightsOperatorIdentity?: string;
}

export interface BulkQueueProgressSummary {
  totalSubmitted: number;
  validUrls: number;
  invalidUrls: number;
  waiting: number;
  processing: number;
  completed: number;
  failed: number;
  skipped: number;
  isPaused: boolean;
}

export interface BulkQueueStatusResponse {
  success: boolean;
  activeBatch: BulkBatch | null;
  summary: BulkQueueProgressSummary;
  items: BulkQueueItem[];
  currentlyProcessingItem?: BulkQueueItem | null;
  error?: string;
}
/**
 * Phase 10: Provider Status Classification
 * Distinct classification for Instagram media resolution outcomes.
 */
export type MediaResolutionStatus =
  | 'MEDIA_AVAILABLE'
  | 'RESOLVED'
  | 'WAITING_FOR_AUTHORIZED_MEDIA'
  | 'AGE_RESTRICTED'
  | 'LOGIN_GATED'
  | 'RATE_LIMITED'
  | 'MEDIA_NOT_FOUND'
  | 'RESOLVER_UNAVAILABLE'
  | 'ACCESS_RESTRICTED'
  | 'NOT_FOUND'
  | 'INVALID_MEDIA'
  | 'UNSUPPORTED_FORMAT'
  | 'PROVIDER_UNAVAILABLE'
  | 'RIGHTS_UNCONFIRMED'
  | 'SOURCE_REQUIRED'
  | 'SOURCE_EXPIRED'
  | 'EXPORT_UNSUPPORTED'
  | 'SOURCE_VALIDATION_FAILED'
  | 'MEDIA_MISSING_AUDIO'
  | 'APIFY_BUDGET_EXHAUSTED'
  | 'ERROR';

// Persistent Instagram Profile Backfill Engine Types
export * from './backfill';

// ============================================================================
// Sequential 5-Reel Automation Scheduler Types
// ============================================================================
export type AutomationBatchStatus =
  | 'PENDING'
  | 'RUNNING'
  | 'WAITING_INTERVAL'
  | 'COMPLETED'
  | 'FAILED'
  | 'PAUSED';

export type AutomationBatchItemStatus =
  | 'PENDING'
  | 'RUNNING'
  | 'COMPLETED'
  | 'FAILED'
  | 'SKIPPED';

export interface AutomationBatch {
  batch_id: string;
  profile_id: string;
  account_username: string;
  target_count: number;
  completed_count: number;
  current_reel_shortcode: string | null;
  batch_status: AutomationBatchStatus;
  next_execution_at: string | null;
  last_error: string | null;
  execution_lock_token: string | null;
  execution_lock_expires_at: number | null;
  created_at: string;
  updated_at: string;
}

export interface AutomationBatchItem {
  id: string;
  batch_id: string;
  position: number;
  shortcode: string;
  original_url: string;
  caption?: string | null;
  published_at?: string | null;
  job_id: string | null;
  status: AutomationBatchItemStatus;
  youtube_video_id: string | null;
  drive_file_id: string | null;
  rights_confirmed?: boolean;
  rights_status?: PerReelRightsStatus | null;
  rights_decided_at?: string | null;
  rights_operator_identity?: string | null;
  rights_evidence?: string | null;
  error_details: string | null;
  started_at: string | null;
  completed_at: string | null;
  created_at: string;
  updated_at: string;
}

export interface AutomationBatchProgressResponse {
  success: boolean;
  batch: AutomationBatch | null;
  items: AutomationBatchItem[];
  remainingWaitSeconds?: number;
  error?: string;
}

// ============================================================================
// Google Drive to YouTube Shorts FIFO Queue Types (Phase 2)
// ============================================================================

export type DriveQueueStatus =
  | 'PENDING'
  | 'PROCESSING'
  | 'PUBLISHED'
  | 'FAILED'
  | 'SKIPPED';

export interface DriveQueueItem {
  id: string;
  drive_file_id: string;
  drive_filename: string;
  drive_created_time: string;
  mime_type: string;
  size_bytes: number;
  md5_checksum?: string | null;
  position: number;
  queue_status: DriveQueueStatus;
  retry_count: number;
  max_retries: number;
  lease_token?: string | null;
  lease_expires_at?: number | null;
  error_details?: string | null;
  discovered_at: string;
  started_at?: string | null;
  completed_at?: string | null;
  created_at: string;
  updated_at: string;
}

export interface VideoAiMetadata {
  drive_file_id: string;
  title: string;
  caption: string;
  description: string;
  hashtags_json: string;
  tags_json?: string | null;
  original_caption?: string | null;
  keywords_json?: string | null;
  youtube_category?: string | null;
  youtube_category_id?: string | null;
  ai_model: string;
  generation_status: 'PENDING' | 'COMPLETED' | 'VALIDATION_FAILED' | 'FAILED';
  originality_status?: 'PENDING' | 'PASSED' | 'FAILED' | null;
  originality_reason?: string | null;
  similarity_score?: number | null;
  created_at: string;
  updated_at: string;
}

export interface DailyPublishingQuota {
  ist_date: string;
  successful_uploads_count: number;
  max_limit: number;
  updated_at: string;
}

export interface DriveUploadRecord {
  id: string;
  drive_file_id: string;
  youtube_video_id: string;
  youtube_video_url: string;
  privacy_status: 'private' | 'unlisted' | 'public';
  ist_date: string;
  slot_time_ist?: string | null;
  published_at: string;
  receipt_signature?: string | null;
}

// ============================================================================
// Apify Multi-Account & Master Reel Architecture Types (Phase 14)
// ============================================================================

export type ApifyConnectionStatus =
  | 'CONNECTED'
  | 'INVALID'
  | 'DISCONNECTED'
  | 'RATE_LIMITED'
  | 'ERROR';

export interface ApifyAccount {
  id: string;
  account_name: string;
  user_id?: string | null;
  username?: string | null;
  encrypted_api_token: string;
  plan_type: string;
  monthly_budget_usd: number;
  current_month_usage_usd: number;
  is_default: boolean;
  is_active: boolean;
  connection_status: ApifyConnectionStatus;
  last_validated_at?: string | null;
  last_successful_run_at?: string | null;
  last_error?: string | null;
  actor_permissions_json?: string;
  created_at: string;
  updated_at: string;
}

export interface ApifyAccountPublicDto {
  id: string;
  account_name: string;
  user_id?: string | null;
  username?: string | null;
  token_preview: string; // e.g. apify_api_••••abcd
  plan_type: string;
  monthly_budget_usd: number;
  current_month_usage_usd: number;
  is_default: boolean;
  is_active: boolean;
  connection_status: ApifyConnectionStatus;
  last_validated_at?: string | null;
  last_successful_run_at?: string | null;
  last_error?: string | null;
  created_at: string;
  updated_at: string;
}

export interface InstagramSource {
  id: string;
  profile_url: string;
  username: string;
  display_name?: string | null;
  avatar_url?: string | null;
  assigned_apify_account_id?: string | null;
  scraper_actor_id: string;
  scraper_task_id?: string | null;
  monitoring_frequency_hours: number;
  max_batch_size: number;
  is_monitoring_enabled: boolean;
  is_backfill_enabled: boolean;
  total_reels_discovered: number;
  last_monitored_at?: string | null;
  last_error?: string | null;
  monitored_profile_id?: string | null;
  account_privacy?: AccountPrivacyStatus;
  provider_access_status?: ProviderAccessStatus;
  privacy_source?: string | null;
  last_attempted_at?: string | null;
  last_successful_at?: string | null;
  consecutive_failures?: number;
  next_retry_at?: string | null;
  created_at: string;
  updated_at: string;
}

export type ReelDiscoveryWorkflow =
  | 'NEW_REEL_MONITOR'
  | 'HISTORICAL_BACKFILL'
  | 'MANUAL_SUBMISSION';

export type ReelAcquisitionStatus =
  | 'PENDING'
  | 'STREAMING'
  | 'ARCHIVED'
  | 'URL_EXPIRED'
  | 'FAILED'
  | 'SKIPPED';

export type MasterReelPublishingStatus =
  | 'PENDING'
  | 'QUEUED'
  | 'PROCESSING'
  | 'PUBLISHED'
  | 'FAILED'
  | 'BLOCKED';

export interface MasterReel {
  id: string;
  shortcode: string;
  media_id?: string | null;
  source_id?: string | null;
  source_username: string;
  canonical_url: string;
  video_url?: string | null;
  thumbnail_url?: string | null;
  caption?: string | null;
  duration_seconds?: number | null;
  original_published_at?: string | null;
  views_count?: number;
  likes_count?: number;
  comments_count?: number;
  discovery_workflow: ReelDiscoveryWorkflow;
  apify_account_id?: string | null;
  apify_run_id?: string | null;
  apify_dataset_id?: string | null;
  acquisition_status: ReelAcquisitionStatus;
  drive_file_id?: string | null;
  drive_file_url?: string | null;
  drive_folder_id?: string | null;
  drive_md5_checksum?: string | null;
  publishing_status: MasterReelPublishingStatus;
  youtube_video_id?: string | null;
  youtube_video_url?: string | null;
  youtube_privacy_status?: string;
  rights_confirmed: boolean;
  rights_status?: PerReelRightsStatus | null;
  rights_decided_at?: string | null;
  rights_operator_identity?: string | null;
  rights_evidence?: string | null;
  retry_count: number;
  max_retries: number;
  lease_token?: string | null;
  lease_expires_at?: number | null;
  last_error?: string | null;
  archived_at?: string | null;
  published_at?: string | null;
  ai_youtube_title?: string | null;
  ai_youtube_description?: string | null;
  ai_hashtags_json?: string | null;
  ai_keywords_json?: string | null;
  ai_youtube_category?: string | null;
  ai_model?: string | null;
  ai_generated_at?: string | null;
  ai_generation_status?: string | null;
  ai_originality_status?: string | null;
  publishing_mode?: 'SCHEDULED' | 'MANUAL_IMMEDIATE' | null;
  created_at: string;
  updated_at: string;
}

export interface HistoricalBackfillCursor {
  source_id: string;
  cursor_position?: string | null;
  last_scraped_timestamp?: string | null;
  oldest_timestamp_reached?: string | null;
  status: 'IDLE' | 'RUNNING' | 'PAUSED' | 'COMPLETED' | 'FAILED';
  batch_size: number;
  total_discovered_count: number;
  total_archived_count: number;
  current_batch_count: number;
  max_cost_limit_usd: number;
  accumulated_cost_usd: number;
  last_error?: string | null;
  last_run_at?: string | null;
  active_run_id?: string | null;
  started_at?: string | null;
  stale_recovered?: boolean;
  created_at: string;
  updated_at: string;
}

export interface ApifyWebhookEvent {
  id: string;
  event_id?: string | null;
  apify_account_id?: string | null;
  event_type: string;
  run_id?: string | null;
  actor_id?: string | null;
  dataset_id?: string | null;
  payload_json?: string | null;
  processing_status: 'PENDING' | 'PROCESSED' | 'FAILED' | 'IGNORED';
  reels_discovered_count: number;
  error_details?: string | null;
  received_at: string;
  processed_at?: string | null;
}

export interface ApifyUsageRecord {
  id: string;
  apify_account_id: string;
  run_id: string;
  actor_id: string;
  workflow_type: 'NEW_REEL_MONITOR' | 'HISTORICAL_BACKFILL' | 'EXPIRED_URL_RECOVERY' | 'TEST';
  charge_usd: number;
  dataset_items_count: number;
  duration_seconds?: number | null;
  recorded_at: string;
}

export type OldVideosPublishingStrategy =
  | 'OLDEST_FIRST'
  | 'NEWEST_FIRST'
  | 'MIXED_RATIO';

export interface OldVideosPublishingSettings {
  id: string;
  is_historical_publishing_enabled: boolean;
  is_historical_archiving_enabled: boolean;
  publishing_strategy: OldVideosPublishingStrategy;
  max_historical_per_day: number;
  date_range_start?: string | null;
  date_range_end?: string | null;
  mix_ratio_historical: number;
  mix_ratio_new: number;
  scheduled_activation_time?: string | null;
  created_at: string;
  updated_at: string;
}

export interface OldVideosDashboardSummary {
  discoveredCount: number;
  archivePendingCount: number;
  archivedCount: number;
  readyToPublishCount: number;
  publishingCount: number;
  publishedCount: number;
  failedCount: number;
  blockedCount: number;
  remainingBacklogCount: number;
  settings: OldVideosPublishingSettings;
}

export interface PublishingScheduleSettings {
  id: string;
  is_enabled: boolean;
  daily_target: number;
  timezone: string;
  slots: string[];
  min_interval_hours: number;
  weekly_target: number;
  apply_to_historical: boolean;
  apply_to_new: boolean;
  created_at: string;
  updated_at: string;
}

export type UploadRegistryPublishingStatus =
  | 'PENDING'
  | 'PROCESSING'
  | 'PUBLISHED'
  | 'FAILED'
  | 'RECONCILIATION_REQUIRED'
  | 'DUPLICATE_ALREADY_PUBLISHED'
  | 'EXISTING_JOB_IN_PROGRESS'
  | 'BLOCKED';

export type UploadRegistryAcquisitionSource =
  | 'APIFY_MONITOR'
  | 'HISTORICAL_BACKFILL'
  | 'MANUAL_SUBMISSION'
  | 'MANUAL_URL'
  | 'DRIVE_RESERVE'
  | 'RETRY'
  | 'SYNC_POLLING'
  | 'LEGACY_UPLOAD_JOB';

export interface UploadRegistryRecord {
  id: string;
  shortcode: string;
  instagram_media_id?: string | null;
  reel_id: string;
  content_fingerprint?: string | null;
  drive_file_id?: string | null;
  drive_md5_checksum?: string | null;
  youtube_video_id?: string | null;
  youtube_video_url?: string | null;
  acquisition_source: UploadRegistryAcquisitionSource;
  publishing_status: UploadRegistryPublishingStatus;
  target_youtube_channel?: string | null;
  job_id?: string | null;
  upload_timestamp?: string | null;
  created_at: string;
  updated_at: string;
}

export type UnifiedIngestionSourceType =
  | 'DRIVE_FIFO'
  | 'DIRECT_REEL_URL'
  | 'PROFILE_MONITOR';

export type MediaAcquisitionProviderChoice =
  | 'AUTO'
  | 'CREATOR_AUTHORIZED_URL'
  | 'USER_DIRECT_STREAM'
  | 'GOOGLE_DRIVE_SOURCE'
  | 'PUBLIC_IG_NATIVE'
  | 'APIFY_FALLBACK'
  | 'EXTERNAL_CLOUD_RESOLVER'
  | 'RECLIP_YT_DLP'
  | 'META_GRAPH_API'
  | 'INSTAGRAM_BUSINESS_DISCOVERY';

export type UnifiedAcquisitionStage =
  | 'URL_ACCEPTED'
  | 'METADATA_EXTRACTED'
  | 'MEDIA_RETRIEVED'
  | 'VIDEO_ARCHIVED'
  | 'READY_FOR_PUBLISHING'
  | 'PUBLISHED'
  | 'BLOCKED_OR_WAITING'
  | 'FAILED'
  | 'SKIPPED'
  | 'AMBIGUOUS';

export type UnifiedProcessingStatus =
  | 'PENDING'
  | 'QUEUED'
  | 'RESOLVING'
  | 'ARCHIVED_DRIVE'
  | 'PUBLISHING'
  | 'PUBLISHED'
  | 'WAITING_MEDIA'
  | 'DUPLICATE_BLOCKED'
  | 'FAILED'
  | 'SKIPPED'
  | 'AMBIGUOUS';

export interface UnifiedIngestionJob {
  id: string;
  sourceType: UnifiedIngestionSourceType;
  sourceIdentifier: string;
  contentIdentifier: string;
  submittedAt: string;
  updatedAt: string;
  acquisitionStatus: string;
  stage: UnifiedAcquisitionStage;
  rightsConfirmed: boolean;
  rightsProvenance: string;
  duplicateFingerprint: string;
  processingStatus: UnifiedProcessingStatus;
  resolvedProvider?: string | null;
  failureReason: string | null;
  retryCount: number;
  maxRetries: number;
  driveFileId?: string | null;
  driveFileUrl?: string | null;
  youtubeVideoId?: string | null;
  youtubeVideoUrl?: string | null;
  canonicalUrl?: string | null;
  titleOrCaption?: string | null;
  originalCaption?: string | null;
  aiYoutubeTitle?: string | null;
  aiYoutubeDescription?: string | null;
  aiHashtags?: string[];
  aiKeywords?: string[];
  aiYoutubeCategory?: string | null;
  aiModel?: string | null;
  aiGeneratedAt?: string | null;
  aiGenerationStatus?: string | null;
  aiOriginalityStatus?: string | null;
  aiOriginalityReason?: string | null;
  publishingMode?: 'SCHEDULED' | 'MANUAL_IMMEDIATE' | null;
  rightsConfirmedExplicit?: boolean;
  rightsStatus?: PerReelRightsStatus;
  rightsDecidedAt?: string | null;
  rightsOperatorIdentity?: string | null;
  rightsEvidence?: string | null;
  publishingEligible?: boolean;
  publishingBlockers?: string[];
  retryAfterSeconds?: number | null;
  nextRetryAt?: string | null;
  fallbackTriggered?: boolean;
  primaryFailureStatus?: string | null;
  apifyRunId?: string | null;
  fallbackCostUsd?: number | null;
  isCatalogBacklog?: boolean;
  sourceAuthorized?: boolean;
}

export interface UnifiedIngestionDuplicateEvent {
  fingerprint: string;
  contentIdentifier: string;
  sourceType: UnifiedIngestionSourceType;
  reason: string;
  timestamp: string;
}

export interface UnifiedIngestionOverview {
  generatedAt: string;
  sources: {
    driveFifo: {
      enabled: boolean;
      connected: boolean;
      folderId: string;
      folderName: string;
      total: number;
      pending: number;
      processing: number;
      published: number;
      failed: number;
      skipped: number;
      lastSyncedAt: string | null;
    };
    directUrl: {
      total: number;
      acceptedOrResolving: number;
      archivedInDrive: number;
      readyForPublishing: number;
      waitingMedia: number;
      published: number;
      failed: number;
      ambiguous: number;
    };
    profileMonitoring: {
      totalProfiles: number;
      activeProfiles: number;
      pausedProfiles: number;
      restrictedOrErrorProfiles: number;
      configuredSources: number;
      enabledSources: number;
      pausedSources: number;
      totalReelsDiscovered: number;
      apifyConnected: boolean;
      profiles?: Array<{
        id: string;
        username: string;
        status: ProfileMonitoringStatus;
        accountPrivacy: AccountPrivacyStatus;
        providerAccessStatus: ProviderAccessStatus;
        privacySource?: string | null;
        currentProvider?: string | null;
        lastProviderError?: string | null;
        lastAttemptedCheckAt?: string | null;
        lastSuccessfulCheckAt?: string | null;
        nextRetryAt?: string | null;
        consecutiveFailures?: number;
        linkedInstagramSourceId?: string | null;
        reelsDetectedCount: number;
      }>;
    };
  };
  stages: {
    urlAccepted: number;
    metadataExtracted: number;
    mediaRetrieved: number;
    videoArchived: number;
    readyForPublishing: number;
    published: number;
    waitingMedia: number;
    duplicateBlocked: number;
    failed: number;
    retrying: number;
    skipped: number;
    ambiguous: number;
  };
  duplicates: {
    totalDetected: number;
    recentEvents: UnifiedIngestionDuplicateEvent[];
  };
  failuresAndRetries: {
    failedCount: number;
    retryingCount: number;
    awaitingMediaCount: number;
    ambiguousCount: number;
  };
  rights: {
    standingActive: boolean;
    policyVersion: string | null;
    declaredAt: string | null;
    confirmedJobsCount: number;
    unconfirmedJobsCount: number;
    pendingReviewCount?: number;
    rejectedRightsCount?: number;
    legacyUnconfirmedJobsCount?: number;
    waitingAuthorizationJobsCount?: number;
    sourceAuthorizedBacklogCount?: number;
  };
  apifyBudget: {
    hardMonthlyCeilingUsd: number;
    monthlySpentUsd: number;
    monthlyRemainingUsd: number;
    percentageUsed: number;
    budgetExhausted: boolean;
    activeAccountsCount: number;
    totalUsageRecordsThisMonth: number;
  };
  publishingSchedule?: {
    isEnabled: boolean;
    dailyTarget: number;
    slots: string[];
    timezone: string;
  };
  manualPublishing?: {
    isEnabled: boolean;
    updatedAt: string | null;
  };
  jobs: UnifiedIngestionJob[];
}




