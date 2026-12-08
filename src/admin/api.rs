use std::collections::HashMap;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SpectraAppSummary {
    pub id: String,
    pub name: String,
    pub domains: Vec<String>,
    pub upstream: String,
}

fn default_service_name() -> String {
    "spectragql".to_string()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminStatusResponse {
    #[serde(default = "default_service_name")]
    pub service: String,
    pub version: String,
    #[serde(default)]
    pub capabilities: Vec<String>,
    pub uptime_seconds: u64,
    pub sync_enabled: bool,
    pub sync_dispatch_policy: String,
    pub sync_timeout_ms: u64,
    pub async_routes_count: usize,
    pub mode_a_enabled: bool,
    pub mode_a_dispatch_policy: String,
    pub mode_a_timeout_ms: u64,
    pub mode_b_routes_count: usize,
    pub broker_method: String,
    pub broker_addr: String,
    pub broker_status: String,
    #[serde(default)]
    pub apps: Vec<SpectraAppSummary>,
    #[serde(default)]
    pub auth_required: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminRouteEntry {
    pub name: String,
    pub operation: String,
    pub mode: String,
    pub upstream: String,
    pub upstream_addr: String,
    pub receipt_status: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub dispatch_policy: String,
    #[serde(default)]
    pub is_policy_override: bool,
    #[serde(default)]
    pub interceptors: Vec<String>,
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminNamedUpstream {
    pub name: String,
    pub addr: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminRoutesResponse {
    pub default_upstream: String,
    pub default_upstream_addr: String,
    pub named_upstreams: Vec<AdminNamedUpstream>,
    pub routes: Vec<AdminRouteEntry>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminMutationCoverageEntry {
    pub field_name: String,
    pub classification: String, // "AsyncReceipt", "TargetedService", "DefaultUpstream"
    pub target_upstream: Option<String>,
    pub mode: Option<String>, // "Async", "Sync"
    pub receipt_status: Option<String>,
    #[serde(default)]
    pub route_name: Option<String>,
    #[serde(default)]
    pub dispatch_policy: Option<String>,
    #[serde(default)]
    pub is_policy_override: Option<bool>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminSchemaCoverageResponse {
    pub total_mutations: usize,
    pub async_count: usize,
    pub targeted_count: usize,
    pub default_fallback_count: usize,
    pub strangled_count: usize,
    pub mode_b_count: usize,
    pub monolith_fallback_count: usize,
    pub drift_count: usize,
    pub coverage_percent: f64,
    pub mutations: Vec<AdminMutationCoverageEntry>,
    pub drifted_routes: Vec<String>,
    pub last_refreshed_utc: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminSubscriptionsResponse {
    pub enabled: bool,
    pub active_connections: usize,
    pub topic_prefix: String,
    pub active_topics_count: usize,
    pub active_topics: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminIdempotencyResponse {
    pub backend: String,
    pub ttl_secs: u64,
    pub max_capacity: usize,
    pub active_records: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminConfigResponse {
    pub backend: String,
    pub descriptor: String,
    pub version: u64,
    pub updated_at_epoch_ms: u64,
    pub hash: String,
    pub content: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminConfigValidateRequest {
    pub content: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminConfigSummary {
    pub apps_count: usize,
    pub routes_count: usize,
    pub named_upstreams_count: usize,
    pub interceptors_count: usize,
    pub broker_method: String,
    pub broker_addr: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminConfigValidateResponse {
    pub valid: bool,
    #[serde(default)]
    pub errors: Vec<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
    pub summary: Option<AdminConfigSummary>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminConfigUpdateRequest {
    pub content: String,
    #[serde(default = "default_true")]
    pub reload: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminConfigUpdateResponse {
    pub success: bool,
    pub version: u64,
    pub hash: String,
    pub updated_at_epoch_ms: u64,
    pub reloaded: bool,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminConfigReloadResponse {
    pub success: bool,
    pub version: u64,
    pub hash: String,
    pub updated_at_epoch_ms: u64,
    pub reloaded: bool,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminDnsUpstreamEntry {
    pub name: String,
    pub target: String,
    pub current_addr: String,
    pub previous_addr: Option<String>,
    pub changed: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub backends: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub algorithm: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminDnsRescanResponse {
    pub status: String,
    pub total_upstreams: usize,
    pub changed_count: usize,
    pub duration_ms: f64,
    pub upstreams: Vec<AdminDnsUpstreamEntry>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminDnsStatusResponse {
    pub enabled: bool,
    pub interval_secs: u64,
    pub total_upstreams: usize,
    pub upstreams: Vec<AdminDnsUpstreamEntry>,
}

pub use crate::admin::eventsink::{ConsumerMetrics, EventSinkResponse, StreamMetrics};
pub use crate::admin::traffic::{TrafficRecord, TrafficResponse, TrafficStats};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminServiceTokenSummary {
    pub id: String,
    pub name: String,
    pub masked_secret: String,
    #[serde(default)]
    pub app_id: Option<String>,
    #[serde(default)]
    pub allowed_upstreams: Vec<String>,
    pub allowed_operations: Vec<String>,
    pub revoked: bool,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminCreateServiceTokenRequest {
    pub name: String,
    #[serde(default)]
    pub app_id: Option<String>,
    #[serde(default)]
    pub allowed_upstreams: Vec<String>,
    #[serde(default)]
    pub allowed_operations: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminCreateServiceTokenResponse {
    pub token: AdminServiceTokenSummary,
    pub secret: String,
    #[serde(default)]
    pub persisted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_version: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminRevokeTokenResponse {
    pub success: bool,
    pub id: String,
    pub revoked: bool,
    #[serde(default)]
    pub persisted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_version: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminRbacInterceptorSummary {
    pub name: String,
    pub mutations_default: String,
    pub queries_default: String,
    pub provider_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jwks_url: Option<String>,
    pub unauthenticated_ops: Vec<String>,
    pub roles: HashMap<String, Vec<String>>,
    pub subject_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_path: Option<String>,
    pub roles_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions_path: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminUpstreamAccessSummary {
    pub policy: String,
    pub require_auth: bool,
    pub allowed_roles: Vec<String>,
    pub allowed_cidrs: Vec<String>,
    pub attestation: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminUpstreamPoolSecuritySummary {
    pub name: String,
    pub algorithm: String,
    pub targets: Vec<String>,
    pub backends: Vec<String>,
    pub shards: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<AdminUpstreamAccessSummary>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminSecuritySummaryResponse {
    pub global_interceptors: Vec<String>,
    pub rbac_interceptors: Vec<AdminRbacInterceptorSummary>,
    pub upstream_pools: Vec<AdminUpstreamPoolSecuritySummary>,
    pub active_service_tokens_count: usize,
    pub total_service_tokens_count: usize,
    pub config_store_backend: String,
    pub admin_auth_required: bool,
}

fn default_timezone() -> String {
    "UTC".to_string()
}

fn default_post_method() -> String {
    "POST".to_string()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminScheduleSummary {
    pub name: String,
    pub schedule: String,
    pub timezone: String,
    pub target_url: String,
    pub method: String,
    pub next_run: Option<String>,
    pub last_status: Option<String>,
    pub success_count: u64,
    pub error_count: u64,
    pub disabled: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminScheduleCreateRequest {
    pub name: String,
    pub schedule: String,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    pub target_url: Option<String>,
    #[serde(default = "default_post_method")]
    pub method: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    pub body: Option<String>,
    #[serde(default)]
    pub disabled: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminScheduleRunResponse {
    pub success: bool,
    pub job_name: String,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminSchedulerStatusResponse {
    pub enabled: bool,
    pub url: String,
    pub available: bool,
    pub target_gateway_url: String,
    pub total_jobs: usize,
}


