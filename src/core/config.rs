use std::collections::HashMap;
use std::env;
use std::net::SocketAddr;

use config::{Config, ConfigError, Environment, File};
use serde::{Deserialize, Serialize};

pub use super::types::{ExecutionStrategy, ModeADispatchPolicy, OperationMode};

fn default_true() -> bool {
    true
}

fn default_timeout_ms() -> u64 {
    3000
}

fn default_receipt_status() -> String {
    "ACCEPTED".to_string()
}

fn default_upstream_name() -> String {
    "default".to_string()
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SpectraModeAConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub dispatch_policy: ModeADispatchPolicy,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

impl Default for SpectraModeAConfig {
    fn default() -> Self {
        SpectraModeAConfig {
            enabled: true,
            dispatch_policy: ModeADispatchPolicy::default(),
            timeout_ms: default_timeout_ms(),
        }
    }
}

pub type SpectraSyncConfig = SpectraModeAConfig;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SpectraRouteConfig {
    pub operation: String,
    #[serde(default, alias = "strategy", alias = "execution", alias = "execution_strategy")]
    pub mode: ExecutionStrategy,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub upstream: Option<String>,
    #[serde(default = "default_receipt_status")]
    pub receipt_status: String,
    #[serde(default)]
    pub interceptors: Vec<String>,
    #[serde(default)]
    pub dispatch_policy: Option<ModeADispatchPolicy>,
}

impl SpectraRouteConfig {
    pub fn strategy(&self) -> ExecutionStrategy {
        self.mode
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum InterceptorStage {
    Request,
    Response,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum InterceptorType {
    Cel,
    Wasm,
    Native,
    Rbac,
    Auth,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct InterceptorConfig {
    #[serde(rename = "type")]
    pub interceptor_type: InterceptorType,
    pub stage: InterceptorStage,
    // CEL configuration
    #[serde(alias = "expr")]
    pub expression: Option<String>,
    pub status_code: Option<u16>,
    pub code: Option<String>,
    pub message: Option<String>,
    pub action: Option<String>,
    pub tag: Option<String>,
    // WASM configuration
    #[serde(alias = "module")]
    pub path: Option<String>,
    pub timeout_ms: Option<u64>,
    pub fail_mode: Option<crate::interceptors::FailMode>,
    #[serde(alias = "circuit_breaker_failures")]
    pub failure_threshold: Option<u32>,
    pub cooloff_duration_secs: Option<u64>,
    pub circuit_breaker_reset_ms: Option<u64>,
    // Native configuration
    pub kind: Option<String>,
    pub token: Option<String>,
    // RBAC / Auth configuration
    pub provider: Option<String>,
    pub jwks_url: Option<String>,
    pub secret: Option<String>,
    pub mutations_default: Option<String>,
    pub queries_default: Option<String>,
    pub unauthenticated_ops: Option<Vec<String>>,
    pub roles: Option<HashMap<String, Vec<String>>>,
    pub subject_path: Option<String>,
    pub tenant_path: Option<String>,
    pub roles_path: Option<String>,
    pub permissions_path: Option<String>,
    /// Expected JWT `iss` (issuer) claim; when set, tokens with missing/mismatched `iss` are rejected.
    pub issuer: Option<String>,
    /// Expected JWT `aud` (audience) claim; when set, tokens with missing/mismatched `aud` are rejected.
    pub audience: Option<String>,
    /// When true, verifies that JWT `app_id` (if present) matches the resolved `x-spectra-app`.
    pub enforce_app_id: Option<bool>,
}

fn default_epoch_tick_interval_ms() -> u64 {
    1
}

fn default_wasm_timeout_ms() -> u64 {
    25
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SpectraWasmConfig {
    #[serde(default = "default_true")]
    pub strict_aot: bool,
    #[serde(default)]
    pub allow_jit: bool,
    #[serde(default = "default_epoch_tick_interval_ms")]
    pub epoch_tick_interval_ms: u64,
    #[serde(default = "default_wasm_timeout_ms")]
    pub default_timeout_ms: u64,
}

impl Default for SpectraWasmConfig {
    fn default() -> Self {
        SpectraWasmConfig {
            strict_aot: true,
            allow_jit: false,
            epoch_tick_interval_ms: default_epoch_tick_interval_ms(),
            default_timeout_ms: default_wasm_timeout_ms(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum LoadBalancingAlgorithm {
    #[default]
    RoundRobin,
    Consistent,
    ShardedConsistent,
    Random,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HashKeySource {
    Header(String),
    ClientIp,
    OperationName,
    AppId,
}

impl<'de> Deserialize<'de> for HashKeySource {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        let trimmed = s.trim();
        if trimmed.eq_ignore_ascii_case("client_ip") {
            Ok(HashKeySource::ClientIp)
        } else if trimmed.eq_ignore_ascii_case("operation_name") || trimmed.eq_ignore_ascii_case("op_name") {
            Ok(HashKeySource::OperationName)
        } else if trimmed.eq_ignore_ascii_case("app_id") || trimmed.eq_ignore_ascii_case("tenant_id") {
            Ok(HashKeySource::AppId)
        } else if let Some(header_name) = trimmed.strip_prefix("header:") {
            Ok(HashKeySource::Header(header_name.to_lowercase()))
        } else {
            Ok(HashKeySource::Header(trimmed.to_lowercase()))
        }
    }
}

impl Serialize for HashKeySource {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            HashKeySource::Header(h) => serializer.serialize_str(&format!("header:{}", h)),
            HashKeySource::ClientIp => serializer.serialize_str("client_ip"),
            HashKeySource::OperationName => serializer.serialize_str("operation_name"),
            HashKeySource::AppId => serializer.serialize_str("app_id"),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum UpstreamAccessPolicy {
    #[default]
    PassAll,
    AuditOnly,
    AllowAuthenticated,
    DenyUnlisted,
    DenyAll,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Default)]
pub struct UpstreamAccessConfig {
    #[serde(default)]
    pub policy: UpstreamAccessPolicy,
    #[serde(default)]
    pub require_auth: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_roles: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_cidrs: Vec<String>,
    #[serde(default)]
    pub attestation: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SpectraUpstreamConfig {
    #[serde(default = "default_upstream_name")]
    pub name: String,
    pub description: Option<String>,
    #[serde(default)]
    pub addr: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub addrs: Vec<String>,
    #[serde(default)]
    pub algorithm: LoadBalancingAlgorithm,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash_key: Option<HashKeySource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica_spread: Option<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shards: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<UpstreamAccessConfig>,
}

impl SpectraUpstreamConfig {
    pub fn all_target_addresses(&self) -> Vec<String> {
        if !self.addrs.is_empty() {
            self.addrs.clone()
        } else if !self.addr.is_empty() {
            vec![self.addr.clone()]
        } else {
            vec![]
        }
    }

    /// Returns true if this upstream has at least one target address or shard configured.
    pub fn is_configured(&self) -> bool {
        !self.all_target_addresses().is_empty() || !self.shards.is_empty()
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum IdempotencyBackendType {
    #[default]
    Memory,
    Redis,
}

fn default_idempotency_ttl_secs() -> u64 {
    300
}

fn default_max_capacity() -> usize {
    10_000
}

fn default_sub_prefix() -> String {
    "spectra".to_string()
}

fn default_keepalive_secs() -> u64 {
    25
}

fn default_client_buffer_capacity() -> usize {
    256
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SpectraSubscriptionsConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_sub_prefix")]
    pub topic_prefix: String,
    #[serde(default = "default_keepalive_secs")]
    pub keepalive_secs: u64,
    #[serde(default = "default_client_buffer_capacity")]
    pub client_buffer_capacity: usize,
    /// When true, WebSocket upgrades require a valid `Authorization: Bearer <token>` header.
    #[serde(default)]
    pub require_auth: bool,
}

impl Default for SpectraSubscriptionsConfig {
    fn default() -> Self {
        SpectraSubscriptionsConfig {
            enabled: true,
            topic_prefix: default_sub_prefix(),
            keepalive_secs: default_keepalive_secs(),
            client_buffer_capacity: default_client_buffer_capacity(),
            require_auth: false,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SpectraIdempotencyConfig {
    #[serde(default)]
    pub backend: IdempotencyBackendType,
    pub addr: Option<String>,
    #[serde(default = "default_idempotency_ttl_secs")]
    pub ttl_secs: u64,
    #[serde(default = "default_max_capacity")]
    pub max_capacity: usize,
}

impl Default for SpectraIdempotencyConfig {
    fn default() -> Self {
        SpectraIdempotencyConfig {
            backend: IdempotencyBackendType::Memory,
            addr: None,
            ttl_secs: default_idempotency_ttl_secs(),
            max_capacity: default_max_capacity(),
        }
    }
}

fn default_error_max_body_bytes() -> usize {
    4096
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ErrorCaptureConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_error_max_body_bytes")]
    pub max_body_bytes: usize,
}

impl Default for ErrorCaptureConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_body_bytes: default_error_max_body_bytes(),
        }
    }
}

fn default_pg_corr_channel_capacity() -> usize {
    1024
}

fn default_pg_corr_timeout_ms() -> u64 {
    1500
}

fn default_pg_corr_min_int_value() -> i64 {
    1000
}

/// Optional configuration for Tier 1 Zero-Touch Causal Fingerprinting to SpectraPG.
///
/// All credentials (`admin_token`) are redacted in `Debug` output.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct PgCorrelationConfig {
    /// Base origin + port of SpectraPG Admin API (e.g. `http://127.0.0.1:6433`).
    #[serde(default)]
    pub admin_url: Option<String>,
    /// Optional Bearer token (`SPECTRA_PG_ADMIN_TOKEN`) for authenticated SpectraPG Admin APIs.
    #[serde(default)]
    pub admin_token: Option<String>,
    /// Target database name in SpectraPG (explicit database routing; no implicit default in SpectraPG).
    #[serde(default)]
    pub database: Option<String>,
    /// Optional per-app database overrides (`app_id -> spectrapg_database`).
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub app_databases: HashMap<String, String>,
    /// Bounded non-blocking mpsc channel capacity (default 1024).
    #[serde(default = "default_pg_corr_channel_capacity")]
    pub channel_capacity: usize,
    /// HTTP request timeout in milliseconds for background POSTs (default 1500).
    #[serde(default = "default_pg_corr_timeout_ms")]
    pub timeout_ms: u64,
    /// Minimum absolute integer value treated as a high-entropy scalar ID (default 1000).
    #[serde(default = "default_pg_corr_min_int_value")]
    pub min_int_value: i64,
}

impl Default for PgCorrelationConfig {
    fn default() -> Self {
        Self {
            admin_url: None,
            admin_token: None,
            database: None,
            app_databases: HashMap::new(),
            channel_capacity: default_pg_corr_channel_capacity(),
            timeout_ms: default_pg_corr_timeout_ms(),
            min_int_value: default_pg_corr_min_int_value(),
        }
    }
}

impl PgCorrelationConfig {
    pub fn is_enabled(&self) -> bool {
        self.admin_url
            .as_deref()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
    }

    pub fn resolve_database<'a>(&'a self, app_id: &str) -> Option<&'a str> {
        if !app_id.is_empty() {
            if let Some(db) = self.app_databases.get(app_id) {
                let trimmed = db.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed);
                }
            }
        }
        self.database
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }
}

impl std::fmt::Debug for PgCorrelationConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgCorrelationConfig")
            .field("admin_url", &self.admin_url)
            .field(
                "admin_token",
                &self
                    .admin_token
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .map(|_| "[REDACTED]"),
            )
            .field("database", &self.database)
            .field("app_databases", &self.app_databases)
            .field("channel_capacity", &self.channel_capacity)
            .field("timeout_ms", &self.timeout_ms)
            .field("min_int_value", &self.min_int_value)
            .finish()
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Default)]
pub struct SpectraTelemetryConfig {
    #[serde(default)]
    pub error_capture: ErrorCaptureConfig,
    #[serde(default)]
    pub pg_correlation: PgCorrelationConfig,
}

fn default_dns_interval_secs() -> u64 {
    15
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SpectraDnsConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_dns_interval_secs")]
    pub interval_secs: u64,
}

impl Default for SpectraDnsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_secs: default_dns_interval_secs(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SpectraDispatchConfig {
    pub name: String,
    pub description: Option<String>,
    pub method: String,
    pub addr: String,
    #[serde(default)]
    pub reconnect_profile: Option<String>,
    #[serde(default)]
    pub reconnect_initial_ms: Option<u64>,
    #[serde(default)]
    pub reconnect_max_ms: Option<u64>,
}

impl SpectraDispatchConfig {
    pub fn is_interactive() -> bool {
        #[cfg(unix)]
        {
            unsafe {
                libc::isatty(libc::STDIN_FILENO) != 0 || libc::isatty(libc::STDOUT_FILENO) != 0
            }
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    pub fn initial_reconnect_ms(&self) -> u64 {
        if let Some(ms) = self.reconnect_initial_ms {
            return ms;
        }
        match self.reconnect_profile.as_deref() {
            Some("dev") | Some("development") => 250,
            Some("prod") | Some("production") => 10,
            _ => {
                if Self::is_interactive() {
                    250
                } else {
                    10
                }
            }
        }
    }

    pub fn max_reconnect_ms(&self) -> u64 {
        if let Some(ms) = self.reconnect_max_ms {
            return ms;
        }
        match self.reconnect_profile.as_deref() {
            Some("dev") | Some("development") => 5000,
            Some("prod") | Some("production") => 2000,
            _ => {
                if Self::is_interactive() {
                    5000
                } else {
                    2000
                }
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SpectraGqlConfig {
    pub paths: String,
    pub ops_to_dispatch: String,
    pub upstream: Option<SpectraUpstreamConfig>,
    pub dispatch: Option<SpectraDispatchConfig>,
    #[serde(default, alias = "sync", alias = "synchronous", alias = "sync_execution")]
    pub mode_a: SpectraModeAConfig,
    #[serde(default)]
    pub routes: HashMap<String, SpectraRouteConfig>,
    #[serde(default)]
    pub interceptors: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[allow(unused)]
pub struct SpectraRestConfig {
    pub paths: String,
    pub upstream: Option<SpectraUpstreamConfig>,
    pub dispatch: Option<SpectraDispatchConfig>,
}

fn default_admin_enabled() -> bool {
    false
}

fn default_admin_bind_addr() -> String {
    "127.0.0.1:8001".to_string()
}

fn default_admin_path_prefix() -> String {
    "/admin".to_string()
}

fn default_allowed_ips() -> Vec<String> {
    vec![
        "127.0.0.1".to_string(),
        "::1".to_string(),
        "10.0.0.0/8".to_string(),
        "172.16.0.0/12".to_string(),
        "192.168.0.0/16".to_string(),
    ]
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SpectraAdminConfig {
    #[serde(default = "default_admin_enabled")]
    pub enabled: bool,
    #[serde(default = "default_admin_bind_addr")]
    pub bind_addr: String,
    #[serde(default = "default_admin_path_prefix")]
    pub path_prefix: String,
    #[serde(default = "default_allowed_ips")]
    pub allowed_ips: Vec<String>,
    #[serde(default = "default_true")]
    pub enable_ui: bool,
    #[serde(default)]
    pub deploy_token: Option<String>,
    /// Optional SpectraConsole sidecar base URL (e.g. `http://127.0.0.1:9090`) to reverse-proxy
    /// `/admin` UI requests to while keeping `/admin/api/*` local to SpectraGQL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub console_upstream: Option<String>,
}

/// Resolved binding mode for the SpectraGQL Admin plane (determined strictly at config time).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdminBindMode {
    Disabled,
    /// Admin shares the primary proxy listener (`admin.bind_addr == bind_addr`).
    Shared(std::net::SocketAddr),
    /// Admin runs on its own dedicated listener (`admin.bind_addr` on a distinct port).
    Dedicated(std::net::SocketAddr),
}

impl SpectraAdminConfig {
    /// Validates `bind_addr` vs `admin.bind_addr` deterministically at config time (never via EADDRINUSE).
    /// - Identical `SocketAddr` -> `AdminBindMode::Shared`
    /// - Same port with conflicting IPs (e.g. `0.0.0.0:8000` vs `127.0.0.1:8000`) -> Fail-fast `Err`
    /// - Distinct port -> `AdminBindMode::Dedicated`
    pub fn resolve_bind_mode(&self, proxy_bind_addr: &str) -> anyhow::Result<AdminBindMode> {
        if !self.enabled {
            return Ok(AdminBindMode::Disabled);
        }
        let proxy_sock: std::net::SocketAddr = proxy_bind_addr
            .parse()
            .map_err(|e| anyhow::anyhow!("Invalid proxy bind_addr '{}': {}", proxy_bind_addr, e))?;
        let admin_sock: std::net::SocketAddr = self
            .bind_addr
            .parse()
            .map_err(|e| anyhow::anyhow!("Invalid admin.bind_addr '{}': {}", self.bind_addr, e))?;

        if proxy_sock == admin_sock {
            Ok(AdminBindMode::Shared(admin_sock))
        } else if proxy_sock.port() == admin_sock.port() {
            anyhow::bail!(
                "Conflicting bind addresses on port {}: proxy bind_addr is '{}' while admin.bind_addr is '{}'. \
                 Use identical addresses for shared-port mode, or a distinct port for dedicated admin binding.",
                proxy_sock.port(),
                proxy_sock,
                admin_sock
            );
        } else {
            Ok(AdminBindMode::Dedicated(admin_sock))
        }
    }
}

impl Default for SpectraAdminConfig {
    fn default() -> Self {
        SpectraAdminConfig {
            enabled: default_admin_enabled(),
            bind_addr: default_admin_bind_addr(),
            path_prefix: default_admin_path_prefix(),
            allowed_ips: default_allowed_ips(),
            enable_ui: true,
            deploy_token: None,
            console_upstream: None,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SpectraAppConfig {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub domains: Vec<String>,
    #[serde(default)]
    pub path_prefixes: Vec<String>,
    #[serde(default)]
    pub upstream: String,
    #[serde(default)]
    pub subject_prefix: Option<String>,
}

impl SpectraAppConfig {
    pub fn effective_subject_prefix(&self) -> String {
        self.subject_prefix
            .clone()
            .unwrap_or_else(|| format!("mutation.{}", self.id))
    }
}

fn default_store_backend() -> String {
    "memory".to_string()
}

fn default_table_name() -> String {
    "spectragql_config".to_string()
}

fn default_config_key() -> String {
    "active".to_string()
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SpectraConfigStoreConfig {
    #[serde(default = "default_store_backend")]
    pub backend: String,
    pub database_url: Option<String>,
    pub redis_url: Option<String>,
    pub file_path: Option<String>,
    #[serde(default = "default_table_name")]
    pub table_name: String,
    #[serde(default = "default_config_key")]
    pub key: String,
}

impl Default for SpectraConfigStoreConfig {
    fn default() -> Self {
        SpectraConfigStoreConfig {
            backend: default_store_backend(),
            database_url: None,
            redis_url: None,
            file_path: None,
            table_name: default_table_name(),
            key: default_config_key(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ServiceTokenConfig {
    pub id: String,
    pub name: String,
    pub token_hash: String,
    #[serde(default)]
    pub app_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_upstreams: Vec<String>,
    #[serde(default)]
    pub allowed_operations: Vec<String>,
    #[serde(default)]
    pub revoked: bool,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct SpectraConfig {
    pub bind_addr: String,
    pub gql: SpectraGqlConfig,
    pub rest: SpectraRestConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream: Option<SpectraUpstreamConfig>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub upstreams: HashMap<String, SpectraUpstreamConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub apps: Vec<SpectraAppConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_app: Option<String>,
    pub dispatch: SpectraDispatchConfig,
    #[serde(default)]
    pub idempotency: SpectraIdempotencyConfig,
    #[serde(default)]
    pub subscriptions: SpectraSubscriptionsConfig,
    #[serde(default)]
    pub admin: SpectraAdminConfig,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub service_tokens: Vec<ServiceTokenConfig>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub interceptors: HashMap<String, InterceptorConfig>,
    #[serde(default)]
    pub wasm: SpectraWasmConfig,
    #[serde(default)]
    pub telemetry: SpectraTelemetryConfig,
    #[serde(default)]
    pub config_store: SpectraConfigStoreConfig,
    #[serde(default)]
    pub dns: SpectraDnsConfig,
}

impl SpectraConfig {
    pub fn base_builder() -> Result<config::ConfigBuilder<config::builder::DefaultState>, ConfigError> {
        Config::builder()
            .set_default("bind_addr", "0.0.0.0:8000")?
            .set_default("dispatch.method", "nats")?
            .set_default("dispatch.addr", "127.0.0.1:4222")?
            .set_default("dispatch.name", "default")?
            .set_default("gql.paths", "/gql,/graphql")?
            .set_default("gql.ops_to_dispatch", "query, mutation, subscription")?
            .set_default("idempotency.backend", "memory")?
            .set_default("idempotency.ttl_secs", 300)?
            .set_default("idempotency.max_capacity", 10000)?
            .set_default("subscriptions.enabled", true)?
            .set_default("subscriptions.topic_prefix", "spectra")?
            .set_default("subscriptions.keepalive_secs", 25)?
            .set_default("subscriptions.client_buffer_capacity", 256)?
            .set_default("admin.enabled", false)?
            .set_default("admin.bind_addr", "127.0.0.1:8001")?
            .set_default("admin.path_prefix", "/admin")?
            .set_default("admin.enable_ui", true)?
            .set_default("wasm.strict_aot", true)?
            .set_default("wasm.allow_jit", false)?
            .set_default("wasm.epoch_tick_interval_ms", 1)?
            .set_default("wasm.default_timeout_ms", 25)?
            .set_default("rest.paths", "/api,/api/{*path}")?
            .set_default("telemetry.error_capture.enabled", true)?
            .set_default("telemetry.error_capture.max_body_bytes", 4096)?
            .set_default("config_store.backend", "memory")?
            .set_default("config_store.table_name", "spectragql_config")?
            .set_default("config_store.key", "active")?
            .set_default("dns.enabled", true)?
            .set_default("dns.interval_secs", 15)
    }

    /// Applies curated canonical single-underscore `SPECTRA_*` environment variable overrides
    /// so multi-word `snake_case` fields (`admin.bind_addr`, `config_store.table_name`, etc.)
    /// never suffer separator ambiguity with `config-rs`.
    fn apply_canonical_env_overrides(
        builder: config::ConfigBuilder<config::builder::DefaultState>,
    ) -> Result<config::ConfigBuilder<config::builder::DefaultState>, ConfigError> {
        Self::apply_canonical_env_overrides_with(builder, |k| env::var(k).ok())
    }

    fn apply_canonical_env_overrides_with<F>(
        mut builder: config::ConfigBuilder<config::builder::DefaultState>,
        get_env: F,
    ) -> Result<config::ConfigBuilder<config::builder::DefaultState>, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let first_non_empty = |keys: &[&str]| -> Option<String> {
            for k in keys {
                if let Some(v) = get_env(k) {
                    let t = v.trim();
                    if !t.is_empty() {
                        return Some(t.to_string());
                    }
                }
            }
            None
        };

        let string_mappings: &[(&str, &[&str])] = &[
            ("bind_addr", &["SPECTRA_BIND_ADDR", "SPECTRAGQL_BIND_ADDR"]),
            ("admin.bind_addr", &["SPECTRA_ADMIN_BIND_ADDR", "SPECTRA_ADMIN__BIND_ADDR", "SPECTRAGQL_ADMIN_BIND_ADDR"]),
            ("admin.path_prefix", &["SPECTRA_ADMIN_PATH_PREFIX", "SPECTRAGQL_ADMIN_PATH_PREFIX"]),
            ("admin.console_upstream", &["SPECTRA_CONSOLE_UPSTREAM", "SPECTRA_ADMIN_CONSOLE_UPSTREAM", "SPECTRAGQL_CONSOLE_UPSTREAM"]),
            ("dispatch.method", &["SPECTRA_DISPATCH_METHOD", "SPECTRAGQL_DISPATCH_METHOD"]),
            ("dispatch.addr", &["SPECTRA_DISPATCH_ADDR", "SPECTRAGQL_DISPATCH_ADDR"]),
            ("upstream.addr", &["SPECTRA_UPSTREAM_ADDR", "SPECTRAGQL_UPSTREAM_ADDR"]),
            ("config_store.backend", &["SPECTRA_CONFIG_STORE_BACKEND", "SPECTRAGQL_CONFIG_STORE_BACKEND"]),
            ("config_store.url", &["SPECTRA_CONFIG_STORE_URL", "SPECTRAGQL_CONFIG_STORE_URL"]),
            ("config_store.path", &["SPECTRA_CONFIG_STORE_PATH", "SPECTRAGQL_CONFIG_STORE_PATH"]),
            ("config_store.table_name", &["SPECTRA_CONFIG_STORE_TABLE_NAME", "SPECTRAGQL_CONFIG_STORE_TABLE_NAME"]),
            ("subscriptions.topic_prefix", &["SPECTRA_SUBSCRIPTIONS_TOPIC_PREFIX", "SPECTRAGQL_SUBSCRIPTIONS_TOPIC_PREFIX"]),
            ("telemetry.pg_correlation.admin_url", &["SPECTRA_PG_ADMIN_URL", "SPECTRAGQL_PG_ADMIN_URL"]),
            ("telemetry.pg_correlation.admin_token", &["SPECTRA_PG_ADMIN_TOKEN", "SPECTRAGQL_PG_ADMIN_TOKEN"]),
            ("telemetry.pg_correlation.database", &["SPECTRA_PG_DATABASE", "SPECTRAGQL_PG_DATABASE"]),
        ];
        for (target, keys) in string_mappings {
            if let Some(val) = first_non_empty(keys) {
                builder = builder.set_override(*target, val)?;
            }
        }

        let bool_mappings: &[(&str, &[&str])] = &[
            ("admin.enabled", &["SPECTRA_ADMIN_ENABLED", "SPECTRAGQL_ADMIN_ENABLED"]),
            ("admin.enable_ui", &["SPECTRA_ADMIN_ENABLE_UI", "SPECTRAGQL_ADMIN_ENABLE_UI"]),
            ("dns.enabled", &["SPECTRA_DNS_ENABLED", "SPECTRAGQL_DNS_ENABLED"]),
            ("subscriptions.enabled", &["SPECTRA_SUBSCRIPTIONS_ENABLED", "SPECTRAGQL_SUBSCRIPTIONS_ENABLED"]),
            ("idempotency.enabled", &["SPECTRA_IDEMPOTENCY_ENABLED", "SPECTRAGQL_IDEMPOTENCY_ENABLED"]),
        ];
        for (target, keys) in bool_mappings {
            if let Some(val) = first_non_empty(keys) {
                if let Ok(b) = val.to_ascii_lowercase().parse::<bool>() {
                    builder = builder.set_override(*target, b)?;
                }
            }
        }

        let u64_mappings: &[(&str, &[&str])] = &[
            ("dns.interval_secs", &["SPECTRA_DNS_INTERVAL_SECS", "SPECTRAGQL_DNS_INTERVAL_SECS"]),
            ("idempotency.ttl_secs", &["SPECTRA_IDEMPOTENCY_TTL_SECS", "SPECTRAGQL_IDEMPOTENCY_TTL_SECS"]),
            ("telemetry.pg_correlation.channel_capacity", &["SPECTRA_PG_CORRELATION_CHANNEL_CAPACITY", "SPECTRAGQL_PG_CORRELATION_CHANNEL_CAPACITY"]),
            ("telemetry.pg_correlation.timeout_ms", &["SPECTRA_PG_CORRELATION_TIMEOUT_MS", "SPECTRAGQL_PG_CORRELATION_TIMEOUT_MS"]),
            ("telemetry.pg_correlation.min_int_value", &["SPECTRA_PG_CORRELATION_MIN_INT_VALUE", "SPECTRAGQL_PG_CORRELATION_MIN_INT_VALUE"]),
        ];
        for (target, keys) in u64_mappings {
            if let Some(val) = first_non_empty(keys) {
                if let Ok(n) = val.parse::<i64>() {
                    builder = builder.set_override(*target, n)?;
                }
            }
        }

        Ok(builder)
    }

    pub fn new() -> Result<Self, ConfigError> {
        let spectra_env = env::var("SPECTRA_ENV")
            .or_else(|_| env::var("SPECTRAGQL_ENV"))
            .unwrap_or_else(|_| "development".into());

        let mut builder = Self::base_builder()?;

        // 1. Explicit config content or file via SPECTRA_CONFIG_CONTENT / SPECTRA_CONFIG takes top precedence
        if let Ok(config_str) = env::var("SPECTRA_CONFIG_CONTENT").or_else(|_| env::var("SPECTRAGQL_CONFIG_CONTENT")) {
            builder = builder.add_source(File::from_str(&config_str, config::FileFormat::Toml));
        } else if let Ok(config_path) = env::var("SPECTRA_CONFIG").or_else(|_| env::var("SPECTRAGQL_CONFIG")) {
            builder = builder.add_source(File::with_name(&config_path));
        } else if spectra_env != "development" {
            // Non-default environment (e.g. coeval, production, staging).
            // Check for environment-specific configuration files: {env}-spectra.toml or spectra.{env}.toml
            let hyphen_file = format!("{spectra_env}-spectra");
            let dot_file = format!("spectra.{spectra_env}");
            if std::path::Path::new(&format!("{hyphen_file}.toml")).exists() {
                builder = builder.add_source(File::with_name(&hyphen_file));
            } else if std::path::Path::new(&format!("{dot_file}.toml")).exists() {
                builder = builder.add_source(File::with_name(&dot_file));
            } else {
                builder = builder
                    .add_source(File::with_name("spectra").required(false))
                    .add_source(File::with_name(&hyphen_file).required(false));
            }
        } else {
            builder = builder
                .add_source(File::with_name("spectra").required(false))
                .add_source(File::with_name("development-spectra").required(false));
        }

        builder = builder
            .add_source(Environment::with_prefix("spectra").separator("_"))
            .add_source(Environment::with_prefix("spectragql").separator("_"));

        let builder = Self::apply_canonical_env_overrides(builder)?;

        let config_builder = builder.build()?;
        config_builder.try_deserialize()
    }

    pub fn from_toml_str(content: &str) -> Result<Self, ConfigError> {
        let mut builder = Self::base_builder()?;
        builder = builder.add_source(File::from_str(content, config::FileFormat::Toml));
        builder = builder
            .add_source(Environment::with_prefix("spectra").separator("_"))
            .add_source(Environment::with_prefix("spectragql").separator("_"));

        let builder = Self::apply_canonical_env_overrides(builder)?;

        let config_builder = builder.build()?;
        config_builder.try_deserialize()
    }

    pub fn to_toml_string(&self) -> Result<String, toml::ser::Error> {
        toml::to_string_pretty(self)
    }

    pub fn gql_upstream(&self) -> Option<&SpectraUpstreamConfig> {
        self.gql
            .upstream
            .as_ref()
            .or(self.upstream.as_ref())
            .filter(|u| u.is_configured())
    }

    pub fn gql_dispatch(&self) -> &SpectraDispatchConfig {
        self.gql.dispatch.as_ref().unwrap_or(&self.dispatch)
    }

    pub fn rest_upstream(&self) -> Option<&SpectraUpstreamConfig> {
        self.rest
            .upstream
            .as_ref()
            .or(self.upstream.as_ref())
            .filter(|u| u.is_configured())
    }

    pub fn rest_dispatch(&self) -> &SpectraDispatchConfig {
        self.rest.dispatch.as_ref().unwrap_or(&self.dispatch)
    }

    pub fn resolve_all_upstreams(
        &self,
    ) -> Result<HashMap<String, SocketAddr>, std::io::Error> {
        self.resolve_all_upstreams_with_targets().map(|(addrs, _)| addrs)
    }

    pub fn resolve_all_upstreams_with_targets(
        &self,
    ) -> Result<(HashMap<String, SocketAddr>, HashMap<String, String>), std::io::Error> {
        use std::net::ToSocketAddrs;
        let mut map = HashMap::new();
        let mut targets = HashMap::new();

        // 1. Optional default upstream (only when explicitly configured)
        if let Some(def_upstream) = self.gql_upstream() {
            let def_targets = def_upstream.all_target_addresses();
            let def_addr_str = def_targets.first().cloned().unwrap_or_else(|| def_upstream.addr.clone());
            if !def_addr_str.is_empty() {
                let def_addr = def_addr_str
                    .to_socket_addrs()?
                    .next()
                    .ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::NotFound,
                            format!("Could not resolve default upstream: {}", def_addr_str),
                        )
                    })?;
                map.insert("default".to_string(), def_addr);
                targets.insert("default".to_string(), def_addr_str.clone());
                if !def_upstream.name.is_empty() && def_upstream.name != "default" {
                    map.insert(def_upstream.name.clone(), def_addr);
                    targets.insert(def_upstream.name.clone(), def_addr_str);
                }
            }
        }

        // 2. Named upstreams
        for (key, cfg) in &self.upstreams {
            let cfg_targets = cfg.all_target_addresses();
            if cfg_targets.is_empty() && (cfg.algorithm == LoadBalancingAlgorithm::ShardedConsistent || !cfg.shards.is_empty()) {
                targets.insert(key.clone(), format!("shards: {:?}", cfg.shards));
                continue;
            }
            let primary_addr_str = cfg_targets.first().cloned().unwrap_or_else(|| cfg.addr.clone());
            let addr = primary_addr_str
                .to_socket_addrs()?
                .next()
                .ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        format!("Could not resolve upstream {}: {}", key, primary_addr_str),
                    )
                })?;
            map.insert(key.clone(), addr);
            targets.insert(key.clone(), primary_addr_str.clone());
            if !cfg.name.is_empty() && cfg.name != "default" {
                map.insert(cfg.name.clone(), addr);
                targets.insert(cfg.name.clone(), primary_addr_str.clone());
            }
        }

        Ok((map, targets))
    }

    pub fn resolve_all_upstream_pools_with_targets(
        &self,
    ) -> Result<(HashMap<String, Vec<SocketAddr>>, HashMap<String, Vec<String>>), std::io::Error> {
        use std::net::ToSocketAddrs;
        let mut map: HashMap<String, Vec<SocketAddr>> = HashMap::new();
        let mut targets: HashMap<String, Vec<String>> = HashMap::new();

        let resolve_cfg_targets = |cfg: &SpectraUpstreamConfig| -> Result<(Vec<SocketAddr>, Vec<String>), std::io::Error> {
            let target_strs = cfg.all_target_addresses();
            if target_strs.is_empty() && (cfg.algorithm == LoadBalancingAlgorithm::ShardedConsistent || !cfg.shards.is_empty()) {
                return Ok((Vec::new(), cfg.shards.clone()));
            }
            let mut addrs = Vec::new();
            for target in &target_strs {
                match target.to_socket_addrs() {
                    Ok(resolved) => {
                        for addr in resolved {
                            if !addrs.contains(&addr) {
                                addrs.push(addr);
                            }
                        }
                    }
                    Err(e) => {
                        log::warn!("Failed to resolve upstream target '{}' for '{}': {}", target, cfg.name, e);
                    }
                }
            }
            if addrs.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("Could not resolve any socket addresses for upstream '{}' (targets: {:?})", cfg.name, target_strs),
                ));
            }
            Ok((addrs, target_strs))
        };

        // 1. Optional default upstream (only when explicitly configured)
        if let Some(def_upstream) = self.gql_upstream() {
            let (def_addrs, def_targets) = resolve_cfg_targets(def_upstream)?;
            map.insert("default".to_string(), def_addrs.clone());
            targets.insert("default".to_string(), def_targets.clone());
            if !def_upstream.name.is_empty() && def_upstream.name != "default" {
                map.insert(def_upstream.name.clone(), def_addrs);
                targets.insert(def_upstream.name.clone(), def_targets);
            }
        }

        // 2. Named upstreams
        for (key, cfg) in &self.upstreams {
            let (addrs, target_strs) = resolve_cfg_targets(cfg)?;
            map.insert(key.clone(), addrs.clone());
            targets.insert(key.clone(), target_strs.clone());
            if !cfg.name.is_empty() && cfg.name != "default" {
                map.insert(cfg.name.clone(), addrs);
                targets.insert(cfg.name.clone(), target_strs);
            }
        }

        Ok((map, targets))
    }

    #[allow(dead_code)]
    pub fn resolve_upstream_addr<'a>(
        named_upstreams: &'a HashMap<String, SocketAddr>,
        default_addr: &'a SocketAddr,
        upstream_name: Option<&str>,
    ) -> &'a SocketAddr {
        upstream_name
            .and_then(|name| named_upstreams.get(name))
            .unwrap_or(default_addr)
    }

    pub fn find_app_by_host(&self, host: &str) -> Option<&SpectraAppConfig> {
        let clean_host = host.split(':').next().unwrap_or(host).trim();
        self.apps.iter().find(|app| {
            app.domains.iter().any(|d| {
                let clean_d = d.split(':').next().unwrap_or(d).trim();
                clean_d.eq_ignore_ascii_case(clean_host)
            })
        })
    }

    pub fn find_app_by_id(&self, id: &str) -> Option<&SpectraAppConfig> {
        self.apps.iter().find(|app| app.id.eq_ignore_ascii_case(id))
    }

    pub fn find_app_by_path(&self, path: &str) -> Option<&SpectraAppConfig> {
        self.apps.iter().find(|app| {
            app.path_prefixes.iter().any(|prefix| {
                let clean_prefix = prefix.trim_end_matches('/');
                path == clean_prefix || path.starts_with(&format!("{}/", clean_prefix))
            })
        })
    }

    pub fn resolve_app<'a>(
        &'a self,
        host: Option<&str>,
        header_app: Option<&str>,
        path: &str,
    ) -> Option<&'a SpectraAppConfig> {
        if let Some(h_app) = header_app {
            if let Some(app) = self.find_app_by_id(h_app) {
                return Some(app);
            }
        }
        if let Some(h) = host {
            if let Some(app) = self.find_app_by_host(h) {
                return Some(app);
            }
        }
        if let Some(app) = self.find_app_by_path(path) {
            return Some(app);
        }
        if let Some(ref def_id) = self.default_app {
            if let Some(app) = self.find_app_by_id(def_id) {
                return Some(app);
            }
        }
        self.apps.first()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mode_a_dispatch_policy_defaults() {
        let default_mode_a = SpectraModeAConfig::default();
        assert!(default_mode_a.enabled);
        assert_eq!(
            default_mode_a.dispatch_policy,
            ModeADispatchPolicy::ResponseWithFailure
        );
        assert_eq!(default_mode_a.timeout_ms, 3000);
    }

    #[test]
    fn test_mode_a_dispatch_policy_none_and_route_override() {
        let toml_str = r#"
            bind_addr = "0.0.0.0:8000"

            [upstream]
            addr = "127.0.0.1:4000"

            [gql]
            paths = "/graphql"
            ops_to_dispatch = "mutation"

            [gql.mode_a]
            dispatch_policy = "none"

            [gql.routes.record_vote]
            operation = "recordVote"
            mode = "A"
            dispatch_policy = "none"

            [gql.routes.adjust_inventory]
            operation = "adjustInventory"
            mode = "A"
            dispatch_policy = "response_only"

            [dispatch]
            method = "NATS"
            addr = "127.0.0.1:4222"
            name = "default"

            [rest]
            paths = "/api"
        "#;
        let cfg: SpectraConfig = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap();
        assert_eq!(cfg.gql.mode_a.dispatch_policy, ModeADispatchPolicy::None);
        let vote_route = cfg.gql.routes.get("record_vote").unwrap();
        assert_eq!(vote_route.dispatch_policy, Some(ModeADispatchPolicy::None));
        let inv_route = cfg.gql.routes.get("adjust_inventory").unwrap();
        assert_eq!(inv_route.dispatch_policy, Some(ModeADispatchPolicy::ResponseOnly));
    }

    #[test]
    fn test_sync_and_async_strategy_and_dispatch_policy_config() {
        let toml_str = r#"
            bind_addr = "0.0.0.0:8000"

            [upstream]
            addr = "127.0.0.1:4000"

            [gql]
            paths = "/graphql"
            ops_to_dispatch = "mutation"

            [gql.sync]
            enabled = true
            dispatch_policy = "none"
            timeout_ms = 4500

            [gql.routes.record_vote]
            operation = "recordVote"
            strategy = "sync"
            dispatch_policy = "response_only"

            [gql.routes.submit_order]
            operation = "submitOrder"
            strategy = "upstream"
            dispatch_policy = "response_with_failure"

            [gql.routes.record_observations]
            operation = "recordObservationBatch"
            strategy = "async"
            receipt_status = "ACCEPTED"

            [gql.routes.audit_log]
            operation = "auditLog"
            strategy = "queue"
            receipt_status = "ACCEPTED"

            [dispatch]
            method = "NATS"
            addr = "127.0.0.1:4222"
            name = "default"

            [rest]
            paths = "/api"
        "#;
        let cfg: SpectraConfig = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap();

        assert_eq!(cfg.gql.mode_a.dispatch_policy, ModeADispatchPolicy::None);
        assert_eq!(cfg.gql.mode_a.timeout_ms, 4500);

        let vote = cfg.gql.routes.get("record_vote").unwrap();
        assert_eq!(vote.strategy(), ExecutionStrategy::SyncUpstreamExecution);
        assert_eq!(vote.dispatch_policy, Some(ModeADispatchPolicy::ResponseOnly));

        let order = cfg.gql.routes.get("submit_order").unwrap();
        assert_eq!(order.strategy(), ExecutionStrategy::SyncUpstreamExecution);
        assert_eq!(order.dispatch_policy, Some(ModeADispatchPolicy::ResponseWithFailure));

        let obs = cfg.gql.routes.get("record_observations").unwrap();
        assert_eq!(obs.strategy(), ExecutionStrategy::AsyncCommandReceipt);

        let audit = cfg.gql.routes.get("audit_log").unwrap();
        assert_eq!(audit.strategy(), ExecutionStrategy::AsyncCommandReceipt);
    }

    #[test]
    fn test_parse_full_spectra_toml_schema() {
        let toml_str = r#"
            bind_addr = "0.0.0.0:8000"

            [upstream]
            addr = "127.0.0.1:4000"
            name = "core_monolith"

            [upstreams.inventory]
            addr = "127.0.0.1:5001"

            [upstreams.crm]
            addr = "127.0.0.1:5002"

            [gql]
            paths = "/graphql,/gql"
            ops_to_dispatch = "mutation"

            [gql.mode_a]
            enabled = true
            dispatch_policy = "response_only"
            timeout_ms = 5000

            [gql.routes.inventory_update]
            operation = "adjustInventory"
            mode = "A"
            upstream = "inventory"

            [gql.routes.bulk_import]
            operation = "importCatalog"
            mode = "B"
            receipt_status = "ACCEPTED"

            [dispatch]
            method = "NATS"
            addr = "127.0.0.1:4222"
            name = "default"

            [idempotency]
            backend = "redis"
            addr = "127.0.0.1:6379"
            ttl_secs = 600
            max_capacity = 20000

            [admin]
            enabled = true
            bind_addr = "0.0.0.0:8000"
            path_prefix = "/admin"
            allowed_ips = ["127.0.0.1", "10.0.0.0/8"]
            enable_ui = true

            [rest]
            paths = "/api,/api/{*path}"
        "#;

        let cfg: SpectraConfig = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap();

        assert_eq!(cfg.bind_addr, "0.0.0.0:8000");
        assert_eq!(cfg.upstream.as_ref().unwrap().addr, "127.0.0.1:4000");
        assert_eq!(cfg.upstreams.len(), 2);
        assert_eq!(cfg.upstreams.get("inventory").unwrap().addr, "127.0.0.1:5001");
        assert_eq!(cfg.upstreams.get("crm").unwrap().addr, "127.0.0.1:5002");

        assert_eq!(
            cfg.gql.mode_a.dispatch_policy,
            ModeADispatchPolicy::ResponseOnly
        );
        assert_eq!(cfg.gql.mode_a.timeout_ms, 5000);

        assert_eq!(cfg.idempotency.backend, IdempotencyBackendType::Redis);
        assert_eq!(cfg.idempotency.addr, Some("127.0.0.1:6379".to_string()));
        assert_eq!(cfg.idempotency.ttl_secs, 600);
        assert_eq!(cfg.idempotency.max_capacity, 20000);

        assert!(cfg.admin.enabled);
        assert_eq!(cfg.admin.path_prefix, "/admin");
        assert_eq!(cfg.admin.allowed_ips, vec!["127.0.0.1", "10.0.0.0/8"]);
        assert!(cfg.admin.enable_ui);

        let inv_route = cfg.gql.routes.get("inventory_update").unwrap();
        assert_eq!(inv_route.operation, "adjustInventory");
        assert_eq!(inv_route.mode, OperationMode::A);
        assert_eq!(inv_route.upstream, Some("inventory".to_string()));

        let bulk_route = cfg.gql.routes.get("bulk_import").unwrap();
        assert_eq!(bulk_route.operation, "importCatalog");
        assert_eq!(bulk_route.mode, OperationMode::B);
        assert_eq!(bulk_route.receipt_status, "ACCEPTED");

        // Test upstream socket resolution
        let resolved = cfg.resolve_all_upstreams().unwrap();
        let default_addr = resolved.get("default").unwrap();
        assert_eq!(default_addr.port(), 4000);

        let inv_resolved = SpectraConfig::resolve_upstream_addr(
            &resolved,
            default_addr,
            Some("inventory"),
        );
        assert_eq!(inv_resolved.port(), 5001);

        let fallback_resolved = SpectraConfig::resolve_upstream_addr(
            &resolved,
            default_addr,
            Some("unknown_svc"),
        );
        assert_eq!(fallback_resolved.port(), 4000);
    }

    #[test]
    fn test_parse_interceptors_and_wasm_config() {
        let toml_str = r#"
            bind_addr = "0.0.0.0:8000"

            [upstream]
            addr = "127.0.0.1:4000"

            [dispatch]
            name = "default"
            method = "NATS"
            addr = "127.0.0.1:4222"

            [wasm]
            strict_aot = false
            allow_jit = true
            epoch_tick_interval_ms = 2
            default_timeout_ms = 50

            [interceptors.tenant_check]
            type = "cel"
            stage = "request"
            expression = 'request.headers["x-tenant-id"] != ""'
            status_code = 403
            code = "UNAUTHORIZED_TENANT"
            message = "Missing x-tenant-id header"

            [interceptors.wasm_anonymizer]
            type = "wasm"
            stage = "response"
            path = "plugins/anonymizer.cwasm"
            timeout_ms = 15
            fail_mode = "fail_open"
            failure_threshold = 4
            cooloff_duration_secs = 20

            [interceptors.syntax_validator]
            type = "native"
            stage = "request"
            kind = "graphql_syntax"

            [gql]
            paths = "/graphql"
            ops_to_dispatch = "query, mutation"
            interceptors = ["syntax_validator", "tenant_check"]

            [gql.routes.customer_profile]
            operation = "getCustomerProfile"
            mode = "A"
            interceptors = ["wasm_anonymizer"]

            [rest]
            paths = "/api"
        "#;

        let cfg: SpectraConfig = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap();

        assert!(!cfg.wasm.strict_aot);
        assert!(cfg.wasm.allow_jit);
        assert_eq!(cfg.wasm.epoch_tick_interval_ms, 2);
        assert_eq!(cfg.wasm.default_timeout_ms, 50);

        assert_eq!(cfg.interceptors.len(), 3);
        let tenant_interceptor = cfg.interceptors.get("tenant_check").unwrap();
        assert_eq!(tenant_interceptor.interceptor_type, InterceptorType::Cel);
        assert_eq!(tenant_interceptor.stage, InterceptorStage::Request);
        assert_eq!(tenant_interceptor.status_code, Some(403));
        assert_eq!(tenant_interceptor.code.as_deref(), Some("UNAUTHORIZED_TENANT"));

        let wasm_interceptor = cfg.interceptors.get("wasm_anonymizer").unwrap();
        assert_eq!(wasm_interceptor.interceptor_type, InterceptorType::Wasm);
        assert_eq!(wasm_interceptor.stage, InterceptorStage::Response);
        assert_eq!(wasm_interceptor.timeout_ms, Some(15));
        assert_eq!(wasm_interceptor.fail_mode, Some(crate::interceptors::FailMode::FailOpen));

        assert_eq!(cfg.gql.interceptors, vec!["syntax_validator", "tenant_check"]);
        let route = cfg.gql.routes.get("customer_profile").unwrap();
        assert_eq!(route.interceptors, vec!["wasm_anonymizer"]);
    }

    #[test]
    fn test_multi_app_configuration_and_resolution() {
        let toml_str = r#"
            bind_addr = "0.0.0.0:8000"
            default_app = "coeval"

            [upstream]
            addr = "127.0.0.1:4000"

            [dispatch]
            name = "default"
            method = "NATS"
            addr = "127.0.0.1:4222"

            [gql]
            paths = "/graphql"
            ops_to_dispatch = "mutation"

            [rest]
            paths = "/api"

            [[apps]]
            id = "coeval"
            name = "Open CoEval"
            domains = ["coeval.bio", "coeval.us"]
            path_prefixes = ["/coeval"]
            upstream = "coeval_upstream"
            subject_prefix = "mutation.coeval"

            [[apps]]
            id = "humanbase"
            name = "HumanBase"
            domains = ["humanbase.bio", "humanbase.io"]
            path_prefixes = ["/humanbase"]
            upstream = "humanbase_upstream"
        "#;

        let cfg: SpectraConfig = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap();

        assert_eq!(cfg.apps.len(), 2);
        assert_eq!(cfg.default_app.as_deref(), Some("coeval"));

        // Host resolution (with and without port)
        let app1 = cfg.resolve_app(Some("coeval.bio:8000"), None, "/graphql").unwrap();
        assert_eq!(app1.id, "coeval");
        assert_eq!(app1.effective_subject_prefix(), "mutation.coeval");

        let app2 = cfg.resolve_app(Some("humanbase.io"), None, "/graphql").unwrap();
        assert_eq!(app2.id, "humanbase");
        assert_eq!(app2.effective_subject_prefix(), "mutation.humanbase");

        // Header resolution takes top priority
        let app3 = cfg.resolve_app(Some("coeval.bio"), Some("humanbase"), "/graphql").unwrap();
        assert_eq!(app3.id, "humanbase");

        // Path resolution when host is unknown
        let app4 = cfg.resolve_app(Some("api.internal"), None, "/humanbase/graphql").unwrap();
        assert_eq!(app4.id, "humanbase");

        // Fallback to default_app
        let app5 = cfg.resolve_app(Some("unknown.com"), None, "/graphql").unwrap();
        assert_eq!(app5.id, "coeval");
    }

    #[test]
    fn test_dispatch_config_reconnect_profiles() {
        let mut cfg = SpectraDispatchConfig {
            name: "default".into(),
            description: None,
            method: "NATS".into(),
            addr: "127.0.0.1:4222".into(),
            reconnect_profile: Some("production".into()),
            reconnect_initial_ms: None,
            reconnect_max_ms: None,
        };
        assert_eq!(cfg.initial_reconnect_ms(), 10);
        assert_eq!(cfg.max_reconnect_ms(), 2000);

        cfg.reconnect_profile = Some("development".into());
        assert_eq!(cfg.initial_reconnect_ms(), 250);
        assert_eq!(cfg.max_reconnect_ms(), 5000);

        cfg.reconnect_initial_ms = Some(50);
        cfg.reconnect_max_ms = Some(1500);
        assert_eq!(cfg.initial_reconnect_ms(), 50);
        assert_eq!(cfg.max_reconnect_ms(), 1500);
    }

    #[test]
    fn test_spectra_config_from_toml_str_and_to_toml_string_roundtrip() {
        let sample_toml = r#"
bind_addr = "0.0.0.0:8000"

[upstream]
name = "default"
addr = "127.0.0.1:4000"

[dispatch]
method = "nats"
addr = "127.0.0.1:4222"
name = "default"

[config_store]
backend = "memory"
key = "active"

[gql.routes.submitFeedback]
operation = "submitFeedback"
mode = "AsyncCommandReceipt"
enabled = true
"#;
        let cfg = SpectraConfig::from_toml_str(sample_toml).expect("Parsing sample TOML should succeed");
        assert_eq!(cfg.bind_addr, "0.0.0.0:8000");
        assert_eq!(cfg.config_store.backend, "memory");
        assert!(cfg.gql.routes.contains_key("submitFeedback"));

        let serialized = cfg.to_toml_string().expect("Serializing to TOML should succeed");
        assert!(serialized.contains("0.0.0.0:8000"));
        assert!(serialized.contains("submitFeedback"));

        let roundtripped = SpectraConfig::from_toml_str(&serialized).expect("Roundtrip parsing should succeed");
        assert_eq!(roundtripped.bind_addr, "0.0.0.0:8000");
        assert!(roundtripped.gql.routes.contains_key("submitFeedback"));
    }

    #[test]
    fn test_dns_config_and_upstream_targets_resolution() {
        let toml_str = r#"
bind_addr = "0.0.0.0:8000"

[upstream]
name = "default"
addr = "127.0.0.1:8080"

[upstreams.inventory]
name = "inv"
addr = "127.0.0.1:8081"

[dns]
enabled = true
interval_secs = 30

[dispatch]
method = "nats"
addr = "127.0.0.1:4222"
name = "default"
"#;
        let cfg = SpectraConfig::from_toml_str(toml_str).unwrap();
        assert!(cfg.dns.enabled);
        assert_eq!(cfg.dns.interval_secs, 30);

        let (addrs, targets) = cfg.resolve_all_upstreams_with_targets().unwrap();
        assert_eq!(targets.get("default").unwrap(), "127.0.0.1:8080");
        assert_eq!(targets.get("inventory").unwrap(), "127.0.0.1:8081");
        assert_eq!(addrs.get("default").unwrap().to_string(), "127.0.0.1:8080");
    }

    #[test]
    fn test_upstream_load_balancing_config_and_pool_resolution() {
        let toml_str = r#"
bind_addr = "0.0.0.0:8000"

[upstream]
name = "default"
addrs = ["127.0.0.1:8080", "127.0.0.1:8081"]
algorithm = "consistent"
hash_key = "header:x-tenant-id"
replica_spread = 2

[upstreams.inventory]
name = "inv"
addrs = ["127.0.0.1:8082", "127.0.0.1:8083"]
algorithm = "round_robin"

[upstreams.sharded]
name = "sharded"
algorithm = "sharded_consistent"
hash_key = "client_ip"
shards = ["shard_a", "shard_b"]

[dispatch]
method = "nats"
addr = "127.0.0.1:4222"
name = "default"
"#;
        let cfg = SpectraConfig::from_toml_str(toml_str).unwrap();
        let up = cfg.upstream.as_ref().unwrap();
        assert_eq!(up.algorithm, LoadBalancingAlgorithm::Consistent);
        assert_eq!(up.hash_key, Some(HashKeySource::Header("x-tenant-id".to_string())));
        assert_eq!(up.replica_spread, Some(2));
        assert_eq!(up.all_target_addresses(), vec!["127.0.0.1:8080", "127.0.0.1:8081"]);

        let inv = cfg.upstreams.get("inventory").unwrap();
        assert_eq!(inv.algorithm, LoadBalancingAlgorithm::RoundRobin);
        assert_eq!(inv.all_target_addresses(), vec!["127.0.0.1:8082", "127.0.0.1:8083"]);

        let sharded = cfg.upstreams.get("sharded").unwrap();
        assert_eq!(sharded.algorithm, LoadBalancingAlgorithm::ShardedConsistent);
        assert_eq!(sharded.hash_key, Some(HashKeySource::ClientIp));
        assert_eq!(sharded.shards, vec!["shard_a", "shard_b"]);

        let (pools, targets) = cfg.resolve_all_upstream_pools_with_targets().unwrap();
        assert_eq!(pools.get("default").unwrap().len(), 2);
        assert_eq!(targets.get("default").unwrap().len(), 2);
        assert_eq!(pools.get("inventory").unwrap().len(), 2);
    }

    #[test]
    fn test_canonical_single_underscore_env_overrides() {
        let env_map: HashMap<&str, &str> = HashMap::from([
            ("SPECTRA_BIND_ADDR", "0.0.0.0:8000"),
            ("SPECTRA_ADMIN_ENABLED", "true"),
            ("SPECTRA_ADMIN_BIND_ADDR", "0.0.0.0:8000"),
            ("SPECTRA_ADMIN_ENABLE_UI", "false"),
            ("SPECTRA_CONFIG_STORE_TABLE_NAME", "custom_cfg_table"),
            ("SPECTRA_DNS_INTERVAL_SECS", "42"),
        ]);

        let toml_str = r#"
bind_addr = "127.0.0.1:9999"

[upstream]
addr = "127.0.0.1:8080"
name = "default"

[dispatch]
method = "nats"
addr = "127.0.0.1:4222"
name = "default"
"#;
        let builder = SpectraConfig::base_builder()
            .unwrap()
            .add_source(File::from_str(toml_str, config::FileFormat::Toml));
        let builder = SpectraConfig::apply_canonical_env_overrides_with(builder, |k| {
            env_map.get(k).map(|v| v.to_string())
        })
        .unwrap();
        let cfg: SpectraConfig = builder.build().unwrap().try_deserialize().unwrap();

        assert_eq!(cfg.bind_addr, "0.0.0.0:8000");
        assert!(cfg.admin.enabled);
        assert_eq!(cfg.admin.bind_addr, "0.0.0.0:8000");
        assert!(!cfg.admin.enable_ui);
        assert_eq!(cfg.config_store.table_name, "custom_cfg_table");
        assert_eq!(cfg.dns.interval_secs, 42);
    }
}
