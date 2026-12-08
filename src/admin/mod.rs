pub mod api;
pub mod asyncapi;
pub mod eventsink;
pub mod registry;
pub mod router;
pub mod scheduler;
pub mod schema_inspector;
pub mod traffic;

pub use eventsink::{ConsumerMetrics, EventSinkInspector, EventSinkResponse, StreamMetrics};
pub use registry::{WorkerLogEntry, WorkerLogsResponse, WorkerRegistry, WorkerSummary, WorkerTelemetryReport};
pub use router::{AdminRoute, AdminRouter};
pub use scheduler::SchedulerClient;
pub use traffic::{TrafficRecord, TrafficRecorder, TrafficResponse, TrafficStats, format_timestamp, now_epoch_ms};

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Instant;

use pingora::http::ResponseHeader;
use pingora::proxy::Session;

use crate::admin::api::{
    AdminConfigReloadResponse, AdminConfigResponse, AdminConfigSummary, AdminConfigUpdateRequest,
    AdminConfigUpdateResponse, AdminConfigValidateRequest, AdminConfigValidateResponse,
    AdminIdempotencyResponse, AdminNamedUpstream, AdminRouteEntry, AdminRoutesResponse,
    AdminStatusResponse, AdminSubscriptionsResponse,
};
use crate::admin::asyncapi::AsyncApiGenerator;
use crate::admin::schema_inspector::SchemaInspector;
use crate::core::config::{SpectraAdminConfig, SpectraConfig, SpectraRouteConfig};
use crate::gateway::DynamicGatewayState;
use crate::idempotency::IdempotencyEngine;
use crate::interceptors::request::constant_time_eq;
use crate::subscriptions::SubscriptionHub;

pub const ADMIN_HTML: &str = concat!(
    "<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n",
    "  <meta charset=\"UTF-8\">\n  <meta name=\"viewport\" content=\"width=device-width, initial-scale=1.0\">\n",
    "  <title>SpectraGQL Admin Console</title>\n",
    "  <link rel=\"icon\" type=\"image/svg+xml\" href=\"/favicon.svg\">\n",
    "  <link rel=\"alternate icon\" href=\"/favicon.ico\">\n",
    "  <style>\n",
    include_str!("assets/admin.css"),
    "\n  </style>\n</head>\n<body>\n",
    include_str!("assets/admin.html"),
    "\n  <script>\n",
    include_str!("assets/js/core.js"),
    "\n",
    include_str!("assets/js/matrix.js"),
    "\n",
    include_str!("assets/js/tokens.js"),
    "\n",
    include_str!("assets/js/scheduler.js"),
    "\n",
    include_str!("assets/js/traffic.js"),
    "\n",
    include_str!("assets/js/config.js"),
    "\n",
    include_str!("assets/js/asyncapi.js"),
    "\n",
    "\n    // Initial load and periodic polling\n",
    "    updateAuthUIState();\n",
    "    refreshAll();\n",
    "    let pollingIntervalId = setInterval(refreshAll, 2000);\n",
    "  </script>\n</body>\n</html>\n"
);
pub const FAVICON_SVG: &str = include_str!("assets/favicon.svg");
pub const ASYNCAPI_HTML: &str = include_str!("assets/asyncapi.html");
pub const SECURITY_HTML: &str = concat!(
    include_str!("assets/security.html"),
    "\n  <script>\n",
    include_str!("assets/js/security.js"),
    "\n  </script>\n</body>\n</html>\n"
);

/// Checks if a client IP address matches any pattern in the allowlist.
/// Supports both exact IP matches ("127.0.0.1", "::1") and CIDR ranges ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16").
pub fn is_ip_allowed(client_ip: &IpAddr, allowlist: &[String]) -> bool {
    for entry in allowlist {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }

        if let Some((net_str, prefix_str)) = entry.split_once('/') {
            let prefix_len: u32 = match prefix_str.parse() {
                Ok(p) => p,
                Err(_) => continue,
            };

            match (client_ip, net_str.parse::<IpAddr>()) {
                (IpAddr::V4(client_v4), Ok(IpAddr::V4(net_v4))) => {
                    if prefix_len > 32 {
                        continue;
                    }
                    if prefix_len == 0 {
                        return true;
                    }
                    let client_num = u32::from(*client_v4);
                    let net_num = u32::from(net_v4);
                    let mask = !((1u64 << (32 - prefix_len)) - 1) as u32;
                    if (client_num & mask) == (net_num & mask) {
                        return true;
                    }
                }
                (IpAddr::V6(client_v6), Ok(IpAddr::V6(net_v6))) => {
                    if prefix_len > 128 {
                        continue;
                    }
                    if prefix_len == 0 {
                        return true;
                    }
                    let client_num = u128::from(*client_v6);
                    let net_num = u128::from(net_v6);
                    let mask = !((1u128 << (128 - prefix_len)) - 1);
                    if (client_num & mask) == (net_num & mask) {
                        return true;
                    }
                }
                _ => {}
            }
        } else if let Ok(allowed_ip) = entry.parse::<IpAddr>() {
            if client_ip == &allowed_ip {
                return true;
            }
        }
    }
    false
}

/// Extracts the client IP directly from the TCP session socket (never trusting spoofable proxy headers).
/// Returns `None` if no peer socket address is available (callers must fail closed).
pub fn extract_client_ip(session: &Session) -> Option<IpAddr> {
    if let Some(addr) = session.client_addr() {
        if let Some(sock_addr) = addr.as_inet() {
            return Some(sock_addr.ip());
        }
    }
    None
}

/// Redacts sensitive credential/secret values from raw TOML config before returning over the Admin API.
fn redact_toml_secrets(raw: &str) -> String {
    const SENSITIVE_KEYS: &[&str] = &[
        "secret",
        "deploy_token",
        "database_url",
        "redis_url",
        "auth_token",
        "password",
        "api_key",
        "token",
    ];
    let mut out = String::with_capacity(raw.len());
    for line in raw.lines() {
        let trimmed = line.trim();
        let mut redacted = false;
        if !trimmed.starts_with('#') {
            if let Some((lhs, rhs)) = line.split_once('=') {
                let key = lhs.trim().trim_matches('"').to_ascii_lowercase();
                if SENSITIVE_KEYS.iter().any(|sk| key == *sk || key.ends_with(&format!("_{}", sk))) {
                    let rhs_trimmed = rhs.trim();
                    // Preserve env: references (they are not raw secrets), mask literal values
                    if !rhs_trimmed.starts_with("\"env:") && !rhs_trimmed.starts_with("'env:") {
                        out.push_str(lhs);
                        out.push_str("= \"[REDACTED]\"\n");
                        redacted = true;
                    }
                }
            }
        }
        if !redacted {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

#[derive(Clone)]
pub struct AdminEngine {
    pub config: SpectraAdminConfig,
    pub start_time: Instant,
    pub schema_inspector: SchemaInspector,
    pub default_upstream_addr: String,
    pub default_upstream_name: String,
    pub named_upstreams: Arc<HashMap<String, std::net::SocketAddr>>,
    pub routes: Arc<HashMap<String, SpectraRouteConfig>>,
    pub broker_method: String,
    pub broker_addr: String,
    pub mode_a_enabled: bool,
    pub mode_a_dispatch_policy: String,
    pub mode_a_timeout_ms: u64,
    pub traffic_recorder: Arc<TrafficRecorder>,
    pub eventsink_inspector: EventSinkInspector,
    pub worker_registry: Arc<WorkerRegistry>,
    pub apps: Vec<crate::admin::api::SpectraAppSummary>,
    pub router: AdminRouter,
    pub dynamic_state: Option<Arc<arc_swap::ArcSwap<crate::gateway::DynamicGatewayState>>>,
    pub config_store: Option<Arc<dyn crate::core::ConfigStore>>,
    pub service_tokens: Option<Arc<crate::core::service_tokens::ServiceTokenRegistry>>,
    pub scheduler: Option<Arc<scheduler::SchedulerClient>>,
    pub asyncapi_generator: Arc<AsyncApiGenerator>,
}

impl AdminEngine {
    pub(crate) fn new(
        config: SpectraAdminConfig,
        spectra_cfg: &SpectraConfig,
        named_upstreams: Arc<HashMap<String, std::net::SocketAddr>>,
        routes: Arc<HashMap<String, SpectraRouteConfig>>,
        traffic_recorder: Arc<TrafficRecorder>,
        worker_registry: Arc<WorkerRegistry>,
    ) -> Self {
        let schema_inspector = SchemaInspector::new();
        let default_upstream_addr = spectra_cfg.gql_upstream().addr.clone();
        let default_upstream_name = spectra_cfg.gql_upstream().name.clone();
        let broker_method = spectra_cfg.gql_dispatch().method.clone();
        let broker_addr = spectra_cfg.gql_dispatch().addr.clone();
        let eventsink_inspector = EventSinkInspector::new(&broker_method, &broker_addr);
        let router = AdminRouter::new(&config.path_prefix);
        let apps = spectra_cfg
            .apps
            .iter()
            .map(|a| crate::admin::api::SpectraAppSummary {
                id: a.id.clone(),
                name: if a.name.is_empty() { a.id.clone() } else { a.name.clone() },
                domains: a.domains.clone(),
                upstream: a.upstream.clone(),
            })
            .collect();
        let asyncapi_generator = Arc::new(AsyncApiGenerator::new());

        AdminEngine {
            config,
            start_time: Instant::now(),
            schema_inspector,
            default_upstream_addr,
            default_upstream_name,
            named_upstreams,
            routes,
            broker_method,
            broker_addr,
            mode_a_enabled: spectra_cfg.gql.mode_a.enabled,
            mode_a_dispatch_policy: spectra_cfg.gql.mode_a.dispatch_policy.as_str().to_string(),
            mode_a_timeout_ms: spectra_cfg.gql.mode_a.timeout_ms,
            traffic_recorder,
            eventsink_inspector,
            worker_registry,
            apps,
            router,
            dynamic_state: None,
            config_store: None,
            service_tokens: None,
            scheduler: None,
            asyncapi_generator,
        }
    }

    pub fn with_dynamic_state(
        mut self,
        dynamic_state: Arc<arc_swap::ArcSwap<crate::gateway::DynamicGatewayState>>,
    ) -> Self {
        self.dynamic_state = Some(dynamic_state);
        self
    }

    pub fn with_config_store(
        mut self,
        config_store: Arc<dyn crate::core::ConfigStore>,
    ) -> Self {
        self.config_store = Some(config_store);
        self
    }

    pub fn with_service_tokens(
        mut self,
        service_tokens: Arc<crate::core::service_tokens::ServiceTokenRegistry>,
    ) -> Self {
        self.service_tokens = Some(service_tokens);
        self
    }

    pub fn with_scheduler(
        mut self,
        scheduler: Option<Arc<scheduler::SchedulerClient>>,
    ) -> Self {
        self.scheduler = scheduler;
        self
    }

    /// Handles an incoming administrative request directly in Pingora request_filter.
    /// Returns Ok(true) indicating the request was handled and response sent.
    pub async fn handle_request(
        &self,
        session: &mut Session,
        idempotency_engine: &IdempotencyEngine,
        subscription_hub: &SubscriptionHub,
    ) -> pingora::Result<bool> {
        let client_ip = match extract_client_ip(session) {
            Some(ip) => ip,
            None => {
                let err = serde_json::json!({
                    "error": "Forbidden",
                    "message": "Unable to determine peer IP address"
                });
                return self.respond_json(session, 403, &err).await;
            }
        };
        if !is_ip_allowed(&client_ip, &self.config.allowed_ips) {
            return self.handle_forbidden(session, &client_ip).await;
        }

        let path = session.req_header().uri.path().to_string();
        let method = session.req_header().method.clone();

        if let Some((route, params)) = self.router.match_route(&method, &path) {
            // Central fail-closed auth gate for all Admin API endpoints (reads and writes).
            // Static UI shells and Status (which reports `auth_required` to the UI) remain reachable.
            let is_public_ui_or_status = matches!(
                route,
                AdminRoute::Dashboard
                    | AdminRoute::Favicon
                    | AdminRoute::AsyncApiUi
                    | AdminRoute::SecurityUi
                    | AdminRoute::Status
                    | AdminRoute::AuthVerify
            );
            if !is_public_ui_or_status && !self.is_authorized_for_client(session, &client_ip) {
                let err = serde_json::json!({
                    "error": "Unauthorized",
                    "message": "Admin API requires a valid SPECTRA_ADMIN_TOKEN or SPECTRA_DEPLOY_TOKEN"
                });
                return self.respond_json(session, 401, &err).await;
            }

            match route {
                AdminRoute::Dashboard => self.handle_dashboard(session).await,
                AdminRoute::Favicon => self.handle_favicon(session).await,
                AdminRoute::Status => self.handle_status(session).await,
                AdminRoute::Routes => self.handle_routes(session).await,
                AdminRoute::Schema => self.handle_schema(session).await,
                AdminRoute::SchemaRefresh => self.handle_schema_refresh(session).await,
                AdminRoute::Subscriptions => {
                    self.handle_subscriptions(session, subscription_hub).await
                }
                AdminRoute::Idempotency => {
                    self.handle_idempotency(session, idempotency_engine).await
                }
                AdminRoute::Eventsink => self.handle_eventsink(session).await,
                AdminRoute::Traffic => self.handle_traffic(session).await,
                AdminRoute::TrafficClear => self.handle_traffic_clear(session).await,
                AdminRoute::TelemetryReport => self.handle_telemetry_report(session).await,
                AdminRoute::Workers => self.handle_workers(session).await,
                AdminRoute::WorkerLogs => {
                    let worker_id = params.get("id").map(|s| s.as_str()).unwrap_or("");
                    self.handle_worker_logs(session, worker_id).await
                }
                AdminRoute::ConfigGet => self.handle_config_get(session).await,
                AdminRoute::ConfigValidate => self.handle_config_validate(session).await,
                AdminRoute::ConfigUpdate => self.handle_config_update(session).await,
                AdminRoute::ConfigReload => self.handle_config_reload(session).await,
                AdminRoute::DnsStatus => self.handle_dns_status(session).await,
                AdminRoute::DnsRescan => self.handle_dns_rescan(session).await,
                AdminRoute::AuthVerify => self.handle_auth_verify(session).await,
                AdminRoute::TokensList => self.handle_tokens_list(session).await,
                AdminRoute::TokenCreate => self.handle_token_create(session).await,
                AdminRoute::TokenRevoke => {
                    let token_id = params.get("id").map(|s| s.as_str()).unwrap_or("");
                    self.handle_token_revoke(session, token_id).await
                }
                AdminRoute::TokenDelete => {
                    let token_id = params.get("id").map(|s| s.as_str()).unwrap_or("");
                    self.handle_token_delete(session, token_id).await
                }
                AdminRoute::SchedulerStatus => self.handle_scheduler_status(session).await,
                AdminRoute::SchedulesList => self.handle_schedules_list(session).await,
                AdminRoute::ScheduleCreate => self.handle_schedule_create(session).await,
                AdminRoute::ScheduleRun => {
                    let job_name = params.get("name").map(|s| s.as_str()).unwrap_or("");
                    self.handle_schedule_run(session, job_name).await
                }
                AdminRoute::ScheduleDelete => {
                    let job_name = params.get("name").map(|s| s.as_str()).unwrap_or("");
                    self.handle_schedule_delete(session, job_name).await
                }
                AdminRoute::AsyncApi => self.handle_asyncapi(session).await,
                AdminRoute::AsyncApiUi => self.handle_asyncapi_ui(session).await,
                AdminRoute::SecuritySummary => self.handle_security_summary(session).await,
                AdminRoute::SecurityUi => self.handle_security_ui(session).await,
                AdminRoute::SecurityLockdown => self.handle_security_lockdown(session).await,
            }
        } else {
            self.handle_not_found(session, &path).await
        }
    }

    async fn handle_security_lockdown(&self, session: &mut Session) -> pingora::Result<bool> {
        crate::interceptors::request::engage_deployment_lockdown();
        let (ext, dev) = crate::interceptors::request::deployment_killswitch_status();
        log::warn!("EMERGENCY LOCKDOWN ENGAGED: external_deploy_enabled={}, dev_upload_enabled={}", ext, dev);
        let body = serde_json::json!({
            "status": "locked_down",
            "external_deploy_enabled": ext,
            "dev_upload_enabled": dev,
            "message": "Emergency deployment lockdown engaged across all gateway workers"
        });
        self.respond_json(session, 200, &body).await
    }

    async fn handle_forbidden(
        &self,
        session: &mut Session,
        client_ip: &IpAddr,
    ) -> pingora::Result<bool> {
        log::warn!(
            "Admin access denied for client IP: {} (not in allowed_ips)",
            client_ip
        );
        let body = serde_json::json!({
            "error": "Forbidden",
            "message": format!("Access denied for IP '{}'. Configure allowed_ips in spectra.toml to grant access.", client_ip)
        });
        self.respond_json(session, 403, &body).await
    }

    async fn handle_favicon(&self, session: &mut Session) -> pingora::Result<bool> {
        let svg = FAVICON_SVG;
        let mut header = ResponseHeader::build(200, None)?;
        let _ = header.insert_header("content-type", "image/svg+xml");
        let _ = header.insert_header("content-length", svg.len().to_string());
        let _ = header.insert_header("cache-control", "public, max-age=86400, immutable");
        if let Err(e) = session.write_response_header(Box::new(header), false).await {
            log::debug!("Client disconnected before favicon header write: {}", e);
            return Ok(true);
        }
        if let Err(e) = session
            .write_response_body(Some(bytes::Bytes::from_static(svg.as_bytes())), true)
            .await
        {
            log::debug!("Client disconnected before favicon body write: {}", e);
            return Ok(true);
        }
        Ok(true)
    }

    async fn handle_dashboard(&self, session: &mut Session) -> pingora::Result<bool> {
        if self.config.enable_ui {
            let mut header = ResponseHeader::build(200, None)?;
            let _ = header.insert_header("content-type", "text/html; charset=utf-8");
            let _ = header.insert_header("content-length", ADMIN_HTML.len().to_string());
            if let Err(e) = session.write_response_header(Box::new(header), false).await {
                log::debug!("Client disconnected before dashboard header write: {}", e);
                return Ok(true);
            }
            if let Err(e) = session
                .write_response_body(Some(bytes::Bytes::from(ADMIN_HTML)), true)
                .await
            {
                log::debug!("Client disconnected before dashboard body write: {}", e);
                return Ok(true);
            }
            Ok(true)
        } else {
            let body = serde_json::json!({
                "error": "Not Found",
                "message": "Admin UI is disabled in spectra.toml (enable_ui = false)"
            });
            self.respond_json(session, 404, &body).await
        }
    }

    async fn handle_asyncapi_ui(&self, session: &mut Session) -> pingora::Result<bool> {
        if self.config.enable_ui {
            let mut header = ResponseHeader::build(200, None)?;
            let _ = header.insert_header("content-type", "text/html; charset=utf-8");
            let _ = header.insert_header("content-length", ASYNCAPI_HTML.len().to_string());
            if let Err(e) = session.write_response_header(Box::new(header), false).await {
                log::debug!("Client disconnected before asyncapi UI header write: {}", e);
                return Ok(true);
            }
            if let Err(e) = session
                .write_response_body(Some(bytes::Bytes::from_static(ASYNCAPI_HTML.as_bytes())), true)
                .await
            {
                log::debug!("Client disconnected before asyncapi UI body write: {}", e);
                return Ok(true);
            }
            Ok(true)
        } else {
            let body = serde_json::json!({
                "error": "Not Found",
                "message": "Admin UI is disabled in spectra.toml (enable_ui = false)"
            });
            self.respond_json(session, 404, &body).await
        }
    }

    async fn handle_status(&self, session: &mut Session) -> pingora::Result<bool> {
        let (async_count, mode_a_enabled, mode_a_dispatch_policy, mode_a_timeout_ms, apps) =
            if let Some(ds) = &self.dynamic_state {
                let state = ds.load();
                let count = state
                    .routes
                    .values()
                    .filter(|r| r.mode.is_async_command_receipt())
                    .count();
                let app_summaries = state
                    .apps
                    .iter()
                    .map(|a| crate::admin::api::SpectraAppSummary {
                        id: a.id.clone(),
                        name: a.name.clone(),
                        domains: a.domains.clone(),
                        upstream: a.upstream.clone(),
                    })
                    .collect();
                (
                    count,
                    state.mode_a.enabled,
                    state.mode_a.dispatch_policy.as_str().to_string(),
                    state.mode_a.timeout_ms,
                    app_summaries,
                )
            } else {
                let count = self
                    .routes
                    .values()
                    .filter(|r| r.mode.is_async_command_receipt())
                    .count();
                (
                    count,
                    self.mode_a_enabled,
                    self.mode_a_dispatch_policy.clone(),
                    self.mode_a_timeout_ms,
                    self.apps.clone(),
                )
            };

        let auth_required = std::env::var("SPECTRA_ADMIN_TOKEN")
            .ok()
            .or_else(|| std::env::var("SPECTRA_DEPLOY_TOKEN").ok())
            .or_else(|| std::env::var("SPECTRAGQL_DEPLOY_TOKEN").ok())
            .or_else(|| self.config.deploy_token.clone())
            .map(|t| !t.trim().is_empty())
            .unwrap_or(false);

        let status_resp = AdminStatusResponse {
            service: "spectragql".to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            capabilities: vec![
                "routes".to_string(),
                "schema".to_string(),
                "subscriptions".to_string(),
                "idempotency".to_string(),
                "eventsink".to_string(),
                "traffic".to_string(),
                "workers".to_string(),
                "config".to_string(),
                "dns".to_string(),
                "tokens".to_string(),
                "scheduler".to_string(),
                "asyncapi".to_string(),
                "security".to_string(),
            ],
            uptime_seconds: self.start_time.elapsed().as_secs(),
            sync_enabled: mode_a_enabled,
            sync_dispatch_policy: mode_a_dispatch_policy.clone(),
            sync_timeout_ms: mode_a_timeout_ms,
            async_routes_count: async_count,
            mode_a_enabled,
            mode_a_dispatch_policy,
            mode_a_timeout_ms,
            mode_b_routes_count: async_count,
            broker_method: self.broker_method.clone(),
            broker_addr: self.broker_addr.clone(),
            broker_status: "online".to_string(),
            apps,
            auth_required,
        };
        self.respond_json(session, 200, &status_resp).await
    }

    async fn handle_routes(&self, session: &mut Session) -> pingora::Result<bool> {
        let (routes, named_upstreams, mode_a_dispatch_policy) = if let Some(ds) = &self.dynamic_state {
            let state = ds.load();
            (state.routes.clone(), state.named_upstreams.clone(), state.mode_a.dispatch_policy.as_str().to_string())
        } else {
            (self.routes.clone(), self.named_upstreams.clone(), self.mode_a_dispatch_policy.clone())
        };

        let mut route_entries = Vec::new();
        for (name, r) in routes.iter() {
            let target_name = r.upstream.clone().unwrap_or_else(|| "default".to_string());
            let target_addr = named_upstreams
                .get(&target_name)
                .map(|a| a.to_string())
                .unwrap_or_else(|| self.default_upstream_addr.clone());

            let (dispatch_policy, is_policy_override) = match r.mode {
                crate::core::types::ExecutionStrategy::AsyncCommandReceipt => {
                    ("event_sink".to_string(), false)
                }
                crate::core::types::ExecutionStrategy::SyncUpstreamExecution => {
                    if let Some(policy) = r.dispatch_policy {
                        (policy.as_str().to_string(), true)
                    } else {
                        (mode_a_dispatch_policy.clone(), false)
                    }
                }
            };

            route_entries.push(AdminRouteEntry {
                name: name.clone(),
                operation: r.operation.clone(),
                mode: r.mode.display_name().to_string(),
                upstream: target_name,
                upstream_addr: target_addr,
                receipt_status: r.receipt_status.clone(),
                enabled: r.enabled,
                dispatch_policy,
                is_policy_override,
                interceptors: r.interceptors.clone(),
            });
        }
        route_entries.sort_by(|a, b| a.name.cmp(&b.name));

        let mut named_upstreams_list = Vec::new();
        for (name, addr) in named_upstreams.iter() {
            named_upstreams_list.push(AdminNamedUpstream {
                name: name.clone(),
                addr: addr.to_string(),
            });
        }
        named_upstreams_list.sort_by(|a, b| a.name.cmp(&b.name));

        let default_addr = named_upstreams
            .get("default")
            .map(|a| a.to_string())
            .unwrap_or_else(|| self.default_upstream_addr.clone());

        let routes_resp = AdminRoutesResponse {
            default_upstream: self.default_upstream_name.clone(),
            default_upstream_addr: default_addr,
            named_upstreams: named_upstreams_list,
            routes: route_entries,
        };
        self.respond_json(session, 200, &routes_resp).await
    }

    async fn handle_schema(&self, session: &mut Session) -> pingora::Result<bool> {
        if let Some(coverage) = self.schema_inspector.get_coverage().await {
            return self.respond_json(session, 200, &coverage).await;
        }

        // Read live routes & upstream from DynamicGatewayState when available
        let (routes, upstream_addr) = if let Some(ds) = &self.dynamic_state {
            let state = ds.load();
            let addr = state
                .named_upstreams
                .get("default")
                .map(|a| a.to_string())
                .unwrap_or_else(|| self.default_upstream_addr.clone());
            (state.routes.clone(), addr)
        } else {
            (self.routes.clone(), self.default_upstream_addr.clone())
        };

        // Attempt on-demand refresh
        let upstream_url = format!("http://{}/graphql", upstream_addr);
        match self
            .schema_inspector
            .refresh(&upstream_url, &routes)
            .await
        {
            Ok(coverage) => self.respond_json(session, 200, &coverage).await,
            Err(err) => {
                let err_body = serde_json::json!({
                    "error": "Upstream Introspection Unavailable",
                    "details": err,
                    "upstream_url": upstream_url,
                    "suggestion": "Ensure the upstream GraphQL service is running and accessible."
                });
                self.respond_json(session, 502, &err_body).await
            }
        }
    }

    async fn handle_schema_refresh(&self, session: &mut Session) -> pingora::Result<bool> {
        let upstream_url = format!("http://{}/graphql", self.default_upstream_addr);
        match self
            .schema_inspector
            .refresh(&upstream_url, &self.routes)
            .await
        {
            Ok(coverage) => {
                self.asyncapi_generator.invalidate();
                self.respond_json(session, 200, &coverage).await
            }
            Err(err) => {
                let err_body = serde_json::json!({
                    "error": "Introspection Refresh Failed",
                    "details": err,
                    "upstream_url": upstream_url
                });
                self.respond_json(session, 502, &err_body).await
            }
        }
    }

    async fn handle_asyncapi(&self, session: &mut Session) -> pingora::Result<bool> {
        let introspection = self.schema_inspector.get_introspection().await;
        let doc = self.asyncapi_generator.get_or_generate(
            &self.routes,
            &self.broker_method,
            &self.broker_addr,
            &self.apps,
            introspection.as_ref(),
            None,
        );
        self.respond_json(session, 200, &*doc).await
    }

    async fn handle_subscriptions(
        &self,
        session: &mut Session,
        subscription_hub: &SubscriptionHub,
    ) -> pingora::Result<bool> {
        let active_conns = subscription_hub.active_connection_count().await;
        let active_topics = subscription_hub.active_topics().await;

        let subs_resp = AdminSubscriptionsResponse {
            enabled: true,
            active_connections: active_conns,
            topic_prefix: "spectra".to_string(),
            active_topics_count: active_topics.len(),
            active_topics,
        };
        self.respond_json(session, 200, &subs_resp).await
    }

    async fn handle_idempotency(
        &self,
        session: &mut Session,
        idempotency_engine: &IdempotencyEngine,
    ) -> pingora::Result<bool> {
        let idemp_resp = AdminIdempotencyResponse {
            backend: idempotency_engine.backend_name().to_string(),
            ttl_secs: idempotency_engine.ttl_secs(),
            max_capacity: idempotency_engine.max_capacity(),
            active_records: idempotency_engine.active_record_count(),
        };
        self.respond_json(session, 200, &idemp_resp).await
    }

    async fn handle_eventsink(&self, session: &mut Session) -> pingora::Result<bool> {
        let mut eventsink_resp = self.eventsink_inspector.inspect().await;

        // Merge active workers reporting via Telemetry API into consumer list if not already present
        for worker in self.worker_registry.get_active_workers() {
            if !eventsink_resp.consumers.iter().any(|c| c.name == worker.worker_id) {
                eventsink_resp.consumers.push(ConsumerMetrics {
                    name: worker.worker_id.clone(),
                    stream_name: worker.stream.clone(),
                    created: format!("via Telemetry API (uptime {}s)", worker.uptime_seconds),
                    filter_subject: Some(format!("{}.*", worker.stream)),
                    num_pending: 0,
                    num_ack_pending: 0,
                    num_redelivered: 0,
                    num_waiting: 0,
                    ack_floor_seq: 0,
                    last_delivered_seq: worker.processed_events,
                    push_bound: worker.status != "offline",
                    status: Some(worker.status.clone()),
                });
            }
        }

        self.respond_json(session, 200, &eventsink_resp).await
    }

    async fn handle_traffic(&self, session: &mut Session) -> pingora::Result<bool> {
        let app_param = session
            .req_header()
            .uri
            .query()
            .and_then(|q| {
                q.split('&').find_map(|pair| {
                    let mut parts = pair.split('=');
                    if parts.next()? == "app" {
                        parts.next()
                    } else {
                        None
                    }
                })
            });
        let traffic_resp = self.traffic_recorder.get_response_with_filter(50, app_param);
        self.respond_json(session, 200, &traffic_resp).await
    }

    async fn handle_traffic_clear(&self, session: &mut Session) -> pingora::Result<bool> {
        self.traffic_recorder.clear();
        let clear_resp = serde_json::json!({ "status": "cleared" });
        self.respond_json(session, 200, &clear_resp).await
    }

    async fn handle_telemetry_report(&self, session: &mut Session) -> pingora::Result<bool> {
        let mut body_bytes = Vec::new();
        while let Some(chunk) = session.read_request_body().await? {
            body_bytes.extend_from_slice(&chunk);
            if body_bytes.len() > 1024 * 1024 {
                break;
            }
        }

        match serde_json::from_slice::<crate::admin::WorkerTelemetryReport>(&body_bytes) {
            Ok(report) => {
                log::debug!(
                    "Received telemetry report from worker '{}' (status: {:?}, logs: {})",
                    report.worker_id,
                    report.status,
                    report.logs.as_ref().map(|l| l.len()).unwrap_or(0)
                );
                self.worker_registry.record_report(report);
                let ok_resp = serde_json::json!({ "status": "accepted" });
                self.respond_json(session, 200, &ok_resp).await
            }
            Err(err) => {
                let err_resp = serde_json::json!({
                    "error": "Invalid telemetry report JSON",
                    "details": err.to_string()
                });
                self.respond_json(session, 400, &err_resp).await
            }
        }
    }

    async fn handle_workers(&self, session: &mut Session) -> pingora::Result<bool> {
        let app_param = session
            .req_header()
            .uri
            .query()
            .and_then(|q| {
                q.split('&').find_map(|pair| {
                    let mut parts = pair.split('=');
                    if parts.next()? == "app" {
                        parts.next()
                    } else {
                        None
                    }
                })
            });
        let mut workers = self.worker_registry.get_active_workers_with_filter(app_param);
        if workers.is_empty() {
            // Zero-Touch Broker-Native Discovery: Synthesize worker summaries from broker consumers
            let eventsink_resp = self.eventsink_inspector.inspect().await;
            for c in eventsink_resp.consumers {
                let status = c.status.clone().unwrap_or_else(|| c.compute_status());
                workers.push(crate::admin::WorkerSummary {
                    worker_id: c.name,
                    app_id: None,
                    sink: eventsink_resp.broker_type.clone(),
                    stream: c.stream_name,
                    status,
                    uptime_seconds: 0,
                    processed_events: c.ack_floor_seq,
                    total_errors: c.num_redelivered as u64,
                    last_seen_secs_ago: 0,
                });
            }
        }
        self.respond_json(session, 200, &workers).await
    }

    async fn handle_worker_logs(&self, session: &mut Session, worker_id: &str) -> pingora::Result<bool> {
        if !worker_id.is_empty() {
            // 1. Check in-memory WorkerRegistry first (works for all sinks: NATS, Kafka, Redis, SierraDB, Iggy)
            if let Some(logs_data) = self.worker_registry.get_worker_logs(worker_id, 100) {
                return self.respond_json(session, 200, &logs_data).await;
            }

            // 2. Fallback to native broker query (e.g. NATS Request-Reply SWTP)
            match self.eventsink_inspector.query_worker_logs(worker_id, 100).await {
                Ok(logs_data) => return self.respond_json(session, 200, &logs_data).await,
                Err(err) => {
                    let err_body = serde_json::json!({
                        "workerId": worker_id,
                        "status": "unavailable",
                        "error": err
                    });
                    return self.respond_json(session, 502, &err_body).await;
                }
            }
        }
        self.handle_not_found(session, &format!("/admin/api/v1/workers/{}/logs", worker_id)).await
    }

    fn is_admin_bind_loopback(&self) -> bool {
        self.config
            .bind_addr
            .parse::<std::net::SocketAddr>()
            .map(|a| a.ip().is_loopback())
            .unwrap_or(false)
    }

    fn is_write_authorized(&self, session: &Session) -> bool {
        let client_ip = match extract_client_ip(session) {
            Some(ip) => ip,
            None => return false,
        };
        self.is_authorized_for_client(session, &client_ip)
    }

    fn is_authorized_for_client(&self, session: &Session, client_ip: &IpAddr) -> bool {
        let expected_token = std::env::var("SPECTRA_ADMIN_TOKEN")
            .ok()
            .or_else(|| std::env::var("SPECTRA_DEPLOY_TOKEN").ok())
            .or_else(|| std::env::var("SPECTRAGQL_DEPLOY_TOKEN").ok())
            .or_else(|| self.config.deploy_token.clone());

        let expected = match expected_token {
            Some(t) if !t.trim().is_empty() => t,
            _ => {
                // Bind-aware fail-closed policy:
                // Only allow unauthenticated admin access when bound exclusively to loopback
                // AND the request originates from loopback. Non-loopback binds (e.g. 0.0.0.0)
                // fail closed until SPECTRA_ADMIN_TOKEN or SPECTRA_DEPLOY_TOKEN is configured.
                if self.is_admin_bind_loopback() && client_ip.is_loopback() {
                    return true;
                }
                log::warn!(
                    "Rejected unauthenticated admin request on non-loopback bind '{}' (set SPECTRA_ADMIN_TOKEN)",
                    self.config.bind_addr
                );
                return false;
            }
        };

        let req_header = session.req_header();
        let auth_val = req_header
            .headers
            .get(http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|h| h.strip_prefix("Bearer ").or_else(|| h.strip_prefix("bearer ")))
            .or_else(|| {
                req_header
                    .headers
                    .get("x-spectra-admin-token")
                    .and_then(|v| v.to_str().ok())
            })
            .or_else(|| {
                req_header
                    .headers
                    .get("x-spectra-deploy-token")
                    .and_then(|v| v.to_str().ok())
            })
            .or_else(|| {
                req_header
                    .headers
                    .get("x-spectra-deploy-key")
                    .and_then(|v| v.to_str().ok())
            });

        match auth_val {
            Some(provided) => constant_time_eq(provided.trim().as_bytes(), expected.trim().as_bytes()),
            None => false,
        }
    }

    async fn handle_config_get(&self, session: &mut Session) -> pingora::Result<bool> {
        let backend = self
            .config_store
            .as_ref()
            .map(|cs| cs.backend_name().to_string())
            .unwrap_or_else(|| "memory".to_string());
        let descriptor = self
            .config_store
            .as_ref()
            .map(|cs| cs.descriptor())
            .unwrap_or_else(|| "in-memory (ephemeral)".to_string());

        let (version, updated_at_epoch_ms, hash, content) = if let Some(ds) = &self.dynamic_state {
            let state = ds.load();
            (
                state.version,
                state.updated_at_epoch_ms,
                state.config_hash.clone(),
                state.raw_config.as_ref().clone(),
            )
        } else {
            let raw = if let Some(store) = &self.config_store {
                store.load_config().await.ok().flatten().unwrap_or_default()
            } else {
                String::new()
            };
            (1, 0, String::new(), raw)
        };

        let resp = AdminConfigResponse {
            backend,
            descriptor,
            version,
            updated_at_epoch_ms,
            hash,
            content: redact_toml_secrets(&content),
        };
        self.respond_json(session, 200, &resp).await
    }

    async fn handle_config_validate(&self, session: &mut Session) -> pingora::Result<bool> {
        let mut body_bytes = Vec::new();
        while let Some(chunk) = session.read_request_body().await? {
            body_bytes.extend_from_slice(&chunk);
            if body_bytes.len() > 2 * 1024 * 1024 {
                break;
            }
        }

        let content = match serde_json::from_slice::<AdminConfigValidateRequest>(&body_bytes) {
            Ok(req) => req.content,
            Err(_) => match String::from_utf8(body_bytes) {
                Ok(s) => s,
                Err(_) => {
                    let resp = AdminConfigValidateResponse {
                        valid: false,
                        errors: vec!["Request body is neither valid JSON nor valid UTF-8".to_string()],
                        warnings: vec![],
                        summary: None,
                    };
                    return self.respond_json(session, 400, &resp).await;
                }
            },
        };

        match SpectraConfig::from_toml_str(&content) {
            Ok(cfg) => {
                let mut warnings = Vec::new();

                if let Err(e) = cfg.resolve_all_upstreams() {
                    warnings.push(format!("Upstream resolution warning: {}", e));
                }

                for (name, r) in &cfg.gql.routes {
                    if !r.enabled {
                        warnings.push(format!("Route '{}' ({}) is disabled", name, r.operation));
                    }
                }

                let summary = AdminConfigSummary {
                    apps_count: cfg.apps.len(),
                    routes_count: cfg.gql.routes.len(),
                    named_upstreams_count: cfg.upstreams.len(),
                    interceptors_count: cfg.interceptors.len(),
                    broker_method: cfg.gql_dispatch().method.clone(),
                    broker_addr: cfg.gql_dispatch().addr.clone(),
                };

                let resp = AdminConfigValidateResponse {
                    valid: true,
                    errors: vec![],
                    warnings,
                    summary: Some(summary),
                };
                self.respond_json(session, 200, &resp).await
            }
            Err(e) => {
                let resp = AdminConfigValidateResponse {
                    valid: false,
                    errors: vec![e.to_string()],
                    warnings: vec![],
                    summary: None,
                };
                self.respond_json(session, 200, &resp).await
            }
        }
    }

    async fn handle_config_update(&self, session: &mut Session) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let mut body_bytes = Vec::new();
        while let Some(chunk) = session.read_request_body().await? {
            body_bytes.extend_from_slice(&chunk);
            if body_bytes.len() > 2 * 1024 * 1024 {
                break;
            }
        }

        let (content, reload) = match serde_json::from_slice::<AdminConfigUpdateRequest>(&body_bytes) {
            Ok(req) => (req.content, req.reload),
            Err(_) => match String::from_utf8(body_bytes) {
                Ok(s) => (s, true),
                Err(_) => {
                    let body = serde_json::json!({
                        "error": "Bad Request",
                        "message": "Request body is neither valid JSON nor valid UTF-8"
                    });
                    return self.respond_json(session, 400, &body).await;
                }
            },
        };

        let parsed_cfg = match SpectraConfig::from_toml_str(&content) {
            Ok(cfg) => cfg,
            Err(e) => {
                let body = serde_json::json!({
                    "error": "Invalid Configuration",
                    "message": format!("Configuration parsing error: {}", e)
                });
                return self.respond_json(session, 400, &body).await;
            }
        };

        if let Some(store) = &self.config_store {
            if let Err(e) = store.save_config(&content).await {
                log::error!("Failed to persist configuration to store: {}", e);
                let body = serde_json::json!({
                    "error": "Storage Error",
                    "message": format!("Failed to persist configuration to store: {}", e)
                });
                return self.respond_json(session, 500, &body).await;
            }
        }

        let (version, hash, updated_at) = if reload {
            if let Some(dynamic_state) = &self.dynamic_state {
                let prev = dynamic_state.load();
                let new_version = prev.version + 1;
                if let Some(ref registry) = self.service_tokens {
                    registry.replace_from_config(&parsed_cfg.service_tokens);
                }
                let state_res = if let Some(ref registry) = self.service_tokens {
                    DynamicGatewayState::new_from_config_with_tokens(
                        &parsed_cfg,
                        content,
                        new_version,
                        registry.clone(),
                    )
                } else {
                    DynamicGatewayState::new_from_config(&parsed_cfg, content, new_version)
                };
                match state_res {
                    Ok(new_state) => {
                        let v = new_state.version;
                        let h = new_state.config_hash.clone();
                        let u = new_state.updated_at_epoch_ms;
                        dynamic_state.store(Arc::new(new_state));
                        log::info!("Admin: Hot-reloaded configuration to version #{}", v);
                        (v, h, u)
                    }
                    Err(e) => {
                        log::error!("Hot reload failed after persisting config: {}", e);
                        let body = serde_json::json!({
                            "error": "Reload Error",
                            "message": format!("Configuration saved to store, but hot-reload failed: {}", e)
                        });
                        return self.respond_json(session, 500, &body).await;
                    }
                }
            } else {
                (1, "untracked".to_string(), 0)
            }
        } else {
            let (v, h, u) = if let Some(ds) = &self.dynamic_state {
                let s = ds.load();
                (s.version, s.config_hash.clone(), s.updated_at_epoch_ms)
            } else {
                (1, "untracked".to_string(), 0)
            };
            (v, h, u)
        };

        if reload {
            self.asyncapi_generator.invalidate();
        }

        let resp = AdminConfigUpdateResponse {
            success: true,
            version,
            hash,
            updated_at_epoch_ms: updated_at,
            reloaded: reload,
            message: if reload {
                "Configuration saved and runtime hot-reloaded successfully".to_string()
            } else {
                "Configuration saved to store (hot-reload skipped)".to_string()
            },
        };
        self.respond_json(session, 200, &resp).await
    }

    async fn handle_config_reload(&self, session: &mut Session) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let store = match &self.config_store {
            Some(s) => s,
            None => {
                let body = serde_json::json!({
                    "error": "No Config Store",
                    "message": "No persistent config store is configured on this gateway instance"
                });
                return self.respond_json(session, 400, &body).await;
            }
        };

        let content = match store.load_config().await {
            Ok(Some(c)) => c,
            Ok(None) => {
                let body = serde_json::json!({
                    "error": "Not Found",
                    "message": "No configuration found in persistent store"
                });
                return self.respond_json(session, 404, &body).await;
            }
            Err(e) => {
                let body = serde_json::json!({
                    "error": "Storage Error",
                    "message": format!("Failed to read configuration from store: {}", e)
                });
                return self.respond_json(session, 500, &body).await;
            }
        };

        let parsed_cfg = match SpectraConfig::from_toml_str(&content) {
            Ok(cfg) => cfg,
            Err(e) => {
                let body = serde_json::json!({
                    "error": "Invalid Configuration In Store",
                    "message": format!("Configuration in store failed parsing: {}", e)
                });
                return self.respond_json(session, 500, &body).await;
            }
        };

        let (version, hash, updated_at) = if let Some(dynamic_state) = &self.dynamic_state {
            let prev = dynamic_state.load();
            let new_version = prev.version + 1;
            if let Some(ref registry) = self.service_tokens {
                registry.replace_from_config(&parsed_cfg.service_tokens);
            }
            let state_res = if let Some(ref registry) = self.service_tokens {
                DynamicGatewayState::new_from_config_with_tokens(
                    &parsed_cfg,
                    content,
                    new_version,
                    registry.clone(),
                )
            } else {
                DynamicGatewayState::new_from_config(&parsed_cfg, content, new_version)
            };
            match state_res {
                Ok(new_state) => {
                    let v = new_state.version;
                    let h = new_state.config_hash.clone();
                    let u = new_state.updated_at_epoch_ms;
                    dynamic_state.store(Arc::new(new_state));
                    self.asyncapi_generator.invalidate();
                    log::info!("Admin: Hot-reloaded configuration from persistent store to version #{}", v);
                    (v, h, u)
                }
                Err(e) => {
                    let body = serde_json::json!({
                        "error": "Reload Error",
                        "message": format!("Failed to apply configuration from store: {}", e)
                    });
                    return self.respond_json(session, 500, &body).await;
                }
            }
        } else {
            (1, "untracked".to_string(), 0)
        };

        let resp = AdminConfigReloadResponse {
            success: true,
            version,
            hash,
            updated_at_epoch_ms: updated_at,
            reloaded: true,
            message: "Configuration reloaded from store and hot-swapped into gateway runtime".to_string(),
        };
        self.respond_json(session, 200, &resp).await
    }

    async fn handle_dns_status(&self, session: &mut Session) -> pingora::Result<bool> {
        let resp = if let Some(dynamic_state) = &self.dynamic_state {
            DynamicGatewayState::get_dns_status(dynamic_state)
        } else {
            crate::admin::api::AdminDnsStatusResponse {
                enabled: false,
                interval_secs: 0,
                total_upstreams: 0,
                upstreams: vec![],
            }
        };
        self.respond_json(session, 200, &resp).await
    }

    async fn handle_dns_rescan(&self, session: &mut Session) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let resp = if let Some(dynamic_state) = &self.dynamic_state {
            match DynamicGatewayState::rescan_dns(dynamic_state) {
                Ok(res) => res,
                Err(e) => {
                    log::error!("DNS rescan failed: {}", e);
                    let body = serde_json::json!({
                        "error": "DNS Rescan Failed",
                        "message": format!("DNS rescan encountered an error: {}", e)
                    });
                    return self.respond_json(session, 500, &body).await;
                }
            }
        } else {
            let body = serde_json::json!({
                "error": "No Dynamic State",
                "message": "Dynamic gateway state is not initialized"
            });
            return self.respond_json(session, 500, &body).await;
        };

        self.respond_json(session, 200, &resp).await
    }

    async fn handle_auth_verify(&self, session: &mut Session) -> pingora::Result<bool> {
        let auth_required = std::env::var("SPECTRA_ADMIN_TOKEN")
            .ok()
            .or_else(|| std::env::var("SPECTRA_DEPLOY_TOKEN").ok())
            .or_else(|| std::env::var("SPECTRAGQL_DEPLOY_TOKEN").ok())
            .or_else(|| self.config.deploy_token.clone())
            .map(|t| !t.trim().is_empty())
            .unwrap_or(false);

        if self.is_write_authorized(session) {
            let body = serde_json::json!({
                "authenticated": true,
                "auth_required": auth_required,
                "message": if auth_required {
                    "Admin token verified successfully"
                } else {
                    "Admin write operations open (no SPECTRA_ADMIN_TOKEN configured)"
                }
            });
            self.respond_json(session, 200, &body).await
        } else {
            let body = serde_json::json!({
                "authenticated": false,
                "auth_required": auth_required,
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            self.respond_json(session, 401, &body).await
        }
    }

    async fn handle_tokens_list(&self, session: &mut Session) -> pingora::Result<bool> {
        let tokens = if let Some(registry) = &self.service_tokens {
            registry.list_tokens()
        } else {
            vec![]
        };
        self.respond_json(session, 200, &tokens).await
    }

    /// Persists the current in-memory `ServiceTokenRegistry` back to the active `ConfigStore`
    /// and updates `DynamicGatewayState`'s raw TOML snapshot, version, and config hash.
    async fn persist_service_tokens(&self) -> (bool, Option<u64>) {
        let (store, registry) = match (&self.config_store, &self.service_tokens) {
            (Some(s), Some(r)) => (s, r),
            _ => return (false, None),
        };

        let tokens = registry.export_configs();

        let base_raw = if let Some(ds) = &self.dynamic_state {
            let s = ds.load();
            if !s.raw_config.is_empty() {
                s.raw_config.as_ref().clone()
            } else {
                store.load_config().await.ok().flatten().unwrap_or_default()
            }
        } else {
            store.load_config().await.ok().flatten().unwrap_or_default()
        };

        let updated_toml = match crate::core::service_tokens::sync_service_tokens_in_toml(&base_raw, &tokens) {
            Ok(t) => t,
            Err(e) => {
                log::error!("Failed to serialize service tokens into TOML: {}", e);
                return (false, None);
            }
        };

        // Validate resulting TOML before persisting
        if !base_raw.trim().is_empty() {
            if let Err(e) = SpectraConfig::from_toml_str(&updated_toml) {
                log::error!("Generated TOML after service token sync failed validation: {}", e);
                return (false, None);
            }
        }

        if let Err(e) = store.save_config(&updated_toml).await {
            log::error!("Failed to persist service tokens to ConfigStore: {}", e);
            return (false, None);
        }

        let new_version = if let Some(ds) = &self.dynamic_state {
            use sha2::Digest;
            let prev = ds.load();
            let mut next = (**prev).clone();
            next.version = prev.version + 1;
            next.config_hash = format!("{:x}", sha2::Sha256::digest(updated_toml.as_bytes()));
            next.updated_at_epoch_ms = now_epoch_ms();
            next.raw_config = Arc::new(updated_toml);
            let v = next.version;
            ds.store(Arc::new(next));
            Some(v)
        } else {
            None
        };

        (true, new_version)
    }

    async fn handle_token_create(&self, session: &mut Session) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let mut body_bytes = Vec::new();
        while let Some(chunk) = session.read_request_body().await? {
            body_bytes.extend_from_slice(&chunk);
            if body_bytes.len() > 1024 * 1024 {
                break;
            }
        }

        let req = match serde_json::from_slice::<crate::admin::api::AdminCreateServiceTokenRequest>(&body_bytes) {
            Ok(r) => r,
            Err(e) => {
                let body = serde_json::json!({
                    "error": "Bad Request",
                    "message": format!("Invalid JSON request: {}", e)
                });
                return self.respond_json(session, 400, &body).await;
            }
        };

        if req.name.trim().is_empty() {
            let body = serde_json::json!({
                "error": "Bad Request",
                "message": "Field 'name' is required"
            });
            return self.respond_json(session, 400, &body).await;
        }

        let registry = match &self.service_tokens {
            Some(r) => r,
            None => {
                let body = serde_json::json!({
                    "error": "Internal Error",
                    "message": "Service token registry is not initialized"
                });
                return self.respond_json(session, 500, &body).await;
            }
        };

        let (cfg, secret) = registry.create_token_with_upstreams(
            &req.name,
            req.app_id,
            req.allowed_upstreams,
            req.allowed_operations,
        );
        let (persisted, config_version) = self.persist_service_tokens().await;
        let resp = crate::admin::api::AdminCreateServiceTokenResponse {
            token: cfg.to_summary(),
            secret,
            persisted,
            config_version,
        };
        self.respond_json(session, 201, &resp).await
    }

    async fn handle_token_revoke(&self, session: &mut Session, token_id: &str) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let registry = match &self.service_tokens {
            Some(r) => r,
            None => {
                let body = serde_json::json!({
                    "error": "Internal Error",
                    "message": "Service token registry is not initialized"
                });
                return self.respond_json(session, 500, &body).await;
            }
        };

        if registry.revoke_token(token_id) {
            let (persisted, config_version) = self.persist_service_tokens().await;
            let resp = crate::admin::api::AdminRevokeTokenResponse {
                success: true,
                id: token_id.to_string(),
                revoked: true,
                persisted,
                config_version,
            };
            self.respond_json(session, 200, &resp).await
        } else {
            let body = serde_json::json!({
                "error": "Not Found",
                "message": format!("Token with ID '{}' not found", token_id)
            });
            self.respond_json(session, 404, &body).await
        }
    }

    async fn handle_token_delete(&self, session: &mut Session, token_id: &str) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let registry = match &self.service_tokens {
            Some(r) => r,
            None => {
                let body = serde_json::json!({
                    "error": "Internal Error",
                    "message": "Service token registry is not initialized"
                });
                return self.respond_json(session, 500, &body).await;
            }
        };

        if registry.delete_token(token_id) {
            let (persisted, config_version) = self.persist_service_tokens().await;
            let body = serde_json::json!({
                "success": true,
                "deleted": true,
                "id": token_id,
                "persisted": persisted,
                "config_version": config_version
            });
            self.respond_json(session, 200, &body).await
        } else {
            let body = serde_json::json!({
                "error": "Not Found",
                "message": format!("Token with ID '{}' not found", token_id)
            });
            self.respond_json(session, 404, &body).await
        }
    }

    async fn handle_scheduler_status(&self, session: &mut Session) -> pingora::Result<bool> {
        let host_header = session
            .req_header()
            .headers
            .get("host")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("localhost:8000");
        let default_target = format!("http://{}/graphql", host_header);

        if let Some(client) = &self.scheduler {
            let available = client.is_available().await;
            let jobs = if available {
                client.list_jobs().await.unwrap_or_default()
            } else {
                vec![]
            };
            let resp = crate::admin::api::AdminSchedulerStatusResponse {
                enabled: client.config.enabled,
                url: client.config.url.clone(),
                available,
                target_gateway_url: client.resolve_target_gateway_url(&format!("http://{}", host_header)),
                total_jobs: jobs.len(),
            };
            self.respond_json(session, 200, &resp).await
        } else {
            let resp = crate::admin::api::AdminSchedulerStatusResponse {
                enabled: false,
                url: String::new(),
                available: false,
                target_gateway_url: default_target,
                total_jobs: 0,
            };
            self.respond_json(session, 200, &resp).await
        }
    }

    async fn handle_schedules_list(&self, session: &mut Session) -> pingora::Result<bool> {
        if let Some(client) = &self.scheduler {
            match client.list_jobs().await {
                Ok(jobs) => self.respond_json(session, 200, &jobs).await,
                Err(e) => {
                    let body = serde_json::json!({
                        "error": "Scheduler Unavailable",
                        "message": format!("Failed to reach scheduler at {}: {}", client.config.url, e)
                    });
                    self.respond_json(session, 502, &body).await
                }
            }
        } else {
            let body = serde_json::json!({
                "error": "Scheduler Disabled",
                "message": "Dkron scheduler integration is not enabled in spectra.toml (set [scheduler] enabled = true or SPECTRA_SCHEDULER_ENABLED=true)"
            });
            self.respond_json(session, 400, &body).await
        }
    }

    async fn handle_schedule_create(&self, session: &mut Session) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let client = match &self.scheduler {
            Some(c) => c,
            None => {
                let body = serde_json::json!({
                    "error": "Scheduler Disabled",
                    "message": "Dkron scheduler integration is not enabled in spectra.toml"
                });
                return self.respond_json(session, 400, &body).await;
            }
        };

        let mut body_bytes = Vec::new();
        while let Some(chunk) = session.read_request_body().await? {
            body_bytes.extend_from_slice(&chunk);
            if body_bytes.len() > 1024 * 1024 {
                break;
            }
        }

        let req: crate::admin::api::AdminScheduleCreateRequest = match serde_json::from_slice(&body_bytes) {
            Ok(r) => r,
            Err(e) => {
                let body = serde_json::json!({
                    "error": "Bad Request",
                    "message": format!("Invalid JSON request: {}", e)
                });
                return self.respond_json(session, 400, &body).await;
            }
        };

        if req.name.trim().is_empty() || req.schedule.trim().is_empty() {
            let body = serde_json::json!({
                "error": "Bad Request",
                "message": "Fields 'name' and 'schedule' are required"
            });
            return self.respond_json(session, 400, &body).await;
        }

        let host_header = session
            .req_header()
            .headers
            .get("host")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("localhost:8000");
        let default_gw = format!("http://{}", host_header);

        match client.create_or_update_job(&req, &default_gw).await {
            Ok(summary) => self.respond_json(session, 201, &summary).await,
            Err(e) => {
                let body = serde_json::json!({
                    "error": "Scheduler Error",
                    "message": format!("Failed to create schedule: {}", e)
                });
                self.respond_json(session, 502, &body).await
            }
        }
    }

    async fn handle_schedule_run(&self, session: &mut Session, job_name: &str) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let client = match &self.scheduler {
            Some(c) => c,
            None => {
                let body = serde_json::json!({
                    "error": "Scheduler Disabled",
                    "message": "Dkron scheduler integration is not enabled"
                });
                return self.respond_json(session, 400, &body).await;
            }
        };

        match client.run_job(job_name).await {
            Ok(resp) => self.respond_json(session, 200, &resp).await,
            Err(e) => {
                let body = serde_json::json!({
                    "error": "Scheduler Error",
                    "message": format!("Failed to trigger job '{}': {}", job_name, e)
                });
                self.respond_json(session, 502, &body).await
            }
        }
    }

    async fn handle_schedule_delete(&self, session: &mut Session, job_name: &str) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let client = match &self.scheduler {
            Some(c) => c,
            None => {
                let body = serde_json::json!({
                    "error": "Scheduler Disabled",
                    "message": "Dkron scheduler integration is not enabled"
                });
                return self.respond_json(session, 400, &body).await;
            }
        };

        match client.delete_job(job_name).await {
            Ok(true) => {
                let body = serde_json::json!({
                    "success": true,
                    "deleted": true,
                    "name": job_name
                });
                self.respond_json(session, 200, &body).await
            }
            Ok(false) => {
                let body = serde_json::json!({
                    "error": "Not Found",
                    "message": format!("Job '{}' not found in scheduler", job_name)
                });
                self.respond_json(session, 404, &body).await
            }
            Err(e) => {
                let body = serde_json::json!({
                    "error": "Scheduler Error",
                    "message": format!("Failed to delete job '{}': {}", job_name, e)
                });
                self.respond_json(session, 502, &body).await
            }
        }
    }

    /// Builds a sanitized, non-secret summary of active RBAC policies, OIDC/JWKS config,
    /// UpstreamPool Zero-Trust access rules, and M2M Service Token counts.
    pub fn build_security_summary(&self) -> crate::admin::api::AdminSecuritySummaryResponse {
        use crate::admin::api::{
            AdminRbacInterceptorSummary, AdminSecuritySummaryResponse, AdminUpstreamAccessSummary,
            AdminUpstreamPoolSecuritySummary,
        };
        use crate::core::config::InterceptorType;

        let parsed_cfg = self
            .dynamic_state
            .as_ref()
            .and_then(|ds| {
                let raw = ds.load().raw_config.clone();
                if raw.is_empty() {
                    None
                } else {
                    SpectraConfig::from_toml_str(&raw).ok()
                }
            });

        let global_interceptors = parsed_cfg
            .as_ref()
            .map(|c| c.gql.interceptors.clone())
            .unwrap_or_default();

        let mut rbac_interceptors = Vec::new();
        if let Some(ref cfg) = parsed_cfg {
            for (name, ic) in &cfg.interceptors {
                if matches!(ic.interceptor_type, InterceptorType::Rbac | InterceptorType::Auth) {
                    let provider_type = if ic.jwks_url.is_some() {
                        "jwks".to_string()
                    } else if ic.secret.is_some() {
                        "hmac".to_string()
                    } else {
                        "service_tokens_only".to_string()
                    };
                    rbac_interceptors.push(AdminRbacInterceptorSummary {
                        name: name.clone(),
                        mutations_default: ic
                            .mutations_default
                            .clone()
                            .unwrap_or_else(|| "audit_only".to_string()),
                        queries_default: ic
                            .queries_default
                            .clone()
                            .unwrap_or_else(|| "pass_all".to_string()),
                        provider_type,
                        jwks_url: ic.jwks_url.clone(),
                        unauthenticated_ops: ic.unauthenticated_ops.clone().unwrap_or_default(),
                        roles: ic.roles.clone().unwrap_or_default(),
                        subject_path: ic
                            .subject_path
                            .clone()
                            .unwrap_or_else(|| "sub".to_string()),
                        tenant_path: ic.tenant_path.clone(),
                        roles_path: ic
                            .roles_path
                            .clone()
                            .unwrap_or_else(|| "roles".to_string()),
                        permissions_path: ic.permissions_path.clone(),
                    });
                }
            }
            rbac_interceptors.sort_by(|a, b| a.name.cmp(&b.name));
        }

        // Gather live UpstreamPool security posture (deduplicated by pool key)
        let mut upstream_pools = Vec::new();
        if let Some(ds) = &self.dynamic_state {
            let state = ds.load();
            let mut seen = std::collections::HashSet::new();
            for (key, pool) in state.upstream_pools.iter() {
                if !seen.insert(pool.name.clone()) && key != "default" {
                    continue;
                }
                let access_summary = parsed_cfg
                    .as_ref()
                    .and_then(|cfg| {
                        if key == "default" {
                            cfg.gql_upstream().access.as_ref()
                        } else {
                            cfg.upstreams.get(key).and_then(|u| u.access.as_ref())
                        }
                    })
                    .map(|a| AdminUpstreamAccessSummary {
                        policy: format!("{:?}", a.policy),
                        require_auth: a.require_auth,
                        allowed_roles: a.allowed_roles.clone(),
                        allowed_cidrs: a.allowed_cidrs.clone(),
                        attestation: a.attestation,
                    })
                    .or_else(|| {
                        pool.access.as_ref().map(|a| AdminUpstreamAccessSummary {
                            policy: format!("{:?}", a.policy),
                            require_auth: a.require_auth,
                            allowed_roles: a.allowed_roles.clone(),
                            allowed_cidrs: vec![],
                            attestation: a.attestation,
                        })
                    });

                upstream_pools.push(AdminUpstreamPoolSecuritySummary {
                    name: key.clone(),
                    algorithm: format!("{:?}", pool.algorithm),
                    targets: (**pool.targets.load()).clone(),
                    backends: pool.backends().into_iter().map(|b| b.to_string()).collect(),
                    shards: pool.shards.clone(),
                    access: access_summary,
                });
            }
            upstream_pools.sort_by(|a, b| a.name.cmp(&b.name));
        }

        let (active_tokens, total_tokens) = if let Some(ref registry) = self.service_tokens {
            let list = registry.list_tokens();
            let active = list.iter().filter(|t| !t.revoked).count();
            (active, list.len())
        } else {
            (0, 0)
        };

        let config_store_backend = self
            .config_store
            .as_ref()
            .map(|s| s.backend_name().to_string())
            .unwrap_or_else(|| "none".to_string());

        let admin_auth_required = std::env::var("SPECTRA_ADMIN_TOKEN")
            .ok()
            .or_else(|| std::env::var("SPECTRA_DEPLOY_TOKEN").ok())
            .or_else(|| std::env::var("SPECTRAGQL_DEPLOY_TOKEN").ok())
            .or_else(|| self.config.deploy_token.clone())
            .is_some();

        AdminSecuritySummaryResponse {
            global_interceptors,
            rbac_interceptors,
            upstream_pools,
            active_service_tokens_count: active_tokens,
            total_service_tokens_count: total_tokens,
            config_store_backend,
            admin_auth_required,
        }
    }

    async fn handle_security_summary(&self, session: &mut Session) -> pingora::Result<bool> {
        let summary = self.build_security_summary();
        self.respond_json(session, 200, &summary).await
    }

    async fn handle_security_ui(&self, session: &mut Session) -> pingora::Result<bool> {
        let body_bytes = SECURITY_HTML.as_bytes();
        let mut header = ResponseHeader::build(200, None)?;
        let _ = header.insert_header("content-type", "text/html; charset=utf-8");
        let _ = header.insert_header("content-length", body_bytes.len().to_string());
        let _ = header.insert_header("cache-control", "no-cache");
        if let Err(e) = session.write_response_header(Box::new(header), false).await {
            log::debug!("Client disconnected before security UI header write: {}", e);
            return Ok(true);
        }
        if let Err(e) = session
            .write_response_body(Some(bytes::Bytes::from_static(body_bytes)), true)
            .await
        {
            log::debug!("Client disconnected before security UI body write: {}", e);
        }
        Ok(true)
    }

    async fn handle_not_found(&self, session: &mut Session, path: &str) -> pingora::Result<bool> {
        let body = serde_json::json!({
            "error": "Not Found",
            "path": path,
            "available_endpoints": [
                "/admin",
                "/admin/api/v1/status",
                "/admin/api/v1/auth/verify",
                "/admin/api/v1/eventsink",
                "/admin/api/v1/traffic",
                "/admin/api/v1/traffic/clear",
                "/admin/api/v1/workers",
                "/admin/api/v1/workers/:id/logs",
                "/admin/api/v1/telemetry/report",
                "/admin/api/v1/routes",
                "/admin/api/v1/schema",
                "/admin/api/v1/schema/refresh",
                "/admin/api/v1/subscriptions",
                "/admin/api/v1/idempotency",
                "/admin/api/v1/config",
                "/admin/api/v1/config/validate",
                "/admin/api/v1/config/reload",
                "/admin/api/v1/dns",
                "/admin/api/v1/dns/rescan",
                "/admin/api/v1/tokens",
                "/admin/api/v1/tokens/:id/revoke",
                "/admin/api/v1/scheduler",
                "/admin/api/v1/schedules",
                "/admin/api/v1/schedules/:name/run",
                "/admin/api/v1/asyncapi.json"
            ]
        });
        self.respond_json(session, 404, &body).await
    }

    async fn respond_json<T: serde::Serialize>(
        &self,
        session: &mut Session,
        status: u16,
        data: &T,
    ) -> pingora::Result<bool> {
        let body_bytes = serde_json::to_vec(data).unwrap_or_else(|_| b"{}".to_vec());
        let mut header = ResponseHeader::build(status, None)?;
        let _ = header.insert_header("content-type", "application/json");
        let _ = header.insert_header("content-length", body_bytes.len().to_string());
        let _ = header.insert_header("cache-control", "no-store");

        if let Err(e) = session.write_response_header(Box::new(header), false).await {
            log::debug!("Client disconnected before admin response header write: {}", e);
            return Ok(true);
        }

        if let Err(e) = session
            .write_response_body(Some(bytes::Bytes::from(body_bytes)), true)
            .await
        {
            log::debug!("Client disconnected before admin response body write: {}", e);
            return Ok(true);
        }
        Ok(true)
    }
}

/// Dedicated Pingora HTTP service serving ONLY the SpectraGQL Admin plane on `admin.bind_addr`.
/// Keeps `/admin/*` completely isolated from the data-plane `CompositeServiceProxy`.
pub struct AdminProxyService {
    admin: AdminEngine,
    idempotency: Arc<IdempotencyEngine>,
    subscriptions: Arc<SubscriptionHub>,
}

impl AdminProxyService {
    pub fn new(
        admin: AdminEngine,
        idempotency: Arc<IdempotencyEngine>,
        subscriptions: Arc<SubscriptionHub>,
    ) -> Self {
        Self {
            admin,
            idempotency,
            subscriptions,
        }
    }
}

#[async_trait::async_trait]
impl pingora::proxy::ProxyHttp for AdminProxyService {
    type CTX = ();

    fn new_ctx(&self) -> Self::CTX {}

    async fn request_filter(
        &self,
        session: &mut Session,
        _ctx: &mut Self::CTX,
    ) -> pingora::Result<bool> {
        self.admin
            .handle_request(session, &self.idempotency, &self.subscriptions)
            .await
    }

    async fn upstream_peer(
        &self,
        _session: &mut Session,
        _ctx: &mut Self::CTX,
    ) -> pingora::Result<Box<pingora::upstreams::peer::HttpPeer>> {
        Err(pingora::Error::explain(
            pingora::ErrorType::ConnectNoRoute,
            "Dedicated admin listener does not proxy upstream traffic",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_ip_allowed_exact_ipv4() {
        let allowlist = vec!["127.0.0.1".to_string(), "192.168.1.100".to_string()];

        assert!(is_ip_allowed(
            &"127.0.0.1".parse::<IpAddr>().unwrap(),
            &allowlist
        ));
        assert!(is_ip_allowed(
            &"192.168.1.100".parse::<IpAddr>().unwrap(),
            &allowlist
        ));
        assert!(!is_ip_allowed(
            &"192.168.1.101".parse::<IpAddr>().unwrap(),
            &allowlist
        ));
        assert!(!is_ip_allowed(
            &"10.0.0.1".parse::<IpAddr>().unwrap(),
            &allowlist
        ));
    }

    #[test]
    fn test_is_ip_allowed_cidr_ranges() {
        let allowlist = vec![
            "10.0.0.0/8".to_string(),
            "172.16.0.0/12".to_string(),
            "192.168.0.0/16".to_string(),
        ];

        // 10.x.x.x
        assert!(is_ip_allowed(
            &"10.5.20.1".parse::<IpAddr>().unwrap(),
            &allowlist
        ));
        // 172.16-31.x.x
        assert!(is_ip_allowed(
            &"172.20.1.1".parse::<IpAddr>().unwrap(),
            &allowlist
        ));
        assert!(!is_ip_allowed(
            &"172.32.1.1".parse::<IpAddr>().unwrap(),
            &allowlist
        ));
        // 192.168.x.x
        assert!(is_ip_allowed(
            &"192.168.10.5".parse::<IpAddr>().unwrap(),
            &allowlist
        ));
        // Public IP
        assert!(!is_ip_allowed(
            &"203.0.113.5".parse::<IpAddr>().unwrap(),
            &allowlist
        ));
    }

    #[test]
    fn test_is_ip_allowed_ipv6() {
        let allowlist = vec!["::1".to_string(), "fe80::/10".to_string()];

        assert!(is_ip_allowed(&"::1".parse::<IpAddr>().unwrap(), &allowlist));
        assert!(is_ip_allowed(
            &"fe80::1ff:fe23:4567".parse::<IpAddr>().unwrap(),
            &allowlist
        ));
        assert!(!is_ip_allowed(
            &"2001:db8::1".parse::<IpAddr>().unwrap(),
            &allowlist
        ));
    }

    #[test]
    fn test_admin_html_embedding() {
        assert!(ADMIN_HTML.contains("<!DOCTYPE html>"));
        assert!(ADMIN_HTML.contains("SpectraGQL"));
        assert!(ADMIN_HTML.contains("SPECTRA"));
        assert!(ADMIN_HTML.contains("GQL"));
        assert!(ADMIN_HTML.contains("Mutation Routing Breakdown"));
        assert!(ADMIN_HTML.contains("/admin/api/v1/status"));
        assert!(ADMIN_HTML.contains("/admin/api/v1/schema"));
        assert!(ADMIN_HTML.contains("/admin/api/v1/dns/rescan"));
        assert!(ADMIN_HTML.contains("/admin/api/v1/auth/verify"));
        assert!(ADMIN_HTML.contains("Rescan DNS"));
        assert!(ADMIN_HTML.contains("admin-settings-modal"));
        assert!(ADMIN_HTML.contains("Admin UI Settings &amp; Authentication"));
        assert!(ADMIN_HTML.contains("toast-notification"));
        assert!(ADMIN_HTML.contains("/admin/api/v1/tokens"));
        assert!(ADMIN_HTML.contains("/admin/security"));
        assert!(!ADMIN_HTML.contains("id=\"tokens-modal\""));
        assert!(!ADMIN_HTML.contains("id=\"config-auth-token\""));
        assert!(ADMIN_HTML.contains("/admin/api/v1/schedules"));
        assert!(ADMIN_HTML.contains("/admin/api/v1/scheduler"));
        assert!(ADMIN_HTML.contains("schedules-modal"));
        assert!(ADMIN_HTML.contains("mutation-schedule-modal"));
        assert!(ADMIN_HTML.contains("Scheduled Mutation Builder"));
        assert!(ADMIN_HTML.contains("create-token-app"));
        assert!(ADMIN_HTML.contains("matrix-table"));
        assert!(ADMIN_HTML.contains("wizard-steps"));
        assert!(ADMIN_HTML.contains("builder-pane-step-1"));
        assert!(ADMIN_HTML.contains("builder-pane-step-2"));
        assert!(ADMIN_HTML.contains("builder-pane-step-3"));
        assert!(ADMIN_HTML.contains("builder-cmd-preview-card"));
        assert!(ADMIN_HTML.contains("/admin/api/v1/asyncapi.json"));
        assert!(ADMIN_HTML.contains("/admin/asyncapi"));
        assert!(ADMIN_HTML.contains("AsyncAPI 3.0"));
        assert!(ADMIN_HTML.contains("openInAsyncApiStudio"));
        assert!(!ADMIN_HTML.contains('⚡'), "Admin UI must not contain lightning bolt emoji");
    }

    #[test]
    fn test_asyncapi_html_embedding() {
        assert!(ASYNCAPI_HTML.contains("<!DOCTYPE html>"));
        assert!(ASYNCAPI_HTML.contains("AsyncAPI 3.0"));
        assert!(ASYNCAPI_HTML.contains("CloudEvents 1.0"));
        assert!(ASYNCAPI_HTML.contains("/admin/api/v1/asyncapi.json"));
        assert!(ASYNCAPI_HTML.contains("openStudio"));
        assert!(ASYNCAPI_HTML.contains("downloadJson"));
        assert!(ASYNCAPI_HTML.contains("visualizer-container"));
        assert!(ASYNCAPI_HTML.contains("explorer-channels-list"));
        assert!(!ASYNCAPI_HTML.contains('⚡'), "AsyncAPI UI must not contain lightning bolt emoji");
    }

    #[test]
    fn test_admin_responses_serialization() {
        let status = AdminStatusResponse {
            service: "spectragql".to_string(),
            version: "0.1.0".to_string(),
            capabilities: vec!["routes".to_string()],
            uptime_seconds: 120,
            sync_enabled: true,
            sync_dispatch_policy: "ResponseWithFailure".to_string(),
            sync_timeout_ms: 3000,
            async_routes_count: 1,
            mode_a_enabled: true,
            mode_a_dispatch_policy: "ResponseWithFailure".to_string(),
            mode_a_timeout_ms: 3000,
            mode_b_routes_count: 1,
            broker_method: "NATS".to_string(),
            broker_addr: "127.0.0.1:4222".to_string(),
            broker_status: "online".to_string(),
            apps: vec![],
            auth_required: false,
        };
        let status_json = serde_json::to_string(&status).unwrap();
        assert!(status_json.contains("\"version\":\"0.1.0\""));
        assert!(status_json.contains("\"broker_method\":\"NATS\""));
        assert!(status_json.contains("\"sync_enabled\":true"));

        let routes = AdminRoutesResponse {
            default_upstream: "core".to_string(),
            default_upstream_addr: "127.0.0.1:4000".to_string(),
            named_upstreams: vec![AdminNamedUpstream {
                name: "inventory".to_string(),
                addr: "127.0.0.1:5001".to_string(),
            }],
            routes: vec![AdminRouteEntry {
                name: "inv_upd".to_string(),
                operation: "adjustInventory".to_string(),
                mode: "Sync".to_string(),
                upstream: "inventory".to_string(),
                upstream_addr: "127.0.0.1:5001".to_string(),
                receipt_status: "ACCEPTED".to_string(),
                enabled: true,
                dispatch_policy: "response_with_failure".to_string(),
                is_policy_override: false,
                interceptors: vec![],
            }],
        };
        let routes_json = serde_json::to_string(&routes).unwrap();
        assert!(routes_json.contains("\"adjustInventory\""));
        assert!(routes_json.contains("\"inventory\""));
        assert!(routes_json.contains("\"dispatch_policy\":\"response_with_failure\""));

        let idemp = AdminIdempotencyResponse {
            backend: "memory".to_string(),
            ttl_secs: 300,
            max_capacity: 10000,
            active_records: 42,
        };
        let idemp_json = serde_json::to_string(&idemp).unwrap();
        assert!(idemp_json.contains("\"backend\":\"memory\""));
        assert!(idemp_json.contains("\"active_records\":42"));
    }

    #[test]
    fn test_admin_dns_responses_serialization() {
        let status = crate::admin::api::AdminDnsStatusResponse {
            enabled: true,
            interval_secs: 15,
            total_upstreams: 1,
            upstreams: vec![crate::admin::api::AdminDnsUpstreamEntry {
                name: "default".to_string(),
                target: "api.internal.service:8080".to_string(),
                current_addr: "10.0.0.2:8080".to_string(),
                previous_addr: None,
                changed: false,
                backends: vec!["10.0.0.2:8080".to_string()],
                algorithm: Some("RoundRobin".to_string()),
            }],
        };
        let status_json = serde_json::to_string(&status).unwrap();
        assert!(status_json.contains("\"enabled\":true"));
        assert!(status_json.contains("\"interval_secs\":15"));
        assert!(status_json.contains("\"api.internal.service:8080\""));

        let rescan = crate::admin::api::AdminDnsRescanResponse {
            status: "success".to_string(),
            total_upstreams: 1,
            changed_count: 1,
            duration_ms: 2.5,
            upstreams: vec![crate::admin::api::AdminDnsUpstreamEntry {
                name: "default".to_string(),
                target: "api.internal.service:8080".to_string(),
                current_addr: "10.0.0.2:8080".to_string(),
                previous_addr: Some("10.0.0.1:8080".to_string()),
                changed: true,
                backends: vec!["10.0.0.2:8080".to_string()],
                algorithm: Some("RoundRobin".to_string()),
            }],
        };
        let rescan_json = serde_json::to_string(&rescan).unwrap();
        assert!(rescan_json.contains("\"status\":\"success\""));
        assert!(rescan_json.contains("\"changed_count\":1"));
        assert!(rescan_json.contains("\"changed\":true"));
    }

    #[test]
    fn test_admin_service_token_responses_serialization() {
        let summary = crate::admin::api::AdminServiceTokenSummary {
            id: "tok_018f".to_string(),
            name: "billing-cron".to_string(),
            masked_secret: "st_018f...****".to_string(),
            app_id: Some("coeval".to_string()),
            allowed_upstreams: vec!["billing".to_string()],
            allowed_operations: vec!["generateInvoice".to_string()],
            revoked: false,
            created_at: "2026-09-23T00:00:00Z".to_string(),
        };
        let summary_json = serde_json::to_string(&summary).unwrap();
        assert!(summary_json.contains("\"name\":\"billing-cron\""));
        assert!(summary_json.contains("\"app_id\":\"coeval\""));
        assert!(summary_json.contains("\"allowed_upstreams\":[\"billing\"]"));
        assert!(summary_json.contains("\"generateInvoice\""));
        assert!(summary_json.contains("\"revoked\":false"));

        let create_resp = crate::admin::api::AdminCreateServiceTokenResponse {
            token: summary.clone(),
            secret: "st_018f_secret123".to_string(),
            persisted: true,
            config_version: Some(2),
        };
        let create_json = serde_json::to_string(&create_resp).unwrap();
        assert!(create_json.contains("\"secret\":\"st_018f_secret123\""));
        assert!(create_json.contains("\"name\":\"billing-cron\""));
        assert!(create_json.contains("\"persisted\":true"));

        let revoke_resp = crate::admin::api::AdminRevokeTokenResponse {
            success: true,
            id: "tok_018f".to_string(),
            revoked: true,
            persisted: true,
            config_version: Some(3),
        };
        let revoke_json = serde_json::to_string(&revoke_resp).unwrap();
        assert!(revoke_json.contains("\"success\":true"));
        assert!(revoke_json.contains("\"revoked\":true"));
        assert!(revoke_json.contains("\"persisted\":true"));
    }

    #[test]
    fn test_admin_asyncapi_generation_and_serialization() {
        let mut routes = HashMap::new();
        routes.insert(
            "test_mutation_route".to_string(),
            SpectraRouteConfig {
                operation: "customMutation".to_string(),
                mode: crate::core::types::ExecutionStrategy::AsyncCommandReceipt,
                enabled: true,
                upstream: None,
                receipt_status: "ACCEPTED".to_string(),
                interceptors: vec![],
                dispatch_policy: None,
            },
        );

        let apps = vec![crate::admin::api::SpectraAppSummary {
            id: "app_one".to_string(),
            name: "App One".to_string(),
            domains: vec!["app.example.com".to_string()],
            upstream: "default".to_string(),
        }];

        let generator = AsyncApiGenerator::new();
        let doc = generator.get_or_generate(
            &routes,
            "nats",
            "127.0.0.1:4222",
            &apps,
            None,
            None,
        );

        let json_str = serde_json::to_string(&*doc).unwrap();
        assert!(json_str.contains("\"asyncapi\":\"3.0.0\""));
        assert!(json_str.contains("\"title\":\"App One Event API\""));
        assert!(json_str.contains("\"address\":\"mutation.custommutation\""));
        assert!(json_str.contains("\"publishCustomMutationCommand\""));
        assert!(json_str.contains("\"consumeCustomMutationCommand\""));
        assert!(json_str.contains("\"publishCustomMutationRejection\""));
        assert!(json_str.contains("\"CustomMutationCloudEvent\""));
        assert!(json_str.contains("\"CloudEventsHeaders\""));

        generator.invalidate();
    }

    #[test]
    fn test_security_workbench_embedding_and_summary() {
        // 1. Verify SECURITY_HTML embeds all 4 separated workbench tabs and JS
        assert!(SECURITY_HTML.contains("id=\"panel-tokens\""));
        assert!(SECURITY_HTML.contains("id=\"panel-rbac\""));
        assert!(SECURITY_HTML.contains("id=\"panel-upstreams\""));
        assert!(SECURITY_HTML.contains("id=\"panel-identity\""));
        assert!(SECURITY_HTML.contains("/admin/api/v1/security"));
        assert!(SECURITY_HTML.contains("submitSecCreateToken"));

        // 2. Verify AdminRouter matches /admin/security and /admin/api/v1/security
        let router = AdminRouter::new("/admin");
        assert!(matches!(
            router.match_route(&http::Method::GET, "/admin/security"),
            Some((AdminRoute::SecurityUi, _))
        ));
        assert!(matches!(
            router.match_route(&http::Method::GET, "/admin/api/v1/security"),
            Some((AdminRoute::SecuritySummary, _))
        ));

        // 3. Verify build_security_summary reports RBAC + Upstream Zero-Trust without leaking secrets
        let toml_cfg = r#"
bind_addr = "0.0.0.0:8000"

[upstream]
addr = "127.0.0.1:4000"
name = "default"

[upstreams.billing]
addr = "127.0.0.1:5001"
name = "billing"

[upstreams.billing.access]
policy = "deny_unlisted"
require_auth = true
allowed_roles = ["finance_admin"]
allowed_cidrs = ["10.0.0.0/8"]

[gql]
paths = "/graphql"
interceptors = ["rbac_guard"]

[interceptors.rbac_guard]
stage = "request"
type = "rbac"
secret = "super_secret_hmac_must_never_leak"
mutations_default = "deny_unlisted"
queries_default = "allow_authenticated"
unauthenticated_ops = ["publicHealth"]

[interceptors.rbac_guard.roles]
finance_admin = ["chargeCustomer"]
"#;
        let cfg = SpectraConfig::from_toml_str(toml_cfg).unwrap();
        let registry = Arc::new(crate::core::service_tokens::ServiceTokenRegistry::new());
        registry.create_token_with_upstreams(
            "billing-bot",
            Some("acme".to_string()),
            vec!["billing".to_string()],
            vec!["chargeCustomer".to_string()],
        );
        let ds = Arc::new(arc_swap::ArcSwap::from_pointee(
            DynamicGatewayState::new_from_config_with_tokens(
                &cfg,
                toml_cfg.to_string(),
                1,
                registry.clone(),
            )
            .unwrap(),
        ));

        let engine = AdminEngine::new(
            cfg.admin.clone(),
            &cfg,
            Arc::new(HashMap::new()),
            Arc::new(cfg.gql.routes.clone()),
            Arc::new(TrafficRecorder::new(10)),
            Arc::new(WorkerRegistry::default()),
        )
        .with_dynamic_state(ds)
        .with_service_tokens(registry);

        let summary = engine.build_security_summary();
        let json = serde_json::to_string(&summary).unwrap();
        assert!(!json.contains("super_secret_hmac_must_never_leak"), "HMAC secret must NEVER be leaked");
        assert_eq!(summary.active_service_tokens_count, 1);
        assert_eq!(summary.rbac_interceptors.len(), 1);
        assert_eq!(summary.rbac_interceptors[0].provider_type, "hmac");
        assert_eq!(summary.rbac_interceptors[0].mutations_default, "deny_unlisted");

        let billing_pool = summary
            .upstream_pools
            .iter()
            .find(|p| p.name == "billing")
            .expect("billing pool summary present");
        let access = billing_pool.access.as_ref().expect("billing access present");
        assert_eq!(access.policy, "DenyUnlisted");
        assert_eq!(access.allowed_cidrs, vec!["10.0.0.0/8"]);
    }
}
