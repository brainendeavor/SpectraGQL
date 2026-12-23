pub mod api;
pub mod asyncapi;
pub mod auth;
pub mod eventsink;
pub mod handlers;
pub mod registry;
pub mod router;
pub mod schema_inspector;
pub mod security_detections;
pub mod traffic;
pub mod ui;

pub use auth::{extract_client_ip, is_ip_allowed};
pub use eventsink::{ConsumerMetrics, EventSinkInspector, EventSinkResponse, StreamMetrics};
pub use registry::{WorkerLogEntry, WorkerLogsResponse, WorkerRegistry, WorkerSummary, WorkerTelemetryReport};
pub use router::{AdminRoute, AdminRouter};
pub use traffic::{TrafficRecord, TrafficRecorder, TrafficResponse, TrafficStats, format_timestamp, now_epoch_ms};
pub use ui::FAVICON_SVG;

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Instant;

use pingora::http::ResponseHeader;
use pingora::proxy::Session;

use crate::admin::api::{
    AdminAppRouteEntry, AdminNamedUpstream, AdminRouteEntry, AdminRoutesResponse,
    AdminStatusResponse,
};
use crate::admin::asyncapi::AsyncApiGenerator;
use crate::admin::schema_inspector::SchemaInspector;
use crate::core::config::{SpectraAdminConfig, SpectraConfig, SpectraRouteConfig};
use crate::idempotency::IdempotencyEngine;
use crate::subscriptions::SubscriptionHub;

#[derive(Clone)]
pub struct AdminEngine {
    pub config: SpectraAdminConfig,
    pub compiled_allowlist: crate::core::cidr::CidrAllowlist,
    pub start_time: Instant,
    pub schema_inspector: SchemaInspector,
    pub default_upstream_addr: Option<String>,
    pub default_upstream_name: Option<String>,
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
    pub asyncapi_generator: Arc<AsyncApiGenerator>,
    console_http_client: reqwest::Client,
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
        let default_upstream_addr = spectra_cfg
            .gql_upstream()
            .and_then(|u| u.all_target_addresses().into_iter().next().or_else(|| (!u.addr.is_empty()).then(|| u.addr.clone())));
        let default_upstream_name = spectra_cfg.gql_upstream().map(|u| {
            if u.name.is_empty() {
                "default".to_string()
            } else {
                u.name.clone()
            }
        });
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

        let compiled_allowlist = auth::compile_allowlist_best_effort(&config.allowed_ips);
        AdminEngine {
            config,
            compiled_allowlist,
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
            asyncapi_generator,
            console_http_client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(15))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap_or_else(|_| reqwest::Client::new()),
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
            let path_str = session.req_header().uri.path();
            crate::admin::security_detections::SecurityDetectionRegistry::global()
                .record_admin_cidr_denial(&client_ip.to_string(), path_str);
            return self.handle_forbidden(session, &client_ip).await;
        }

        let path = session.req_header().uri.path().to_string();
        let method = session.req_header().method.clone();

        // When a SpectraConsole sidecar is configured via `[admin] console_upstream`,
        // proxy all non-API `/admin/*` UI/asset/BFF requests directly to it while keeping
        // `/admin/api/*` served locally by SpectraGQL.
        if !self.router.is_api_path(&path) {
            if let Some(ref console_base) = self.config.console_upstream {
                let trimmed = console_base.trim().trim_end_matches('/');
                if !trimmed.is_empty() {
                    return self.proxy_to_console_sidecar(session, trimmed).await;
                }
            }
        }

        if path.starts_with("/admin/admin/") || path == "/admin/admin" {
            let env = crate::core::error_codes::GQL_CFG_0008
                .envelope(format!(
                    "Duplicate '/admin' path prefix detected ('{}'); check SPECTRA_ADMIN_URL",
                    path
                ))
                .with_context(serde_json::json!({ "path": path }));
            return self.respond_diagnostic(session, &env).await;
        }

        if let Some((route, params)) = self.router.match_route(&method, &path) {
            // Central fail-closed auth gate for all Admin API endpoints (reads and writes).
            // Static UI shells and Status (which reports `auth_required` to the UI) remain reachable.
            let is_public_ui_or_status = matches!(
                route,
                AdminRoute::Dashboard
                    | AdminRoute::Favicon
                    | AdminRoute::Status
                    | AdminRoute::AuthVerify
            );
            if !is_public_ui_or_status && !self.is_authorized_for_client(session, &client_ip) {
                crate::admin::security_detections::SecurityDetectionRegistry::global()
                    .record_admin_auth_failure(&client_ip.to_string(), &path);
                let token_configured = std::env::var("SPECTRA_ADMIN_TOKEN")
                    .ok()
                    .map(|t| !t.trim().is_empty())
                    .unwrap_or(false);
                let err_def = if token_configured {
                    &crate::core::error_codes::GQL_CFG_0001
                } else {
                    &crate::core::error_codes::GQL_CFG_0002
                };
                let msg = if token_configured {
                    "Admin API requires a valid SPECTRA_ADMIN_TOKEN"
                } else {
                    "Admin API rejected unauthenticated non-loopback request because SPECTRA_ADMIN_TOKEN is not configured"
                };
                let env = err_def
                    .envelope(msg)
                    .with_context(serde_json::json!({ "path": path }));
                return self.respond_diagnostic(session, &env).await;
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
                AdminRoute::AsyncApi => self.handle_asyncapi(session).await,
                AdminRoute::SecuritySummary => self.handle_security_summary(session).await,
                AdminRoute::SecurityLockdown => self.handle_security_lockdown(session).await,
                AdminRoute::SecurityDetections => self.handle_security_detections(session).await,
                AdminRoute::SecurityJwksRefresh => self.handle_security_jwks_refresh(session).await,
                AdminRoute::DiagnosticsCatalog => {
                    let body: serde_json::Value =
                        serde_json::from_str(crate::core::error_codes::CATALOG_JSON)
                            .unwrap_or_else(|_| serde_json::json!({}));
                    self.respond_json(session, 200, &body).await
                }
            }
        } else {
            self.handle_not_found(session, &path).await
        }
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
            .map(|t| !t.trim().is_empty())
            .unwrap_or(false);

        let clean_prefix = {
            let p = self.config.path_prefix.trim().trim_end_matches('/');
            if p.is_empty() || p == "/" {
                "/admin"
            } else {
                p
            }
        };

        let status_resp = AdminStatusResponse {
            service: "spectragql".to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            api_prefix: Some(format!("{clean_prefix}/api/v1")),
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
                "asyncapi".to_string(),
                "security".to_string(),
                "detections".to_string(),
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
        let (routes, named_upstreams, mode_a_dispatch_policy, apps_cfg, default_app_id) =
            if let Some(ds) = &self.dynamic_state {
                let state = ds.load();
                (
                    state.routes.clone(),
                    state.named_upstreams.clone(),
                    state.mode_a.dispatch_policy.as_str().to_string(),
                    state.apps.clone(),
                    state.default_app.clone(),
                )
            } else {
                (
                    self.routes.clone(),
                    self.named_upstreams.clone(),
                    self.mode_a_dispatch_policy.clone(),
                    Arc::new(Vec::new()),
                    None,
                )
            };

        let default_addr_opt = named_upstreams
            .get("default")
            .map(|a| a.to_string())
            .or_else(|| self.default_upstream_addr.clone());

        let mut route_entries = Vec::new();
        for (name, r) in routes.iter() {
            let target_name = r
                .upstream
                .clone()
                .or_else(|| self.default_upstream_name.clone())
                .unwrap_or_else(|| "unassigned".to_string());
            let target_addr = named_upstreams
                .get(&target_name)
                .map(|a| a.to_string())
                .or_else(|| default_addr_opt.clone())
                .unwrap_or_default();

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

        // Build app routing entries from [[apps]]
        let mut app_entries: Vec<AdminAppRouteEntry> = apps_cfg
            .iter()
            .map(|app| AdminAppRouteEntry {
                id: app.id.clone(),
                name: if app.name.is_empty() {
                    app.id.clone()
                } else {
                    app.name.clone()
                },
                domains: app.domains.clone(),
                path_prefixes: app.path_prefixes.clone(),
                upstream: app.upstream.clone(),
                upstream_addr: named_upstreams.get(&app.upstream).map(|a| a.to_string()),
                is_default: default_app_id.as_deref() == Some(app.id.as_str()),
            })
            .collect();
        app_entries.sort_by(|a, b| a.id.cmp(&b.id));

        // Exclude synthetic "default" key when default_upstream is already exposed at top level
        let mut named_upstreams_list = Vec::new();
        for (name, addr) in named_upstreams.iter() {
            if name == "default" && default_addr_opt.is_some() {
                continue;
            }
            named_upstreams_list.push(AdminNamedUpstream {
                name: name.clone(),
                addr: addr.to_string(),
            });
        }
        named_upstreams_list.sort_by(|a, b| a.name.cmp(&b.name));

        let routes_resp = AdminRoutesResponse {
            default_upstream: default_addr_opt
                .as_ref()
                .map(|_| self.default_upstream_name.clone().unwrap_or_else(|| "default".to_string())),
            default_upstream_addr: default_addr_opt,
            named_upstreams: named_upstreams_list,
            apps: app_entries,
            routes: route_entries,
        };
        self.respond_json(session, 200, &routes_resp).await
    }

    async fn proxy_to_console_sidecar(
        &self,
        session: &mut Session,
        console_base: &str,
    ) -> pingora::Result<bool> {
        let req_hdr = session.req_header();
        let path_and_query = req_hdr
            .uri
            .path_and_query()
            .map(|pq| pq.as_str())
            .unwrap_or("/admin");
        let target_url = format!("{}{}", console_base, path_and_query);

        let method = reqwest::Method::from_bytes(req_hdr.method.as_str().as_bytes())
            .unwrap_or(reqwest::Method::GET);

        let mut req_builder = self.console_http_client.request(method, &target_url);
        for (name, value) in req_hdr.headers.iter() {
            let n = name.as_str();
            if n.eq_ignore_ascii_case("host")
                || n.eq_ignore_ascii_case("connection")
                || n.eq_ignore_ascii_case("transfer-encoding")
                || n.eq_ignore_ascii_case("content-length")
            {
                continue;
            }
            if let Ok(v) = value.to_str() {
                req_builder = req_builder.header(n, v);
            }
        }

        // Read optional request body for POST/PUT/PATCH/DELETE calls to sidecar BFF
        if !matches!(req_hdr.method, http::Method::GET | http::Method::HEAD) {
            let mut body_buf = Vec::new();
            while let Ok(Some(chunk)) = session.read_request_body().await {
                if body_buf.len() + chunk.len() > 8 * 1024 * 1024 {
                    let err = serde_json::json!({ "error": "Payload Too Large" });
                    return self.respond_json(session, 413, &err).await;
                }
                body_buf.extend_from_slice(&chunk);
            }
            if !body_buf.is_empty() {
                req_builder = req_builder.body(body_buf);
            }
        }

        match req_builder.send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let resp_headers = resp.headers().clone();
                let body_bytes = resp.bytes().await.unwrap_or_default();

                let mut out_header = ResponseHeader::build(status, None)?;
                for (name, value) in resp_headers.iter() {
                    let n = name.as_str();
                    if n.eq_ignore_ascii_case("transfer-encoding")
                        || n.eq_ignore_ascii_case("connection")
                        || n.eq_ignore_ascii_case("content-length")
                    {
                        continue;
                    }
                    if let Ok(v) = value.to_str() {
                        let _ = out_header.insert_header(n.to_string(), v);
                    }
                }
                let _ = out_header.insert_header("content-length", body_bytes.len().to_string());

                if session
                    .write_response_header(Box::new(out_header), false)
                    .await
                    .is_ok()
                {
                    let _ = session.write_response_body(Some(body_bytes), true).await;
                }
                Ok(true)
            }
            Err(e) => {
                log::warn!(
                    "Failed to proxy admin UI request to SpectraConsole sidecar ({}): {}",
                    target_url,
                    e
                );
                let err = serde_json::json!({
                    "error": "Bad Gateway",
                    "message": format!("SpectraConsole sidecar unreachable at {}", console_base),
                    "details": e.to_string(),
                });
                self.respond_json(session, 502, &err).await
            }
        }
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
                "/admin/api/v1/asyncapi.json"
            ]
        });
        self.respond_json(session, 404, &body).await
    }

    pub(crate) async fn respond_diagnostic(
        &self,
        session: &mut Session,
        envelope: &crate::core::error_codes::DiagnosticEnvelope,
    ) -> pingora::Result<bool> {
        let trace_id = crate::core::clock::HlcClock::global().now_uuidv7().0.to_string();
        let with_trace = envelope.clone().with_trace_id(trace_id.clone());
        let body_bytes = serde_json::to_vec(&with_trace.to_json()).unwrap_or_else(|_| b"{}".to_vec());
        let mut header = ResponseHeader::build(with_trace.http_status(), None)?;
        let _ = header.insert_header("content-type", "application/json");
        let _ = header.insert_header("content-length", body_bytes.len().to_string());
        let _ = header.insert_header("cache-control", "no-store");
        let _ = header.insert_header(
            crate::core::error_codes::HEADER_DIAGNOSTIC_SCHEMA,
            crate::core::error_codes::DIAGNOSTIC_ENVELOPE_SCHEMA,
        );
        let _ = header.insert_header(
            crate::core::error_codes::HEADER_ERROR_CODE,
            with_trace.code(),
        );
        let _ = header.insert_header(crate::core::error_codes::HEADER_TRACE_ID, &trace_id);

        if let Err(e) = session.write_response_header(Box::new(header), false).await {
            log::debug!("Client disconnected before admin diagnostic header write: {}", e);
            return Ok(true);
        }

        if let Err(e) = session
            .write_response_body(Some(bytes::Bytes::from(body_bytes)), true)
            .await
        {
            log::debug!("Client disconnected before admin diagnostic body write: {}", e);
            return Ok(true);
        }
        Ok(true)
    }

    async fn respond_json<T: serde::Serialize>(
        &self,
        session: &mut Session,
        status: u16,
        data: &T,
    ) -> pingora::Result<bool> {
        let trace_id = crate::core::clock::HlcClock::global().now_uuidv7().0.to_string();
        let body_bytes = serde_json::to_vec(data).unwrap_or_else(|_| b"{}".to_vec());
        let mut header = ResponseHeader::build(status, None)?;
        let _ = header.insert_header("content-type", "application/json");
        let _ = header.insert_header("content-length", body_bytes.len().to_string());
        let _ = header.insert_header("cache-control", "no-store");
        let _ = header.insert_header(crate::core::error_codes::HEADER_TRACE_ID, trace_id);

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
    use crate::admin::api::AdminIdempotencyResponse;
    use crate::gateway::DynamicGatewayState;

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
    fn test_favicon_embedding() {
        assert!(FAVICON_SVG.contains("<svg"));
        assert!(FAVICON_SVG.contains("SpectraGQL Favicon"));
    }

    #[test]
    fn test_admin_responses_serialization() {
        let status = AdminStatusResponse {
            service: "spectragql".to_string(),
            version: "0.1.0".to_string(),
            api_prefix: Some("/admin/api/v1".to_string()),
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
            default_upstream: Some("core".to_string()),
            default_upstream_addr: Some("127.0.0.1:4000".to_string()),
            named_upstreams: vec![AdminNamedUpstream {
                name: "inventory".to_string(),
                addr: "127.0.0.1:5001".to_string(),
            }],
            apps: vec![],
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
                resolved: true,
                error: None,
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
                resolved: true,
                error: None,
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
    fn test_security_summary_and_router() {
        let router = AdminRouter::new("/admin");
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
