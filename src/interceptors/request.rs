use crate::interceptors::context::{
    InterceptorContext, InterceptorRejection, InterceptorVerdict,
};

/// Inbound contract enforcement and transformation port.
/// Intercepts incoming requests at the network edge to validate syntax,
/// enforce policies, or mutate headers/body before upstream proxying or command dispatch.
pub trait RequestInterceptor: Send + Sync {
    fn intercept_request(
        &self,
        ctx: &mut InterceptorContext,
        parts: &mut http::request::Parts,
        body: &str,
    ) -> InterceptorVerdict;
}

/// Enforces valid GraphQL syntax and populates InterceptorContext with parsed operation details.
#[derive(Debug, Default, Clone)]
pub struct GraphQLSyntaxInterceptor;

impl RequestInterceptor for GraphQLSyntaxInterceptor {
    fn intercept_request(
        &self,
        ctx: &mut InterceptorContext,
        parts: &mut http::request::Parts,
        body: &str,
    ) -> InterceptorVerdict {
        let path = parts.uri.path();
        // Only enforce for GraphQL endpoints
        if !path.contains("graphql") && !path.contains("gql") {
            return InterceptorVerdict::Pass;
        }

        // Fast path: if already parsed and verified by protocol decoder, pass immediately with zero redundant work
        if ctx.operation_type.is_some() {
            return InterceptorVerdict::Pass;
        }

        // Must be non-empty
        if body.trim().is_empty() {
            return InterceptorVerdict::Reject(InterceptorRejection::new(
                http::StatusCode::BAD_REQUEST,
                "GRAPHQL_PARSE_FAILED",
                "Empty GraphQL request body",
            ));
        }

        // Parse outer JSON envelope { "query": "..." }
        let parsed_json: serde_json::Value = match serde_json::from_str(body) {
            Ok(v) => v,
            Err(e) => {
                return InterceptorVerdict::Reject(InterceptorRejection::new(
                    http::StatusCode::BAD_REQUEST,
                    "GRAPHQL_PARSE_FAILED",
                    format!("Invalid JSON request body: {}", e),
                ));
            }
        };

        let query = match parsed_json.get("query").and_then(|q| q.as_str()) {
            Some(q) => q,
            None => {
                return InterceptorVerdict::Reject(InterceptorRejection::new(
                    http::StatusCode::BAD_REQUEST,
                    "GRAPHQL_PARSE_FAILED",
                    "Missing 'query' field in GraphQL request body",
                ));
            }
        };

        let op_name_requested = parsed_json
            .get("operationName")
            .and_then(|o| o.as_str());

        let op = match crate::protocol::parse_graphql_operation_with_name(
            query,
            op_name_requested,
        ) {
            Ok(op) => op,
            Err(e) => {
                return InterceptorVerdict::Reject(InterceptorRejection::new(
                    http::StatusCode::BAD_REQUEST,
                    "GRAPHQL_SYNTAX_ERROR",
                    format!("Failed to parse GraphQL query: {}", e),
                ));
            }
        };

        ctx.operation_name = op.operation_name;
        ctx.operation_type = Some(op.operation_type);

        InterceptorVerdict::Pass
    }
}

/// Validates mandatory HTTP headers (e.g. content-type application/json for POST).
#[derive(Debug, Clone)]
pub struct HeaderValidationInterceptor {
    pub require_json_content_type: bool,
}

impl Default for HeaderValidationInterceptor {
    fn default() -> Self {
        Self {
            require_json_content_type: true,
        }
    }
}

impl RequestInterceptor for HeaderValidationInterceptor {
    fn intercept_request(
        &self,
        _ctx: &mut InterceptorContext,
        parts: &mut http::request::Parts,
        _body: &str,
    ) -> InterceptorVerdict {
        if self.require_json_content_type && parts.method == http::Method::POST {
            let content_type = parts
                .headers
                .get(http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if !content_type.contains("application/json") {
                return InterceptorVerdict::Reject(
                    InterceptorRejection::new(
                        http::StatusCode::UNSUPPORTED_MEDIA_TYPE,
                        "INVALID_CONTENT_TYPE",
                        "Content-Type must be application/json",
                    )
                    .with_diagnostic(&crate::core::error_codes::GQL_REQ_0005),
                );
            }
        }
        InterceptorVerdict::Pass
    }
}

pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut result = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        result |= x ^ y;
    }
    result == 0
}

use std::sync::atomic::{AtomicBool, Ordering};

/// Atomic dual killswitches for remote/dev Fluxcell deployments (AGENTS.md §6).
/// Instantly killable via `POST /admin/api/v1/security/lockdown` with zero locks on the hot path.
static EXTERNAL_DEPLOY_ENABLED: AtomicBool = AtomicBool::new(true);
static DEV_UPLOAD_ENABLED: AtomicBool = AtomicBool::new(true);

/// Engages emergency deployment lockdown, immediately disabling both external CI/CD
/// and dev upload deployment operations across all gateway workers.
pub fn engage_deployment_lockdown() {
    EXTERNAL_DEPLOY_ENABLED.store(false, Ordering::SeqCst);
    DEV_UPLOAD_ENABLED.store(false, Ordering::SeqCst);
}

/// Returns the current `(external_deploy_enabled, dev_upload_enabled)` killswitch states.
pub fn deployment_killswitch_status() -> (bool, bool) {
    (
        EXTERNAL_DEPLOY_ENABLED.load(Ordering::Relaxed),
        DEV_UPLOAD_ENABLED.load(Ordering::Relaxed),
    )
}

/// Enforces authentication and token verification on deployment mutation operations.
#[derive(Debug, Clone)]
pub struct DeployAuthInterceptor {
    pub deploy_token: Option<String>,
}

impl DeployAuthInterceptor {
    pub fn new(deploy_token: Option<String>) -> Self {
        let deploy_token = deploy_token
            .or_else(|| std::env::var("SPECTRA_DEPLOY_TOKEN").ok())
            .or_else(|| std::env::var("SPECTRAGQL_DEPLOY_TOKEN").ok());
        Self { deploy_token }
    }
}

impl Default for DeployAuthInterceptor {
    fn default() -> Self {
        Self::new(None)
    }
}

impl RequestInterceptor for DeployAuthInterceptor {
    fn intercept_request(
        &self,
        ctx: &mut InterceptorContext,
        parts: &mut http::request::Parts,
        _body: &str,
    ) -> InterceptorVerdict {
        let is_deploy_name = |name: &str| {
            let lower = name.to_ascii_lowercase();
            lower.contains("deployfluxcell")
                || lower.contains("activatefluxcell")
                || lower.contains("removefluxcell")
        };

        let is_deploy_op = ctx.operation_name.as_deref().map_or(false, is_deploy_name)
            || ctx.root_fields.iter().any(|f| is_deploy_name(f));

        if !is_deploy_op {
            return InterceptorVerdict::Pass;
        }

        // Atomic dual killswitch check (AGENTS.md §6)
        if !EXTERNAL_DEPLOY_ENABLED.load(Ordering::Relaxed)
            || !DEV_UPLOAD_ENABLED.load(Ordering::Relaxed)
        {
            return InterceptorVerdict::Reject(
                InterceptorRejection::new(
                    http::StatusCode::FORBIDDEN,
                    "DEPLOY_LOCKED_DOWN",
                    "Deployment operations are currently locked down via security killswitch",
                )
                .with_diagnostic(&crate::core::error_codes::GQL_DEP_0001),
            );
        }

        let expected = match &self.deploy_token {
            Some(token) if !token.trim().is_empty() => token,
            _ => {
                return InterceptorVerdict::Reject(
                    InterceptorRejection::new(
                        http::StatusCode::UNAUTHORIZED,
                        "DEPLOY_UNAUTHORIZED",
                        "Deployment authorization token is not configured on the gateway (set SPECTRA_DEPLOY_TOKEN or deploy_token in spectra.toml)",
                    )
                    .with_diagnostic(&crate::core::error_codes::GQL_CFG_0003),
                );
            }
        };

        let auth_header = parts
            .headers
            .get(http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|h| h.strip_prefix("Bearer ").or_else(|| h.strip_prefix("bearer ")))
            .or_else(|| {
                parts
                    .headers
                    .get("x-spectra-deploy-key")
                    .and_then(|v| v.to_str().ok())
            });

        match auth_header {
            Some(provided) if constant_time_eq(provided.trim().as_bytes(), expected.trim().as_bytes()) => {}
            _ => {
                return InterceptorVerdict::Reject(
                    InterceptorRejection::new(
                        http::StatusCode::UNAUTHORIZED,
                        "DEPLOY_UNAUTHORIZED",
                        "Invalid or missing deployment authorization token",
                    )
                    .with_diagnostic(&crate::core::error_codes::GQL_CFG_0003),
                );
            }
        }

        InterceptorVerdict::Pass
    }
}

/// Enforces service token authentication and populates InterceptorContext with service account claims.
#[derive(Clone)]
pub struct ServiceTokenInterceptor {
    registry: std::sync::Arc<crate::core::service_tokens::ServiceTokenRegistry>,
}

impl ServiceTokenInterceptor {
    pub fn new(registry: std::sync::Arc<crate::core::service_tokens::ServiceTokenRegistry>) -> Self {
        Self { registry }
    }
}

impl RequestInterceptor for ServiceTokenInterceptor {
    fn intercept_request(
        &self,
        ctx: &mut InterceptorContext,
        parts: &mut http::request::Parts,
        _body: &str,
    ) -> InterceptorVerdict {
        // Defense-in-depth: unconditionally strip client-supplied identity headers
        parts.headers.remove("x-user-id");
        parts.headers.remove("x-tenant-id");
        parts.headers.remove("x-user-roles");

        let op_name = ctx.operation_name.as_deref().unwrap_or("");
        let auth_header = parts
            .headers
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .map(|s| s.trim());

        let mut token_opt = None;
        if let Some(hdr) = auth_header {
            if hdr.len() > 7 && hdr[..7].eq_ignore_ascii_case("bearer ") {
                token_opt = Some(hdr[7..].trim());
            }
        }

        if let Some(token) = token_opt {
            let req_app = ctx
                .metadata
                .get("app_id")
                .map(|s| s.as_str())
                .or_else(|| parts.headers.get("x-spectra-app").and_then(|h| h.to_str().ok()));
            let req_upstream = ctx.metadata.get("target_upstream_pool").map(|s| s.as_str());

            // Validate scope against all expanded root fields if present, otherwise operation_name
            let claims_opt = if !ctx.root_fields.is_empty() {
                let mut resolved = None;
                let mut all_allowed = true;
                for field in &ctx.root_fields {
                    match self.registry.authenticate_with_scope(token, req_app, req_upstream, field) {
                        Some(c) => resolved = Some(c),
                        None => {
                            all_allowed = false;
                            break;
                        }
                    }
                }
                if all_allowed { resolved } else { None }
            } else {
                self.registry
                    .authenticate_with_scope(token, req_app, req_upstream, op_name)
            };

            if let Some(claims) = claims_opt {
                if let Some(ref sub) = claims.subject {
                    if let Ok(v) = http::HeaderValue::from_str(sub) {
                        parts.headers.insert("x-user-id", v);
                    }
                }
                if let Some(ref tid) = claims.tenant_id {
                    if let Ok(v) = http::HeaderValue::from_str(tid) {
                        parts.headers.insert("x-tenant-id", v);
                    }
                }
                if !claims.roles.is_empty() {
                    let roles_csv = claims.roles.join(",");
                    if let Ok(v) = http::HeaderValue::from_str(&roles_csv) {
                        parts.headers.insert("x-user-roles", v);
                    }
                }
                ctx.claims = Some(claims);
            }
        }

        InterceptorVerdict::Pass
    }
}

use std::sync::Arc;

/// Pipeline composing multiple RequestInterceptors sequentially.
/// Short-circuits immediately on the first InterceptorRejection.
#[derive(Clone, Default)]
pub struct RequestInterceptorPipeline {
    interceptors: Vec<Arc<dyn RequestInterceptor>>,
}

impl RequestInterceptorPipeline {
    pub fn new() -> Self {
        Self {
            interceptors: Vec::new(),
        }
    }

    pub fn with_interceptor<I: RequestInterceptor + 'static>(mut self, interceptor: I) -> Self {
        self.interceptors.push(Arc::new(interceptor));
        self
    }

    pub fn with_arc_interceptor(mut self, interceptor: Arc<dyn RequestInterceptor>) -> Self {
        self.interceptors.push(interceptor);
        self
    }

    pub fn is_empty(&self) -> bool {
        self.interceptors.is_empty()
    }

    pub fn len(&self) -> usize {
        self.interceptors.len()
    }

    pub fn extend(&mut self, other: &RequestInterceptorPipeline) {
        self.interceptors.extend(other.interceptors.iter().cloned());
    }

    pub fn intercept_request(
        &self,
        ctx: &mut InterceptorContext,
        parts: &mut http::request::Parts,
        body: &str,
    ) -> InterceptorVerdict {
        let mut audit_verdict: Option<InterceptorVerdict> = None;
        for interceptor in &self.interceptors {
            match interceptor.intercept_request(ctx, parts, body) {
                InterceptorVerdict::Pass => {}
                InterceptorVerdict::Audit { rule_name, tag, reason } => {
                    audit_verdict = Some(InterceptorVerdict::Audit { rule_name, tag, reason });
                }
                other => return other,
            }
        }
        if let Some(audit) = audit_verdict {
            audit
        } else {
            InterceptorVerdict::Pass
        }
    }
}
