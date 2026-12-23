use crate::gateway::composite_service::{
    CompositeServiceProxy, CompositeServiceProxyCtx, TrafficEventDetails,
};
use crate::gateway::dynamic_state::DynamicGatewayState;
use crate::gateway::filters::StrategyRouter;
use crate::gateway::{REQUEST_ID_HEADER, SpectraProxyService, extract_hash_key};
use crate::telemetry::DispatchHandler;
use pingora::proxy::Session;

impl CompositeServiceProxy {
    /// Evaluates the composed request interceptor pipeline (global + route-specific) for any HTTP method.
    /// Returns `Ok(true)` if the request was rejected and terminated at the edge, or `Ok(false)` to proceed.
    pub(super) async fn evaluate_request_interceptors(
        &self,
        session: &mut Session,
        ctx: &mut CompositeServiceProxyCtx,
        dynamic: &DynamicGatewayState,
        request_info: Option<&crate::protocol::RequestInfo>,
        dispatch_method: Option<&crate::telemetry::DispatchMethod>,
        body_str: &mut String,
    ) -> pingora::Result<bool> {
        let operation_name = request_info
            .and_then(|r| r.gql.as_ref())
            .and_then(|g| g.operation_name.as_deref());
        let root_fields: &[String] = request_info
            .and_then(|r| r.gql.as_ref())
            .map(|g| g.root_fields.as_slice())
            .unwrap_or(&[]);

        let req_pipeline = dynamic
            .interceptor_manager
            .get_request_pipeline_for_operation(operation_name, root_fields);
        if req_pipeline.is_empty() {
            return Ok(false);
        }

        let mut interceptor_ctx = crate::interceptors::InterceptorContext::new(
            ctx.proxy_context.request_id,
            ctx.proxy_context.hlc,
        );
        interceptor_ctx
            .metadata
            .insert("app_id".to_string(), ctx.proxy_context.app_id.clone());

        // Resolve effective target upstream pool (route override > app upstream > "default")
        let effective_upstream_pool = request_info
            .and_then(|r| StrategyRouter::match_route(&dynamic.routes, r))
            .and_then(|route| route.upstream.as_deref())
            .or(ctx.proxy_context.target_upstream_pool.as_deref())
            .unwrap_or("default");
        interceptor_ctx.metadata.insert(
            "target_upstream_pool".to_string(),
            effective_upstream_pool.to_string(),
        );

        if let Some(g) = request_info.and_then(|r| r.gql.as_ref()) {
            interceptor_ctx.operation_name = g.operation_name.clone();
            interceptor_ctx.operation_type = Some(g.operation_type.clone());
            interceptor_ctx.root_fields = g.root_fields.clone();
            interceptor_ctx.json_body = Some(g.json_body_arc());
        }

        let mut req_parts = session.req_header().as_owned_parts();
        let verdict = req_pipeline.intercept_request(&mut interceptor_ctx, &mut req_parts, body_str);

        // Synchronize stripped/injected identity headers back onto Pingora's outgoing request header
        const IDENTITY_HEADERS: [&str; 3] = ["x-user-id", "x-tenant-id", "x-user-roles"];
        let sync_identity_headers = |session: &mut Session, parts: &http::request::Parts| {
            for h in IDENTITY_HEADERS {
                if let Some(val) = parts.headers.get(h) {
                    if let Ok(s) = val.to_str() {
                        let _ = session.req_header_mut().insert_header(h, s);
                    }
                } else {
                    let _ = session.req_header_mut().remove_header(h);
                }
            }
        };

        match verdict {
            crate::interceptors::InterceptorVerdict::Pass => {
                sync_identity_headers(session, &req_parts);
                if interceptor_ctx.claims.is_some() {
                    ctx.proxy_context.claims = interceptor_ctx.claims;
                }
                Ok(false)
            }
            crate::interceptors::InterceptorVerdict::Audit {
                rule_name,
                tag,
                reason,
            } => {
                log::info!(
                    "Request flagged by audit rule '{}': tag={:?}, reason={}",
                    rule_name,
                    tag,
                    reason
                );
                sync_identity_headers(session, &req_parts);
                if interceptor_ctx.claims.is_some() {
                    ctx.proxy_context.claims = interceptor_ctx.claims;
                }
                ctx.proxy_context.audit_tag = tag;
                ctx.proxy_context.audit_rule = Some(rule_name);
                Ok(false)
            }
            crate::interceptors::InterceptorVerdict::Reject(rejection) => {
                log::info!(
                    "Request rejected at edge by interceptor: code={}, status={}",
                    rejection.code,
                    rejection.status_code
                );
                if let Some(key) = ctx.proxy_context.idempotency_key.take() {
                    self.idempotency_engine.remove(&key).await;
                }
                let trace_id = ctx.proxy_context.request_id.to_string();
                let hlc = ctx.proxy_context.hlc.to_compact_string();
                let err_body = rejection.to_graphql_response_with_trace(&trace_id, &hlc);
                let mut header = pingora::http::ResponseHeader::build(
                    rejection.status_code.as_u16(),
                    None,
                )?;
                let _ = header.insert_header("content-type", "application/json");
                let _ = header.insert_header(REQUEST_ID_HEADER, &trace_id);
                let _ = header.insert_header(
                    crate::core::error_codes::HEADER_TRACE_ID,
                    &trace_id,
                );
                let _ = header.insert_header("x-spectra-hlc", &hlc);
                if let Some(def) = rejection.diagnostic {
                    let _ = header.insert_header(
                        crate::core::error_codes::HEADER_DIAGNOSTIC_SCHEMA,
                        crate::core::error_codes::DIAGNOSTIC_ENVELOPE_SCHEMA,
                    );
                    let _ = header.insert_header(
                        crate::core::error_codes::HEADER_ERROR_CODE,
                        def.code,
                    );
                }

                let err_bytes = bytes::Bytes::from(err_body);
                let _ = header.insert_header("content-length", err_bytes.len().to_string());
                if let Err(e) = session.write_response_header(Box::new(header), false).await {
                    log::debug!(
                        "Client disconnected before edge rejection header write: {}",
                        e
                    );
                    return Ok(true);
                }
                if let Err(e) = session.write_response_body(Some(err_bytes), true).await {
                    log::debug!(
                        "Client disconnected before edge rejection body write: {}",
                        e
                    );
                    return Ok(true);
                }

                let client_ip = crate::admin::extract_client_ip(session)
            .map(|ip| ip.to_string())
            .unwrap_or_else(|| "unknown".to_string());
                let op_clean = operation_name
                    .unwrap_or("anonymous")
                    .to_ascii_lowercase();
                let rejection_topic =
                    crate::telemetry::topic::TopicResolver::rejection_topic(&op_clean);
                let op_type_str = request_info
                    .and_then(|r| r.gql.as_ref())
                    .map(|g| g.operation_type.to_string())
                    .unwrap_or_else(|| {
                        if request_info.is_some() {
                            "GQL".to_string()
                        } else {
                            "HTTP".to_string()
                        }
                    });

                let rejection_payload = serde_json::json!({
                    "requestId": ctx.proxy_context.request_id.to_string(),
                    "hlc": ctx.proxy_context.hlc.to_compact_string(),
                    "operationName": operation_name,
                    "operationType": op_type_str,
                    "rejectionCode": rejection.code,
                    "statusCode": rejection.status_code.as_u16(),
                    "reason": rejection.message,
                    "clientIp": client_ip,
                    "timestamp": crate::admin::now_epoch_ms(),
                    "queryPreview": ctx.proxy_context.query_preview.clone(),
                    "variablesPreview": ctx.proxy_context.variables_preview.clone(),
                });

                if let Some(dm) = dispatch_method {
                    let audit_handler = dm.clone();
                    let audit_topic = rejection_topic.clone();
                    let audit_payload = rejection_payload.to_string();
                    tokio::spawn(async move {
                        let _ = audit_handler
                            .dispatch_payload(&audit_topic, &audit_payload)
                            .await;
                    });
                }

                self.record_traffic_event(
                    session,
                    ctx,
                    TrafficEventDetails {
                        operation_name: operation_name.map(|s| s.to_string()),
                        operation_type: op_type_str,
                        mode: "Rejected (Edge)".to_string(),
                        status_code: rejection.status_code.as_u16(),
                        receipt_status: Some("REJECTED".to_string()),
                        target: format!("Sink: {}", rejection_topic),
                        error_preview: Some(format!("{}: {}", rejection.code, rejection.message)),
                        ..Default::default()
                    },
                );

                Ok(true)
            }
            crate::interceptors::InterceptorVerdict::Transform { headers, body } => {
                sync_identity_headers(session, &req_parts);
                if interceptor_ctx.claims.is_some() {
                    ctx.proxy_context.claims = interceptor_ctx.claims;
                }
                if let Some(h) = headers {
                    for (k, v) in h {
                        if let Some(k) = k {
                            let _ = session
                                .req_header_mut()
                                .insert_header(k, v.to_str().unwrap_or(""));
                        }
                    }
                }
                if let Some(b) = body {
                    if let Ok(s) = std::str::from_utf8(&b) {
                        *body_str = s.to_string();
                    }
                    ctx.proxy_context.buffer = b;
                }
                Ok(false)
            }
        }
    }

    /// Enforces declarative `[upstreams.<name>.access]` Zero-Trust policies before opening any
    /// backend TCP connection. Zero-cost fast path when no access policy is configured on the pool.
    pub(super) async fn enforce_upstream_zero_trust(
        &self,
        session: &mut Session,
        ctx: &mut CompositeServiceProxyCtx,
        dynamic: &DynamicGatewayState,
    ) -> pingora::Result<bool> {
        let pool_name = ctx
            .proxy_context
            .target_upstream_pool
            .as_deref()
            .unwrap_or("default");

        let pool = match dynamic.upstream_pools.get(pool_name) {
            Some(p) => p,
            None => return Ok(false),
        };

        // Zero-cost abstraction fast path: single branch check when unconfigured
        if pool.access.is_none() && pool.shards.is_empty() {
            return Ok(false);
        }

        let client_ip = crate::admin::extract_client_ip(session)
            .unwrap_or(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
        let hash_key = pool.hash_key_source.as_ref().and_then(|source| {
            let inet = session.client_addr().and_then(|a| a.as_inet());
            let op_name = ctx.proxy_context.active_operation.as_deref().or_else(|| {
                ctx.proxy_context
                    .request_info
                    .as_ref()
                    .and_then(|r| r.gql.as_ref().and_then(|g| g.operation_name.as_deref()))
            });
            extract_hash_key(
                source,
                &session.req_header().headers,
                inet,
                op_name,
                Some(&ctx.proxy_context.app_id),
            )
        });

        match pool.evaluate_access(
            &client_ip,
            ctx.proxy_context.claims.as_ref(),
            hash_key.as_deref(),
            Some(&dynamic.upstream_pools),
        ) {
            crate::gateway::UpstreamAccessDecision::Allow => {
                let wants_attestation = pool.access.as_ref().map_or(false, |a| a.attestation);
                if wants_attestation {
                    if let Ok(secret) = std::env::var("SPECTRA_ATTESTATION_SECRET") {
                        if !secret.trim().is_empty() {
                            let epoch_s = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|d| d.as_secs())
                                .unwrap_or(0);
                            let user_id = ctx
                                .proxy_context
                                .claims
                                .as_ref()
                                .and_then(|c| c.subject.as_deref())
                                .unwrap_or("");
                            let tenant_id = ctx
                                .proxy_context
                                .claims
                                .as_ref()
                                .and_then(|c| c.tenant_id.as_deref())
                                .unwrap_or("");
                            let roles = ctx
                                .proxy_context
                                .claims
                                .as_ref()
                                .map(|c| c.roles.join(","))
                                .unwrap_or_default();
                            let sig = crate::admin::security_detections::sign_edge_attestation(
                                secret.as_bytes(),
                                epoch_s,
                                &ctx.proxy_context.request_id.to_string(),
                                user_id,
                                tenant_id,
                                &roles,
                                &ctx.proxy_context.app_id,
                            );
                            let _ = session
                                .req_header_mut()
                                .insert_header("x-spectra-attestation", sig);
                        }
                    }
                }
                Ok(false)
            }
            crate::gateway::UpstreamAccessDecision::Audit { reason } => {
                log::warn!(
                    "Upstream Zero-Trust audit warning on pool '{}': {}",
                    pool_name,
                    reason
                );
                ctx.proxy_context.audit_tag = Some("UPSTREAM_ZT_AUDIT".to_string());
                ctx.proxy_context.audit_rule = Some(format!("upstream:{}", pool_name));
                Ok(false)
            }
            crate::gateway::UpstreamAccessDecision::Deny {
                status_code,
                code,
                reason,
            } => {
                log::info!(
                    "Upstream Zero-Trust rejected access to pool '{}': code={}, status={}, reason={}",
                    pool_name,
                    code,
                    status_code,
                    reason
                );
                if let Some(key) = ctx.proxy_context.idempotency_key.take() {
                    self.idempotency_engine.remove(&key).await;
                }

                let trace_id = ctx.proxy_context.request_id.to_string();
                let hlc = ctx.proxy_context.hlc.to_compact_string();
                let diag_def = match code {
                    "UPSTREAM_AUTH_REQUIRED" => &crate::core::error_codes::GQL_AUTH_0001,
                    "UPSTREAM_ROLE_DENIED" => &crate::core::error_codes::GQL_AUTH_0002,
                    _ => &crate::core::error_codes::GQL_AUTH_0003,
                };
                let diag_env = diag_def
                    .envelope(&reason)
                    .with_http_status(status_code)
                    .with_trace_id(&trace_id)
                    .with_hlc(&hlc)
                    .with_context(serde_json::json!({ "upstream": pool_name, "code": code }));
                let err_json = serde_json::json!({
                    "errors": [{
                        "message": reason,
                        "extensions": {
                            "code": code,
                            "upstream": pool_name,
                            "trace_id": trace_id,
                            "hlc": hlc,
                            "schema": crate::core::error_codes::DIAGNOSTIC_ENVELOPE_SCHEMA,
                            "diagnostic": diag_env.to_diagnostic_value(),
                        }
                    }]
                });
                let err_bytes = bytes::Bytes::from(err_json.to_string());
                let mut header = pingora::http::ResponseHeader::build(status_code, None)?;
                let _ = header.insert_header("content-type", "application/json");
                let _ = header.insert_header("content-length", err_bytes.len().to_string());
                let _ = header.insert_header(REQUEST_ID_HEADER, &trace_id);
                let _ = header.insert_header(crate::core::error_codes::HEADER_TRACE_ID, &trace_id);
                let _ = header.insert_header(
                    crate::core::error_codes::HEADER_DIAGNOSTIC_SCHEMA,
                    crate::core::error_codes::DIAGNOSTIC_ENVELOPE_SCHEMA,
                );
                let _ = header.insert_header(
                    crate::core::error_codes::HEADER_ERROR_CODE,
                    diag_def.code,
                );
                let _ = header.insert_header("x-spectra-hlc", &hlc);
                if let Err(e) = session.write_response_header(Box::new(header), false).await {
                    log::debug!("Client disconnected before Zero-Trust rejection header write: {}", e);
                    return Ok(true);
                }
                if let Err(e) = session.write_response_body(Some(err_bytes), true).await {
                    log::debug!("Client disconnected before Zero-Trust rejection body write: {}", e);
                    return Ok(true);
                }

                let pool_clean = pool_name.to_ascii_lowercase();
                let rejection_topic = format!("interceptors.rejected.upstream.{}", pool_clean);
                let ce_payload = serde_json::json!({
                    "specversion": "1.0",
                    "type": format!("spectra.security.upstream.rejected.{}", pool_clean),
                    "source": format!("spectragql://upstream/{}", pool_name),
                    "id": ctx.proxy_context.request_id.to_string(),
                    "time": chrono::Utc::now().to_rfc3339(),
                    "datacontenttype": "application/json",
                    "hlc": ctx.proxy_context.hlc.to_compact_string(),
                    "data": {
                        "upstreamPool": pool_name,
                        "appId": ctx.proxy_context.app_id,
                        "operationName": ctx.proxy_context.active_operation,
                        "rejectionCode": code,
                        "statusCode": status_code,
                        "reason": reason,
                        "clientIp": client_ip.to_string(),
                    }
                });

                if let Some(svc) = ctx.service.as_ref() {
                    let audit_handler = svc.get_dispatch_method().clone();
                    let audit_topic = rejection_topic.clone();
                    let audit_payload = ce_payload.to_string();
                    tokio::spawn(async move {
                        let _ = audit_handler.dispatch_payload(&audit_topic, &audit_payload).await;
                    });
                }

                self.record_traffic_event(
                    session,
                    ctx,
                    TrafficEventDetails {
                        operation_name: ctx.proxy_context.active_operation.clone(),
                        operation_type: "Zero-Trust".to_string(),
                        mode: "Rejected (Zero-Trust)".to_string(),
                        status_code,
                        receipt_status: Some("REJECTED".to_string()),
                        target: format!("Upstream: {}", pool_name),
                        error_preview: Some(format!("{}: {}", code, reason)),
                        ..Default::default()
                    },
                );

                Ok(true)
            }
        }
    }
}
