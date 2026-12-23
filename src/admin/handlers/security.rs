use pingora::proxy::Session;
use crate::admin::AdminEngine;
use crate::core::config::SpectraConfig;

impl AdminEngine {
    pub(crate) async fn handle_security_lockdown(&self, session: &mut Session) -> pingora::Result<bool> {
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
                            cfg.gql_upstream().and_then(|u| u.access.as_ref())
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

    pub(crate) async fn handle_security_summary(&self, session: &mut Session) -> pingora::Result<bool> {
        let summary = self.build_security_summary();
        self.respond_json(session, 200, &summary).await
    }

    pub fn build_security_detections(&self) -> crate::admin::security_detections::SecurityDetectionReport {
        use crate::admin::security_detections::{MitigationFlags, PostureCheck, SecurityDetectionRegistry};

        let summary = self.build_security_summary();
        let active_kids = self
            .dynamic_state
            .as_ref()
            .map(|ds| ds.load().interceptor_manager.active_jwks_kids())
            .unwrap_or_default();

        let parsed_cfg = self.dynamic_state.as_ref().and_then(|ds| {
            let raw = ds.load().raw_config.clone();
            if raw.is_empty() {
                None
            } else {
                SpectraConfig::from_toml_str(&raw).ok()
            }
        });

        let mut posture = Vec::new();
        let mut flags = MitigationFlags {
            admin_auth_required: summary.admin_auth_required,
            ws_auth_required: parsed_cfg
                .as_ref()
                .map_or(false, |c| c.subscriptions.require_auth),
            ..Default::default()
        };

        let all_deny = !summary.rbac_interceptors.is_empty()
            && summary
                .rbac_interceptors
                .iter()
                .all(|r| matches!(r.mutations_default.as_str(), "deny_unlisted" | "strict" | "zero_trust"));
        flags.mutations_deny_unlisted = all_deny;
        posture.push(PostureCheck {
            id: "GQL-POSTURE-01".to_string(),
            vector_id: "V6".to_string(),
            status: if all_deny { "pass" } else { "warn" }.to_string(),
            title: "Mutations default to deny_unlisted".to_string(),
            detail: if all_deny {
                "All RBAC interceptors enforce deny_unlisted on mutations".to_string()
            } else {
                "One or more RBAC interceptors use audit_only/pass_all or no RBAC interceptor is configured".to_string()
            },
            remediation: "Set mutations_default = \"deny_unlisted\" on [interceptors.rbac_guard]".to_string(),
        });

        let iss_aud_ok = parsed_cfg.as_ref().map_or(false, |c| {
            c.interceptors.values().any(|ic| {
                ic.issuer.is_some() || ic.audience.is_some() || ic.enforce_app_id == Some(true)
            })
        });
        flags.iss_aud_or_app_enforced = iss_aud_ok;
        posture.push(PostureCheck {
            id: "GQL-POSTURE-02".to_string(),
            vector_id: "V2".to_string(),
            status: if iss_aud_ok { "pass" } else { "warn" }.to_string(),
            title: "JWT issuer/audience/app_id enforcement".to_string(),
            detail: if iss_aud_ok {
                "At least one RBAC interceptor enforces issuer, audience, or enforce_app_id".to_string()
            } else {
                "No RBAC interceptor sets issuer, audience, or enforce_app_id".to_string()
            },
            remediation: "Configure issuer, audience, and enforce_app_id = true on [interceptors.rbac_guard]".to_string(),
        });

        let uses_hmac = summary.rbac_interceptors.iter().any(|r| r.provider_type == "hmac");
        posture.push(PostureCheck {
            id: "GQL-POSTURE-03".to_string(),
            vector_id: "V9".to_string(),
            status: if uses_hmac { "warn" } else { "pass" }.to_string(),
            title: "Asymmetric JWKS preferred over symmetric HS256".to_string(),
            detail: if uses_hmac {
                "Symmetric HS256 secret is active on an RBAC interceptor".to_string()
            } else {
                "Using asymmetric JWKS or service tokens (no shared symmetric signing secret)".to_string()
            },
            remediation: "Switch to RS256 or EdDSA via jwks_url to eliminate symmetric secret blast radius".to_string(),
        });

        posture.push(PostureCheck {
            id: "GQL-POSTURE-04".to_string(),
            vector_id: "V10".to_string(),
            status: if summary.admin_auth_required { "pass" } else { "fail" }.to_string(),
            title: "Admin API token configured".to_string(),
            detail: if summary.admin_auth_required {
                "SPECTRA_ADMIN_TOKEN is active for control-plane endpoints".to_string()
            } else {
                "SPECTRA_ADMIN_TOKEN is unset (non-loopback Admin API calls fail closed)".to_string()
            },
            remediation: "Set a strong random SPECTRA_ADMIN_TOKEN in SpectraGQL and SpectraConsole".to_string(),
        });

        let rest_guarded = summary
            .upstream_pools
            .iter()
            .any(|p| p.access.as_ref().map_or(false, |a| a.require_auth));
        flags.rest_writes_guarded = rest_guarded;
        posture.push(PostureCheck {
            id: "GQL-POSTURE-05".to_string(),
            vector_id: "V6".to_string(),
            status: if rest_guarded { "pass" } else { "warn" }.to_string(),
            title: "Upstream pool Zero-Trust require_auth".to_string(),
            detail: if rest_guarded {
                "At least one upstream pool enforces require_auth = true".to_string()
            } else {
                "No upstream pool sets require_auth = true".to_string()
            },
            remediation: "Add [upstreams.<name>.access] require_auth = true on non-public pools".to_string(),
        });

        SecurityDetectionRegistry::global().build_report(active_kids, posture, flags)
    }

    pub(crate) async fn handle_security_detections(&self, session: &mut Session) -> pingora::Result<bool> {
        let report = self.build_security_detections();
        self.respond_json(session, 200, &report).await
    }

    pub(crate) async fn handle_security_jwks_refresh(&self, session: &mut Session) -> pingora::Result<bool> {
        let (refreshed_keys, errors) = if let Some(ds) = &self.dynamic_state {
            let state = ds.load();
            state.interceptor_manager.refresh_all_jwks().await
        } else {
            (0, Vec::new())
        };
        let active_kids = self
            .dynamic_state
            .as_ref()
            .map(|ds| ds.load().interceptor_manager.active_jwks_kids())
            .unwrap_or_default();
        let body = serde_json::json!({
            "status": if errors.is_empty() { "refreshed" } else { "partial_error" },
            "refreshed_keys": refreshed_keys,
            "active_kids": active_kids,
            "errors": errors,
        });
        self.respond_json(session, 200, &body).await
    }
}
