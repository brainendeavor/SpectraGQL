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
}
