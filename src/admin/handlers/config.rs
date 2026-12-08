use std::sync::Arc;
use pingora::proxy::Session;
use crate::admin::api::{
    AdminConfigReloadResponse, AdminConfigResponse, AdminConfigSummary, AdminConfigUpdateRequest,
    AdminConfigUpdateResponse, AdminConfigValidateRequest, AdminConfigValidateResponse,
};
use crate::admin::auth::redact_toml_secrets;
use crate::admin::AdminEngine;
use crate::core::config::SpectraConfig;
use crate::gateway::DynamicGatewayState;

impl AdminEngine {
    pub(crate) async fn handle_config_get(&self, session: &mut Session) -> pingora::Result<bool> {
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

    pub(crate) async fn handle_config_validate(&self, session: &mut Session) -> pingora::Result<bool> {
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

    pub(crate) async fn handle_config_update(&self, session: &mut Session) -> pingora::Result<bool> {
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
                let cfg_clone = parsed_cfg.clone();
                let tokens_clone = self.service_tokens.clone();
                let state_res = tokio::task::spawn_blocking(move || {
                    if let Some(registry) = tokens_clone {
                        DynamicGatewayState::new_from_config_with_tokens(
                            &cfg_clone,
                            content,
                            new_version,
                            registry,
                        )
                    } else {
                        DynamicGatewayState::new_from_config(&cfg_clone, content, new_version)
                    }
                })
                .await
                .map_err(|e| anyhow::anyhow!("Config reload task panicked: {}", e))
                .and_then(|r| r);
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

    pub(crate) async fn handle_config_reload(&self, session: &mut Session) -> pingora::Result<bool> {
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
            let cfg_clone = parsed_cfg.clone();
            let tokens_clone = self.service_tokens.clone();
            let state_res = tokio::task::spawn_blocking(move || {
                if let Some(registry) = tokens_clone {
                    DynamicGatewayState::new_from_config_with_tokens(
                        &cfg_clone,
                        content,
                        new_version,
                        registry,
                    )
                } else {
                    DynamicGatewayState::new_from_config(&cfg_clone, content, new_version)
                }
            })
            .await
            .map_err(|e| anyhow::anyhow!("Config reload task panicked: {}", e))
            .and_then(|r| r);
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

    pub(crate) async fn handle_dns_status(&self, session: &mut Session) -> pingora::Result<bool> {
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

    pub(crate) async fn handle_dns_rescan(&self, session: &mut Session) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let resp = if let Some(dynamic_state) = &self.dynamic_state {
            let ds_clone = Arc::clone(dynamic_state);
            let rescan_res = tokio::task::spawn_blocking(move || {
                DynamicGatewayState::rescan_dns(&ds_clone)
            })
            .await
            .map_err(|e| anyhow::anyhow!("DNS rescan task panicked: {}", e))
            .and_then(|r| r);
            match rescan_res {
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
}
