use std::sync::Arc;
use pingora::proxy::Session;
use crate::admin::{AdminEngine, now_epoch_ms};
use crate::core::config::SpectraConfig;

impl AdminEngine {
    pub(crate) async fn handle_tokens_list(&self, session: &mut Session) -> pingora::Result<bool> {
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

    pub(crate) async fn handle_token_create(&self, session: &mut Session) -> pingora::Result<bool> {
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

    pub(crate) async fn handle_token_revoke(&self, session: &mut Session, token_id: &str) -> pingora::Result<bool> {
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

    pub(crate) async fn handle_token_delete(&self, session: &mut Session, token_id: &str) -> pingora::Result<bool> {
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
}
