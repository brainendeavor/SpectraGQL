use std::collections::HashMap;
use std::sync::Arc;
use arc_swap::ArcSwap;
use sha2::{Digest, Sha256};

use crate::admin::api::AdminServiceTokenSummary;
use crate::core::config::ServiceTokenConfig;
use crate::interceptors::context::AuthClaims;

/// Hashes a plaintext service token using SHA-256.
pub fn hash_token(secret: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    format!("{:x}", hasher.finalize())
}

/// Masks a secret for safe administrative display (e.g. "st_01923456...****").
pub fn mask_token_secret(secret_or_id: &str) -> String {
    if secret_or_id.len() <= 8 {
        return "****".to_string();
    }
    format!("{}...****", &secret_or_id[..8])
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// High-velocity, lock-free registry for managing and authenticating service tokens with instant revocation.
#[derive(Clone)]
pub struct ServiceTokenRegistry {
    // Keyed by token_hash for O(1) constant-time lookup
    tokens: Arc<ArcSwap<HashMap<String, ServiceTokenConfig>>>,
}

impl Default for ServiceTokenRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ServiceTokenRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self {
            tokens: Arc::new(ArcSwap::from_pointee(HashMap::new())),
        }
    }

    /// Initializes registry from configured service tokens.
    pub fn from_config(config_tokens: &[ServiceTokenConfig]) -> Self {
        let mut map = HashMap::new();
        for token in config_tokens {
            map.insert(token.token_hash.clone(), token.clone());
        }
        Self {
            tokens: Arc::new(ArcSwap::from_pointee(map)),
        }
    }

    /// Authenticates a token against an operation and optional application scope.
    /// Uses constant-time equality check on SHA-256 hashes to prevent timing side-channel attacks.
    pub fn authenticate_scoped(
        &self,
        token_secret: &str,
        req_app_id: Option<&str>,
        operation: &str,
    ) -> Option<AuthClaims> {
        let incoming_hash = hash_token(token_secret);
        let guard = self.tokens.load();

        if let Some(entry) = guard.get(&incoming_hash) {
            // Verify constant-time hash equality
            if !constant_time_eq(incoming_hash.as_bytes(), entry.token_hash.as_bytes()) {
                return None;
            }

            // Check revocation status
            if entry.revoked {
                return None;
            }

            // Check application scoping:
            // If the token is scoped to an application, requests without a matching app_id are rejected.
            if let Some(ref scoped_app) = entry.app_id {
                match req_app_id {
                    Some(req_app) if scoped_app.eq_ignore_ascii_case(req_app) => {}
                    _ => return None,
                }
            }

            // Check operation allowlist
            let is_allowed = entry.allowed_operations.iter().any(|op| op == "*" || op == operation);
            if !is_allowed {
                return None;
            }

            let mut claims = AuthClaims::new(format!("service:{}", entry.name))
                .with_roles(vec!["service_account".to_string()])
                .with_permissions(entry.allowed_operations.clone());
            if let Some(ref app) = entry.app_id {
                claims = claims.with_tenant(app.clone());
            }

            return Some(claims);
        }

        None
    }

    /// Authenticates a token against an operation without application constraints.
    pub fn authenticate(&self, token_secret: &str, operation: &str) -> Option<AuthClaims> {
        self.authenticate_scoped(token_secret, None, operation)
    }

    /// Creates a new service token, returning the config and the one-time plaintext secret.
    pub fn create_token(
        &self,
        name: &str,
        app_id: Option<String>,
        allowed_operations: Vec<String>,
    ) -> (ServiceTokenConfig, String) {
        let uuid = uuid::Uuid::now_v7();
        let random_part = uuid::Uuid::new_v4().simple().to_string();
        let secret = format!("st_{}_{}", uuid.simple(), &random_part[..12]);
        let token_hash = hash_token(&secret);

        let now_utc = chrono::Utc::now().to_rfc3339();
        let config = ServiceTokenConfig {
            id: format!("tok_{}", uuid.simple()),
            name: name.to_string(),
            token_hash: token_hash.clone(),
            app_id,
            allowed_operations,
            revoked: false,
            created_at: now_utc,
        };

        // Lock-free swap update
        let current = self.tokens.load();
        let mut new_map = (**current).clone();
        new_map.insert(token_hash, config.clone());
        self.tokens.store(Arc::new(new_map));

        (config, secret)
    }

    /// Instantly revokes a service token by ID.
    pub fn revoke_token(&self, token_id: &str) -> bool {
        let current = self.tokens.load();
        let mut new_map = (**current).clone();
        let mut found = false;

        for entry in new_map.values_mut() {
            if entry.id == token_id {
                entry.revoked = true;
                found = true;
                break;
            }
        }

        if found {
            self.tokens.store(Arc::new(new_map));
        }

        found
    }

    /// Deletes a service token by ID.
    pub fn delete_token(&self, token_id: &str) -> bool {
        let current = self.tokens.load();
        let mut new_map = (**current).clone();
        let prev_len = new_map.len();
        new_map.retain(|_, v| v.id != token_id);

        let deleted = new_map.len() < prev_len;
        if deleted {
            self.tokens.store(Arc::new(new_map));
        }

        deleted
    }

    /// Lists all service tokens with masked secrets.
    pub fn list_tokens(&self) -> Vec<AdminServiceTokenSummary> {
        let guard = self.tokens.load();
        let mut list: Vec<AdminServiceTokenSummary> = guard
            .values()
            .map(|t| t.to_summary())
            .collect();

        // Sort by created_at descending (most recent first)
        list.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        list
    }
}

impl ServiceTokenConfig {
    pub fn to_summary(&self) -> AdminServiceTokenSummary {
        AdminServiceTokenSummary {
            id: self.id.clone(),
            name: self.name.clone(),
            masked_secret: mask_token_secret(&self.id),
            app_id: self.app_id.clone(),
            allowed_operations: self.allowed_operations.clone(),
            revoked: self.revoked,
            created_at: self.created_at.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_service_token_lifecycle_and_authentication() {
        let registry = ServiceTokenRegistry::new();

        // 1. Create token with scoped operations
        let (config, secret) = registry.create_token(
            "billing-cron",
            Some("coeval".to_string()),
            vec!["generateDailyBilling".to_string(), "cleanupTokens".to_string()],
        );

        assert_eq!(config.name, "billing-cron");
        assert_eq!(config.app_id.as_deref(), Some("coeval"));
        assert!(!config.revoked);
        assert!(secret.starts_with("st_"));

        // 2. Authenticate allowed operation matching app
        let claims = registry.authenticate_scoped(&secret, Some("coeval"), "generateDailyBilling");
        assert!(claims.is_some(), "Expected token to authenticate for allowed operation");
        let claims = claims.unwrap();
        assert_eq!(claims.subject, Some("service:billing-cron".to_string()));
        assert_eq!(claims.tenant_id, Some("coeval".to_string()));
        assert!(claims.roles.contains(&"service_account".to_string()));

        // 3. Authenticate against mismatched app or missing app header -> None
        let wrong_app = registry.authenticate_scoped(&secret, Some("other_app"), "generateDailyBilling");
        assert!(wrong_app.is_none(), "Expected token scoped to 'coeval' to be rejected for 'other_app'");
        let missing_app = registry.authenticate_scoped(&secret, None, "generateDailyBilling");
        assert!(missing_app.is_none(), "Expected app-scoped token to be rejected when req_app_id is None");

        // 4. Authenticate unpermitted operation -> None
        let unpermitted = registry.authenticate_scoped(&secret, Some("coeval"), "dropDatabase");
        assert!(unpermitted.is_none(), "Expected unpermitted operation to be rejected");

        // 5. Authenticate with invalid secret -> None
        assert!(registry.authenticate_scoped("invalid_secret", Some("coeval"), "generateDailyBilling").is_none());

        // 6. Instant Revocation
        let revoked = registry.revoke_token(&config.id);
        assert!(revoked, "Expected revoke_token to return true");

        // 7. Verify immediately rejected after revocation
        assert!(
            registry.authenticate_scoped(&secret, Some("coeval"), "generateDailyBilling").is_none(),
            "Expected revoked token to fail authentication immediately"
        );

        // 8. Delete token
        let deleted = registry.delete_token(&config.id);
        assert!(deleted, "Expected delete_token to return true");
        assert!(registry.list_tokens().is_empty());
    }

    #[test]
    fn test_service_token_wildcard_operation() {
        let registry = ServiceTokenRegistry::new();
        let (config, secret) = registry.create_token("admin-ci", None, vec!["*".to_string()]);

        assert!(registry.authenticate(&secret, "anyMutation").is_some());
        assert!(registry.authenticate(&secret, "anotherMutation").is_some());

        registry.revoke_token(&config.id);
        assert!(registry.authenticate(&secret, "anyMutation").is_none());
    }
}
