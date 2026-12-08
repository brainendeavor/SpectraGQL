use crate::admin::AdminEngine;
use crate::idempotency::IdempotencyEngine;
use crate::subscriptions::SubscriptionHub;
use pingora::proxy::Session;
use std::sync::Arc;

/// Intercepts requests targeting administrative endpoints (/admin/*)
/// and routes them to the AdminEngine.
pub struct AdminFilter;

impl AdminFilter {
    /// Zero-allocation prefix match against the configured admin path prefix (AGENTS.md Invariant 4).
    #[inline]
    fn matches_prefix(path: &str, prefix: &str) -> bool {
        path == prefix
            || (path.starts_with(prefix) && path.as_bytes().get(prefix.len()) == Some(&b'/'))
    }

    pub fn is_admin_request(admin: Option<&AdminEngine>, path: &str) -> bool {
        if let Some(admin) = admin {
            if admin.config.enabled {
                return Self::matches_prefix(path, &admin.config.path_prefix);
            }
        }
        false
    }

    pub async fn handle(
        session: &mut Session,
        admin: Option<&AdminEngine>,
        idempotency: &Arc<IdempotencyEngine>,
        subscriptions: &Arc<SubscriptionHub>,
    ) -> pingora::Result<bool> {
        if let Some(admin) = admin {
            if admin.config.enabled {
                let path = session.req_header().uri.path();
                if Self::matches_prefix(path, &admin.config.path_prefix) {
                    return admin.handle_request(session, idempotency, subscriptions).await;
                }
            }
        }
        Ok(false)
    }
}
