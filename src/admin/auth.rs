use std::net::IpAddr;
use pingora::proxy::Session;
use crate::core::cidr::{CidrAllowlist, CidrRule};
use crate::interceptors::request::constant_time_eq;
use super::AdminEngine;

/// Checks if a client IP address matches any pattern in the allowlist.
/// Delegates to the pre-compiled `crate::core::cidr::CidrRule` bitwise matcher
/// (supports IPv4, IPv6, CIDR ranges, and IPv4-mapped IPv6 addresses).
pub fn is_ip_allowed(client_ip: &IpAddr, allowlist: &[String]) -> bool {
    for entry in allowlist {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(rule) = CidrRule::parse(trimmed) {
            if rule.matches(client_ip) {
                return true;
            }
        }
    }
    false
}

/// Compiles a raw IP/CIDR allowlist best-effort (skipping malformed entries with a warning).
pub(crate) fn compile_allowlist_best_effort(entries: &[String]) -> CidrAllowlist {
    let valid: Vec<String> = entries
        .iter()
        .filter(|e| {
            let trimmed = e.trim();
            !trimmed.is_empty() && CidrRule::parse(trimmed).is_ok()
        })
        .cloned()
        .collect();
    CidrAllowlist::compile(&valid).unwrap_or_default()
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
pub(crate) fn redact_toml_secrets(raw: &str) -> String {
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

impl AdminEngine {
    pub(crate) fn is_admin_bind_loopback(&self) -> bool {
        self.config
            .bind_addr
            .parse::<std::net::SocketAddr>()
            .map(|a| a.ip().is_loopback())
            .unwrap_or(false)
    }

    pub(crate) fn is_write_authorized(&self, session: &Session) -> bool {
        let client_ip = match extract_client_ip(session) {
            Some(ip) => ip,
            None => return false,
        };
        self.is_authorized_for_client(session, &client_ip)
    }

    pub(crate) fn is_authorized_for_client(&self, session: &Session, client_ip: &IpAddr) -> bool {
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

    pub(crate) async fn handle_auth_verify(&self, session: &mut Session) -> pingora::Result<bool> {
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
}
