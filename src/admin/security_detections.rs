//! Lock-free security threat detection counters, bounded alert ring buffer,
//! and unified `SecurityDetectionReport` builder for SpectraConsole Security Hub.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{OnceLock, RwLock};

use lru::LruCache;
use parking_lot::Mutex;
use ring::hmac;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::core::error_codes::{
    GQL_SEC_0003, GQL_SEC_0004, GQL_SEC_0005, GQL_SEC_0006, GQL_SEC_0007, GQL_SEC_0008,
    GQL_SEC_0009, GQL_SEC_0010,
};

const MAX_RECENT_ALERTS: usize = 200;
const SID_IP_CACHE_CAPACITY: usize = 4096;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostureCheck {
    pub id: String,
    pub vector_id: String,
    pub status: String, // "pass" | "warn" | "fail"
    pub title: String,
    pub detail: String,
    pub remediation: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DetectorStatus {
    pub vector_id: String,
    pub name: String,
    pub diagnostic_code: String,
    pub status: String, // "ok" | "alert"
    pub total_events: u64,
    pub last_seen_ms: Option<u64>,
    pub mitigation_active: bool,
    pub summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurityAlert {
    pub id: String,
    pub vector_id: String,
    pub diagnostic_code: String,
    pub severity: String, // "critical" | "high" | "medium" | "low"
    pub code: String,
    pub message: String,
    pub timestamp_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurityDetectionReport {
    pub service: String,
    pub generated_at_ms: u64,
    pub active_kids: Vec<String>,
    pub revoked_kids: Vec<String>,
    pub posture_checks: Vec<PostureCheck>,
    pub detectors: Vec<DetectorStatus>,
    pub recent_alerts: Vec<SecurityAlert>,
}

#[derive(Default)]
struct CounterSlot {
    total: AtomicU64,
    last_seen_ms: AtomicU64,
}

impl CounterSlot {
    #[inline]
    fn record(&self, now_ms: u64) -> u64 {
        self.last_seen_ms.store(now_ms, Ordering::Relaxed);
        self.total.fetch_add(1, Ordering::Relaxed) + 1
    }

    #[inline]
    fn total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }

    #[inline]
    fn last_seen(&self) -> Option<u64> {
        let v = self.last_seen_ms.load(Ordering::Relaxed);
        if v == 0 { None } else { Some(v) }
    }
}

/// Global, lock-free-hot-path security detection registry for SpectraGQL.
pub struct SecurityDetectionRegistry {
    spoofed_identity_headers: CounterSlot,
    jwt_claim_mismatch: CounterSlot,
    jwt_expired_rejected: CounterSlot,
    jwt_multi_ip_reuse: CounterSlot,
    unauthenticated_rest_writes: CounterSlot,
    jwks_unknown_kid_failures: CounterSlot,
    admin_auth_failures: CounterSlot,
    admin_cidr_denials: CounterSlot,
    ws_unauthenticated_connections: CounterSlot,
    mode_b_unauthenticated_mutations: CounterSlot,
    alerts: RwLock<VecDeque<SecurityAlert>>,
    sid_ip_tracker: Mutex<LruCache<u64, u64>>,
}

static GLOBAL_DETECTIONS: OnceLock<SecurityDetectionRegistry> = OnceLock::new();

impl SecurityDetectionRegistry {
    pub fn new() -> Self {
        let cap = NonZeroUsize::new(SID_IP_CACHE_CAPACITY).unwrap_or(NonZeroUsize::MIN);
        Self {
            spoofed_identity_headers: CounterSlot::default(),
            jwt_claim_mismatch: CounterSlot::default(),
            jwt_expired_rejected: CounterSlot::default(),
            jwt_multi_ip_reuse: CounterSlot::default(),
            unauthenticated_rest_writes: CounterSlot::default(),
            jwks_unknown_kid_failures: CounterSlot::default(),
            admin_auth_failures: CounterSlot::default(),
            admin_cidr_denials: CounterSlot::default(),
            ws_unauthenticated_connections: CounterSlot::default(),
            mode_b_unauthenticated_mutations: CounterSlot::default(),
            alerts: RwLock::new(VecDeque::with_capacity(MAX_RECENT_ALERTS)),
            sid_ip_tracker: Mutex::new(LruCache::new(cap)),
        }
    }

    pub fn global() -> &'static Self {
        GLOBAL_DETECTIONS.get_or_init(Self::new)
    }

    #[inline]
    fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }

    /// Non-blocking bounded alert enqueue (drops alert rather than blocking hot-path traffic).
    fn push_alert(
        &self,
        vector_id: &str,
        diagnostic_code: &str,
        severity: &str,
        code: &str,
        message: impl Into<String>,
        metadata: Option<Value>,
        now_ms: u64,
    ) {
        if let Ok(mut guard) = self.alerts.try_write() {
            if guard.len() >= MAX_RECENT_ALERTS {
                guard.pop_front();
            }
            guard.push_back(SecurityAlert {
                id: uuid::Uuid::now_v7().to_string(),
                vector_id: vector_id.to_string(),
                diagnostic_code: diagnostic_code.to_string(),
                severity: severity.to_string(),
                code: code.to_string(),
                message: message.into(),
                timestamp_ms: now_ms,
                metadata,
            });
        }
    }

    /// V1 (`GQL-SEC-0003`): Client supplied spoofed x-user-id / x-tenant-id / x-user-roles headers.
    pub fn record_spoofed_identity_header(&self, header_names: &[&str], uri: &str) {
        let now = Self::now_ms();
        self.spoofed_identity_headers.record(now);
        self.push_alert(
            "V1",
            GQL_SEC_0003.code,
            "high",
            "SPOOFED_IDENTITY_HEADER",
            format!(
                "Client supplied spoofed identity headers ({}) on {} (stripped at edge)",
                header_names.join(", "),
                uri
            ),
            Some(serde_json::json!({ "headers": header_names, "uri": uri })),
            now,
        );
    }

    /// V2 (`GQL-SEC-0004`): JWT iss, aud, or app_id mismatch.
    pub fn record_jwt_claim_mismatch(&self, reason: &str, app_id: Option<&str>) {
        let now = Self::now_ms();
        self.jwt_claim_mismatch.record(now);
        self.push_alert(
            "V2",
            GQL_SEC_0004.code,
            "high",
            "JWT_CLAIM_MISMATCH",
            reason.to_string(),
            Some(serde_json::json!({ "app_id": app_id })),
            now,
        );
    }

    /// V4: Expired JWT rejected.
    pub fn record_jwt_expired(&self) {
        self.jwt_expired_rejected.record(Self::now_ms());
    }

    /// V4 (`GQL-SEC-0005`): Track (sid, client_ip) to detect concurrent multi-IP reuse of the same session JWT.
    pub fn check_sid_ip_drift(&self, sid: &str, client_ip: &str) {
        if sid.is_empty() || client_ip.is_empty() {
            return;
        }
        let sid_hash = fnv1a_64(sid.as_bytes());
        let ip_hash = fnv1a_64(client_ip.as_bytes());
        let mut drifted = false;
        if let Some(mut cache) = self.sid_ip_tracker.try_lock() {
            if let Some(&prev_ip) = cache.get(&sid_hash) {
                if prev_ip != ip_hash {
                    drifted = true;
                    cache.put(sid_hash, ip_hash);
                }
            } else {
                cache.put(sid_hash, ip_hash);
            }
        }
        if drifted {
            let now = Self::now_ms();
            self.jwt_multi_ip_reuse.record(now);
            self.push_alert(
                "V4",
                GQL_SEC_0005.code,
                "medium",
                "JWT_MULTI_IP_REUSE",
                "Same JWT session (sid) observed from multiple distinct client IPs",
                Some(serde_json::json!({ "sid_prefix": &sid[..sid.len().min(8)] })),
                now,
            );
        }
    }

    /// V6 (`GQL-SEC-0006`): Unauthenticated non-/authn REST write request passed through edge.
    pub fn record_unauthenticated_rest_write(&self, method: &str, path: &str) {
        let now = Self::now_ms();
        self.unauthenticated_rest_writes.record(now);
        self.push_alert(
            "V6",
            GQL_SEC_0006.code,
            "high",
            "UNAUTHENTICATED_REST_WRITE",
            format!(
                "Unauthenticated {} {} passed edge pipeline under permissive queries_default",
                method, path
            ),
            Some(serde_json::json!({ "method": method, "path": path })),
            now,
        );
    }

    /// V7 (`GQL-SEC-0007`): Unknown JWKS kid verification failure.
    pub fn record_unknown_kid_failure(&self, kid: Option<&str>) {
        let now = Self::now_ms();
        self.jwks_unknown_kid_failures.record(now);
        self.push_alert(
            "V7",
            GQL_SEC_0007.code,
            "medium",
            "JWKS_UNKNOWN_KID",
            format!("JWT verification failed due to unknown JWKS kid: {:?}", kid),
            Some(serde_json::json!({ "kid": kid })),
            now,
        );
    }

    /// V10 (`GQL-SEC-0008`): Admin API auth failure (401).
    pub fn record_admin_auth_failure(&self, client_ip: &str, path: &str) {
        let now = Self::now_ms();
        self.admin_auth_failures.record(now);
        self.push_alert(
            "V10",
            GQL_SEC_0008.code,
            "high",
            "ADMIN_AUTH_FAILURE",
            format!("Unauthorized Admin API access attempt on {} from {}", path, client_ip),
            Some(serde_json::json!({ "client_ip": client_ip, "path": path })),
            now,
        );
    }

    /// V10 (`GQL-SEC-0008`): Admin API CIDR allowlist denial (403).
    pub fn record_admin_cidr_denial(&self, client_ip: &str, path: &str) {
        let now = Self::now_ms();
        self.admin_cidr_denials.record(now);
        self.push_alert(
            "V10",
            GQL_SEC_0008.code,
            "high",
            "ADMIN_CIDR_DENIED",
            format!("Admin API blocked disallowed IP {} on {}", client_ip, path),
            Some(serde_json::json!({ "client_ip": client_ip, "path": path })),
            now,
        );
    }

    /// V11 (`GQL-SEC-0009`): Unauthenticated WebSocket connection attempt.
    pub fn record_ws_unauthenticated(&self, rejected: bool) {
        let now = Self::now_ms();
        self.ws_unauthenticated_connections.record(now);
        self.push_alert(
            "V11",
            GQL_SEC_0009.code,
            if rejected { "medium" } else { "high" },
            "WS_UNAUTHENTICATED_CONNECTION",
            if rejected {
                "Rejected unauthenticated GraphQL WebSocket subscription upgrade"
            } else {
                "Unauthenticated GraphQL WebSocket subscription upgrade observed"
            },
            Some(serde_json::json!({ "rejected": rejected })),
            now,
        );
    }

    /// V11 (`GQL-SEC-0010`): Mode B mutation dispatched without verified identity claims.
    pub fn record_mode_b_unauthenticated_mutation(&self, operation: &str) {
        let now = Self::now_ms();
        self.mode_b_unauthenticated_mutations.record(now);
        self.push_alert(
            "V11",
            GQL_SEC_0010.code,
            "medium",
            "MODE_B_UNAUTHENTICATED_MUTATION",
            format!("Mode B mutation '{}' dispatched without verified auth claims", operation),
            Some(serde_json::json!({ "operation": operation })),
            now,
        );
    }

    pub fn build_report(
        &self,
        active_kids: Vec<String>,
        posture_checks: Vec<PostureCheck>,
        mitigation_flags: MitigationFlags,
    ) -> SecurityDetectionReport {
        let make = |vector_id: &str,
                    name: &str,
                    diagnostic_code: &str,
                    slot: &CounterSlot,
                    mitigation_active: bool,
                    summary: &str| {
            let total = slot.total();
            DetectorStatus {
                vector_id: vector_id.to_string(),
                name: name.to_string(),
                diagnostic_code: diagnostic_code.to_string(),
                status: if total > 0 { "alert".to_string() } else { "ok".to_string() },
                total_events: total,
                last_seen_ms: slot.last_seen(),
                mitigation_active,
                summary: summary.to_string(),
            }
        };

        let detectors = vec![
            make(
                "V1",
                "spoofed_identity_headers",
                GQL_SEC_0003.code,
                &self.spoofed_identity_headers,
                true,
                "Client requests arriving with spoofed x-user-* headers (stripped at edge)",
            ),
            make(
                "V2",
                "jwt_claim_mismatch",
                GQL_SEC_0004.code,
                &self.jwt_claim_mismatch,
                mitigation_flags.iss_aud_or_app_enforced,
                "JWT iss, aud, or app_id mismatches rejected at edge",
            ),
            make(
                "V4",
                "jwt_multi_ip_reuse",
                GQL_SEC_0005.code,
                &self.jwt_multi_ip_reuse,
                true,
                "Same JWT session (sid) observed across distinct client IPs",
            ),
            make(
                "V4",
                "jwt_expired_rejected",
                crate::core::error_codes::GQL_AUTH_0001.code,
                &self.jwt_expired_rejected,
                true,
                "Expired JWT tokens rejected at edge",
            ),
            make(
                "V6",
                "unauthenticated_rest_writes",
                GQL_SEC_0006.code,
                &self.unauthenticated_rest_writes,
                mitigation_flags.rest_writes_guarded,
                "Unauthenticated non-/authn REST write requests passing edge",
            ),
            make(
                "V7",
                "jwks_unknown_kid_failures",
                GQL_SEC_0007.code,
                &self.jwks_unknown_kid_failures,
                true,
                "JWT verification failures due to unknown JWKS kid",
            ),
            make(
                "V10",
                "admin_auth_failures",
                GQL_SEC_0008.code,
                &self.admin_auth_failures,
                mitigation_flags.admin_auth_required,
                "Unauthorized Admin API requests (401)",
            ),
            make(
                "V10",
                "admin_cidr_denials",
                GQL_SEC_0008.code,
                &self.admin_cidr_denials,
                true,
                "Admin API requests blocked by allowed_ips CIDR allowlist (403)",
            ),
            make(
                "V11",
                "ws_unauthenticated_connections",
                GQL_SEC_0009.code,
                &self.ws_unauthenticated_connections,
                mitigation_flags.ws_auth_required,
                "Unauthenticated WebSocket subscription connections",
            ),
            make(
                "V11",
                "mode_b_unauthenticated_mutations",
                GQL_SEC_0010.code,
                &self.mode_b_unauthenticated_mutations,
                mitigation_flags.mutations_deny_unlisted,
                "Mode B async mutations dispatched without verified auth claims",
            ),
        ];

        let recent_alerts = self
            .alerts
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .rev()
            .cloned()
            .collect();

        SecurityDetectionReport {
            service: "spectragql".to_string(),
            generated_at_ms: Self::now_ms(),
            active_kids,
            revoked_kids: Vec::new(),
            posture_checks,
            detectors,
            recent_alerts,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct MitigationFlags {
    pub iss_aud_or_app_enforced: bool,
    pub rest_writes_guarded: bool,
    pub admin_auth_required: bool,
    pub ws_auth_required: bool,
    pub mutations_deny_unlisted: bool,
}

/// Computes `X-Spectra-Attestation: t=<epoch_s>,v1=<hex_hmac_sha256>` for Mode A upstream verification.
pub fn sign_edge_attestation(
    secret: &[u8],
    epoch_secs: u64,
    request_id: &str,
    user_id: &str,
    tenant_id: &str,
    roles: &str,
    app_id: &str,
) -> String {
    let payload = format!(
        "{}|{}|{}|{}|{}|{}",
        epoch_secs, request_id, user_id, tenant_id, roles, app_id
    );
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let tag = hmac::sign(&key, payload.as_bytes());
    let mut hex_sig = String::with_capacity(64);
    for b in tag.as_ref() {
        use std::fmt::Write;
        let _ = write!(&mut hex_sig, "{:02x}", b);
    }
    format!("t={},v1={}", epoch_secs, hex_sig)
}

#[inline]
fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_detection_registry_and_attestation() {
        let reg = SecurityDetectionRegistry::new();
        reg.record_spoofed_identity_header(&["x-user-id", "x-user-roles"], "/graphql");
        reg.record_jwt_claim_mismatch("issuer mismatch", Some("app_a"));
        reg.check_sid_ip_drift("sid_12345678", "10.0.0.1");
        reg.check_sid_ip_drift("sid_12345678", "10.0.0.2");

        let report = reg.build_report(vec!["ed_abc".to_string()], vec![], MitigationFlags::default());
        assert_eq!(report.service, "spectragql");
        assert_eq!(report.active_kids, vec!["ed_abc"]);
        let v1 = report.detectors.iter().find(|d| d.name == "spoofed_identity_headers").unwrap();
        assert_eq!(v1.diagnostic_code, "GQL-SEC-0003");
        assert_eq!(v1.total_events, 1);
        assert_eq!(v1.status, "alert");
        let v4 = report.detectors.iter().find(|d| d.name == "jwt_multi_ip_reuse").unwrap();
        assert_eq!(v4.diagnostic_code, "GQL-SEC-0005");
        assert_eq!(v4.total_events, 1);
        assert_eq!(report.recent_alerts.len(), 3);

        let sig = sign_edge_attestation(b"supersecret", 1700000000, "req-1", "u1", "t1", "admin", "app1");
        assert!(sig.starts_with("t=1700000000,v1="));
        assert_eq!(sig.len(), "t=1700000000,v1=".len() + 64);
    }
}
