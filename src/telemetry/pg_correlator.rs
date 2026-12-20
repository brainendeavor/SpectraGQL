use crate::core::config::PgCorrelationConfig;
use serde::Serialize;
use serde_json::Value;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use uuid::Uuid;

const MAX_WALK_DEPTH: usize = 6;
const MAX_SCALARS_PER_OP: usize = 32;
const MAX_BATCH_SIZE: usize = 32;
const MIN_SCALAR_STR_LEN: usize = 4;
const MAX_SCALAR_STR_LEN: usize = 128;

const LOW_CARDINALITY_WORDS: &[&str] = &[
    "true", "false", "null", "none", "asc", "desc", "active", "inactive", "pending", "default",
    "unknown", "admin", "user", "public", "private", "open", "closed", "draft", "deleted", "all",
    "any", "new", "old", "yes", "no", "ok", "error", "failed", "success", "completed",
];

/// Payload posted to SpectraPG's `POST /api/v1/correlate/operations` (or `/batch`).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct PgCorrelateOp {
    pub trace_id: String,
    pub operation_name: String,
    pub service: String,
    pub scalar_values: Vec<String>,
    pub database: String,
}

#[derive(Debug, Serialize)]
struct PgCorrelateBatchPayload {
    operations: Vec<PgCorrelateOp>,
}

/// Extracts high-entropy scalar variable values from an already-parsed GraphQL `variables` JSON value.
///
/// Strictly avoids JSON re-parsing and filters out low-cardinality noise (booleans, nulls,
/// empty/short strings, common enum/sort keywords, floats, and small integers).
pub fn extract_high_entropy_scalars(vars: &Value, min_int_value: i64) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    walk_value(vars, 0, min_int_value.max(0), &mut seen, &mut out);
    out
}

fn walk_value(
    val: &Value,
    depth: usize,
    min_int_value: i64,
    seen: &mut HashSet<String>,
    out: &mut Vec<String>,
) {
    if depth > MAX_WALK_DEPTH || out.len() >= MAX_SCALARS_PER_OP {
        return;
    }
    match val {
        Value::Null | Value::Bool(_) => {}
        Value::Number(num) => {
            if let Some(i) = num.as_i64() {
                if i.saturating_abs() >= min_int_value {
                    let s = i.to_string();
                    if seen.insert(s.clone()) {
                        out.push(s);
                    }
                }
            } else if let Some(u) = num.as_u64() {
                if u >= min_int_value as u64 {
                    let s = u.to_string();
                    if seen.insert(s.clone()) {
                        out.push(s);
                    }
                }
            }
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if is_high_entropy_string(trimmed, min_int_value) && seen.insert(trimmed.to_string()) {
                out.push(trimmed.to_string());
            }
        }
        Value::Array(items) => {
            for item in items {
                if out.len() >= MAX_SCALARS_PER_OP {
                    break;
                }
                walk_value(item, depth + 1, min_int_value, seen, out);
            }
        }
        Value::Object(map) => {
            for v in map.values() {
                if out.len() >= MAX_SCALARS_PER_OP {
                    break;
                }
                walk_value(v, depth + 1, min_int_value, seen, out);
            }
        }
    }
}

fn is_high_entropy_string(s: &str, min_int_value: i64) -> bool {
    let len = s.len();
    if len < MIN_SCALAR_STR_LEN || len > MAX_SCALAR_STR_LEN {
        return false;
    }
    // Reject strings containing newlines or control chars (unlikely to be IDs/slugs/emails)
    if s.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return false;
    }
    // If string is purely a signed integer, apply the same small-int cardinality guard
    if let Ok(n) = s.parse::<i64>() {
        return n.saturating_abs() >= min_int_value;
    }
    // Filter out common low-cardinality keywords/enums
    let lower = s.to_ascii_lowercase();
    if LOW_CARDINALITY_WORDS.contains(&lower.as_str()) {
        return false;
    }
    true
}

/// Non-blocking off-hot-path correlator that dispatches GraphQL operation fingerprints
/// to SpectraPG's `/api/v1/correlate/operations` endpoint via a bounded `mpsc::try_send` channel.
#[derive(Clone)]
pub struct PgCorrelator {
    tx: mpsc::Sender<PgCorrelateOp>,
    config: Arc<PgCorrelationConfig>,
    dropped_count: Arc<AtomicU64>,
    sent_count: Arc<AtomicU64>,
}

impl PgCorrelator {
    /// Spawns a dedicated background worker thread (with its own single-threaded Tokio runtime)
    /// when `config.admin_url` is configured. Returns `None` if disabled.
    pub fn spawn(config: PgCorrelationConfig) -> Option<Self> {
        let base_url = config
            .admin_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())?
            .trim_end_matches('/')
            .to_string();

        let cap = config.channel_capacity.clamp(16, 16_384);
        let (tx, rx) = mpsc::channel::<PgCorrelateOp>(cap);
        let dropped_count = Arc::new(AtomicU64::new(0));
        let sent_count = Arc::new(AtomicU64::new(0));
        let config_arc = Arc::new(config);

        let worker_cfg = config_arc.clone();
        let worker_sent = sent_count.clone();

        let spawn_res = std::thread::Builder::new()
            .name("spectra-pg-correlator".to_string())
            .spawn(move || {
                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(e) => {
                        log::warn!("PgCorrelator: failed to build background Tokio runtime: {}", e);
                        return;
                    }
                };
                rt.block_on(run_correlator_worker(rx, base_url, worker_cfg, worker_sent));
            });

        if let Err(e) = spawn_res {
            log::warn!("PgCorrelator: failed to spawn background thread: {}", e);
            return None;
        }

        Some(Self {
            tx,
            config: config_arc,
            dropped_count,
            sent_count,
        })
    }

    /// Creates a correlator backed by an existing channel sender (useful for deterministic unit tests).
    #[cfg(test)]
    pub(crate) fn from_channel(
        tx: mpsc::Sender<PgCorrelateOp>,
        config: PgCorrelationConfig,
    ) -> Self {
        Self {
            tx,
            config: Arc::new(config),
            dropped_count: Arc::new(AtomicU64::new(0)),
            sent_count: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Hot-path entry point: extracts high-entropy scalars from the already-parsed GraphQL JSON body
    /// and enqueues via non-blocking `try_send`. Never blocks, never awaits, never re-parses JSON.
    pub fn try_enqueue_graphql(
        &self,
        request_id: Uuid,
        operation_name: Option<&str>,
        root_field: Option<&str>,
        app_id: &str,
        json_body: &Value,
    ) {
        let Some(database) = self.config.resolve_database(app_id) else {
            return;
        };
        let Some(vars) = json_body.get("variables") else {
            return;
        };
        if vars.is_null() {
            return;
        }

        let scalar_values = extract_high_entropy_scalars(vars, self.config.min_int_value);
        if scalar_values.is_empty() {
            return;
        }

        let op_name = operation_name
            .filter(|s| !s.is_empty())
            .or_else(|| root_field.filter(|s| !s.is_empty()))
            .unwrap_or("graphql_op")
            .to_string();

        let op = PgCorrelateOp {
            trace_id: request_id.to_string(),
            operation_name: op_name,
            service: "SpectraGQL".to_string(),
            scalar_values,
            database: database.to_string(),
        };

        if self.tx.try_send(op).is_err() {
            self.dropped_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn dropped_count(&self) -> u64 {
        self.dropped_count.load(Ordering::Relaxed)
    }

    pub fn sent_count(&self) -> u64 {
        self.sent_count.load(Ordering::Relaxed)
    }
}

async fn run_correlator_worker(
    mut rx: mpsc::Receiver<PgCorrelateOp>,
    base_url: String,
    config: Arc<PgCorrelationConfig>,
    sent_count: Arc<AtomicU64>,
) {
    let timeout = Duration::from_millis(config.timeout_ms.clamp(100, 10_000));
    let client = match reqwest::Client::builder()
        .timeout(timeout)
        .pool_max_idle_per_host(4)
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            log::warn!("PgCorrelator: failed to construct HTTP client: {}", e);
            return;
        }
    };

    let single_url = format!("{}/api/v1/correlate/operations", base_url);
    let batch_url = format!("{}/api/v1/correlate/operations/batch", base_url);
    let token = config
        .admin_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let mut batch_supported = true;
    let mut last_warn_at: Option<Instant> = None;

    while let Some(first) = rx.recv().await {
        // Immediate flush for low-latency correlation; opportunistically coalesce already-queued ops.
        let mut batch = Vec::with_capacity(MAX_BATCH_SIZE);
        batch.push(first);
        while batch.len() < MAX_BATCH_SIZE {
            match rx.try_recv() {
                Ok(next) => batch.push(next),
                Err(_) => break,
            }
        }

        if batch.len() == 1 || !batch_supported {
            for op in batch {
                send_single(
                    &client,
                    &single_url,
                    token.as_deref(),
                    &op,
                    &sent_count,
                    &mut last_warn_at,
                )
                .await;
            }
        } else {
            let payload = PgCorrelateBatchPayload { operations: batch };
            let Ok(body) = serde_json::to_vec(&payload) else {
                continue;
            };
            let mut req = client
                .post(&batch_url)
                .header("content-type", "application/json")
                .body(body);
            if let Some(tok) = token.as_deref() {
                req = req.bearer_auth(tok);
            }
            match req.send().await {
                Ok(resp) if resp.status().is_success() => {
                    sent_count.fetch_add(payload.operations.len() as u64, Ordering::Relaxed);
                }
                Ok(resp) if resp.status() == reqwest::StatusCode::NOT_FOUND => {
                    // Graceful fallback when talking to an older SpectraPG without /batch
                    batch_supported = false;
                    for op in payload.operations {
                        send_single(
                            &client,
                            &single_url,
                            token.as_deref(),
                            &op,
                            &sent_count,
                            &mut last_warn_at,
                        )
                        .await;
                    }
                }
                Ok(resp) => {
                    warn_rate_limited(
                        &mut last_warn_at,
                        &format!(
                            "PgCorrelator: batch POST {} returned HTTP {}",
                            batch_url,
                            resp.status()
                        ),
                    );
                }
                Err(e) => {
                    warn_rate_limited(
                        &mut last_warn_at,
                        &format!("PgCorrelator: batch POST {} failed: {}", batch_url, e),
                    );
                }
            }
        }
    }
}

async fn send_single(
    client: &reqwest::Client,
    url: &str,
    token: Option<&str>,
    op: &PgCorrelateOp,
    sent_count: &AtomicU64,
    last_warn_at: &mut Option<Instant>,
) {
    let Ok(body) = serde_json::to_vec(op) else {
        return;
    };
    let mut req = client
        .post(url)
        .header("content-type", "application/json")
        .body(body);
    if let Some(tok) = token {
        req = req.bearer_auth(tok);
    }
    match req.send().await {
        Ok(resp) if resp.status().is_success() => {
            sent_count.fetch_add(1, Ordering::Relaxed);
        }
        Ok(resp) => {
            warn_rate_limited(
                last_warn_at,
                &format!("PgCorrelator: POST {} returned HTTP {}", url, resp.status()),
            );
        }
        Err(e) => {
            warn_rate_limited(
                last_warn_at,
                &format!("PgCorrelator: POST {} failed: {}", url, e),
            );
        }
    }
}

fn warn_rate_limited(last_warn_at: &mut Option<Instant>, msg: &str) {
    let should_log = match last_warn_at {
        None => true,
        Some(prev) => prev.elapsed() >= Duration::from_secs(30),
    };
    if should_log {
        log::warn!("{}", msg);
        *last_warn_at = Some(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_extract_high_entropy_scalars_filters_noise_and_keeps_ids() {
        let vars = json!({
            "id": "0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b",
            "email": "alice@example.org",
            "slug": "quarterly-report-2026",
            "snowflakeId": 9876543210123_i64,
            "page": 1,
            "limit": 20,
            "offset": 0,
            "negSmall": -5,
            "active": true,
            "deleted": false,
            "empty": "",
            "short": "abc",
            "sort": "DESC",
            "status": "pending",
            "nullVal": null,
            "nested": {
                "orgId": "org_9f8e7d6c5b4a",
                "tags": ["ok", "tag-alpha-01", "0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b"]
            }
        });

        let scalars = extract_high_entropy_scalars(&vars, 1000);
        assert!(scalars.contains(&"0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b".to_string()));
        assert!(scalars.contains(&"alice@example.org".to_string()));
        assert!(scalars.contains(&"quarterly-report-2026".to_string()));
        assert!(scalars.contains(&"9876543210123".to_string()));
        assert!(scalars.contains(&"org_9f8e7d6c5b4a".to_string()));
        assert!(scalars.contains(&"tag-alpha-01".to_string()));

        // Low-cardinality noise must be filtered out
        assert!(!scalars.contains(&"1".to_string()));
        assert!(!scalars.contains(&"20".to_string()));
        assert!(!scalars.contains(&"0".to_string()));
        assert!(!scalars.contains(&"-5".to_string()));
        assert!(!scalars.contains(&"true".to_string()));
        assert!(!scalars.contains(&"false".to_string()));
        assert!(!scalars.contains(&"abc".to_string()));
        assert!(!scalars.contains(&"DESC".to_string()));
        assert!(!scalars.contains(&"pending".to_string()));
        assert!(!scalars.contains(&"ok".to_string()));

        // Deduplicated
        let uuid_count = scalars
            .iter()
            .filter(|s| *s == "0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b")
            .count();
        assert_eq!(uuid_count, 1);
    }

    #[test]
    fn test_try_enqueue_non_blocking_drops_when_channel_full() {
        let (tx, mut rx) = mpsc::channel(1);
        let cfg = PgCorrelationConfig {
            admin_url: Some("http://127.0.0.1:6433".to_string()),
            database: Some("app_db".to_string()),
            ..Default::default()
        };
        let correlator = PgCorrelator::from_channel(tx, cfg);
        let body = json!({
            "query": "query GetOrder($id: ID!) { order(id: $id) { id } }",
            "variables": { "id": "0195a0b1-c2d3-7e4f-8a9b-0c1d2e3f4a5b" }
        });

        let id1 = Uuid::now_v7();
        let id2 = Uuid::now_v7();
        correlator.try_enqueue_graphql(id1, Some("GetOrder"), None, "default", &body);
        correlator.try_enqueue_graphql(id2, Some("GetOrder"), None, "default", &body);

        assert_eq!(correlator.dropped_count(), 1);
        let received = rx.try_recv().expect("first item should be queued");
        assert_eq!(received.trace_id, id1.to_string());
        assert_eq!(received.database, "app_db");
        assert_eq!(received.service, "SpectraGQL");
        assert_eq!(received.operation_name, "GetOrder");
    }

    #[test]
    fn test_try_enqueue_skips_when_no_high_entropy_scalars() {
        let (tx, mut rx) = mpsc::channel(4);
        let cfg = PgCorrelationConfig {
            admin_url: Some("http://127.0.0.1:6433".to_string()),
            database: Some("app_db".to_string()),
            ..Default::default()
        };
        let correlator = PgCorrelator::from_channel(tx, cfg);
        let body = json!({
            "query": "query ListItems($limit: Int) { items(limit: $limit) { id } }",
            "variables": { "limit": 20, "active": true }
        });

        correlator.try_enqueue_graphql(Uuid::now_v7(), Some("ListItems"), None, "default", &body);
        assert!(rx.try_recv().is_err());
        assert_eq!(correlator.dropped_count(), 0);
    }

    #[test]
    fn test_pg_correlation_config_redacts_token_in_debug() {
        let cfg = PgCorrelationConfig {
            admin_url: Some("http://127.0.0.1:6433".to_string()),
            admin_token: Some("super-secret-pg-token".to_string()),
            database: Some("app_db".to_string()),
            ..Default::default()
        };
        let dbg = format!("{:?}", cfg);
        assert!(!dbg.contains("super-secret-pg-token"));
        assert!(dbg.contains("[REDACTED]"));
    }
}
