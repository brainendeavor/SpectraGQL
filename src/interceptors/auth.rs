use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine;
use lru::LruCache;
use parking_lot::Mutex;
use ring::hmac;
use ring::signature::{UnparsedPublicKey, ED25519, RSA_PKCS1_2048_8192_SHA256};

use crate::interceptors::context::{
    AuthClaims, InterceptorContext, InterceptorRejection, InterceptorVerdict,
};
use crate::interceptors::request::RequestInterceptor;
use crate::protocol::GraphQLOperationType;

/// Policy modes determining how unmapped or unauthorized operations are handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyMode {
    /// Reminds developers to configure authz, evaluates all rules, and emits audit warnings without blocking (Default for DX).
    #[default]
    AuditOnly,
    /// Permissive mode: never blocks unauthenticated or unmapped traffic; injects claims when token is present.
    PassAll,
    /// Requires a valid authenticated token; allows any unmapped operation if identity is valid.
    AllowAuthenticated,
    /// Production zero-trust: blocks any operation not explicitly unauthenticated or permitted by role.
    DenyUnlisted,
}

impl PolicyMode {
    pub fn from_str(s: &str) -> Self {
        match s.to_ascii_lowercase().as_str() {
            "pass_all" | "permissive" => Self::PassAll,
            "allow_authenticated" => Self::AllowAuthenticated,
            "deny_unlisted" | "strict" | "zero_trust" => Self::DenyUnlisted,
            _ => Self::AuditOnly,
        }
    }
}

/// JSON paths to extract standard claims from diverse token formats (Clerk, Auth0, Supabase, Keycloak, etc.).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ClaimsMapping {
    pub subject_path: String,
    pub tenant_path: Option<String>,
    pub roles_path: String,
    pub permissions_path: Option<String>,
}

impl Default for ClaimsMapping {
    fn default() -> Self {
        Self {
            subject_path: "sub".to_string(),
            tenant_path: Some("org_id".to_string()),
            roles_path: "roles".to_string(),
            permissions_path: Some("permissions".to_string()),
        }
    }
}

/// Key entry from a JSON Web Key Set (JWKS).
#[derive(Debug, Clone)]
pub enum JwksKey {
    RsaPkcs1 { der_bytes: Vec<u8> },
    Ed25519 { raw_bytes: Vec<u8> },
}

/// RAII guard that aborts the background JWKS refresher task when the last AuthProvider clone is dropped
/// (e.g. on config hot-reload), preventing leaked background tasks.
pub struct JwksRefreshGuard {
    abort_handle: tokio::task::AbortHandle,
}

impl Drop for JwksRefreshGuard {
    fn drop(&mut self) {
        self.abort_handle.abort();
    }
}

/// Universal token verification provider (HMAC secrets, static public keys, or remote JWKS).
#[derive(Clone)]
pub enum AuthProvider {
    Hmac(Arc<Vec<u8>>),
    Jwks {
        jwks_url: String,
        keys: Arc<RwLock<HashMap<String, JwksKey>>>,
        last_refreshed: Arc<RwLock<Option<Instant>>>,
        refresh_interval: Duration,
        #[allow(dead_code)]
        refresh_guard: Option<Arc<JwksRefreshGuard>>,
    },
    StaticKey {
        kid: Option<String>,
        key: JwksKey,
    },
}

impl AuthProvider {
    pub fn hmac(secret: impl AsRef<[u8]>) -> Self {
        Self::Hmac(Arc::new(secret.as_ref().to_vec()))
    }

    pub fn static_rsa(kid: Option<String>, n_b64url: &str, e_b64url: &str) -> Result<Self, String> {
        let n = decode_b64url(n_b64url).map_err(|e| format!("Invalid RSA modulus 'n': {}", e))?;
        let e = decode_b64url(e_b64url).map_err(|e| format!("Invalid RSA exponent 'e': {}", e))?;
        let der = rsa_components_to_der(&n, &e);
        Ok(Self::StaticKey {
            kid,
            key: JwksKey::RsaPkcs1 { der_bytes: der },
        })
    }

    pub fn static_ed25519(kid: Option<String>, x_b64url: &str) -> Result<Self, String> {
        let raw = decode_b64url(x_b64url).map_err(|e| format!("Invalid Ed25519 public key 'x': {}", e))?;
        Ok(Self::StaticKey {
            kid,
            key: JwksKey::Ed25519 { raw_bytes: raw },
        })
    }

    pub fn jwks(url: impl Into<String>, refresh_interval: Duration) -> Self {
        let jwks_url = url.into();
        let keys = Arc::new(RwLock::new(HashMap::new()));
        let last_refreshed = Arc::new(RwLock::new(None));

        let refresh_guard = if tokio::runtime::Handle::try_current().is_ok() {
            let url_clone = jwks_url.clone();
            let keys_clone = keys.clone();
            let last_clone = last_refreshed.clone();
            let handle = tokio::spawn(async move {
                loop {
                    match fetch_jwks(&url_clone).await {
                        Ok(fetched_keys) => {
                            log::info!("Successfully refreshed {} JWKS keys from {}", fetched_keys.len(), url_clone);
                            *keys_clone.write().unwrap_or_else(|e| e.into_inner()) = fetched_keys;
                            *last_clone.write().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
                        }
                        Err(e) => {
                            log::warn!("Failed to refresh JWKS from {}: {}", url_clone, e);
                        }
                    }
                    tokio::time::sleep(refresh_interval).await;
                }
            });
            Some(Arc::new(JwksRefreshGuard {
                abort_handle: handle.abort_handle(),
            }))
        } else {
            None
        };

        Self::Jwks {
            jwks_url,
            keys,
            last_refreshed,
            refresh_interval,
            refresh_guard,
        }
    }

    /// Explicitly populates or overrides JWKS keys in-memory (useful for testing or initial hydration).
    pub fn set_jwks_keys(&self, new_keys: HashMap<String, JwksKey>) {
        if let Self::Jwks { keys, last_refreshed, .. } = self {
            *keys.write().unwrap_or_else(|e| e.into_inner()) = new_keys;
            *last_refreshed.write().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        }
    }

    /// Returns currently cached JWKS key IDs (`kid`) for Security Hub key-rotation auditing.
    pub fn cached_kids(&self) -> Vec<String> {
        match self {
            Self::Jwks { keys, .. } => {
                let mut kids: Vec<String> = keys
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .keys()
                    .cloned()
                    .collect();
                kids.sort();
                kids
            }
            Self::StaticKey { kid: Some(k), .. } => vec![k.clone()],
            _ => Vec::new(),
        }
    }

    /// Forces an immediate async JWKS refresh from `jwks_url`.
    pub async fn force_refresh_jwks(&self) -> Result<usize, String> {
        match self {
            Self::Jwks {
                jwks_url,
                keys,
                last_refreshed,
                ..
            } => {
                let fetched = fetch_jwks(jwks_url).await?;
                let count = fetched.len();
                *keys.write().unwrap_or_else(|e| e.into_inner()) = fetched;
                *last_refreshed.write().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
                Ok(count)
            }
            _ => Ok(0),
        }
    }

    /// Spawns a rate-limited (at most once per 60s) background JWKS refresh on unknown `kid`.
    fn maybe_trigger_unknown_kid_refresh(&self) {
        if let Self::Jwks {
            jwks_url,
            keys,
            last_refreshed,
            ..
        } = self
        {
            let should_refresh = {
                let guard = last_refreshed.read().unwrap_or_else(|e| e.into_inner());
                guard.map_or(true, |t| t.elapsed() >= Duration::from_secs(60))
            };
            if should_refresh && tokio::runtime::Handle::try_current().is_ok() {
                *last_refreshed.write().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
                let url_clone = jwks_url.clone();
                let keys_clone = keys.clone();
                tokio::spawn(async move {
                    if let Ok(fetched) = fetch_jwks(&url_clone).await {
                        log::info!(
                            "On-demand JWKS refresh loaded {} keys from {}",
                            fetched.len(),
                            url_clone
                        );
                        *keys_clone.write().unwrap_or_else(|e| e.into_inner()) = fetched;
                    }
                });
            }
        }
    }

    /// Verifies standard JWT structure and returns parsed claims JSON if signature matches.
    pub fn verify_jwt(&self, token: &str) -> Result<serde_json::Value, String> {
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 {
            return Err("JWT must contain exactly three parts separated by dots".to_string());
        }

        let header_json: serde_json::Value = decode_json_b64url(parts[0])
            .map_err(|e| format!("Failed to parse JWT header: {}", e))?;
        let payload_json: serde_json::Value = decode_json_b64url(parts[1])
            .map_err(|e| format!("Failed to parse JWT payload: {}", e))?;
        let signature_bytes = decode_b64url(parts[2])
            .map_err(|e| format!("Failed to decode JWT signature: {}", e))?;

        let signed_data = format!("{}.{}", parts[0], parts[1]);
        let signed_bytes = signed_data.as_bytes();

        let alg = header_json
            .get("alg")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "JWT header missing required 'alg' claim".to_string())?;
        let kid = header_json.get("kid").and_then(|v| v.as_str());

        match self {
            Self::Hmac(secret) => {
                if alg != "HS256" {
                    return Err(format!("Algorithm mismatch: expected HS256, got {}", alg));
                }
                let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_slice());
                hmac::verify(&key, signed_bytes, &signature_bytes)
                    .map_err(|_| "HMAC signature verification failed".to_string())?;
            }
            Self::StaticKey { kid: expected_kid, key } => {
                if let (Some(k1), Some(k2)) = (expected_kid, kid) {
                    if k1 != k2 {
                        return Err(format!("JWK Key ID mismatch: expected {}, got {}", k1, k2));
                    }
                }
                verify_key(key, alg, signed_bytes, &signature_bytes)?;
            }
            Self::Jwks { keys, .. } => {
                let lock = keys.read().unwrap_or_else(|e| e.into_inner());
                let matched_key = if let Some(k) = kid {
                    lock.get(k)
                } else if lock.len() == 1 {
                    lock.values().next()
                } else {
                    return Err("JWT header missing 'kid' claim for multi-key JWKS".to_string());
                };

                match matched_key {
                    Some(key) => verify_key(key, alg, signed_bytes, &signature_bytes)?,
                    None => {
                        drop(lock);
                        crate::admin::security_detections::SecurityDetectionRegistry::global()
                            .record_unknown_kid_failure(kid);
                        self.maybe_trigger_unknown_kid_refresh();
                        return Err(format!(
                            "No matching key found in JWKS for kid: {:?}",
                            kid
                        ));
                    }
                }
            }
        }

        // Validate expiration and not-before claims with 60s clock skew tolerance (RFC 7519)
        const CLOCK_SKEW_SECS: i64 = 60;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);

        let exp = payload_json
            .get("exp")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| "JWT missing required 'exp' claim".to_string())?;
        if now > exp.saturating_add(CLOCK_SKEW_SECS) {
            crate::admin::security_detections::SecurityDetectionRegistry::global()
                .record_jwt_expired();
            return Err("JWT token has expired".to_string());
        }

        if let Some(nbf) = payload_json.get("nbf").and_then(|v| v.as_i64()) {
            if now.saturating_add(CLOCK_SKEW_SECS) < nbf {
                return Err("JWT token not yet valid (nbf)".to_string());
            }
        }

        Ok(payload_json)
    }
}

/// Parses a JWKS JSON structure into a map of key ID -> JwksKey.
pub fn parse_jwks_from_json(json: &serde_json::Value) -> Result<HashMap<String, JwksKey>, String> {
    let keys_array = json
        .get("keys")
        .and_then(|v| v.as_array())
        .ok_or_else(|| "JWKS JSON missing 'keys' array".to_string())?;

    let mut map = HashMap::new();
    for (idx, key_obj) in keys_array.iter().enumerate() {
        let kty = key_obj.get("kty").and_then(|v| v.as_str()).unwrap_or_default();
        let kid = key_obj
            .get("kid")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("key_{}", idx));

        match kty {
            "RSA" => {
                let n = key_obj
                    .get("n")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| format!("RSA key '{}' missing 'n' component", kid))?;
                let e = key_obj
                    .get("e")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| format!("RSA key '{}' missing 'e' component", kid))?;
                let n_bytes = decode_b64url(n)
                    .map_err(|err| format!("Failed to decode 'n' for key '{}': {}", kid, err))?;
                let e_bytes = decode_b64url(e)
                    .map_err(|err| format!("Failed to decode 'e' for key '{}': {}", kid, err))?;
                let der = rsa_components_to_der(&n_bytes, &e_bytes);
                map.insert(kid, JwksKey::RsaPkcs1 { der_bytes: der });
            }
            "OKP" => {
                let crv = key_obj.get("crv").and_then(|v| v.as_str()).unwrap_or_default();
                if crv != "Ed25519" {
                    log::warn!("Unsupported OKP curve '{}' in JWKS for kid '{}'", crv, kid);
                    continue;
                }
                let x = key_obj
                    .get("x")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| format!("Ed25519 key '{}' missing 'x' component", kid))?;
                let x_bytes = decode_b64url(x)
                    .map_err(|err| format!("Failed to decode 'x' for key '{}': {}", kid, err))?;
                map.insert(kid, JwksKey::Ed25519 { raw_bytes: x_bytes });
            }
            other => {
                log::debug!("Skipping unsupported JWK key type '{}' for kid '{}'", other, kid);
            }
        }
    }
    Ok(map)
}

/// Asynchronously fetches JWKS keys from a remote URL with strict scheme check and 2 MB body cap.
pub async fn fetch_jwks(url: &str) -> Result<HashMap<String, JwksKey>, String> {
    const MAX_JWKS_BODY_BYTES: usize = 2 * 1024 * 1024;
    if !(url.starts_with("https://") || url.starts_with("http://")) {
        return Err(format!("Unsupported JWKS URL scheme: '{}'", url));
    }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| format!("Failed to create HTTP client: {}", e))?;

    let mut response = client
        .get(url)
        .header("accept", "application/json")
        .send()
        .await
        .map_err(|e| format!("Failed to fetch JWKS from '{}': {}", url, e))?;

    if !response.status().is_success() {
        return Err(format!(
            "JWKS endpoint '{}' returned HTTP {}",
            url,
            response.status()
        ));
    }

    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| format!("Failed to read JWKS response chunk: {}", e))?
    {
        if bytes.len().saturating_add(chunk.len()) > MAX_JWKS_BODY_BYTES {
            return Err(format!(
                "JWKS response from '{}' exceeded {} bytes limit",
                url, MAX_JWKS_BODY_BYTES
            ));
        }
        bytes.extend_from_slice(&chunk);
    }

    let json: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|e| format!("Failed to parse JWKS JSON from '{}': {}", url, e))?;

    parse_jwks_from_json(&json)
}

fn verify_key(key: &JwksKey, alg: &str, signed_data: &[u8], sig: &[u8]) -> Result<(), String> {
    match key {
        JwksKey::RsaPkcs1 { der_bytes } => {
            if alg != "RS256" {
                return Err(format!("Expected RS256 algorithm for RSA key, got {}", alg));
            }
            let public_key = UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, der_bytes);
            public_key
                .verify(signed_data, sig)
                .map_err(|_| "RSA signature verification failed".to_string())
        }
        JwksKey::Ed25519 { raw_bytes } => {
            if alg != "EdDSA" && alg != "ED25519" {
                return Err(format!("Expected EdDSA algorithm for Ed25519 key, got {}", alg));
            }
            let public_key = UnparsedPublicKey::new(&ED25519, raw_bytes);
            public_key
                .verify(signed_data, sig)
                .map_err(|_| "Ed25519 signature verification failed".to_string())
        }
    }
}

/// In-Memory L1 token cache entry.
#[derive(Clone)]
struct CachedAuth {
    claims: AuthClaims,
    expires_at: Instant,
}

const DEFAULT_L1_CACHE_CAPACITY: usize = 10_000;
const L1_CACHE_SHARDS: usize = 16;

fn hash_token_key(token: &str) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(token.as_bytes());
    let mut key = [0u8; 32];
    key.copy_from_slice(&digest);
    key
}

fn new_sharded_l1_cache(total_capacity: usize) -> Arc<[Mutex<LruCache<[u8; 32], CachedAuth>>; L1_CACHE_SHARDS]> {
    let per_shard = NonZeroUsize::new((total_capacity / L1_CACHE_SHARDS).max(1))
        .unwrap_or(NonZeroUsize::MIN);
    Arc::new(std::array::from_fn(|_| Mutex::new(LruCache::new(per_shard))))
}

/// High-velocity RequestInterceptor enforcing RBAC with decoupled OIDC/JWKS and policy mode continuum.
#[derive(Clone)]
pub struct RbacRequestInterceptor {
    provider: Option<AuthProvider>,
    claims_mapping: ClaimsMapping,
    mutations_default: PolicyMode,
    queries_default: PolicyMode,
    unauthenticated_ops: HashSet<String>,
    role_permissions: HashMap<String, Vec<String>>, // operation -> required roles
    l1_cache: Arc<[Mutex<LruCache<[u8; 32], CachedAuth>>; L1_CACHE_SHARDS]>,
    cache_ttl: Duration,
    service_tokens: Option<Arc<crate::core::service_tokens::ServiceTokenRegistry>>,
    expected_issuer: Option<String>,
    expected_audience: Option<String>,
    enforce_app_id: bool,
}

impl RbacRequestInterceptor {
    pub fn new() -> Self {
        let mut unauthenticated_ops = HashSet::new();
        unauthenticated_ops.insert("IntrospectionQuery".to_string());
        unauthenticated_ops.insert("__schema".to_string());
        unauthenticated_ops.insert("requestMagicLink".to_string());
        unauthenticated_ops.insert("verifyMagicLink".to_string());

        Self {
            provider: None,
            claims_mapping: ClaimsMapping::default(),
            mutations_default: PolicyMode::AuditOnly,
            queries_default: PolicyMode::PassAll,
            unauthenticated_ops,
            role_permissions: HashMap::new(),
            l1_cache: new_sharded_l1_cache(DEFAULT_L1_CACHE_CAPACITY),
            cache_ttl: Duration::from_secs(60),
            service_tokens: None,
            expected_issuer: None,
            expected_audience: None,
            enforce_app_id: false,
        }
    }

    pub fn with_expected_issuer(mut self, issuer: impl Into<String>) -> Self {
        let s = issuer.into();
        if !s.trim().is_empty() {
            self.expected_issuer = Some(s);
        }
        self
    }

    pub fn with_expected_audience(mut self, audience: impl Into<String>) -> Self {
        let s = audience.into();
        if !s.trim().is_empty() {
            self.expected_audience = Some(s);
        }
        self
    }

    pub fn with_enforce_app_id(mut self, enforce: bool) -> Self {
        self.enforce_app_id = enforce;
        self
    }

    pub fn cached_kids(&self) -> Vec<String> {
        self.provider
            .as_ref()
            .map(|p| p.cached_kids())
            .unwrap_or_default()
    }

    pub fn clear_token_cache(&self) {
        for shard in self.l1_cache.iter() {
            shard.lock().clear();
        }
    }

    pub async fn force_refresh_jwks(&self) -> Result<usize, String> {
        self.clear_token_cache();
        if let Some(ref p) = self.provider {
            p.force_refresh_jwks().await
        } else {
            Ok(0)
        }
    }

    pub fn with_service_tokens(
        mut self,
        service_tokens: Arc<crate::core::service_tokens::ServiceTokenRegistry>,
    ) -> Self {
        self.service_tokens = Some(service_tokens);
        self
    }

    pub fn with_cache_capacity(mut self, capacity: usize) -> Self {
        if capacity > 0 {
            self.l1_cache = new_sharded_l1_cache(capacity);
        }
        self
    }

    pub fn with_cache_ttl(mut self, ttl: Duration) -> Self {
        self.cache_ttl = ttl;
        self
    }

    pub fn with_provider(mut self, provider: AuthProvider) -> Self {
        self.provider = Some(provider);
        self
    }

    pub fn with_claims_mapping(mut self, mapping: ClaimsMapping) -> Self {
        self.claims_mapping = mapping;
        self
    }

    pub fn with_policies(mut self, mutations: PolicyMode, queries: PolicyMode) -> Self {
        self.mutations_default = mutations;
        self.queries_default = queries;
        self
    }

    pub fn allow_unauthenticated(mut self, op: impl Into<String>) -> Self {
        self.unauthenticated_ops.insert(op.into());
        self
    }

    pub fn grant_role(mut self, role: impl Into<String>, ops: impl IntoIterator<Item = impl Into<String>>) -> Self {
        let r = role.into();
        for op in ops {
            let op_name = op.into();
            self.role_permissions
                .entry(op_name)
                .or_default()
                .push(r.clone());
        }
        self
    }

    fn resolve_claims_from_token(&self, token: &str) -> Result<AuthClaims, String> {
        let now = Instant::now();
        let token_key = hash_token_key(token);
        let shard_idx = (token_key[0] as usize) % L1_CACHE_SHARDS;

        // 1. Check sharded L1 memory cache (hashed key; never stores raw plaintext JWTs in heap)
        {
            let mut cache = self.l1_cache[shard_idx].lock();
            if let Some(cached) = cache.get(&token_key) {
                if now < cached.expires_at {
                    return Ok(cached.claims.clone());
                }
            }
        }

        // 2. Cryptographic verify via configured provider
        let provider = match &self.provider {
            Some(p) => p,
            None => return Err("No authentication provider configured".to_string()),
        };

        let raw_json = provider.verify_jwt(token)?;
        let claims = extract_claims_from_json(&raw_json, &self.claims_mapping);

        // 3. Bound L1 cache TTL by the token's own `exp` claim (+ 60s clock skew leeway) if present
        const JWT_CLOCK_SKEW_LEEWAY_SECS: i64 = 60;
        let effective_ttl = if let Some(exp) = raw_json.get("exp").and_then(|v| v.as_i64()) {
            let now_epoch = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            let remaining_secs = exp.saturating_add(JWT_CLOCK_SKEW_LEEWAY_SECS).saturating_sub(now_epoch);
            if remaining_secs <= 0 {
                Duration::from_secs(0)
            } else {
                self.cache_ttl.min(Duration::from_secs(remaining_secs as u64))
            }
        } else {
            self.cache_ttl
        };

        if !effective_ttl.is_zero() {
            let mut cache = self.l1_cache[shard_idx].lock();
            cache.put(
                token_key,
                CachedAuth {
                    claims: claims.clone(),
                    expires_at: now + effective_ttl,
                },
            );
        }

        Ok(claims)
    }
}

impl Default for RbacRequestInterceptor {
    fn default() -> Self {
        Self::new()
    }
}

impl RequestInterceptor for RbacRequestInterceptor {
    fn intercept_request(
        &self,
        ctx: &mut InterceptorContext,
        parts: &mut http::request::Parts,
        _body: &str,
    ) -> InterceptorVerdict {
        // V1 Detection: record if raw client request already carried spoofable identity headers
        let mut spoofed = Vec::new();
        for h in ["x-user-id", "x-tenant-id", "x-user-roles"] {
            if parts.headers.contains_key(h) {
                spoofed.push(h);
            }
        }
        if !spoofed.is_empty() {
            crate::admin::security_detections::SecurityDetectionRegistry::global()
                .record_spoofed_identity_header(&spoofed, parts.uri.path());
        }

        // Defense-in-depth: unconditionally strip client-supplied identity headers
        // to prevent upstream privilege escalation or tenant spoofing on unauthenticated
        // or partial-claim requests.
        parts.headers.remove("x-user-id");
        parts.headers.remove("x-tenant-id");
        parts.headers.remove("x-user-roles");

        let op_name = ctx.operation_name.as_deref().unwrap_or("");
        let is_mutation = matches!(ctx.operation_type, Some(GraphQLOperationType::Mutation));
        let is_subscription = matches!(ctx.operation_type, Some(GraphQLOperationType::Subscription));

        let is_introspection_name = |n: &str| {
            matches!(n, "IntrospectionQuery" | "__schema" | "__type" | "__typename")
        };

        // 1. Exempt public / unauthenticated operations
        // Evaluate against all expanded root fields when present so client-chosen operationName
        // (e.g. `mutation IntrospectionQuery { deleteDatabase }`) can never bypass RBAC.
        let is_unauthenticated_exempt = if !ctx.root_fields.is_empty() {
            ctx.root_fields.iter().all(|field| {
                if is_introspection_name(field) && (is_mutation || is_subscription) {
                    return false;
                }
                self.unauthenticated_ops.contains(field.as_str())
            })
        } else if !op_name.is_empty() {
            if is_introspection_name(op_name) && (is_mutation || is_subscription) {
                false
            } else {
                self.unauthenticated_ops.contains(op_name)
            }
        } else {
            false
        };

        if is_unauthenticated_exempt {
            return InterceptorVerdict::Pass;
        }

        // 2. Extract Bearer token from headers (RFC 6750: case-insensitive scheme)
        let auth_header = parts
            .headers
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .map(|s| s.trim());

        let mut token_opt = None;
        if let Some(hdr) = auth_header {
            if hdr.len() > 7 && hdr[..7].eq_ignore_ascii_case("bearer ") {
                token_opt = Some(hdr[7..].trim());
            }
        }

        // 3. Resolve identity claims if token is present
        let mut claims_opt = None;
        let mut token_error = None;
        let mut is_service_token = false;
        if let Some(token) = token_opt {
            if let Some(ref registry) = self.service_tokens {
                let req_app = ctx.metadata.get("app_id").map(|s| s.as_str())
                    .or_else(|| parts.headers.get("x-spectra-app").and_then(|h| h.to_str().ok()));
                let req_upstream = ctx.metadata.get("target_upstream_pool").map(|s| s.as_str());
                let svc_claims = if !ctx.root_fields.is_empty() {
                    let mut resolved = None;
                    let mut all_ok = true;
                    for field in &ctx.root_fields {
                        match registry.authenticate_with_scope(token, req_app, req_upstream, field) {
                            Some(c) => resolved = Some(c),
                            None => {
                                all_ok = false;
                                break;
                            }
                        }
                    }
                    if all_ok { resolved } else { None }
                } else {
                    registry.authenticate_with_scope(token, req_app, req_upstream, op_name)
                };
                if let Some(c) = svc_claims {
                    claims_opt = Some(c);
                    is_service_token = true;
                }
            }

            if claims_opt.is_none() {
                match self.resolve_claims_from_token(token) {
                    Ok(c) => {
                        let mut claim_err: Option<String> = None;
                        if let Some(ref exp_iss) = self.expected_issuer {
                            let actual = c.raw_claims.get("iss").and_then(|v| v.as_str()).unwrap_or("");
                            if actual != exp_iss {
                                claim_err = Some(format!(
                                    "JWT issuer mismatch: expected '{}', got '{}'",
                                    exp_iss, actual
                                ));
                            }
                        }
                        if claim_err.is_none() {
                            if let Some(ref exp_aud) = self.expected_audience {
                                let aud_ok = match c.raw_claims.get("aud") {
                                    Some(serde_json::Value::String(s)) => s == exp_aud.as_str(),
                                    Some(serde_json::Value::Array(arr)) => {
                                        arr.iter().any(|v| v.as_str() == Some(exp_aud.as_str()))
                                    }
                                    _ => false,
                                };
                                if !aud_ok {
                                    claim_err = Some(format!(
                                        "JWT audience mismatch: expected '{}'",
                                        exp_aud
                                    ));
                                }
                            }
                        }
                        if claim_err.is_none() && self.enforce_app_id {
                            if let Some(tok_app) = c.raw_claims.get("app_id").and_then(|v| v.as_str()) {
                                let req_app = ctx
                                    .metadata
                                    .get("app_id")
                                    .map(|s| s.as_str())
                                    .or_else(|| {
                                        parts
                                            .headers
                                            .get("x-spectra-app")
                                            .and_then(|h| h.to_str().ok())
                                    })
                                    .unwrap_or("");
                                if !tok_app.is_empty()
                                    && !req_app.is_empty()
                                    && !tok_app.eq_ignore_ascii_case(req_app)
                                {
                                    claim_err = Some(format!(
                                        "JWT app_id '{}' does not match request app '{}'",
                                        tok_app, req_app
                                    ));
                                }
                            }
                        }

                        if let Some(reason) = claim_err {
                            crate::admin::security_detections::SecurityDetectionRegistry::global()
                                .record_jwt_claim_mismatch(
                                    &reason,
                                    ctx.metadata.get("app_id").map(|s| s.as_str()),
                                );
                            token_error = Some(reason);
                        } else {
                            if let Some(sid) = c.raw_claims.get("sid").and_then(|v| v.as_str()) {
                                let client_ip = parts
                                    .headers
                                    .get("x-forwarded-for")
                                    .or_else(|| parts.headers.get("x-real-ip"))
                                    .and_then(|v| v.to_str().ok())
                                    .and_then(|s| s.split(',').next())
                                    .map(str::trim)
                                    .unwrap_or("");
                                if !client_ip.is_empty() {
                                    crate::admin::security_detections::SecurityDetectionRegistry::global()
                                        .check_sid_ip_drift(sid, client_ip);
                                }
                            }
                            claims_opt = Some(c);
                        }
                    }
                    Err(e) => token_error = Some(e),
                }
            }
        }

        // Inject claims into InterceptorContext
        if let Some(ref c) = claims_opt {
            ctx.claims = Some(c.clone());

            // Propagate user identity upstream for Mode A queries
            if let Some(ref sub) = c.subject {
                if let Ok(v) = http::HeaderValue::from_str(sub) {
                    parts.headers.insert("x-user-id", v);
                }
            }
            if let Some(ref tid) = c.tenant_id {
                if let Ok(v) = http::HeaderValue::from_str(tid) {
                    parts.headers.insert("x-tenant-id", v);
                }
            }
            if !c.roles.is_empty() {
                let roles_csv = c.roles.join(",");
                if let Ok(v) = http::HeaderValue::from_str(&roles_csv) {
                    parts.headers.insert("x-user-roles", v);
                }
            }
        }

        // 4. Select policy mode based on operation type
        let policy_mode = if is_mutation {
            self.mutations_default
        } else {
            self.queries_default
        };

        // 5. Evaluate role requirements across all expanded root fields (or operation_name if non-GraphQL)
        let eval_single_target = |target: &str| -> bool {
            if let Some(req) = self.role_permissions.get(target) {
                if let Some(ref c) = claims_opt {
                    c.roles.iter().any(|r| r == "*" || req.contains(r))
                        || self
                            .role_permissions
                            .get("*")
                            .map_or(false, |wild_req| c.roles.iter().any(|r| r == "*" || wild_req.contains(r)))
                } else {
                    false
                }
            } else if let Some(wild_req) = self.role_permissions.get("*") {
                if let Some(ref c) = claims_opt {
                    if c.roles.iter().any(|r| r == "*" || wild_req.contains(r)) {
                        return true;
                    }
                }
                match policy_mode {
                    PolicyMode::PassAll => true,
                    PolicyMode::AuditOnly => false,
                    PolicyMode::AllowAuthenticated => claims_opt.is_some(),
                    PolicyMode::DenyUnlisted => false,
                }
            } else {
                match policy_mode {
                    PolicyMode::PassAll => true,
                    PolicyMode::AuditOnly => false,
                    PolicyMode::AllowAuthenticated => claims_opt.is_some(),
                    PolicyMode::DenyUnlisted => false,
                }
            }
        };

        let has_permission = if is_service_token {
            true
        } else if !ctx.root_fields.is_empty() {
            ctx.root_fields.iter().all(|field| {
                // Skip individual root fields that are explicitly unauthenticated-exempt (when safe)
                if self.unauthenticated_ops.contains(field.as_str())
                    && !(is_introspection_name(field) && (is_mutation || is_subscription))
                {
                    return true;
                }
                eval_single_target(field.as_str())
            })
        } else {
            eval_single_target(op_name)
        };

        if has_permission {
            return InterceptorVerdict::Pass;
        }

        // 6. Apply policy mode action when unauthorized
        match policy_mode {
            PolicyMode::PassAll => InterceptorVerdict::Pass,
            PolicyMode::AuditOnly => InterceptorVerdict::Audit {
                rule_name: "rbac_audit_mode".to_string(),
                tag: Some("AUTH_AUDIT".to_string()),
                reason: format!(
                    "Operation '{}' executed without required role (identity: {:?}, token_err: {:?})",
                    op_name,
                    claims_opt.as_ref().and_then(|c| c.subject.as_deref()),
                    token_error
                ),
            },
            PolicyMode::AllowAuthenticated => {
                if claims_opt.is_some() {
                    InterceptorVerdict::Pass
                } else {
                    InterceptorVerdict::Reject(
                        InterceptorRejection::new(
                            http::StatusCode::UNAUTHORIZED,
                            "AUTHENTICATION_REQUIRED",
                            token_error.unwrap_or_else(|| "Valid authentication token required".to_string()),
                        )
                        .with_diagnostic(&crate::core::error_codes::GQL_AUTH_0001),
                    )
                }
            }
            PolicyMode::DenyUnlisted => {
                if claims_opt.is_none() {
                    InterceptorVerdict::Reject(
                        InterceptorRejection::new(
                            http::StatusCode::UNAUTHORIZED,
                            "AUTHENTICATION_REQUIRED",
                            token_error.unwrap_or_else(|| "Authentication token required".to_string()),
                        )
                        .with_diagnostic(&crate::core::error_codes::GQL_AUTH_0001),
                    )
                } else {
                    InterceptorVerdict::Reject(
                        InterceptorRejection::new(
                            http::StatusCode::FORBIDDEN,
                            "FORBIDDEN",
                            format!(
                                "User '{}' does not possess required role for operation '{}'",
                                claims_opt.as_ref().and_then(|c| c.subject.as_deref()).unwrap_or("anonymous"),
                                op_name
                            ),
                        )
                        .with_diagnostic(&crate::core::error_codes::GQL_AUTH_0002),
                    )
                }
            }
        }
    }
}

/// Resolves a claim value from a JSON object, supporting both exact top-level keys
/// (e.g. URL-namespaced OIDC claims) and dot-separated nested object paths (e.g. "realm_access.roles").
fn resolve_json_path<'a>(json: &'a serde_json::Value, path: &str) -> Option<&'a serde_json::Value> {
    if let Some(direct) = json.get(path) {
        return Some(direct);
    }
    if path.contains('.') {
        let mut current = json;
        for segment in path.split('.') {
            current = current.get(segment)?;
        }
        return Some(current);
    }
    None
}

fn extract_claims_from_json(json: &serde_json::Value, mapping: &ClaimsMapping) -> AuthClaims {
    let subject = resolve_json_path(json, &mapping.subject_path)
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    let tenant_id = mapping
        .tenant_path
        .as_ref()
        .and_then(|p| resolve_json_path(json, p))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    let mut roles = Vec::new();
    if let Some(val) = resolve_json_path(json, &mapping.roles_path) {
        if let Some(arr) = val.as_array() {
            for item in arr {
                if let Some(s) = item.as_str() {
                    roles.push(s.to_string());
                }
            }
        } else if let Some(s) = val.as_str() {
            for token in s.split(|c: char| c == ',' || c.is_whitespace()).filter(|t| !t.is_empty()) {
                roles.push(token.to_string());
            }
        }
    }

    let mut permissions = Vec::new();
    if let Some(p) = &mapping.permissions_path {
        if let Some(val) = resolve_json_path(json, p) {
            if let Some(arr) = val.as_array() {
                for item in arr {
                    if let Some(s) = item.as_str() {
                        permissions.push(s.to_string());
                    }
                }
            } else if let Some(s) = val.as_str() {
                for token in s.split(|c: char| c == ',' || c.is_whitespace()).filter(|t| !t.is_empty()) {
                    permissions.push(token.to_string());
                }
            }
        }
    }

    AuthClaims {
        subject,
        tenant_id,
        roles,
        permissions,
        raw_claims: json.clone(),
    }
}

fn decode_b64url(s: &str) -> Result<Vec<u8>, String> {
    URL_SAFE_NO_PAD
        .decode(s)
        .or_else(|_| URL_SAFE.decode(s))
        .map_err(|e| format!("Base64url decode error: {}", e))
}

fn decode_json_b64url(s: &str) -> Result<serde_json::Value, String> {
    let bytes = decode_b64url(s)?;
    serde_json::from_slice(&bytes).map_err(|e| format!("JSON decode error: {}", e))
}

/// Converts raw RSA modulus 'n' and exponent 'e' into standard PKCS#1 DER format.
fn rsa_components_to_der(n: &[u8], e: &[u8]) -> Vec<u8> {
    fn encode_der_integer(bytes: &[u8]) -> Vec<u8> {
        // Strip non-minimal leading zero bytes from big-endian JWK input
        let first_nonzero = bytes.iter().position(|&b| b != 0).unwrap_or(bytes.len());
        let trimmed = if first_nonzero == bytes.len() {
            &[0u8][..]
        } else {
            &bytes[first_nonzero..]
        };

        let mut out = Vec::new();
        out.push(0x02); // INTEGER tag
        let needs_leading_zero = !trimmed.is_empty() && (trimmed[0] & 0x80) != 0;
        let len = trimmed.len() + if needs_leading_zero { 1 } else { 0 };
        encode_der_length(&mut out, len);
        if needs_leading_zero {
            out.push(0x00);
        }
        out.extend_from_slice(trimmed);
        out
    }

    fn encode_der_length(out: &mut Vec<u8>, len: usize) {
        if len < 128 {
            out.push(len as u8);
        } else if len < 256 {
            out.push(0x81);
            out.push(len as u8);
        } else {
            out.push(0x82);
            out.push((len >> 8) as u8);
            out.push((len & 0xff) as u8);
        }
    }

    let int_n = encode_der_integer(n);
    let int_e = encode_der_integer(e);
    let total_len = int_n.len() + int_e.len();
    let mut seq = Vec::new();
    seq.push(0x30); // SEQUENCE tag
    encode_der_length(&mut seq, total_len);
    seq.extend_from_slice(&int_n);
    seq.extend_from_slice(&int_e);
    seq
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::clock::HlcTimestamp;
    use uuid::Uuid;

    #[test]
    fn test_hmac_jwt_verification_and_claims_extraction() {
        let secret = b"my_super_secret_jwt_key_2026_test";
        let provider = AuthProvider::hmac(secret);

        // Header: {"alg":"HS256","typ":"JWT"}
        let header_b64 = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9";
        // Payload: {"sub":"usr_alice","roles":["editor"],"org_id":"tenant_coeval","exp":2000000000}
        let payload_b64 = "eyJzdWIiOiJ1c3JfYWxpY2UiLCJyb2xlcyI6WyJlZGl0b3IiXSwib3JnX2lkIjoidGVuYW50X2NvZXZhbCIsImV4cCI6MjAwMDAwMDAwMH0";

        let signing_input = format!("{}.{}", header_b64, payload_b64);
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
        let tag = hmac::sign(&key, signing_input.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(tag.as_ref());

        let token = format!("{}.{}", signing_input, sig_b64);
        let claims_json = provider.verify_jwt(&token).expect("JWT should verify");
        assert_eq!(claims_json["sub"], "usr_alice");

        let mapping = ClaimsMapping::default();
        let auth_claims = extract_claims_from_json(&claims_json, &mapping);
        assert_eq!(auth_claims.subject.as_deref(), Some("usr_alice"));
        assert_eq!(auth_claims.tenant_id.as_deref(), Some("tenant_coeval"));
        assert_eq!(auth_claims.roles, vec!["editor"]);
    }

    #[test]
    fn test_rbac_interceptor_audit_only_mode_allows_with_audit() {
        let rbac = RbacRequestInterceptor::new()
            .with_policies(PolicyMode::AuditOnly, PolicyMode::PassAll)
            .grant_role("admin", ["deleteDatabase"]);

        let mut ctx = InterceptorContext::new(Uuid::now_v7(), HlcTimestamp::new(1000, 0))
            .with_operation(Some("deleteDatabase".to_string()), Some(GraphQLOperationType::Mutation));
        let mut parts = http::Request::builder().uri("/graphql").body(()).unwrap().into_parts().0;

        // Anonymous call to protected mutation in AuditOnly mode -> Audit verdict, never blocked!
        let verdict = rbac.intercept_request(&mut ctx, &mut parts, "");
        match verdict {
            InterceptorVerdict::Audit { tag, .. } => {
                assert_eq!(tag.as_deref(), Some("AUTH_AUDIT"));
            }
            other => panic!("Expected InterceptorVerdict::Audit in AuditOnly mode, got {:?}", other),
        }
    }

    #[test]
    fn test_rbac_interceptor_deny_unlisted_blocks_unauthorized() {
        let secret = b"secret_key_123";
        let provider = AuthProvider::hmac(secret);
        let rbac = RbacRequestInterceptor::new()
            .with_provider(provider)
            .with_policies(PolicyMode::DenyUnlisted, PolicyMode::AllowAuthenticated)
            .grant_role("editor", ["publishPost"]);

        let mut ctx = InterceptorContext::new(Uuid::now_v7(), HlcTimestamp::new(1000, 0))
            .with_operation(Some("publishPost".to_string()), Some(GraphQLOperationType::Mutation));
        let mut parts = http::Request::builder().uri("/graphql").body(()).unwrap().into_parts().0;

        // Case 1: Anonymous -> 401 Unauthorized
        let verdict = rbac.intercept_request(&mut ctx, &mut parts, "");
        assert!(matches!(verdict, InterceptorVerdict::Reject(rej) if rej.status_code == http::StatusCode::UNAUTHORIZED));

        // Case 2: Viewer role token -> 403 Forbidden
        let header_b64 = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9";
        let payload_b64 = "eyJzdWIiOiJ1c3JfYm9iIiwicm9sZXMiOlsidmlld2VyIl0sImV4cCI6MjAwMDAwMDAwMH0";
        let signing_input = format!("{}.{}", header_b64, payload_b64);
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
        let tag = hmac::sign(&key, signing_input.as_bytes());
        let token = format!("{}.{}", signing_input, URL_SAFE_NO_PAD.encode(tag.as_ref()));

        parts.headers.insert("authorization", format!("Bearer {}", token).parse().unwrap());
        let verdict2 = rbac.intercept_request(&mut ctx, &mut parts, "");
        assert!(matches!(verdict2, InterceptorVerdict::Reject(rej) if rej.status_code == http::StatusCode::FORBIDDEN));

        // Case 3: Editor role token -> 200 Pass!
        let payload_editor = "eyJzdWIiOiJ1c3JfY2Fyb2wiLCJyb2xlcyI6WyJlZGl0b3IiXSwiZXhwIjoyMDAwMDAwMDAwfQ";
        let signing_editor = format!("{}.{}", header_b64, payload_editor);
        let tag_editor = hmac::sign(&key, signing_editor.as_bytes());
        let token_editor = format!("{}.{}", signing_editor, URL_SAFE_NO_PAD.encode(tag_editor.as_ref()));

        parts.headers.insert("authorization", format!("Bearer {}", token_editor).parse().unwrap());
        let verdict3 = rbac.intercept_request(&mut ctx, &mut parts, "");
        assert!(matches!(verdict3, InterceptorVerdict::Pass));
        assert_eq!(parts.headers.get("x-user-id").unwrap(), "usr_carol");
        assert_eq!(parts.headers.get("x-user-roles").unwrap(), "editor");
    }

    #[test]
    fn test_lru_cache_bounded_eviction() {
        let secret = b"secret_for_lru_cache_test";
        let provider = AuthProvider::hmac(secret);
        // Set capacity to 2
        let rbac = RbacRequestInterceptor::new()
            .with_provider(provider)
            .with_cache_capacity(2);

        let make_token = |id: &str| -> String {
            let header_b64 = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9";
            let payload = serde_json::json!({
                "sub": id,
                "roles": ["user"],
                "exp": 2500000000i64
            });
            let payload_b64 = URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
            let signing_input = format!("{}.{}", header_b64, payload_b64);
            let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
            let tag = hmac::sign(&key, signing_input.as_bytes());
            format!("{}.{}", signing_input, URL_SAFE_NO_PAD.encode(tag.as_ref()))
        };

        let t1 = make_token("user1");
        let t2 = make_token("user2");
        let t3 = make_token("user3");

        let total_cached = |rbac: &RbacRequestInterceptor| -> usize {
            rbac.l1_cache.iter().map(|s| s.lock().len()).sum()
        };
        let is_cached = |rbac: &RbacRequestInterceptor, tok: &str| -> bool {
            let k = hash_token_key(tok);
            let idx = (k[0] as usize) % L1_CACHE_SHARDS;
            rbac.l1_cache[idx].lock().peek(&k).is_some()
        };

        // Insert t1 and t2
        assert!(rbac.resolve_claims_from_token(&t1).is_ok());
        assert!(rbac.resolve_claims_from_token(&t2).is_ok());
        assert!(total_cached(&rbac) >= 1 && total_cached(&rbac) <= 2);

        // Access t1 and insert t3; total cached remains bounded by shard capacity
        assert!(rbac.resolve_claims_from_token(&t1).is_ok());
        assert!(rbac.resolve_claims_from_token(&t3).is_ok());
        assert!(is_cached(&rbac, &t3));
        assert!(total_cached(&rbac) <= L1_CACHE_SHARDS);
    }

    #[test]
    fn test_case_insensitive_bearer_header() {
        let secret = b"secret_case_insensitive_test";
        let provider = AuthProvider::hmac(secret);
        let rbac = RbacRequestInterceptor::new()
            .with_provider(provider)
            .with_policies(PolicyMode::DenyUnlisted, PolicyMode::DenyUnlisted)
            .grant_role("admin", ["manageSecret"]);

        let header_b64 = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9";
        let payload = serde_json::json!({
            "sub": "usr_admin",
            "roles": ["admin"],
            "exp": 2500000000i64
        });
        let payload_b64 = URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
        let signing_input = format!("{}.{}", header_b64, payload_b64);
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
        let tag = hmac::sign(&key, signing_input.as_bytes());
        let token = format!("{}.{}", signing_input, URL_SAFE_NO_PAD.encode(tag.as_ref()));

        // Test lowercase "bearer "
        {
            let mut ctx = InterceptorContext::new(Uuid::now_v7(), HlcTimestamp::new(1000, 0))
                .with_operation(Some("manageSecret".to_string()), Some(GraphQLOperationType::Mutation));
            let mut parts = http::Request::builder().uri("/graphql").body(()).unwrap().into_parts().0;
            parts.headers.insert("authorization", format!("bearer {}", token).parse().unwrap());
            let verdict = rbac.intercept_request(&mut ctx, &mut parts, "");
            assert!(matches!(verdict, InterceptorVerdict::Pass));
        }

        // Test uppercase "BEARER "
        {
            let mut ctx = InterceptorContext::new(Uuid::now_v7(), HlcTimestamp::new(1000, 0))
                .with_operation(Some("manageSecret".to_string()), Some(GraphQLOperationType::Mutation));
            let mut parts = http::Request::builder().uri("/graphql").body(()).unwrap().into_parts().0;
            parts.headers.insert("authorization", format!("BEARER {}", token).parse().unwrap());
            let verdict = rbac.intercept_request(&mut ctx, &mut parts, "");
            assert!(matches!(verdict, InterceptorVerdict::Pass));
        }
    }

    #[test]
    fn test_jwt_clock_skew_and_nbf_validation() {
        let secret = b"secret_clock_skew_test";
        let provider = AuthProvider::hmac(secret);

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let make_token = |exp: i64, nbf: Option<i64>| -> String {
            let header_b64 = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9";
            let mut payload = serde_json::json!({
                "sub": "user_skew",
                "roles": ["user"],
                "exp": exp,
            });
            if let Some(n) = nbf {
                payload["nbf"] = serde_json::Value::from(n);
            }
            let payload_b64 = URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
            let signing_input = format!("{}.{}", header_b64, payload_b64);
            let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
            let tag = hmac::sign(&key, signing_input.as_bytes());
            format!("{}.{}", signing_input, URL_SAFE_NO_PAD.encode(tag.as_ref()))
        };

        // 1. Expired 30 seconds ago: within 60s clock skew leeway -> SHOULD PASS
        let t_leeway = make_token(now - 30, None);
        assert!(provider.verify_jwt(&t_leeway).is_ok());

        // 2. Expired 120 seconds ago: exceeds 60s leeway -> SHOULD FAIL
        let t_expired = make_token(now - 120, None);
        assert!(provider.verify_jwt(&t_expired).is_err());

        // 3. nbf 30 seconds into the future: within 60s leeway -> SHOULD PASS
        let t_nbf_ok = make_token(now + 1000, Some(now + 30));
        assert!(provider.verify_jwt(&t_nbf_ok).is_ok());

        // 4. nbf 120 seconds into the future: exceeds leeway -> SHOULD FAIL
        let t_nbf_future = make_token(now + 1000, Some(now + 120));
        assert!(provider.verify_jwt(&t_nbf_future).is_err());
    }

    #[test]
    fn test_parse_jwks_from_json_rsa_and_ed25519() {
        let n_b64 = URL_SAFE_NO_PAD.encode(&vec![42u8; 128]);
        let e_b64 = URL_SAFE_NO_PAD.encode(&[1u8, 0, 1]);
        let x_b64 = URL_SAFE_NO_PAD.encode(&vec![7u8; 32]);

        let jwks_json = serde_json::json!({
            "keys": [
                {
                    "kty": "RSA",
                    "use": "sig",
                    "alg": "RS256",
                    "kid": "rsa_key_1",
                    "n": n_b64,
                    "e": e_b64
                },
                {
                    "kty": "OKP",
                    "crv": "Ed25519",
                    "kid": "ed_key_2",
                    "x": x_b64
                }
            ]
        });

        let keys = parse_jwks_from_json(&jwks_json).expect("JWKS parsing should succeed");
        assert_eq!(keys.len(), 2);
        assert!(matches!(keys.get("rsa_key_1"), Some(JwksKey::RsaPkcs1 { .. })));
        assert!(matches!(keys.get("ed_key_2"), Some(JwksKey::Ed25519 { .. })));
    }

    #[test]
    fn test_spectraflux_authn_eddsa_jwks_and_app_id_claims_interop() {
        use ring::rand::SystemRandom;
        use ring::signature::{Ed25519KeyPair, KeyPair};

        let rng = SystemRandom::new();
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).expect("ed25519 keygen");
        let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).expect("ed25519 load");
        let x_b64 = URL_SAFE_NO_PAD.encode(pair.public_key().as_ref());
        let kid = "ed_flux_01937f";

        // JWKS payload matching SpectraFlux `/authn/.well-known/jwks.json`
        let jwks_json = serde_json::json!({
            "keys": [{
                "kty": "OKP",
                "crv": "Ed25519",
                "use": "sig",
                "alg": "EdDSA",
                "kid": kid,
                "x": x_b64
            }]
        });
        let keys = parse_jwks_from_json(&jwks_json).expect("JWKS parse");

        // Mint a JWT matching SpectraFlux `AccessTokenClaims`
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let header = serde_json::json!({ "alg": "EdDSA", "typ": "JWT", "kid": kid });
        let sub_uuid = uuid::Uuid::now_v7().to_string();
        let payload = serde_json::json!({
            "iss": "https://auth.example.com",
            "sub": sub_uuid,
            "iat": now,
            "nbf": now,
            "exp": now + 900,
            "jti": uuid::Uuid::now_v7().to_string(),
            "sid": uuid::Uuid::now_v7().to_string(),
            "email": "alice@example.com",
            "email_verified": true,
            "app_id": "example_app",
            "roles": ["member", "editor"],
            "permissions": ["docs:write"]
        });
        let h_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).unwrap());
        let p_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap());
        let signing_input = format!("{}.{}", h_b64, p_b64);
        let sig_b64 = URL_SAFE_NO_PAD.encode(pair.sign(signing_input.as_bytes()).as_ref());
        let jwt = format!("{}.{}", signing_input, sig_b64);

        let provider = AuthProvider::jwks("http://127.0.0.1:8081/authn/.well-known/jwks.json", Duration::from_secs(300));
        provider.set_jwks_keys(keys);

        let rbac = RbacRequestInterceptor::new()
            .with_provider(provider)
            .with_claims_mapping(ClaimsMapping {
                subject_path: "sub".to_string(),
                tenant_path: Some("app_id".to_string()),
                roles_path: "roles".to_string(),
                permissions_path: Some("permissions".to_string()),
            })
            .with_policies(PolicyMode::DenyUnlisted, PolicyMode::DenyUnlisted)
            .grant_role("editor", ["updateDoc"]);

        let mut ctx = InterceptorContext::new(uuid::Uuid::now_v7(), crate::core::clock::HlcTimestamp::new(0, 0));
        ctx.operation_name = Some("updateDoc".to_string());
        ctx.operation_type = Some(GraphQLOperationType::Mutation);

        let req = http::Request::builder()
            .header("Authorization", format!("Bearer {}", jwt))
            .body(())
            .unwrap();
        let (mut parts, _) = req.into_parts();

        let verdict = rbac.intercept_request(&mut ctx, &mut parts, "{}");
        assert!(matches!(verdict, InterceptorVerdict::Pass), "Expected EdDSA SpectraFlux JWT to pass RBAC");
        let claims = ctx.claims.expect("claims populated");
        assert_eq!(claims.subject.as_deref(), Some(sub_uuid.as_str()));
        assert_eq!(claims.tenant_id.as_deref(), Some("example_app"));
        assert!(claims.roles.contains(&"editor".to_string()));
        assert!(claims.permissions.contains(&"docs:write".to_string()));
    }

    #[test]
    fn test_rbac_interceptor_with_service_tokens() {
        let registry = Arc::new(crate::core::service_tokens::ServiceTokenRegistry::new());
        let (tok_cfg, secret) = registry.create_token(
            "cron-worker",
            None,
            vec!["generateDailyBilling".to_string()],
        );

        let rbac = RbacRequestInterceptor::new()
            .with_policies(PolicyMode::DenyUnlisted, PolicyMode::DenyUnlisted)
            .with_service_tokens(registry.clone());

        // 1. Authorized mutation with valid service token
        let mut ctx = InterceptorContext::new(uuid::Uuid::now_v7(), crate::core::clock::HlcTimestamp::new(0, 0));
        ctx.operation_name = Some("generateDailyBilling".to_string());
        ctx.operation_type = Some(GraphQLOperationType::Mutation);

        let req = http::Request::builder()
            .header("Authorization", format!("Bearer {}", secret))
            .body(())
            .unwrap();
        let (mut parts, _) = req.into_parts();

        let verdict = rbac.intercept_request(&mut ctx, &mut parts, "{}");
        assert!(matches!(verdict, InterceptorVerdict::Pass), "Expected authorized service token to pass");
        assert!(ctx.claims.is_some());
        assert_eq!(ctx.claims.unwrap().subject, Some("service:cron-worker".to_string()));

        // 2. Unpermitted mutation with the same service token -> Denied
        let mut ctx_unpermitted = InterceptorContext::new(uuid::Uuid::now_v7(), crate::core::clock::HlcTimestamp::new(0, 0));
        ctx_unpermitted.operation_name = Some("deleteEverything".to_string());
        ctx_unpermitted.operation_type = Some(GraphQLOperationType::Mutation);

        let req2 = http::Request::builder()
            .header("Authorization", format!("Bearer {}", secret))
            .body(())
            .unwrap();
        let (mut parts2, _) = req2.into_parts();

        let verdict2 = rbac.intercept_request(&mut ctx_unpermitted, &mut parts2, "{}");
        assert!(matches!(verdict2, InterceptorVerdict::Reject(_)), "Expected unpermitted operation to be rejected");

        // 3. Revoke token -> now even generateDailyBilling must fail immediately
        registry.revoke_token(&tok_cfg.id);
        let mut ctx3 = InterceptorContext::new(uuid::Uuid::now_v7(), crate::core::clock::HlcTimestamp::new(0, 0));
        ctx3.operation_name = Some("generateDailyBilling".to_string());
        ctx3.operation_type = Some(GraphQLOperationType::Mutation);

        let req3 = http::Request::builder()
            .header("Authorization", format!("Bearer {}", secret))
            .body(())
            .unwrap();
        let (mut parts3, _) = req3.into_parts();

        let verdict3 = rbac.intercept_request(&mut ctx3, &mut parts3, "{}");
        assert!(matches!(verdict3, InterceptorVerdict::Reject(_)), "Expected revoked token to be rejected immediately");

        // 4. Test app-scoped token enforcement
        let (_scoped_tok, scoped_secret) = registry.create_token(
            "coeval-worker",
            Some("coeval".to_string()),
            vec!["generateDailyBilling".to_string()],
        );

        // Matching app header -> Pass
        let mut ctx4 = InterceptorContext::new(uuid::Uuid::now_v7(), crate::core::clock::HlcTimestamp::new(0, 0));
        ctx4.operation_name = Some("generateDailyBilling".to_string());
        ctx4.operation_type = Some(GraphQLOperationType::Mutation);

        let req4 = http::Request::builder()
            .header("Authorization", format!("Bearer {}", scoped_secret))
            .header("x-spectra-app", "coeval")
            .body(())
            .unwrap();
        let (mut parts4, _) = req4.into_parts();
        let verdict4 = rbac.intercept_request(&mut ctx4, &mut parts4, "{}");
        assert!(matches!(verdict4, InterceptorVerdict::Pass), "Expected matching app token to pass");
        assert_eq!(ctx4.claims.unwrap().tenant_id, Some("coeval".to_string()));

        // Mismatched app header -> Denied
        let mut ctx5 = InterceptorContext::new(uuid::Uuid::now_v7(), crate::core::clock::HlcTimestamp::new(0, 0));
        ctx5.operation_name = Some("generateDailyBilling".to_string());
        ctx5.operation_type = Some(GraphQLOperationType::Mutation);

        let req5 = http::Request::builder()
            .header("Authorization", format!("Bearer {}", scoped_secret))
            .header("x-spectra-app", "other_tenant")
            .body(())
            .unwrap();
        let (mut parts5, _) = req5.into_parts();
        let verdict5 = rbac.intercept_request(&mut ctx5, &mut parts5, "{}");
        assert!(matches!(verdict5, InterceptorVerdict::Reject(_)), "Expected cross-app token to be rejected");

        // Omitted app header on app-scoped token -> Denied
        let mut ctx6 = InterceptorContext::new(uuid::Uuid::now_v7(), crate::core::clock::HlcTimestamp::new(0, 0));
        ctx6.operation_name = Some("generateDailyBilling".to_string());
        ctx6.operation_type = Some(GraphQLOperationType::Mutation);

        let req6 = http::Request::builder()
            .header("Authorization", format!("Bearer {}", scoped_secret))
            .body(())
            .unwrap();
        let (mut parts6, _) = req6.into_parts();
        let verdict6 = rbac.intercept_request(&mut ctx6, &mut parts6, "{}");
        assert!(matches!(verdict6, InterceptorVerdict::Reject(_)), "Expected app-scoped token without app header to be rejected");
    }

    #[test]
    fn test_rbac_strips_spoofed_upstream_identity_headers() {
        let secret = b"secret_header_spoof_test";
        let provider = AuthProvider::hmac(secret);
        let rbac = RbacRequestInterceptor::new()
            .with_provider(provider)
            .with_policies(PolicyMode::AllowAuthenticated, PolicyMode::PassAll)
            .allow_unauthenticated("publicCatalog");

        // 1. Unauthenticated operation with forged upstream identity headers -> headers MUST be stripped
        let mut ctx = InterceptorContext::new(Uuid::now_v7(), HlcTimestamp::new(1000, 0))
            .with_operation(Some("publicCatalog".to_string()), Some(GraphQLOperationType::Query));
        let req = http::Request::builder()
            .uri("/graphql")
            .header("x-user-id", "spoofed_superadmin")
            .header("x-tenant-id", "spoofed_victim_tenant")
            .header("x-user-roles", "admin,root")
            .body(())
            .unwrap();
        let (mut parts, _) = req.into_parts();

        let verdict = rbac.intercept_request(&mut ctx, &mut parts, "");
        assert!(matches!(verdict, InterceptorVerdict::Pass));
        assert!(parts.headers.get("x-user-id").is_none(), "Spoofed x-user-id must be stripped");
        assert!(parts.headers.get("x-tenant-id").is_none(), "Spoofed x-tenant-id must be stripped");
        assert!(parts.headers.get("x-user-roles").is_none(), "Spoofed x-user-roles must be stripped");

        // 2. Authenticated JWT without tenant_id -> forged x-tenant-id must be stripped while x-user-id is set from JWT
        let header_b64 = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9";
        let payload = serde_json::json!({
            "sub": "legit_user_42",
            "roles": ["member"],
            "exp": 2500000000i64
        });
        let payload_b64 = URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
        let signing_input = format!("{}.{}", header_b64, payload_b64);
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
        let tag = hmac::sign(&key, signing_input.as_bytes());
        let token = format!("{}.{}", signing_input, URL_SAFE_NO_PAD.encode(tag.as_ref()));

        let mut ctx2 = InterceptorContext::new(Uuid::now_v7(), HlcTimestamp::new(1000, 0))
            .with_operation(Some("updateProfile".to_string()), Some(GraphQLOperationType::Mutation));
        let req2 = http::Request::builder()
            .uri("/graphql")
            .header("authorization", format!("Bearer {}", token))
            .header("x-user-id", "spoofed_other_user")
            .header("x-tenant-id", "spoofed_victim_tenant")
            .body(())
            .unwrap();
        let (mut parts2, _) = req2.into_parts();

        let verdict2 = rbac.intercept_request(&mut ctx2, &mut parts2, "");
        assert!(matches!(verdict2, InterceptorVerdict::Pass));
        assert_eq!(parts2.headers.get("x-user-id").unwrap(), "legit_user_42");
        assert!(parts2.headers.get("x-tenant-id").is_none(), "Spoofed x-tenant-id must not survive when JWT has no tenant_id");
        assert_eq!(parts2.headers.get("x-user-roles").unwrap(), "member");
    }

    #[test]
    fn test_rbac_nested_claims_mapping_and_oauth_scopes() {
        let claims_json = serde_json::json!({
            "user": { "id": "usr_nested_99" },
            "org": { "tenant_id": "org_acme" },
            "realm_access": { "roles": ["admin", "auditor"] },
            "scope": "read:reports write:reports,delete:logs",
            "https://example.com/claims/role": "literal_dot_role"
        });

        let mapping = ClaimsMapping {
            subject_path: "user.id".to_string(),
            tenant_path: Some("org.tenant_id".to_string()),
            roles_path: "realm_access.roles".to_string(),
            permissions_path: Some("scope".to_string()),
        };

        let extracted = extract_claims_from_json(&claims_json, &mapping);
        assert_eq!(extracted.subject.as_deref(), Some("usr_nested_99"));
        assert_eq!(extracted.tenant_id.as_deref(), Some("org_acme"));
        assert_eq!(extracted.roles, vec!["admin", "auditor"]);
        assert_eq!(extracted.permissions, vec!["read:reports", "write:reports", "delete:logs"]);

        // Also verify literal top-level key containing dots takes precedence
        let literal_mapping = ClaimsMapping {
            subject_path: "user.id".to_string(),
            tenant_path: None,
            roles_path: "https://example.com/claims/role".to_string(),
            permissions_path: None,
        };
        let extracted_literal = extract_claims_from_json(&claims_json, &literal_mapping);
        assert_eq!(extracted_literal.roles, vec!["literal_dot_role"]);
    }

    #[test]
    fn test_l1_cache_respects_short_jwt_exp() {
        let secret = b"secret_l1_ttl_bound_test";
        let provider = AuthProvider::hmac(secret);
        let rbac = RbacRequestInterceptor::new()
            .with_provider(provider)
            .with_cache_ttl(Duration::from_secs(3600)); // 1 hour configured cache TTL

        let now_epoch = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        // Token expired 50s ago -> only 10s of leeway remaining (much less than 3600s cache_ttl)
        let header_b64 = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9";
        let payload = serde_json::json!({
            "sub": "usr_short_lived",
            "roles": ["user"],
            "exp": now_epoch - 50
        });
        let payload_b64 = URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
        let signing_input = format!("{}.{}", header_b64, payload_b64);
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
        let tag = hmac::sign(&key, signing_input.as_bytes());
        let token = format!("{}.{}", signing_input, URL_SAFE_NO_PAD.encode(tag.as_ref()));

        assert!(rbac.resolve_claims_from_token(&token).is_ok());
        let token_key = hash_token_key(&token);
        let shard_idx = (token_key[0] as usize) % L1_CACHE_SHARDS;
        let cache = rbac.l1_cache[shard_idx].lock();
        let entry = cache.peek(&token_key).expect("Token should be cached");
        let remaining_cache_ttl = entry.expires_at.saturating_duration_since(Instant::now());
        assert!(
            remaining_cache_ttl <= Duration::from_secs(15),
            "L1 cache TTL ({:?}) must be bounded by token exp + leeway, not the 3600s max TTL",
            remaining_cache_ttl
        );
    }

    #[test]
    fn test_rsa_components_to_der_leading_zero_normalization() {
        // Same RSA modulus with and without non-minimal leading 0x00 padding must produce identical DER
        let n_clean = vec![0x85, 0x01, 0x02, 0x03];
        let n_padded = vec![0x00, 0x00, 0x85, 0x01, 0x02, 0x03];
        let e_clean = vec![0x01, 0x00, 0x01];
        let e_padded = vec![0x00, 0x01, 0x00, 0x01];

        let der_clean = rsa_components_to_der(&n_clean, &e_clean);
        let der_padded = rsa_components_to_der(&n_padded, &e_padded);
        assert_eq!(der_clean, der_padded, "Leading zero padding in JWK components must normalize to identical minimal DER");
    }

    fn mint_test_hs256(secret: &[u8], payload: &serde_json::Value) -> String {
        let header_b64 = URL_SAFE_NO_PAD.encode(r#"{"alg":"HS256","typ":"JWT"}"#.as_bytes());
        let payload_b64 = URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
        let signing_input = format!("{}.{}", header_b64, payload_b64);
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
        let tag = hmac::sign(&key, signing_input.as_bytes());
        format!("{}.{}", signing_input, URL_SAFE_NO_PAD.encode(tag.as_ref()))
    }

    #[test]
    fn test_v1_spoofed_identity_headers_stripped_and_detected_gql_sec_0003() {
        let rbac = RbacRequestInterceptor::new()
            .with_policies(PolicyMode::DenyUnlisted, PolicyMode::PassAll);

        let before = crate::admin::security_detections::SecurityDetectionRegistry::global()
            .build_report(vec![], vec![], Default::default())
            .detectors
            .into_iter()
            .find(|d| d.name == "spoofed_identity_headers")
            .unwrap()
            .total_events;

        let req = http::Request::builder()
            .uri("/graphql")
            .header("x-user-id", "forged-admin")
            .header("x-tenant-id", "victim-org")
            .header("x-user-roles", "admin")
            .body(())
            .unwrap();
        let (mut parts, _) = req.into_parts();
        let (req_id, hlc) = crate::core::clock::HlcClock::global().now_uuidv7();
        let mut ctx = InterceptorContext::new(req_id, hlc);
        ctx.operation_name = Some("listItems".to_string());
        ctx.operation_type = Some(GraphQLOperationType::Query);

        let _ = rbac.intercept_request(&mut ctx, &mut parts, "");

        // Mitigation: all spoofed identity headers must be stripped
        assert!(parts.headers.get("x-user-id").is_none());
        assert!(parts.headers.get("x-tenant-id").is_none());
        assert!(parts.headers.get("x-user-roles").is_none());

        // Detection: GQL-SEC-0003 counter and alert must fire
        let report = crate::admin::security_detections::SecurityDetectionRegistry::global()
            .build_report(vec![], vec![], Default::default());
        let det = report
            .detectors
            .iter()
            .find(|d| d.name == "spoofed_identity_headers")
            .unwrap();
        assert!(det.total_events > before);
        assert_eq!(det.diagnostic_code, "GQL-SEC-0003");
        assert!(report
            .recent_alerts
            .iter()
            .any(|a| a.diagnostic_code == "GQL-SEC-0003" && a.code == "SPOOFED_IDENTITY_HEADER"));
    }

    #[test]
    fn test_v2_cross_app_issuer_audience_jwt_confusion_blocked_and_detected_gql_sec_0004() {
        let secret = b"v2_test_secret_key_32_bytes_long!!";
        let rbac = RbacRequestInterceptor::new()
            .with_provider(AuthProvider::hmac(secret))
            .with_policies(PolicyMode::DenyUnlisted, PolicyMode::DenyUnlisted)
            .with_expected_issuer("https://auth.example.com")
            .with_expected_audience("app_b")
            .with_enforce_app_id(true)
            .grant_role("member", ["updateItem"]);

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let make_run = |payload: serde_json::Value| -> InterceptorVerdict {
            let tok = mint_test_hs256(secret, &payload);
            let req = http::Request::builder()
                .uri("/graphql")
                .header("authorization", format!("Bearer {}", tok))
                .header("x-spectra-app", "app_b")
                .body(())
                .unwrap();
            let (mut parts, _) = req.into_parts();
            let (req_id, hlc) = crate::core::clock::HlcClock::global().now_uuidv7();
            let mut ctx = InterceptorContext::new(req_id, hlc);
            ctx.metadata.insert("app_id".to_string(), "app_b".to_string());
            ctx.operation_name = Some("updateItem".to_string());
            ctx.operation_type = Some(GraphQLOperationType::Mutation);
            ctx.root_fields = vec!["updateItem".to_string()];
            rbac.intercept_request(&mut ctx, &mut parts, "")
        };

        // 1. Wrong issuer -> rejected
        assert!(matches!(
            make_run(serde_json::json!({
                "iss": "https://evil.example.com",
                "aud": "app_b",
                "app_id": "app_b",
                "sub": "u1",
                "roles": ["member"],
                "exp": now + 300
            })),
            InterceptorVerdict::Reject(_)
        ));

        // 2. Wrong audience -> rejected
        assert!(matches!(
            make_run(serde_json::json!({
                "iss": "https://auth.example.com",
                "aud": "app_a",
                "app_id": "app_b",
                "sub": "u1",
                "roles": ["member"],
                "exp": now + 300
            })),
            InterceptorVerdict::Reject(_)
        ));

        // 3. Cross-app JWT replay (app_a token against app_b) -> rejected
        assert!(matches!(
            make_run(serde_json::json!({
                "iss": "https://auth.example.com",
                "aud": "app_b",
                "app_id": "app_a",
                "sub": "u1",
                "roles": ["member"],
                "exp": now + 300
            })),
            InterceptorVerdict::Reject(_)
        ));

        // Detection: GQL-SEC-0004 must have fired
        let report = crate::admin::security_detections::SecurityDetectionRegistry::global()
            .build_report(vec![], vec![], Default::default());
        assert!(report
            .recent_alerts
            .iter()
            .any(|a| a.diagnostic_code == "GQL-SEC-0004" && a.code == "JWT_CLAIM_MISMATCH"));

        // 4. Matching iss + aud + app_id -> passes!
        assert!(matches!(
            make_run(serde_json::json!({
                "iss": "https://auth.example.com",
                "aud": "app_b",
                "app_id": "app_b",
                "sub": "u1",
                "roles": ["member"],
                "exp": now + 300
            })),
            InterceptorVerdict::Pass
        ));
    }

    #[test]
    fn test_v4_multi_ip_sid_reuse_detected_gql_sec_0005() {
        let secret = b"v4_test_secret_key_32_bytes_long!!";
        let rbac = RbacRequestInterceptor::new()
            .with_provider(AuthProvider::hmac(secret))
            .with_policies(PolicyMode::AllowAuthenticated, PolicyMode::AllowAuthenticated);

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let tok = mint_test_hs256(
            secret,
            &serde_json::json!({
                "sub": "u_victim",
                "sid": "sid_unique_v4_test_9999",
                "roles": ["member"],
                "exp": now + 300
            }),
        );

        for ip in ["198.51.100.10", "203.0.113.20"] {
            let req = http::Request::builder()
                .uri("/graphql")
                .header("authorization", format!("Bearer {}", tok))
                .header("x-forwarded-for", ip)
                .body(())
                .unwrap();
            let (mut parts, _) = req.into_parts();
            let (req_id, hlc) = crate::core::clock::HlcClock::global().now_uuidv7();
            let mut ctx = InterceptorContext::new(req_id, hlc);
            ctx.operation_name = Some("me".to_string());
            ctx.operation_type = Some(GraphQLOperationType::Query);
            assert!(matches!(rbac.intercept_request(&mut ctx, &mut parts, ""), InterceptorVerdict::Pass));
        }

        let report = crate::admin::security_detections::SecurityDetectionRegistry::global()
            .build_report(vec![], vec![], Default::default());
        assert!(report
            .recent_alerts
            .iter()
            .any(|a| a.diagnostic_code == "GQL-SEC-0005" && a.code == "JWT_MULTI_IP_REUSE"));
    }

    #[test]
    fn test_v6_rbac_wildcard_role_grant_and_deny_unlisted() {
        let secret = b"v6_test_secret_key_32_bytes_long!!";
        let rbac = RbacRequestInterceptor::new()
            .with_provider(AuthProvider::hmac(secret))
            .with_policies(PolicyMode::DenyUnlisted, PolicyMode::PassAll)
            .grant_role("admin", ["*"]);

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let run_as = |role: &str| {
            let tok = mint_test_hs256(
                secret,
                &serde_json::json!({ "sub": "u1", "roles": [role], "exp": now + 300 }),
            );
            let req = http::Request::builder()
                .uri("/graphql")
                .header("authorization", format!("Bearer {}", tok))
                .body(())
                .unwrap();
            let (mut parts, _) = req.into_parts();
            let (req_id, hlc) = crate::core::clock::HlcClock::global().now_uuidv7();
            let mut ctx = InterceptorContext::new(req_id, hlc);
            ctx.operation_name = Some("deleteEverything".to_string());
            ctx.operation_type = Some(GraphQLOperationType::Mutation);
            ctx.root_fields = vec!["deleteEverything".to_string()];
            rbac.intercept_request(&mut ctx, &mut parts, "")
        };

        assert!(matches!(run_as("admin"), InterceptorVerdict::Pass));
        assert!(matches!(run_as("viewer"), InterceptorVerdict::Reject(_)));
    }

    #[test]
    fn test_v7_unknown_kid_triggers_detection_gql_sec_0007() {
        let provider = AuthProvider::jwks("http://127.0.0.1:9/jwks.json", Duration::from_secs(3600));
        let header_b64 = URL_SAFE_NO_PAD.encode(r#"{"alg":"EdDSA","kid":"revoked_kid_999"}"#.as_bytes());
        let payload_b64 = URL_SAFE_NO_PAD.encode(r#"{"sub":"u1","exp":4102444800}"#.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(&[0u8; 64]);
        let tok = format!("{}.{}.{}", header_b64, payload_b64, sig_b64);

        let err = provider.verify_jwt(&tok).unwrap_err();
        assert!(err.contains("revoked_kid_999"));

        let report = crate::admin::security_detections::SecurityDetectionRegistry::global()
            .build_report(vec![], vec![], Default::default());
        assert!(report
            .recent_alerts
            .iter()
            .any(|a| a.diagnostic_code == "GQL-SEC-0007" && a.code == "JWKS_UNKNOWN_KID"));
    }
}

