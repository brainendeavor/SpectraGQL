use crate::core::cidr::CidrAllowlist;
use crate::core::config::{
    HashKeySource, LoadBalancingAlgorithm, SpectraUpstreamConfig, UpstreamAccessConfig,
    UpstreamAccessPolicy,
};
use crate::interceptors::context::AuthClaims;
use anyhow::{anyhow, Result};
use arc_swap::ArcSwap;
use pingora::lb::selection::{Consistent, Random, RoundRobin};
use pingora::lb::{Backend, LoadBalancer};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Maximum recursion depth when resolving hierarchical `Sharded` upstream pools.
/// Protects against self-referential or cyclic shard configurations.
const MAX_SHARD_DEPTH: usize = 8;

/// Decision returned by evaluating an upstream pool's Zero-Trust access policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpstreamAccessDecision {
    Allow,
    Audit {
        reason: String,
    },
    Deny {
        status_code: u16,
        code: &'static str,
        reason: String,
    },
}

/// Pre-compiled Zero-Trust access policy attached to an `UpstreamPool`.
/// When `UpstreamPool::access` is `None`, hot-path cost is a single `Option::is_none()` branch.
#[derive(Clone, Debug)]
pub struct CompiledUpstreamAccess {
    pub policy: UpstreamAccessPolicy,
    pub require_auth: bool,
    pub allowed_roles: Vec<String>,
    pub allowed_cidrs: CidrAllowlist,
    pub attestation: bool,
}

impl CompiledUpstreamAccess {
    pub fn compile(cfg: &UpstreamAccessConfig) -> Result<Self> {
        let allowed_cidrs = CidrAllowlist::compile(&cfg.allowed_cidrs)?;
        Ok(Self {
            policy: cfg.policy,
            require_auth: cfg.require_auth,
            allowed_roles: cfg.allowed_roles.clone(),
            allowed_cidrs,
            attestation: cfg.attestation,
        })
    }

    /// Evaluates CIDR, authentication, and role constraints for this upstream pool.
    pub fn evaluate(
        &self,
        pool_name: &str,
        client_ip: &IpAddr,
        claims: Option<&AuthClaims>,
    ) -> UpstreamAccessDecision {
        if self.policy == UpstreamAccessPolicy::DenyAll {
            return UpstreamAccessDecision::Deny {
                status_code: 403,
                code: "UPSTREAM_ACCESS_DENIED",
                reason: format!("Upstream pool '{}' is locked down (deny_all)", pool_name),
            };
        }

        // 1. Bitwise CIDR allowlist check
        if !self.allowed_cidrs.is_empty() && !self.allowed_cidrs.matches(client_ip) {
            let reason = format!(
                "Client IP {} is not in allowed CIDRs for upstream '{}'",
                client_ip, pool_name
            );
            return if self.policy == UpstreamAccessPolicy::AuditOnly {
                UpstreamAccessDecision::Audit { reason }
            } else {
                UpstreamAccessDecision::Deny {
                    status_code: 403,
                    code: "UPSTREAM_CIDR_DENIED",
                    reason,
                }
            };
        }

        // 2. Authentication requirement check
        let auth_required = self.require_auth
            || matches!(
                self.policy,
                UpstreamAccessPolicy::AllowAuthenticated | UpstreamAccessPolicy::DenyUnlisted
            )
            || !self.allowed_roles.is_empty();

        if auth_required && claims.is_none() {
            let reason = format!(
                "Authentication required to access upstream '{}'",
                pool_name
            );
            return if self.policy == UpstreamAccessPolicy::AuditOnly {
                UpstreamAccessDecision::Audit { reason }
            } else {
                UpstreamAccessDecision::Deny {
                    status_code: 401,
                    code: "UPSTREAM_AUTH_REQUIRED",
                    reason,
                }
            };
        }

        // 3. Role allowlist check
        if !self.allowed_roles.is_empty() {
            let has_role = claims.is_some_and(|c| {
                c.roles.iter().any(|r| {
                    r == "*"
                        || self
                            .allowed_roles
                            .iter()
                            .any(|allowed| allowed == "*" || allowed.eq_ignore_ascii_case(r))
                })
            });

            if !has_role {
                let reason = format!(
                    "Caller lacks required role to access upstream '{}'",
                    pool_name
                );
                return if self.policy == UpstreamAccessPolicy::AuditOnly {
                    UpstreamAccessDecision::Audit { reason }
                } else {
                    UpstreamAccessDecision::Deny {
                        status_code: 403,
                        code: "UPSTREAM_ROLE_DENIED",
                        reason,
                    }
                };
            }
        }

        UpstreamAccessDecision::Allow
    }
}

/// A managed upstream pool of backend replica nodes supporting multiple load-balancing strategies:
/// - Round-Robin (uniform distribution)
/// - Random (uniform random selection)
/// - Ketama Consistent Hashing (cache affinity)
/// - Top-K Replica Spreading (hot-key mitigation with distinct backend guarantee)
/// - Hierarchical Sharded Consistent Hashing (sharded replica sets)
/// - Direct Single-Backend (zero overhead bypass)
/// - Optional Zero-Trust Access Guard (`CompiledUpstreamAccess`)
pub struct UpstreamPool {
    pub name: String,
    pub algorithm: LoadBalancingAlgorithm,
    pub hash_key_source: Option<HashKeySource>,
    pub replica_spread: Option<usize>,
    pub shards: Vec<String>,
    pub access: Option<CompiledUpstreamAccess>,
    pub targets: ArcSwap<Vec<String>>,
    selector: ArcSwap<UpstreamSelectorInner>,
}

enum UpstreamSelectorInner {
    Single(SocketAddr),
    RoundRobin {
        lb: Arc<LoadBalancer<RoundRobin>>,
        backends: Vec<SocketAddr>,
        counter: AtomicUsize,
    },
    Random {
        lb: Arc<LoadBalancer<Random>>,
        backends: Vec<SocketAddr>,
        counter: AtomicUsize,
    },
    Consistent {
        lb: Arc<LoadBalancer<Consistent>>,
        backends: Vec<SocketAddr>,
        spread: Option<usize>,
        spread_counter: AtomicUsize,
    },
    Sharded {
        shard_names: Vec<String>,
        // Pre-allocated virtual continuum ring for shards
        shard_ring: Arc<LoadBalancer<Consistent>>,
    },
    Empty,
}

impl UpstreamPool {
    /// Constructs a new UpstreamPool from configuration and resolved IP addresses.
    pub fn new(config: &SpectraUpstreamConfig, resolved_addrs: &[SocketAddr]) -> Result<Self> {
        let targets = config.all_target_addresses();
        let selector = Self::build_selector(config, resolved_addrs)?;
        let access = match &config.access {
            Some(a) => Some(CompiledUpstreamAccess::compile(a)?),
            None => None,
        };

        Ok(Self {
            name: config.name.clone(),
            algorithm: config.algorithm,
            hash_key_source: config.hash_key.clone(),
            replica_spread: config.replica_spread,
            shards: config.shards.clone(),
            access,
            targets: ArcSwap::new(Arc::new(targets)),
            selector: ArcSwap::new(Arc::new(selector)),
        })
    }

    /// Evaluates this pool's Zero-Trust access policy (and any resolved child shard pool's policy
    /// for hierarchical `ShardedConsistent` pools, bounded by `MAX_SHARD_DEPTH`).
    pub fn evaluate_access(
        &self,
        client_ip: &IpAddr,
        claims: Option<&AuthClaims>,
        hash_key: Option<&[u8]>,
        all_pools: Option<&HashMap<String, Arc<UpstreamPool>>>,
    ) -> UpstreamAccessDecision {
        self.evaluate_access_with_depth(client_ip, claims, hash_key, all_pools, 0)
    }

    fn evaluate_access_with_depth(
        &self,
        client_ip: &IpAddr,
        claims: Option<&AuthClaims>,
        hash_key: Option<&[u8]>,
        all_pools: Option<&HashMap<String, Arc<UpstreamPool>>>,
        depth: usize,
    ) -> UpstreamAccessDecision {
        let mut audit_reason: Option<String> = None;

        if let Some(ref access) = self.access {
            match access.evaluate(&self.name, client_ip, claims) {
                UpstreamAccessDecision::Allow => {}
                UpstreamAccessDecision::Audit { reason } => {
                    audit_reason = Some(reason);
                }
                deny @ UpstreamAccessDecision::Deny { .. } => return deny,
            }
        }

        // Propagate enforcement to resolved child shard if sharded
        if depth < MAX_SHARD_DEPTH {
            let guard = self.selector.load();
            if let UpstreamSelectorInner::Sharded {
                shard_names,
                shard_ring,
            } = &**guard
            {
                if !shard_names.is_empty() {
                    if let Some(pools) = all_pools {
                        let effective_key = hash_key.unwrap_or(b"");
                        let mut digest_buf = [0u8; 32];
                        let normalized_key: &[u8] = if effective_key.len() > 64 {
                            let digest = Sha256::digest(effective_key);
                            digest_buf.copy_from_slice(&digest);
                            &digest_buf
                        } else {
                            effective_key
                        };

                        let selected_shard_idx =
                            if let Some(backend) = shard_ring.select(normalized_key, 256) {
                                if let Some(SocketAddr::V4(v4)) = backend_to_socket_addr(&backend) {
                                    let octets = v4.ip().octets();
                                    let idx = ((octets[2] as usize) << 8) | (octets[3] as usize);
                                    idx % shard_names.len()
                                } else {
                                    0
                                }
                            } else {
                                0
                            };

                        if let Some(shard_name) = shard_names.get(selected_shard_idx) {
                            if let Some(child_pool) = pools.get(shard_name) {
                                match child_pool.evaluate_access_with_depth(
                                    client_ip,
                                    claims,
                                    hash_key,
                                    all_pools,
                                    depth + 1,
                                ) {
                                    UpstreamAccessDecision::Allow => {}
                                    UpstreamAccessDecision::Audit { reason } => {
                                        if audit_reason.is_none() {
                                            audit_reason = Some(reason);
                                        }
                                    }
                                    deny @ UpstreamAccessDecision::Deny { .. } => {
                                        return deny;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        if let Some(reason) = audit_reason {
            UpstreamAccessDecision::Audit { reason }
        } else {
            UpstreamAccessDecision::Allow
        }
    }

    /// Builds the internal selector enum based on the configured algorithm and resolved addresses.
    fn build_selector(
        config: &SpectraUpstreamConfig,
        resolved_addrs: &[SocketAddr],
    ) -> Result<UpstreamSelectorInner> {
        if config.algorithm == LoadBalancingAlgorithm::ShardedConsistent || !config.shards.is_empty() {
            if config.shards.is_empty() {
                return Err(anyhow!(
                    "Upstream pool '{}' configured as sharded_consistent but no shards specified",
                    config.name
                ));
            }
            // For shard consistent hashing, we generate deterministic virtual endpoints
            // on loopback IP so Pingora's Ketama continuum can map keys to shard names.
            let mut virtual_backends = Vec::new();
            for (idx, shard_name) in config.shards.iter().enumerate() {
                // Generate a deterministic 127.100.x.y:4000 address
                let third_octet = ((idx >> 8) & 0xFF) as u8;
                let fourth_octet = (idx & 0xFF) as u8;
                let v_addr: SocketAddr = format!("127.100.{}.{}:4000", third_octet, fourth_octet)
                    .parse()
                    .map_err(|e| anyhow!("Failed to create virtual shard address for '{}': {}", shard_name, e))?;
                virtual_backends.push(v_addr);
            }

            let lb = LoadBalancer::<Consistent>::try_from_iter(virtual_backends)
                .map_err(|e| anyhow!("Failed to initialize Ketama continuum for shards of '{}': {}", config.name, e))?;

            return Ok(UpstreamSelectorInner::Sharded {
                shard_names: config.shards.clone(),
                shard_ring: Arc::new(lb),
            });
        }

        if resolved_addrs.is_empty() {
            return Ok(UpstreamSelectorInner::Empty);
        }

        if resolved_addrs.len() == 1 {
            return Ok(UpstreamSelectorInner::Single(resolved_addrs[0]));
        }

        match config.algorithm {
            LoadBalancingAlgorithm::RoundRobin => {
                let lb = LoadBalancer::<RoundRobin>::try_from_iter(resolved_addrs.to_vec())
                    .map_err(|e| anyhow!("Failed to initialize RoundRobin load balancer for '{}': {}", config.name, e))?;

                Ok(UpstreamSelectorInner::RoundRobin {
                    lb: Arc::new(lb),
                    backends: resolved_addrs.to_vec(),
                    counter: AtomicUsize::new(0),
                })
            }
            LoadBalancingAlgorithm::Random => {
                let lb = LoadBalancer::<Random>::try_from_iter(resolved_addrs.to_vec())
                    .map_err(|e| anyhow!("Failed to initialize Random load balancer for '{}': {}", config.name, e))?;

                Ok(UpstreamSelectorInner::Random {
                    lb: Arc::new(lb),
                    backends: resolved_addrs.to_vec(),
                    counter: AtomicUsize::new(0),
                })
            }
            LoadBalancingAlgorithm::Consistent => {
                let lb = LoadBalancer::<Consistent>::try_from_iter(resolved_addrs.to_vec())
                    .map_err(|e| anyhow!("Failed to initialize Consistent load balancer for '{}': {}", config.name, e))?;

                Ok(UpstreamSelectorInner::Consistent {
                    lb: Arc::new(lb),
                    backends: resolved_addrs.to_vec(),
                    spread: config.replica_spread,
                    spread_counter: AtomicUsize::new(0),
                })
            }
            LoadBalancingAlgorithm::ShardedConsistent => unreachable!(),
        }
    }

    /// Selects an upstream backend address according to the pool's load balancing algorithm.
    ///
    /// - `hash_key`: Key used for consistent hashing (e.g. tenant ID, client IP, op name).
    /// - `registry`: Optional registry of all upstream pools, required when resolving hierarchical sharded pools.
    pub fn select(
        &self,
        hash_key: Option<&[u8]>,
        registry: Option<&HashMap<String, Arc<UpstreamPool>>>,
    ) -> Option<SocketAddr> {
        self.select_with_depth(hash_key, registry, 0)
    }

    fn select_with_depth(
        &self,
        hash_key: Option<&[u8]>,
        registry: Option<&HashMap<String, Arc<UpstreamPool>>>,
        depth: usize,
    ) -> Option<SocketAddr> {
        if depth >= MAX_SHARD_DEPTH {
            log::warn!(
                "Upstream pool '{}' exceeded max shard recursion depth ({}); cycle detected",
                self.name,
                MAX_SHARD_DEPTH
            );
            return None;
        }

        let selector = self.selector.load();
        match selector.as_ref() {
            UpstreamSelectorInner::Single(addr) => Some(*addr),

            UpstreamSelectorInner::RoundRobin { lb, backends, counter } => {
                if backends.is_empty() {
                    return None;
                }
                if let Some(backend) = lb.select(b"", 256) {
                    if let Some(addr) = backend_to_socket_addr(&backend) {
                        return Some(addr);
                    }
                }
                let idx = counter.fetch_add(1, Ordering::Relaxed) % backends.len();
                Some(backends[idx])
            }

            UpstreamSelectorInner::Random { lb, backends, counter } => {
                if backends.is_empty() {
                    return None;
                }
                if let Some(backend) = lb.select(b"", 256) {
                    if let Some(addr) = backend_to_socket_addr(&backend) {
                        return Some(addr);
                    }
                }
                let idx = counter.fetch_add(1, Ordering::Relaxed) % backends.len();
                Some(backends[idx])
            }

            UpstreamSelectorInner::Consistent {
                lb,
                backends,
                spread,
                spread_counter,
            } => {
                if backends.is_empty() {
                    return None;
                }

                let effective_key = hash_key.unwrap_or(b"");
                // If no hash key is present on the request, fall back to lock-free round-robin
                // rather than pinning 100% of unkeyed traffic onto the single `b""` ring node.
                if effective_key.is_empty() {
                    let idx = spread_counter.fetch_add(1, Ordering::Relaxed) % backends.len();
                    return Some(backends[idx]);
                }

                // Normalize keys longer than 64 bytes via stack-allocated SHA-256 digest
                // so long headers (e.g. JWTs sharing a 126-byte prefix) never collide due to truncation.
                let mut digest_buf = [0u8; 32];
                let normalized_key: &[u8] = if effective_key.len() > 64 {
                    let digest = Sha256::digest(effective_key);
                    digest_buf.copy_from_slice(&digest);
                    &digest_buf
                } else {
                    effective_key
                };

                // Hot-Key Mitigation: Top-K Replica Spreading across strictly distinct physical backends
                if let Some(k) = spread {
                    if *k > 1 && backends.len() > 1 {
                        let spread_limit = (*k).min(backends.len()).min(8);
                        let target_slot = spread_counter.fetch_add(1, Ordering::Relaxed) % spread_limit;

                        let mut distinct = [backends[0]; 8];
                        let mut distinct_len = 0usize;

                        let mut combined_buf = [0u8; 68];
                        let key_len = normalized_key.len().min(64);
                        combined_buf[..key_len].copy_from_slice(&normalized_key[..key_len]);
                        combined_buf[key_len] = b':';

                        for probe_idx in 0..16u8 {
                            combined_buf[key_len + 1] = probe_idx;
                            let salt_slice = &combined_buf[..key_len + 2];
                            if let Some(backend) = lb.select(salt_slice, 256) {
                                if let Some(addr) = backend_to_socket_addr(&backend) {
                                    if !distinct[..distinct_len].contains(&addr) {
                                        if distinct_len == target_slot {
                                            return Some(addr);
                                        }
                                        distinct[distinct_len] = addr;
                                        distinct_len += 1;
                                    }
                                }
                            }
                        }

                        // Deterministic fallback if ring probes yielded fewer than `target_slot + 1` distinct nodes
                        let primary = distinct[0];
                        let primary_idx = backends.iter().position(|&b| b == primary).unwrap_or(0);
                        return Some(backends[(primary_idx + target_slot) % backends.len()]);
                    }
                }

                // Standard Consistent Hashing
                if let Some(backend) = lb.select(normalized_key, 256) {
                    if let Some(addr) = backend_to_socket_addr(&backend) {
                        return Some(addr);
                    }
                }

                // Fallback to first backend if ring search fails
                backends.first().copied()
            }

            UpstreamSelectorInner::Sharded {
                shard_names,
                shard_ring,
            } => {
                if shard_names.is_empty() {
                    return None;
                }
                let effective_key = hash_key.unwrap_or(b"");
                let mut digest_buf = [0u8; 32];
                let normalized_key: &[u8] = if effective_key.len() > 64 {
                    let digest = Sha256::digest(effective_key);
                    digest_buf.copy_from_slice(&digest);
                    &digest_buf
                } else {
                    effective_key
                };

                // Select virtual backend from shard Ketama ring
                let selected_shard_idx = if let Some(backend) = shard_ring.select(normalized_key, 256) {
                    if let Some(addr) = backend_to_socket_addr(&backend) {
                        // Extract index from 127.100.x.y
                        if let SocketAddr::V4(v4) = addr {
                            let octets = v4.ip().octets();
                            let idx = ((octets[2] as usize) << 8) | (octets[3] as usize);
                            idx % shard_names.len()
                        } else {
                            0
                        }
                    } else {
                        0
                    }
                } else {
                    0
                };

                let target_shard_name = &shard_names[selected_shard_idx];

                // Route through target shard pool with cycle depth protection
                if let Some(reg) = registry {
                    if let Some(shard_pool) = reg.get(target_shard_name) {
                        return shard_pool.select_with_depth(hash_key, Some(reg), depth + 1);
                    }
                }

                None
            }

            UpstreamSelectorInner::Empty => None,
        }
    }

    /// Dynamically updates the backend addresses of this pool (e.g. following a DNS rescan).
    pub fn update_backends(&self, config: &SpectraUpstreamConfig, resolved_addrs: &[SocketAddr]) -> Result<()> {
        let targets = config.all_target_addresses();
        let new_selector = Self::build_selector(config, resolved_addrs)?;
        self.targets.store(Arc::new(targets));
        self.selector.store(Arc::new(new_selector));
        Ok(())
    }

    /// Returns the currently active backend socket addresses.
    pub fn backends(&self) -> Vec<SocketAddr> {
        let selector = self.selector.load();
        match selector.as_ref() {
            UpstreamSelectorInner::Single(addr) => vec![*addr],
            UpstreamSelectorInner::RoundRobin { backends, .. } => backends.clone(),
            UpstreamSelectorInner::Random { backends, .. } => backends.clone(),
            UpstreamSelectorInner::Consistent { backends, .. } => backends.clone(),
            UpstreamSelectorInner::Sharded { .. } => Vec::new(),
            UpstreamSelectorInner::Empty => Vec::new(),
        }
    }

    /// Returns the configured targets (hostnames / IPs).
    pub fn targets(&self) -> Vec<String> {
        (**self.targets.load()).clone()
    }
}

/// Helper converting a Pingora Backend into a standard std::net::SocketAddr.
pub fn backend_to_socket_addr(backend: &Backend) -> Option<SocketAddr> {
    match &backend.addr {
        pingora::protocols::l4::socket::SocketAddr::Inet(addr) => Some(*addr),
        _ => None,
    }
}

/// Extracts the consistent hashing key from request headers, client IP, or GraphQL metadata.
pub fn extract_hash_key<'a>(
    source: &HashKeySource,
    headers: &'a http::HeaderMap,
    client_ip: Option<&'a SocketAddr>,
    operation_name: Option<&'a str>,
    app_id: Option<&'a str>,
) -> Option<std::borrow::Cow<'a, [u8]>> {
    match source {
        HashKeySource::Header(name) => headers
            .get(name.as_str())
            .map(|v| v.as_bytes())
            .filter(|b| !b.is_empty())
            .map(std::borrow::Cow::Borrowed),
        HashKeySource::ClientIp => client_ip.map(|ip| {
            let s = ip.ip().to_string();
            std::borrow::Cow::Owned(s.into_bytes())
        }),
        HashKeySource::OperationName => operation_name
            .filter(|op| !op.is_empty())
            .map(|op| std::borrow::Cow::Borrowed(op.as_bytes())),
        HashKeySource::AppId => app_id
            .filter(|app| !app.is_empty())
            .map(|app| std::borrow::Cow::Borrowed(app.as_bytes())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_single_backend_selection() {
        let addr: SocketAddr = "127.0.0.1:4000".parse().unwrap();
        let cfg = SpectraUpstreamConfig {
            name: "test_single".to_string(),
            description: None,
            addr: "127.0.0.1:4000".to_string(),
            addrs: vec![],
            algorithm: LoadBalancingAlgorithm::RoundRobin,
            hash_key: None,
            replica_spread: None,
            shards: vec![],
            access: None,
        };
        let pool = UpstreamPool::new(&cfg, &[addr]).unwrap();
        assert_eq!(pool.select(None, None), Some(addr));
    }

    #[test]
    fn test_round_robin_distribution() {
        let a1: SocketAddr = "127.0.0.1:4001".parse().unwrap();
        let a2: SocketAddr = "127.0.0.1:4002".parse().unwrap();
        let a3: SocketAddr = "127.0.0.1:4003".parse().unwrap();
        let cfg = SpectraUpstreamConfig {
            name: "test_rr".to_string(),
            description: None,
            addr: String::new(),
            addrs: vec!["127.0.0.1:4001".to_string(), "127.0.0.1:4002".to_string(), "127.0.0.1:4003".to_string()],
            algorithm: LoadBalancingAlgorithm::RoundRobin,
            hash_key: None,
            replica_spread: None,
            shards: vec![],
            access: None,
        };
        let pool = UpstreamPool::new(&cfg, &[a1, a2, a3]).unwrap();

        let mut counts = HashMap::new();
        for _ in 0..90 {
            let selected = pool.select(None, None).unwrap();
            *counts.entry(selected).or_insert(0) += 1;
        }

        // All 3 backends must receive traffic uniformly
        assert_eq!(counts.len(), 3);
        assert_eq!(*counts.get(&a1).unwrap(), 30);
        assert_eq!(*counts.get(&a2).unwrap(), 30);
        assert_eq!(*counts.get(&a3).unwrap(), 30);
    }

    #[test]
    fn test_consistent_hashing_stickiness() {
        let a1: SocketAddr = "127.0.0.1:4001".parse().unwrap();
        let a2: SocketAddr = "127.0.0.1:4002".parse().unwrap();
        let a3: SocketAddr = "127.0.0.1:4003".parse().unwrap();
        let cfg = SpectraUpstreamConfig {
            name: "test_ch".to_string(),
            description: None,
            addr: String::new(),
            addrs: vec!["127.0.0.1:4001".to_string(), "127.0.0.1:4002".to_string(), "127.0.0.1:4003".to_string()],
            algorithm: LoadBalancingAlgorithm::Consistent,
            hash_key: Some(HashKeySource::Header("x-tenant-id".to_string())),
            replica_spread: None,
            shards: vec![],
            access: None,
        };
        let pool = UpstreamPool::new(&cfg, &[a1, a2, a3]).unwrap();

        let tenant_a = b"tenant-alpha-123";
        let tenant_b = b"tenant-beta-456";

        let first_a = pool.select(Some(tenant_a), None).unwrap();
        let first_b = pool.select(Some(tenant_b), None).unwrap();

        // 100% of subsequent requests for same tenant must route to the same node
        for _ in 0..50 {
            assert_eq!(pool.select(Some(tenant_a), None).unwrap(), first_a);
            assert_eq!(pool.select(Some(tenant_b), None).unwrap(), first_b);
        }
    }

    #[test]
    fn test_top_k_replica_spreading() {
        let a1: SocketAddr = "127.0.0.1:4001".parse().unwrap();
        let a2: SocketAddr = "127.0.0.1:4002".parse().unwrap();
        let a3: SocketAddr = "127.0.0.1:4003".parse().unwrap();
        let a4: SocketAddr = "127.0.0.1:4004".parse().unwrap();
        let cfg = SpectraUpstreamConfig {
            name: "test_spread".to_string(),
            description: None,
            addr: String::new(),
            addrs: vec![
                "127.0.0.1:4001".to_string(),
                "127.0.0.1:4002".to_string(),
                "127.0.0.1:4003".to_string(),
                "127.0.0.1:4004".to_string(),
            ],
            algorithm: LoadBalancingAlgorithm::Consistent,
            hash_key: Some(HashKeySource::Header("x-tenant-id".to_string())),
            replica_spread: Some(2), // Spread over top 2 nodes
            shards: vec![],
            access: None,
        };
        let pool = UpstreamPool::new(&cfg, &[a1, a2, a3, a4]).unwrap();

        let tenant_x = b"tenant-celebrity-vip";
        let mut chosen_nodes = std::collections::HashSet::new();

        for _ in 0..50 {
            let node = pool.select(Some(tenant_x), None).unwrap();
            chosen_nodes.insert(node);
        }

        // Must be distributed across at most 2 nodes (the designated replica spread)
        assert!(chosen_nodes.len() <= 2);
        assert!(!chosen_nodes.is_empty());
    }

    #[test]
    fn test_sharded_consistent_pool() {
        let a1: SocketAddr = "127.0.0.1:5001".parse().unwrap();
        let a2: SocketAddr = "127.0.0.1:5002".parse().unwrap();
        let b1: SocketAddr = "127.0.0.1:6001".parse().unwrap();
        let b2: SocketAddr = "127.0.0.1:6002".parse().unwrap();

        let cfg_shard_a = SpectraUpstreamConfig {
            name: "shard_a".to_string(),
            description: None,
            addr: String::new(),
            addrs: vec!["127.0.0.1:5001".to_string(), "127.0.0.1:5002".to_string()],
            algorithm: LoadBalancingAlgorithm::RoundRobin,
            hash_key: None,
            replica_spread: None,
            shards: vec![],
            access: None,
        };
        let pool_a = Arc::new(UpstreamPool::new(&cfg_shard_a, &[a1, a2]).unwrap());

        let cfg_shard_b = SpectraUpstreamConfig {
            name: "shard_b".to_string(),
            description: None,
            addr: String::new(),
            addrs: vec!["127.0.0.1:6001".to_string(), "127.0.0.1:6002".to_string()],
            algorithm: LoadBalancingAlgorithm::RoundRobin,
            hash_key: None,
            replica_spread: None,
            shards: vec![],
            access: None,
        };
        let pool_b = Arc::new(UpstreamPool::new(&cfg_shard_b, &[b1, b2]).unwrap());

        let cfg_meta = SpectraUpstreamConfig {
            name: "customer_shards".to_string(),
            description: None,
            addr: String::new(),
            addrs: vec![],
            algorithm: LoadBalancingAlgorithm::ShardedConsistent,
            hash_key: Some(HashKeySource::Header("x-tenant-id".to_string())),
            replica_spread: None,
            shards: vec!["shard_a".to_string(), "shard_b".to_string()],
            access: None,
        };
        let meta_pool = UpstreamPool::new(&cfg_meta, &[]).unwrap();

        let mut registry = HashMap::new();
        registry.insert("shard_a".to_string(), pool_a);
        registry.insert("shard_b".to_string(), pool_b);

        let selected = meta_pool.select(Some(b"tenant-alpha"), Some(&registry));
        assert!(selected.is_some());
        let addr = selected.unwrap();
        // The selected address must belong to either shard_a or shard_b
        assert!(addr == a1 || addr == a2 || addr == b1 || addr == b2);
    }
}
