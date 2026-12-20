use crate::core::config::{SpectraModeAConfig, SpectraRouteConfig, SpectraUpstreamConfig};
use crate::gateway::upstream_pool::UpstreamPool;
use anyhow::Result;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Clone)]
pub struct DynamicGatewayState {
    pub named_upstreams: Arc<HashMap<String, std::net::SocketAddr>>,
    pub upstream_pools: Arc<HashMap<String, Arc<UpstreamPool>>>,
    pub upstream_targets: Arc<HashMap<String, String>>,
    pub dns_config: crate::core::config::SpectraDnsConfig,
    pub mode_a: SpectraModeAConfig,
    pub routes: Arc<HashMap<String, SpectraRouteConfig>>,
    pub apps: Arc<Vec<crate::core::SpectraAppConfig>>,
    pub default_app: Option<String>,
    pub interceptor_manager: Arc<crate::interceptors::InterceptorManager>,
    pub telemetry_config: crate::core::config::SpectraTelemetryConfig,
    pub raw_config: Arc<String>,
    pub version: u64,
    pub updated_at_epoch_ms: u64,
    pub config_hash: String,
}

impl Default for DynamicGatewayState {
    fn default() -> Self {
        Self {
            named_upstreams: Arc::new(HashMap::new()),
            upstream_pools: Arc::new(HashMap::new()),
            upstream_targets: Arc::new(HashMap::new()),
            dns_config: crate::core::config::SpectraDnsConfig::default(),
            mode_a: SpectraModeAConfig::default(),
            routes: Arc::new(HashMap::new()),
            apps: Arc::new(vec![]),
            default_app: None,
            interceptor_manager: Arc::new(crate::interceptors::InterceptorManager::empty()),
            telemetry_config: crate::core::config::SpectraTelemetryConfig::default(),
            raw_config: Arc::new(String::new()),
            version: 1,
            updated_at_epoch_ms: 0,
            config_hash: String::new(),
        }
    }
}

impl DynamicGatewayState {
    pub fn new_from_config(
        new_cfg: &crate::core::SpectraConfig,
        raw_content: String,
        version: u64,
    ) -> Result<Self> {
        let registry = Arc::new(crate::core::service_tokens::ServiceTokenRegistry::from_config(
            &new_cfg.service_tokens,
        ));
        Self::new_from_config_with_tokens(new_cfg, raw_content, version, registry)
    }

    pub fn new_from_config_with_tokens(
        new_cfg: &crate::core::SpectraConfig,
        raw_content: String,
        version: u64,
        service_tokens: Arc<crate::core::service_tokens::ServiceTokenRegistry>,
    ) -> Result<Self> {
        use sha2::Digest;
        let (named_upstreams, upstream_targets) = new_cfg.resolve_all_upstreams_with_targets()?;
        let (pools_addrs, _) = new_cfg.resolve_all_upstream_pools_with_targets()?;

        let mut upstream_pools = HashMap::new();

        // 1. Optional default pool (only when explicitly configured)
        if let Some(def_cfg) = new_cfg.gql_upstream() {
            let def_addrs = pools_addrs.get("default").cloned().unwrap_or_default();
            let def_pool = Arc::new(UpstreamPool::new(def_cfg, &def_addrs)?);
            upstream_pools.insert("default".to_string(), def_pool.clone());
            if !def_cfg.name.is_empty() && def_cfg.name != "default" {
                upstream_pools.insert(def_cfg.name.clone(), def_pool);
            }
        }

        // 2. Named pools
        for (key, cfg) in &new_cfg.upstreams {
            let addrs = pools_addrs.get(key).cloned().unwrap_or_default();
            let pool = Arc::new(UpstreamPool::new(cfg, &addrs)?);
            upstream_pools.insert(key.clone(), pool.clone());
            if !cfg.name.is_empty() && cfg.name != "default" {
                upstream_pools.insert(cfg.name.clone(), pool);
            }
        }

        let interceptor_manager =
            crate::interceptors::InterceptorManager::from_config_with_tokens(new_cfg, service_tokens)?;
        let hash = format!("{:x}", sha2::Sha256::digest(raw_content.as_bytes()));
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        Ok(Self {
            named_upstreams: Arc::new(named_upstreams),
            upstream_pools: Arc::new(upstream_pools),
            upstream_targets: Arc::new(upstream_targets),
            dns_config: new_cfg.dns.clone(),
            mode_a: new_cfg.gql.mode_a.clone(),
            routes: Arc::new(new_cfg.gql.routes.clone()),
            apps: Arc::new(new_cfg.apps.clone()),
            default_app: new_cfg.default_app.clone(),
            interceptor_manager: Arc::new(interceptor_manager),
            telemetry_config: new_cfg.telemetry.clone(),
            raw_config: Arc::new(raw_content),
            version,
            updated_at_epoch_ms: now_ms,
            config_hash: hash,
        })
    }

    /// Rescans DNS for all configured upstream hostnames and atomically updates dynamic state if changed.
    pub fn rescan_dns(
        dynamic_state: &Arc<arc_swap::ArcSwap<DynamicGatewayState>>,
    ) -> Result<crate::admin::api::AdminDnsRescanResponse> {
        let start = std::time::Instant::now();
        let current_state = dynamic_state.load();
        let targets = &current_state.upstream_targets;
        let prev_upstreams = &current_state.named_upstreams;

        let mut new_upstreams = (**prev_upstreams).clone();
        let mut upstream_entries = Vec::new();
        let mut changed_count = 0;

        for (name, target) in targets.iter() {
            let prev_addr = prev_upstreams.get(name).cloned();
            let pool_opt = current_state.upstream_pools.get(name);
            let pool_targets: Vec<String> = pool_opt
                .map(|p| p.targets())
                .filter(|t| !t.is_empty())
                .unwrap_or_else(|| vec![target.clone()]);

            use std::net::ToSocketAddrs;
            let mut new_addrs: Vec<std::net::SocketAddr> = Vec::new();
            let mut last_err = None;
            for tgt in &pool_targets {
                match tgt.to_socket_addrs() {
                    Ok(iter) => new_addrs.extend(iter),
                    Err(e) => last_err = Some(e),
                }
            }

            if !new_addrs.is_empty() {
                if let Some(new_addr) = new_addrs.first().copied() {
                    let prev_backends = pool_opt.map(|p| p.backends()).unwrap_or_default();
                    let is_changed = prev_addr.map(|a| a != new_addr).unwrap_or(true)
                        || (!prev_backends.is_empty() && prev_backends != new_addrs);
                    if is_changed {
                        changed_count += 1;
                        log::info!(
                            "DNS rescan: upstream '{}' ({:?}) updated from {:?} to {:?}",
                            name,
                            pool_targets,
                            prev_addr,
                            new_addrs
                        );
                    }
                    new_upstreams.insert(name.clone(), new_addr);

                    if let Some(pool) = pool_opt {
                        let dummy_cfg = SpectraUpstreamConfig {
                            name: pool.name.clone(),
                            description: None,
                            addr: target.clone(),
                            addrs: pool_targets.clone(),
                            algorithm: pool.algorithm,
                            hash_key: pool.hash_key_source.clone(),
                            replica_spread: pool.replica_spread,
                            shards: pool.shards.clone(),
                            access: None,
                        };
                        let _ = pool.update_backends(&dummy_cfg, &new_addrs);
                    }

                    let backends_str = pool_opt
                        .map(|p| p.backends().into_iter().map(|a| a.to_string()).collect())
                        .unwrap_or_else(|| new_addrs.iter().map(|a| a.to_string()).collect());
                    let algo_str = pool_opt.map(|p| format!("{:?}", p.algorithm));

                    upstream_entries.push(crate::admin::api::AdminDnsUpstreamEntry {
                        name: name.clone(),
                        target: target.clone(),
                        current_addr: new_addr.to_string(),
                        previous_addr: prev_addr.map(|a| a.to_string()),
                        changed: is_changed,
                        backends: backends_str,
                        algorithm: algo_str,
                        resolved: true,
                        error: None,
                    });
                }
            } else if let Some(err) = last_err {
                log::warn!(
                    "DNS rescan: failed to resolve upstream '{}' ({}): {}. Retaining previous address {:?}",
                    name,
                    target,
                    err,
                    prev_addr
                );
                let algo_str = pool_opt.map(|p| format!("{:?}", p.algorithm));
                if let Some(pa) = prev_addr {
                    let backends_str = pool_opt
                        .map(|p| p.backends().into_iter().map(|a| a.to_string()).collect())
                        .unwrap_or_else(|| vec![pa.to_string()]);

                    upstream_entries.push(crate::admin::api::AdminDnsUpstreamEntry {
                        name: name.clone(),
                        target: target.clone(),
                        current_addr: pa.to_string(),
                        previous_addr: Some(pa.to_string()),
                        changed: false,
                        backends: backends_str,
                        algorithm: algo_str,
                        resolved: false,
                        error: Some(err.to_string()),
                    });
                } else {
                    upstream_entries.push(crate::admin::api::AdminDnsUpstreamEntry {
                        name: name.clone(),
                        target: target.clone(),
                        current_addr: String::new(),
                        previous_addr: None,
                        changed: false,
                        backends: vec![],
                        algorithm: algo_str,
                        resolved: false,
                        error: Some(err.to_string()),
                    });
                }
            } else {
                log::warn!(
                    "DNS rescan: no addresses resolved for upstream '{}' ({})",
                    name,
                    target
                );
                let algo_str = pool_opt.map(|p| format!("{:?}", p.algorithm));
                if let Some(pa) = prev_addr {
                    let backends_str = pool_opt
                        .map(|p| p.backends().into_iter().map(|a| a.to_string()).collect())
                        .unwrap_or_else(|| vec![pa.to_string()]);

                    upstream_entries.push(crate::admin::api::AdminDnsUpstreamEntry {
                        name: name.clone(),
                        target: target.clone(),
                        current_addr: pa.to_string(),
                        previous_addr: Some(pa.to_string()),
                        changed: false,
                        backends: backends_str,
                        algorithm: algo_str,
                        resolved: false,
                        error: Some("No addresses resolved".to_string()),
                    });
                } else {
                    upstream_entries.push(crate::admin::api::AdminDnsUpstreamEntry {
                        name: name.clone(),
                        target: target.clone(),
                        current_addr: String::new(),
                        previous_addr: None,
                        changed: false,
                        backends: vec![],
                        algorithm: algo_str,
                        resolved: false,
                        error: Some("No addresses resolved".to_string()),
                    });
                }
            }
        }

        if changed_count > 0 {
            let mut updated_state = (**current_state).clone();
            updated_state.named_upstreams = Arc::new(new_upstreams);
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            updated_state.updated_at_epoch_ms = now_ms;
            dynamic_state.store(Arc::new(updated_state));
        }

        upstream_entries.sort_by(|a, b| a.name.cmp(&b.name));
        let duration_ms = start.elapsed().as_secs_f64() * 1000.0;

        Ok(crate::admin::api::AdminDnsRescanResponse {
            status: "success".to_string(),
            total_upstreams: targets.len(),
            changed_count,
            duration_ms,
            upstreams: upstream_entries,
        })
    }

    /// Returns current DNS status and upstream target mappings.
    pub fn get_dns_status(
        dynamic_state: &Arc<arc_swap::ArcSwap<DynamicGatewayState>>,
    ) -> crate::admin::api::AdminDnsStatusResponse {
        let current_state = dynamic_state.load();
        let mut upstream_entries = Vec::new();
        for (name, target) in current_state.upstream_targets.iter() {
            let current_addr_opt = current_state
                .named_upstreams
                .get(name)
                .map(|a| a.to_string());
            let pool = current_state.upstream_pools.get(name);
            let backends: Vec<String> = pool
                .map(|p| p.backends().into_iter().map(|a| a.to_string()).collect())
                .unwrap_or_default();
            let algorithm = pool.map(|p| format!("{:?}", p.algorithm));
            let resolved = current_addr_opt.is_some() || !backends.is_empty();
            let current_addr = current_addr_opt.unwrap_or_else(|| "unresolved".to_string());

            upstream_entries.push(crate::admin::api::AdminDnsUpstreamEntry {
                name: name.clone(),
                target: target.clone(),
                current_addr,
                previous_addr: None,
                changed: false,
                backends,
                algorithm,
                resolved,
                error: if resolved { None } else { Some("Unresolved".to_string()) },
            });
        }
        upstream_entries.sort_by(|a, b| a.name.cmp(&b.name));
        crate::admin::api::AdminDnsStatusResponse {
            enabled: current_state.dns_config.enabled,
            interval_secs: current_state.dns_config.interval_secs,
            total_upstreams: current_state.upstream_targets.len(),
            upstreams: upstream_entries,
        }
    }
}

/// Spawns a background OS thread that periodically rescans DNS for all configured upstreams
/// when dynamic DNS re-resolution is enabled.
pub fn spawn_dns_refresher(
    dynamic_state: Arc<arc_swap::ArcSwap<DynamicGatewayState>>,
) -> std::thread::JoinHandle<()> {
    std::thread::Builder::new()
        .name("spectra-dns-refresher".to_string())
        .spawn(move || {
            log::info!("Dynamic DNS background refresher thread started");
            loop {
                let current_state = dynamic_state.load();
                let dns_cfg = current_state.dns_config.clone();
                let interval_secs = if dns_cfg.interval_secs == 0 {
                    15
                } else {
                    dns_cfg.interval_secs
                };

                std::thread::sleep(std::time::Duration::from_secs(interval_secs));

                let current_state = dynamic_state.load();
                if current_state.dns_config.enabled {
                    if let Err(e) = DynamicGatewayState::rescan_dns(&dynamic_state) {
                        log::warn!("Dynamic DNS background rescan error: {}", e);
                    }
                }
            }
        })
        .expect("Failed to spawn spectra-dns-refresher thread")
}
