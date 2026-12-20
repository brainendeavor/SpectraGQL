use spectragql::core::config::{
    HashKeySource, LoadBalancingAlgorithm, SpectraConfig, SpectraUpstreamConfig,
};
use spectragql::gateway::upstream_pool::{extract_hash_key, UpstreamPool};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Lightweight mock HTTP server tracking request counts.
struct MockServer {
    pub addr: SocketAddr,
    #[allow(dead_code)]
    pub request_count: Arc<AtomicUsize>,
}

impl MockServer {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let request_count = Arc::new(AtomicUsize::new(0));
        let count_clone = Arc::clone(&request_count);

        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let count = Arc::clone(&count_clone);
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = socket.read(&mut buf).await;
                    count.fetch_add(1, Ordering::SeqCst);
                    let body = r#"{"data":{"result":"ok"}}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                });
            }
        });

        Self {
            addr,
            request_count,
        }
    }
}

#[tokio::test]
async fn test_multi_backend_round_robin_distribution() {
    let s1 = MockServer::start().await;
    let s2 = MockServer::start().await;
    let s3 = MockServer::start().await;

    let cfg = SpectraUpstreamConfig {
        name: "round_robin_pool".to_string(),
        description: None,
        addr: String::new(),
        addrs: vec![s1.addr.to_string(), s2.addr.to_string(), s3.addr.to_string()],
        algorithm: LoadBalancingAlgorithm::RoundRobin,
        hash_key: None,
        replica_spread: None,
        shards: vec![],
        access: None,
    };

    let pool = UpstreamPool::new(&cfg, &[s1.addr, s2.addr, s3.addr]).unwrap();

    let mut counts = HashMap::new();
    for _ in 0..60 {
        let selected = pool.select(None, None).expect("Should select an address");
        *counts.entry(selected).or_insert(0) += 1;
    }

    assert_eq!(counts.len(), 3, "Traffic should be distributed across all 3 nodes");
    assert_eq!(*counts.get(&s1.addr).unwrap(), 20, "Node 1 should receive 20 requests");
    assert_eq!(*counts.get(&s2.addr).unwrap(), 20, "Node 2 should receive 20 requests");
    assert_eq!(*counts.get(&s3.addr).unwrap(), 20, "Node 3 should receive 20 requests");
}

#[tokio::test]
async fn test_consistent_hashing_tenant_stickiness() {
    let s1 = MockServer::start().await;
    let s2 = MockServer::start().await;
    let s3 = MockServer::start().await;

    let cfg = SpectraUpstreamConfig {
        name: "consistent_pool".to_string(),
        description: None,
        addr: String::new(),
        addrs: vec![s1.addr.to_string(), s2.addr.to_string(), s3.addr.to_string()],
        algorithm: LoadBalancingAlgorithm::Consistent,
        hash_key: Some(HashKeySource::Header("x-tenant-id".to_string())),
        replica_spread: None,
        shards: vec![],
        access: None,
    };

    let pool = UpstreamPool::new(&cfg, &[s1.addr, s2.addr, s3.addr]).unwrap();

    let tenant_1 = b"tenant-alpha-001";
    let tenant_2 = b"tenant-beta-002";

    let target_1 = pool.select(Some(tenant_1), None).unwrap();
    let target_2 = pool.select(Some(tenant_2), None).unwrap();

    for _ in 0..50 {
        assert_eq!(
            pool.select(Some(tenant_1), None).unwrap(),
            target_1,
            "Tenant 1 must consistently route to target 1"
        );
        assert_eq!(
            pool.select(Some(tenant_2), None).unwrap(),
            target_2,
            "Tenant 2 must consistently route to target 2"
        );
    }
}

#[tokio::test]
async fn test_top_k_replica_spread_mitigation() {
    let s1 = MockServer::start().await;
    let s2 = MockServer::start().await;
    let s3 = MockServer::start().await;
    let s4 = MockServer::start().await;

    let cfg = SpectraUpstreamConfig {
        name: "spread_pool".to_string(),
        description: None,
        addr: String::new(),
        addrs: vec![
            s1.addr.to_string(),
            s2.addr.to_string(),
            s3.addr.to_string(),
            s4.addr.to_string(),
        ],
        algorithm: LoadBalancingAlgorithm::Consistent,
        hash_key: Some(HashKeySource::Header("x-tenant-id".to_string())),
        replica_spread: Some(2), // Spread over top 2 nodes
        shards: vec![],
        access: None,
    };

    let pool = UpstreamPool::new(&cfg, &[s1.addr, s2.addr, s3.addr, s4.addr]).unwrap();

    let hot_tenant = b"hot-tenant-high-throughput";
    let mut chosen_nodes = std::collections::HashSet::new();

    for _ in 0..40 {
        let node = pool.select(Some(hot_tenant), None).unwrap();
        chosen_nodes.insert(node);
    }

    assert_eq!(
        chosen_nodes.len(),
        2,
        "Traffic must spread across strictly 2 distinct nodes (replica_spread = 2)"
    );
}

#[tokio::test]
async fn test_sharded_consistent_hierarchical_routing() {
    let s1_a = MockServer::start().await;
    let s1_b = MockServer::start().await;
    let s2_a = MockServer::start().await;
    let s2_b = MockServer::start().await;

    let cfg_s1 = SpectraUpstreamConfig {
        name: "shard_us_east".to_string(),
        description: None,
        addr: String::new(),
        addrs: vec![s1_a.addr.to_string(), s1_b.addr.to_string()],
        algorithm: LoadBalancingAlgorithm::RoundRobin,
        hash_key: None,
        replica_spread: None,
        shards: vec![],
        access: None,
    };
    let pool_s1 = Arc::new(UpstreamPool::new(&cfg_s1, &[s1_a.addr, s1_b.addr]).unwrap());

    let cfg_s2 = SpectraUpstreamConfig {
        name: "shard_us_west".to_string(),
        description: None,
        addr: String::new(),
        addrs: vec![s2_a.addr.to_string(), s2_b.addr.to_string()],
        algorithm: LoadBalancingAlgorithm::RoundRobin,
        hash_key: None,
        replica_spread: None,
        shards: vec![],
        access: None,
    };
    let pool_s2 = Arc::new(UpstreamPool::new(&cfg_s2, &[s2_a.addr, s2_b.addr]).unwrap());

    let meta_cfg = SpectraUpstreamConfig {
        name: "customer_db".to_string(),
        description: None,
        addr: String::new(),
        addrs: vec![],
        algorithm: LoadBalancingAlgorithm::ShardedConsistent,
        hash_key: Some(HashKeySource::Header("x-tenant-id".to_string())),
        replica_spread: None,
        shards: vec!["shard_us_east".to_string(), "shard_us_west".to_string()],
        access: None,
    };
    let meta_pool = UpstreamPool::new(&meta_cfg, &[]).unwrap();

    let mut registry = HashMap::new();
    registry.insert("shard_us_east".to_string(), pool_s1);
    registry.insert("shard_us_west".to_string(), pool_s2);

    let selected = meta_pool.select(Some(b"tenant-alpha"), Some(&registry));
    assert!(selected.is_some());
    let addr = selected.unwrap();
    assert!(
        addr == s1_a.addr || addr == s1_b.addr || addr == s2_a.addr || addr == s2_b.addr,
        "Selected address must be one of the shard replica nodes"
    );
}

#[tokio::test]
async fn test_full_config_parsing_and_pool_initialization() {
    let toml = r#"
bind_addr = "0.0.0.0:8000"

[upstream]
name = "default"
addrs = ["127.0.0.1:4000", "127.0.0.1:4001"]
algorithm = "round_robin"

[upstreams.inventory]
name = "inventory"
addrs = ["127.0.0.1:5000", "127.0.0.1:5001"]
algorithm = "consistent"
hash_key = "header:x-tenant-id"
replica_spread = 2

[dispatch]
method = "NATS"
"#;
    let cfg = SpectraConfig::from_toml_str(toml).unwrap();
    let up = cfg.upstream.as_ref().unwrap();
    assert_eq!(up.algorithm, LoadBalancingAlgorithm::RoundRobin);
    assert_eq!(up.all_target_addresses().len(), 2);

    let inv = cfg.upstreams.get("inventory").unwrap();
    assert_eq!(inv.algorithm, LoadBalancingAlgorithm::Consistent);
    assert_eq!(inv.replica_spread, Some(2));
    assert_eq!(inv.hash_key, Some(HashKeySource::Header("x-tenant-id".to_string())));

    let (pools, targets) = cfg.resolve_all_upstream_pools_with_targets().unwrap();
    assert_eq!(pools.get("default").unwrap().len(), 2);
    assert_eq!(pools.get("inventory").unwrap().len(), 2);
    assert_eq!(targets.get("inventory").unwrap(), &vec!["127.0.0.1:5000", "127.0.0.1:5001"]);
}

#[test]
fn test_hash_key_extraction_sources() {
    let mut headers = http::HeaderMap::new();
    headers.insert("x-tenant-id", "tenant-12345".parse().unwrap());
    headers.insert("authorization", "Bearer token-xyz".parse().unwrap());
    headers.insert("x-empty", "".parse().unwrap());

    let client_sock: SocketAddr = "192.168.1.100:54321".parse().unwrap();

    // 1. Header extraction
    let source_header = HashKeySource::Header("x-tenant-id".to_string());
    let key = extract_hash_key(&source_header, &headers, Some(&client_sock), None, None);
    assert_eq!(key.as_deref(), Some(b"tenant-12345" as &[u8]));

    // Empty header should return None
    let source_empty = HashKeySource::Header("x-empty".to_string());
    assert!(extract_hash_key(&source_empty, &headers, Some(&client_sock), None, None).is_none());

    // 2. Client IP extraction
    let source_ip = HashKeySource::ClientIp;
    let key_ip = extract_hash_key(&source_ip, &headers, Some(&client_sock), None, None);
    assert_eq!(key_ip.as_deref(), Some(b"192.168.1.100" as &[u8]));

    // 3. Operation Name extraction
    let source_op = HashKeySource::OperationName;
    let key_op = extract_hash_key(&source_op, &headers, Some(&client_sock), Some("GetCatalog"), None);
    assert_eq!(key_op.as_deref(), Some(b"GetCatalog" as &[u8]));
    assert!(extract_hash_key(&source_op, &headers, Some(&client_sock), Some(""), None).is_none());

    // 4. App ID extraction
    let source_app = HashKeySource::AppId;
    let key_app = extract_hash_key(&source_app, &headers, Some(&client_sock), None, Some("app-ecommerce"));
    assert_eq!(key_app.as_deref(), Some(b"app-ecommerce" as &[u8]));
}

#[test]
fn test_sharded_pool_cycle_protection() {
    // 1. Self-referential shard pool: shard_self -> ["shard_self"]
    let self_cfg = SpectraUpstreamConfig {
        name: "shard_self".to_string(),
        description: None,
        addr: String::new(),
        addrs: vec![],
        algorithm: LoadBalancingAlgorithm::ShardedConsistent,
        hash_key: Some(HashKeySource::Header("x-tenant-id".to_string())),
        replica_spread: None,
        shards: vec!["shard_self".to_string()],
        access: None,
    };
    let self_pool = Arc::new(UpstreamPool::new(&self_cfg, &[]).unwrap());

    // 2. Mutually cyclic shard pools: shard_a -> ["shard_b"], shard_b -> ["shard_a"]
    let cfg_a = SpectraUpstreamConfig {
        name: "shard_a".to_string(),
        description: None,
        addr: String::new(),
        addrs: vec![],
        algorithm: LoadBalancingAlgorithm::ShardedConsistent,
        hash_key: Some(HashKeySource::Header("x-tenant-id".to_string())),
        replica_spread: None,
        shards: vec!["shard_b".to_string()],
        access: None,
    };
    let cfg_b = SpectraUpstreamConfig {
        name: "shard_b".to_string(),
        description: None,
        addr: String::new(),
        addrs: vec![],
        algorithm: LoadBalancingAlgorithm::ShardedConsistent,
        hash_key: Some(HashKeySource::Header("x-tenant-id".to_string())),
        replica_spread: None,
        shards: vec!["shard_a".to_string()],
        access: None,
    };
    let pool_a = Arc::new(UpstreamPool::new(&cfg_a, &[]).unwrap());
    let pool_b = Arc::new(UpstreamPool::new(&cfg_b, &[]).unwrap());

    let mut registry = HashMap::new();
    registry.insert("shard_self".to_string(), self_pool.clone());
    registry.insert("shard_a".to_string(), pool_a.clone());
    registry.insert("shard_b".to_string(), pool_b);

    // Both must safely terminate and return None instead of overflowing the stack
    assert_eq!(self_pool.select(Some(b"tenant-1"), Some(&registry)), None);
    assert_eq!(pool_a.select(Some(b"tenant-1"), Some(&registry)), None);
}

#[test]
fn test_top_k_distinct_backends_and_long_jwt_keys() {
    let addrs: Vec<SocketAddr> = (4101..=4108)
        .map(|port| format!("127.0.0.1:{}", port).parse().unwrap())
        .collect();

    let cfg = SpectraUpstreamConfig {
        name: "jwt_spread_pool".to_string(),
        description: None,
        addr: String::new(),
        addrs: addrs.iter().map(|a| a.to_string()).collect(),
        algorithm: LoadBalancingAlgorithm::Consistent,
        hash_key: Some(HashKeySource::Header("authorization".to_string())),
        replica_spread: Some(3),
        shards: vec![],
        access: None,
    };

    let pool = UpstreamPool::new(&cfg, &addrs).unwrap();

    // Test 20 different 512-byte keys that share the exact same 400-byte prefix (simulating long JWTs)
    let shared_prefix = "Bearer eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.".repeat(10); // 440 bytes
    let mut all_primary_nodes = std::collections::HashSet::new();

    for user_idx in 0..20 {
        let long_jwt = format!("{}signature_suffix_user_{:04}", shared_prefix, user_idx);
        let mut user_nodes = std::collections::HashSet::new();
        for _ in 0..12 {
            let selected = pool.select(Some(long_jwt.as_bytes()), None).unwrap();
            user_nodes.insert(selected);
            all_primary_nodes.insert(selected);
        }
        // Every single user with replica_spread = 3 MUST hit strictly 3 distinct physical backends!
        assert_eq!(
            user_nodes.len(),
            3,
            "User {} with replica_spread=3 must route across strictly 3 distinct backends",
            user_idx
        );
    }

    // Across 20 distinct long-JWT users, more than 3 total backends must be utilized
    // (proving long keys were not truncated to the shared 440-byte prefix)
    assert!(
        all_primary_nodes.len() > 3,
        "Long keys sharing a 440-byte prefix must not collide due to truncation"
    );
}

#[test]
fn test_consistent_pool_unkeyed_traffic_round_robin_fallback() {
    let a1: SocketAddr = "127.0.0.1:4201".parse().unwrap();
    let a2: SocketAddr = "127.0.0.1:4202".parse().unwrap();
    let a3: SocketAddr = "127.0.0.1:4203".parse().unwrap();

    let cfg = SpectraUpstreamConfig {
        name: "consistent_unkeyed".to_string(),
        description: None,
        addr: String::new(),
        addrs: vec![a1.to_string(), a2.to_string(), a3.to_string()],
        algorithm: LoadBalancingAlgorithm::Consistent,
        hash_key: Some(HashKeySource::Header("x-tenant-id".to_string())),
        replica_spread: None,
        shards: vec![],
        access: None,
    };

    let pool = UpstreamPool::new(&cfg, &[a1, a2, a3]).unwrap();

    // Unkeyed requests (hash_key = None) must distribute evenly across all 3 backends
    let mut counts = HashMap::new();
    for _ in 0..30 {
        let selected = pool.select(None, None).unwrap();
        *counts.entry(selected).or_insert(0) += 1;
    }
    assert_eq!(counts.len(), 3, "Unkeyed traffic in Consistent pool must distribute across all 3 backends");
    assert_eq!(*counts.get(&a1).unwrap(), 10);
    assert_eq!(*counts.get(&a2).unwrap(), 10);
    assert_eq!(*counts.get(&a3).unwrap(), 10);
}

#[test]
fn test_dns_rescan_preserves_multi_address_pool_backends() {
    let toml_str = r#"
bind_addr = "0.0.0.0:8000"

[upstream]
name = "default"
addrs = ["127.0.0.1:4001", "127.0.0.1:4002", "127.0.0.1:4003"]
algorithm = "round_robin"

[dns]
enabled = true
interval_secs = 10

[dispatch]
method = "nats"
addr = "127.0.0.1:4222"
name = "default"
"#;

    let cfg = SpectraConfig::from_toml_str(toml_str).unwrap();
    let state = spectragql::gateway::DynamicGatewayState::new_from_config(&cfg, toml_str.to_string(), 1).unwrap();
    let dynamic_state = Arc::new(arc_swap::ArcSwap::from_pointee(state));

    // Before rescan: 3 backends in default pool
    assert_eq!(
        dynamic_state.load().upstream_pools.get("default").unwrap().backends().len(),
        3
    );

    // Run DNS rescan
    let rescan = spectragql::gateway::DynamicGatewayState::rescan_dns(&dynamic_state).unwrap();
    assert_eq!(rescan.status, "success");

    // After rescan: all 3 backends and targets must still be preserved!
    let pool_after = dynamic_state.load().upstream_pools.get("default").unwrap().clone();
    assert_eq!(
        pool_after.backends().len(),
        3,
        "DNS rescan must preserve all 3 configured backends in multi-address pool"
    );
    assert_eq!(pool_after.targets().len(), 3);
}

#[test]
fn test_random_load_balancing_distribution() {
    let a1: SocketAddr = "127.0.0.1:4301".parse().unwrap();
    let a2: SocketAddr = "127.0.0.1:4302".parse().unwrap();
    let a3: SocketAddr = "127.0.0.1:4303".parse().unwrap();

    let cfg = SpectraUpstreamConfig {
        name: "random_pool".to_string(),
        description: None,
        addr: String::new(),
        addrs: vec![a1.to_string(), a2.to_string(), a3.to_string()],
        algorithm: LoadBalancingAlgorithm::Random,
        hash_key: None,
        replica_spread: None,
        shards: vec![],
        access: None,
    };

    let pool = UpstreamPool::new(&cfg, &[a1, a2, a3]).unwrap();
    assert_eq!(pool.backends().len(), 3);

    let mut chosen = std::collections::HashSet::new();
    for _ in 0..100 {
        let addr = pool.select(None, None).unwrap();
        chosen.insert(addr);
    }
    assert_eq!(chosen.len(), 3, "Random load balancer should hit all 3 backends over 100 selections");
}
