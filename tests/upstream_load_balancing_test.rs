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
    };

    let pool = UpstreamPool::new(&cfg, &[s1.addr, s2.addr, s3.addr, s4.addr]).unwrap();

    let hot_tenant = b"hot-tenant-high-throughput";
    let mut chosen_nodes = std::collections::HashSet::new();

    for _ in 0..40 {
        let node = pool.select(Some(hot_tenant), None).unwrap();
        chosen_nodes.insert(node);
    }

    assert!(
        chosen_nodes.len() <= 2,
        "Traffic must be bound to at most 2 nodes (replica_spread = 2)"
    );
    assert!(
        !chosen_nodes.is_empty(),
        "At least one node must have received traffic"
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
    assert_eq!(cfg.upstream.algorithm, LoadBalancingAlgorithm::RoundRobin);
    assert_eq!(cfg.upstream.all_target_addresses().len(), 2);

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

    let client_sock: SocketAddr = "192.168.1.100:54321".parse().unwrap();

    // 1. Header extraction
    let source_header = HashKeySource::Header("x-tenant-id".to_string());
    let key = extract_hash_key(&source_header, &headers, Some(&client_sock), None, None);
    assert_eq!(key.as_deref(), Some(b"tenant-12345" as &[u8]));

    // 2. Client IP extraction
    let source_ip = HashKeySource::ClientIp;
    let key_ip = extract_hash_key(&source_ip, &headers, Some(&client_sock), None, None);
    assert_eq!(key_ip.as_deref(), Some(b"192.168.1.100" as &[u8]));

    // 3. Operation Name extraction
    let source_op = HashKeySource::OperationName;
    let key_op = extract_hash_key(&source_op, &headers, Some(&client_sock), Some("GetCatalog"), None);
    assert_eq!(key_op.as_deref(), Some(b"GetCatalog" as &[u8]));

    // 4. App ID extraction
    let source_app = HashKeySource::AppId;
    let key_app = extract_hash_key(&source_app, &headers, Some(&client_sock), None, Some("app-ecommerce"));
    assert_eq!(key_app.as_deref(), Some(b"app-ecommerce" as &[u8]));
}
