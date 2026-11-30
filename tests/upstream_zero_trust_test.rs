use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use spectragql::core::{
    HashKeySource, LoadBalancingAlgorithm, SpectraConfig, SpectraUpstreamConfig,
    UpstreamAccessConfig, UpstreamAccessPolicy,
};
use spectragql::gateway::{UpstreamAccessDecision, UpstreamPool};
use spectragql::interceptors::AuthClaims;

#[test]
fn test_upstream_access_toml_parsing_and_invalid_cidr_fails_fast() {
    let valid_toml = r#"
bind_addr = "0.0.0.0:8000"

[upstream]
addr = "127.0.0.1:4000"
name = "default"

[upstreams.billing]
addrs = ["127.0.0.1:5001", "127.0.0.1:5002"]
algorithm = "consistent"
hash_key = "app_id"

[upstreams.billing.access]
policy = "deny_unlisted"
require_auth = true
allowed_roles = ["finance_admin", "service_account"]
allowed_cidrs = ["10.0.0.0/8", "127.0.0.1"]
attestation = true
"#;

    let cfg = SpectraConfig::from_toml_str(valid_toml).expect("Valid Zero-Trust TOML should parse");
    let billing = cfg.upstreams.get("billing").expect("billing upstream present");
    let access = billing.access.as_ref().expect("access block present");
    assert_eq!(access.policy, UpstreamAccessPolicy::DenyUnlisted);
    assert!(access.require_auth);
    assert_eq!(access.allowed_roles, vec!["finance_admin", "service_account"]);
    assert_eq!(access.allowed_cidrs, vec!["10.0.0.0/8", "127.0.0.1"]);
    assert!(access.attestation);

    let addrs: Vec<SocketAddr> = vec![
        "127.0.0.1:5001".parse().unwrap(),
        "127.0.0.1:5002".parse().unwrap(),
    ];
    let pool = UpstreamPool::new(billing, &addrs).expect("UpstreamPool should compile access policy");
    assert!(pool.access.is_some());

    // Invalid CIDR must fail fast at pool construction time
    let mut bad_billing = billing.clone();
    bad_billing.access = Some(UpstreamAccessConfig {
        allowed_cidrs: vec!["10.0.0.0/99".to_string()],
        ..Default::default()
    });
    assert!(
        UpstreamPool::new(&bad_billing, &addrs).is_err(),
        "Invalid CIDR prefix length must fail fast"
    );
}

#[test]
fn test_upstream_zero_trust_cidr_auth_roles_and_deny_all() {
    let addr: SocketAddr = "127.0.0.1:5001".parse().unwrap();

    // 1. Unconfigured pool (zero-cost fast path) allows everything
    let open_cfg = SpectraUpstreamConfig {
        name: "open".to_string(),
        description: None,
        addr: "127.0.0.1:5001".to_string(),
        addrs: vec![],
        algorithm: LoadBalancingAlgorithm::RoundRobin,
        hash_key: None,
        replica_spread: None,
        shards: vec![],
        access: None,
    };
    let open_pool = UpstreamPool::new(&open_cfg, &[addr]).unwrap();
    let public_ip: IpAddr = "203.0.113.42".parse().unwrap();
    assert_eq!(
        open_pool.evaluate_access(&public_ip, None, None, None),
        UpstreamAccessDecision::Allow
    );

    // 2. Protected pool with CIDR + Auth + Roles
    let protected_cfg = SpectraUpstreamConfig {
        name: "billing".to_string(),
        description: None,
        addr: "127.0.0.1:5001".to_string(),
        addrs: vec![],
        algorithm: LoadBalancingAlgorithm::RoundRobin,
        hash_key: None,
        replica_spread: None,
        shards: vec![],
        access: Some(UpstreamAccessConfig {
            policy: UpstreamAccessPolicy::DenyUnlisted,
            require_auth: true,
            allowed_roles: vec!["finance_admin".to_string()],
            allowed_cidrs: vec!["10.0.0.0/8".to_string(), "127.0.0.1".to_string()],
            attestation: false,
        }),
    };
    let pool = UpstreamPool::new(&protected_cfg, &[addr]).unwrap();

    let internal_ip: IpAddr = "10.12.0.5".parse().unwrap();
    let mapped_v6_ip: IpAddr = "::ffff:10.12.0.5".parse().unwrap();
    let admin_claims = AuthClaims::new("usr_1").with_roles(vec!["FINANCE_ADMIN".to_string()]);
    let viewer_claims = AuthClaims::new("usr_2").with_roles(vec!["viewer".to_string()]);

    // External IP denied even with valid admin claims
    assert!(matches!(
        pool.evaluate_access(&public_ip, Some(&admin_claims), None, None),
        UpstreamAccessDecision::Deny {
            status_code: 403,
            code: "UPSTREAM_CIDR_DENIED",
            ..
        }
    ));

    // Internal IP without auth -> 401
    assert!(matches!(
        pool.evaluate_access(&internal_ip, None, None, None),
        UpstreamAccessDecision::Deny {
            status_code: 401,
            code: "UPSTREAM_AUTH_REQUIRED",
            ..
        }
    ));

    // Internal IP with wrong role -> 403
    assert!(matches!(
        pool.evaluate_access(&internal_ip, Some(&viewer_claims), None, None),
        UpstreamAccessDecision::Deny {
            status_code: 403,
            code: "UPSTREAM_ROLE_DENIED",
            ..
        }
    ));

    // Internal IP (and IPv4-mapped IPv6) with matching role -> Allow
    assert_eq!(
        pool.evaluate_access(&internal_ip, Some(&admin_claims), None, None),
        UpstreamAccessDecision::Allow
    );
    assert_eq!(
        pool.evaluate_access(&mapped_v6_ip, Some(&admin_claims), None, None),
        UpstreamAccessDecision::Allow
    );

    // 3. DenyAll locks down the upstream unconditionally
    let mut locked_cfg = protected_cfg.clone();
    locked_cfg.access = Some(UpstreamAccessConfig {
        policy: UpstreamAccessPolicy::DenyAll,
        ..Default::default()
    });
    let locked_pool = UpstreamPool::new(&locked_cfg, &[addr]).unwrap();
    assert!(matches!(
        locked_pool.evaluate_access(&internal_ip, Some(&admin_claims), None, None),
        UpstreamAccessDecision::Deny {
            status_code: 403,
            code: "UPSTREAM_ACCESS_DENIED",
            ..
        }
    ));

    // 4. AuditOnly never blocks, returns Audit
    let mut audit_cfg = protected_cfg;
    audit_cfg.access = Some(UpstreamAccessConfig {
        policy: UpstreamAccessPolicy::AuditOnly,
        require_auth: true,
        allowed_roles: vec!["finance_admin".to_string()],
        allowed_cidrs: vec!["10.0.0.0/8".to_string()],
        attestation: false,
    });
    let audit_pool = UpstreamPool::new(&audit_cfg, &[addr]).unwrap();
    assert!(matches!(
        audit_pool.evaluate_access(&public_ip, None, None, None),
        UpstreamAccessDecision::Audit { .. }
    ));
}

#[test]
fn test_sharded_pool_propagates_child_zero_trust_policy() {
    let a1: SocketAddr = "127.0.0.1:6101".parse().unwrap();
    let b1: SocketAddr = "127.0.0.1:6201".parse().unwrap();

    // Both child shards require finance_admin role
    let shard_access = Some(UpstreamAccessConfig {
        policy: UpstreamAccessPolicy::DenyUnlisted,
        require_auth: true,
        allowed_roles: vec!["shard_admin".to_string()],
        allowed_cidrs: vec![],
        attestation: false,
    });

    let cfg_a = SpectraUpstreamConfig {
        name: "shard_a".to_string(),
        description: None,
        addr: "127.0.0.1:6101".to_string(),
        addrs: vec![],
        algorithm: LoadBalancingAlgorithm::RoundRobin,
        hash_key: None,
        replica_spread: None,
        shards: vec![],
        access: shard_access.clone(),
    };
    let cfg_b = SpectraUpstreamConfig {
        name: "shard_b".to_string(),
        description: None,
        addr: "127.0.0.1:6201".to_string(),
        addrs: vec![],
        algorithm: LoadBalancingAlgorithm::RoundRobin,
        hash_key: None,
        replica_spread: None,
        shards: vec![],
        access: shard_access,
    };

    // Parent sharded pool has no access block itself — must enforce child shard's policy!
    let meta_cfg = SpectraUpstreamConfig {
        name: "sharded_billing".to_string(),
        description: None,
        addr: String::new(),
        addrs: vec![],
        algorithm: LoadBalancingAlgorithm::ShardedConsistent,
        hash_key: Some(HashKeySource::AppId),
        replica_spread: None,
        shards: vec!["shard_a".to_string(), "shard_b".to_string()],
        access: None,
    };

    let mut pools = HashMap::new();
    pools.insert("shard_a".to_string(), Arc::new(UpstreamPool::new(&cfg_a, &[a1]).unwrap()));
    pools.insert("shard_b".to_string(), Arc::new(UpstreamPool::new(&cfg_b, &[b1]).unwrap()));
    let meta_pool = UpstreamPool::new(&meta_cfg, &[]).unwrap();

    let ip: IpAddr = "127.0.0.1".parse().unwrap();

    // Unauthenticated call through sharded parent -> denied by child shard (401)
    assert!(matches!(
        meta_pool.evaluate_access(&ip, None, Some(b"tenant_x"), Some(&pools)),
        UpstreamAccessDecision::Deny {
            status_code: 401,
            code: "UPSTREAM_AUTH_REQUIRED",
            ..
        }
    ));

    // Authenticated with shard_admin role -> Allow
    let claims = AuthClaims::new("svc_1").with_roles(vec!["shard_admin".to_string()]);
    assert_eq!(
        meta_pool.evaluate_access(&ip, Some(&claims), Some(b"tenant_x"), Some(&pools)),
        UpstreamAccessDecision::Allow
    );
}
