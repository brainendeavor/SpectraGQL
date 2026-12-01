use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use ring::hmac;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct ProcessGuard(Child);

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct TempFileGuard(PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Echo mock upstream that counts hits and returns received HTTP headers as JSON.
struct EchoUpstream {
    addr: SocketAddr,
    request_count: Arc<AtomicUsize>,
}

impl EchoUpstream {
    async fn start(name: &'static str) -> Self {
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
                    let mut full_bytes = Vec::new();
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = socket.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        full_bytes.extend_from_slice(&buf[..n]);
                        let s = String::from_utf8_lossy(&full_bytes);
                        if let Some(header_end) = s.find("\r\n\r\n") {
                            let mut cl = 0;
                            for line in s[..header_end].lines() {
                                if line.to_ascii_lowercase().starts_with("content-length:") {
                                    if let Some(val) = line.split(':').nth(1) {
                                        cl = val.trim().parse::<usize>().unwrap_or(0);
                                    }
                                }
                            }
                            if full_bytes.len() >= header_end + 4 + cl {
                                break;
                            }
                        }
                    }

                    count.fetch_add(1, Ordering::SeqCst);

                    let req_str = String::from_utf8_lossy(&full_bytes);
                    let mut headers = HashMap::new();
                    if let Some(header_end) = req_str.find("\r\n\r\n") {
                        for line in req_str[..header_end].lines().skip(1) {
                            if let Some((k, v)) = line.split_once(':') {
                                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                            }
                        }
                    }

                    let body = serde_json::json!({
                        "upstream": name,
                        "headers": headers,
                    })
                    .to_string();

                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.flush().await;
                });
            }
        });

        Self {
            addr,
            request_count,
        }
    }
}

async fn get_free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    port
}

fn make_hs256_jwt(secret: &[u8], sub: &str, roles: &[&str]) -> String {
    let header_b64 = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9";
    let payload = serde_json::json!({
        "sub": sub,
        "roles": roles,
        "exp": 2500000000i64
    });
    let payload_b64 = URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
    let signing_input = format!("{}.{}", header_b64, payload_b64);
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let tag = hmac::sign(&key, signing_input.as_bytes());
    let sig_b64 = URL_SAFE_NO_PAD.encode(tag.as_ref());
    format!("{}.{}", signing_input, sig_b64)
}

#[tokio::test]
async fn test_e2e_zero_trust_gateway_and_security_workbench() {
    let billing_upstream = EchoUpstream::start("billing").await;
    let vault_upstream = EchoUpstream::start("vault").await;
    let gateway_port = get_free_port().await;
    let unreachable_nats_port = get_free_port().await;

    let hmac_secret = "e2e_hmac_secret_never_leak_987654";
    let admin_token = "e2e_admin_token_secret_123456";

    let config_path = std::env::temp_dir().join(format!(
        "spectragql-e2e-zt-{}.toml",
        uuid::Uuid::now_v7().simple()
    ));
    let _file_guard = TempFileGuard(config_path.clone());

    let base_toml = format!(
        r#"# User comment preserved across token persistence
bind_addr = "127.0.0.1:{gateway_port}"

[upstream]
addr = "127.0.0.1:{billing_port}"
name = "default"

[upstreams.billing]
addr = "127.0.0.1:{billing_port}"
name = "billing"

[upstreams.billing.access]
policy = "deny_unlisted"
require_auth = true
allowed_roles = ["finance_admin", "service_account"]
allowed_cidrs = ["10.0.0.0/8", "127.0.0.1"]

[upstreams.vault]
addr = "127.0.0.1:{vault_port}"
name = "vault"

[upstreams.vault.access]
policy = "deny_unlisted"
require_auth = true
allowed_roles = ["vault_admin"]

[[apps]]
id = "acme"
name = "Acme Billing"
domains = ["billing.acme.local"]
path_prefixes = ["/api/billing"]
upstream = "billing"

[[apps]]
id = "vault_app"
name = "Internal Vault"
domains = ["vault.acme.local"]
path_prefixes = ["/api/vault"]
upstream = "vault"

[dispatch]
method = "nats"
addr = "127.0.0.1:{unreachable_nats_port}"

[admin]
enabled = true
allowed_ips = ["127.0.0.1", "::1"]

[gql]
paths = "/graphql,/gql"
ops_to_dispatch = "query, mutation, subscription"
interceptors = ["rbac_guard"]

[rest]
paths = "/api,/api/{{*path}}"

[interceptors.rbac_guard]
stage = "request"
type = "rbac"
secret = "{hmac_secret}"
mutations_default = "deny_unlisted"
queries_default = "allow_authenticated"
unauthenticated_ops = ["publicHealth"]

[interceptors.rbac_guard.roles]
finance_admin = ["*"]
viewer = ["getInvoices"]

[config_store]
backend = "file"
file_path = "{config_path}"
"#,
        gateway_port = gateway_port,
        billing_port = billing_upstream.addr.port(),
        vault_port = vault_upstream.addr.port(),
        unreachable_nats_port = unreachable_nats_port,
        hmac_secret = hmac_secret,
        config_path = config_path.display(),
    );

    std::fs::write(&config_path, &base_toml).expect("Failed to write temp config file");

    let bin_path = env!("CARGO_BIN_EXE_spectragql");
    let child = Command::new(bin_path)
        .env("SPECTRA_CONFIG_CONTENT", &base_toml)
        .env("SPECTRA_CONFIG_STORE_BACKEND", "file")
        .env("SPECTRA_CONFIG_FILE", &config_path)
        .env("SPECTRA_ADMIN_TOKEN", admin_token)
        .spawn()
        .expect("Failed to spawn spectragql binary");
    let _proc_guard = ProcessGuard(child);

    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();

    let base_url = format!("http://127.0.0.1:{}", gateway_port);

    // Wait for gateway readiness
    let mut ready = false;
    for _ in 0..80 {
        if let Ok(resp) = client.get(format!("{}/healthz", base_url)).send().await {
            if resp.status().is_success() {
                ready = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ready, "SpectraGQL gateway did not become ready in time");

    // -------------------------------------------------------------------------
    // E2E-1: Unauthenticated REST GET must be rejected at edge (0 upstream hits)
    // -------------------------------------------------------------------------
    let res = client
        .get(format!("{}/api/billing/invoices", base_url))
        .header("x-forwarded-for", "10.5.0.2")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status().as_u16(), 401, "Unauthenticated REST GET must return 401");
    assert_eq!(
        billing_upstream.request_count.load(Ordering::SeqCst),
        0,
        "Billing upstream must receive 0 requests when rejected at edge"
    );

    // -------------------------------------------------------------------------
    // E2E-2 & E2E-3: CIDR denial, Role denial, and Spoofed Header Stripping
    // -------------------------------------------------------------------------
    let admin_jwt = make_hs256_jwt(hmac_secret.as_bytes(), "usr_42", &["finance_admin"]);
    let viewer_jwt = make_hs256_jwt(hmac_secret.as_bytes(), "usr_99", &["viewer"]);

    // 2a. External IP blocked by [upstreams.billing.access] CIDR check (403)
    let res_cidr = client
        .get(format!("{}/api/billing/invoices", base_url))
        .header("x-forwarded-for", "203.0.113.9")
        .header("authorization", format!("Bearer {}", admin_jwt))
        .send()
        .await
        .unwrap();
    assert_eq!(res_cidr.status().as_u16(), 403);
    let body_cidr = res_cidr.text().await.unwrap();
    assert!(body_cidr.contains("UPSTREAM_CIDR_DENIED"));
    assert_eq!(billing_upstream.request_count.load(Ordering::SeqCst), 0);

    // 2b. Internal IP with viewer role blocked by upstream allowed_roles (403)
    let res_role = client
        .get(format!("{}/api/billing/invoices", base_url))
        .header("x-forwarded-for", "10.5.0.2")
        .header("authorization", format!("Bearer {}", viewer_jwt))
        .send()
        .await
        .unwrap();
    assert_eq!(res_role.status().as_u16(), 403);
    let body_role = res_role.text().await.unwrap();
    assert!(body_role.contains("UPSTREAM_ROLE_DENIED"));
    assert_eq!(billing_upstream.request_count.load(Ordering::SeqCst), 0);

    // 2c. Internal IP + finance_admin JWT + forged x-user-id -> 200 with verified identity header
    let res_ok = client
        .get(format!("{}/api/billing/invoices", base_url))
        .header("x-forwarded-for", "10.5.0.2")
        .header("authorization", format!("Bearer {}", admin_jwt))
        .header("x-user-id", "forged_superadmin")
        .send()
        .await
        .unwrap();
    assert_eq!(res_ok.status().as_u16(), 200);
    let echo: serde_json::Value = serde_json::from_str(&res_ok.text().await.unwrap()).unwrap();
    assert_eq!(echo["upstream"], "billing");
    assert_eq!(echo["headers"]["x-user-id"], "usr_42");
    assert_eq!(echo["headers"]["x-user-roles"], "finance_admin");
    assert_eq!(billing_upstream.request_count.load(Ordering::SeqCst), 1);

    // -------------------------------------------------------------------------
    // E2E-4 & E2E-5: 3D Service Token Creation, Persistence, Upstream Isolation & Revocation
    // -------------------------------------------------------------------------
    let create_res = client
        .post(format!("{}/admin/api/v1/tokens", base_url))
        .header("authorization", format!("Bearer {}", admin_token))
        .header("content-type", "application/json")
        .body(
            serde_json::json!({
                "name": "billing-e2e-bot",
                "app_id": "acme",
                "allowed_upstreams": ["billing"],
                "allowed_operations": ["*"]
            })
            .to_string(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(create_res.status().as_u16(), 201);
    let created: serde_json::Value =
        serde_json::from_str(&create_res.text().await.unwrap()).unwrap();
    assert_eq!(created["persisted"], true);
    let token_id = created["token"]["id"].as_str().unwrap().to_string();
    let token_secret = created["secret"].as_str().unwrap().to_string();

    // Verify FileConfigStore persisted token while preserving comments
    let persisted_toml = std::fs::read_to_string(&config_path).unwrap();
    assert!(persisted_toml.contains("# User comment preserved across token persistence"));
    assert!(persisted_toml.contains("billing-e2e-bot"));
    assert!(persisted_toml.contains("allowed_upstreams = [\"billing\"]"));

    // Allowed upstream ("billing") + matching app ("acme") -> 200
    let res_tok_ok = client
        .get(format!("{}/api/billing/status", base_url))
        .header("x-forwarded-for", "10.5.0.2")
        .header("authorization", format!("Bearer {}", token_secret))
        .send()
        .await
        .unwrap();
    assert_eq!(res_tok_ok.status().as_u16(), 200);
    let tok_echo: serde_json::Value =
        serde_json::from_str(&res_tok_ok.text().await.unwrap()).unwrap();
    assert_eq!(tok_echo["headers"]["x-user-id"], "service:billing-e2e-bot");

    // Disallowed upstream ("vault") with same token -> 401, vault hit counter == 0
    let res_tok_vault = client
        .get(format!("{}/api/vault/secrets", base_url))
        .header("x-forwarded-for", "10.5.0.2")
        .header("authorization", format!("Bearer {}", token_secret))
        .send()
        .await
        .unwrap();
    assert_eq!(res_tok_vault.status().as_u16(), 401);
    assert_eq!(vault_upstream.request_count.load(Ordering::SeqCst), 0);

    // Instant revocation persists to disk and takes effect immediately
    let revoke_res = client
        .post(format!("{}/admin/api/v1/tokens/{}/revoke", base_url, token_id))
        .header("authorization", format!("Bearer {}", admin_token))
        .send()
        .await
        .unwrap();
    assert_eq!(revoke_res.status().as_u16(), 200);
    let revoked_json: serde_json::Value =
        serde_json::from_str(&revoke_res.text().await.unwrap()).unwrap();
    assert_eq!(revoked_json["persisted"], true);
    let persisted_after_revoke = std::fs::read_to_string(&config_path).unwrap();
    assert!(persisted_after_revoke.contains("revoked = true"));

    let res_after_revoke = client
        .get(format!("{}/api/billing/status", base_url))
        .header("x-forwarded-for", "10.5.0.2")
        .header("authorization", format!("Bearer {}", token_secret))
        .send()
        .await
        .unwrap();
    assert_eq!(res_after_revoke.status().as_u16(), 401);

    // -------------------------------------------------------------------------
    // E2E-6: Config Hot-Reload Synchronizes Shared ServiceTokenRegistry
    // -------------------------------------------------------------------------
    let create_res2 = client
        .post(format!("{}/admin/api/v1/tokens", base_url))
        .header("authorization", format!("Bearer {}", admin_token))
        .header("content-type", "application/json")
        .body(
            serde_json::json!({
                "name": "hot-reload-bot",
                "app_id": "acme",
                "allowed_upstreams": ["billing"],
                "allowed_operations": ["*"]
            })
            .to_string(),
        )
        .send()
        .await
        .unwrap();
    let created2: serde_json::Value =
        serde_json::from_str(&create_res2.text().await.unwrap()).unwrap();
    let secret2 = created2["secret"].as_str().unwrap().to_string();

    // Verify token works before hot-reload
    let res_pre_reload = client
        .get(format!("{}/api/billing/status", base_url))
        .header("x-forwarded-for", "10.5.0.2")
        .header("authorization", format!("Bearer {}", secret2))
        .send()
        .await
        .unwrap();
    assert_eq!(res_pre_reload.status().as_u16(), 200);

    // Hot-reload original base_toml (no service_tokens) -> secret2 must immediately stop working
    let reload_res = client
        .post(format!("{}/admin/api/v1/config", base_url))
        .header("authorization", format!("Bearer {}", admin_token))
        .header("content-type", "application/json")
        .body(
            serde_json::json!({
                "content": base_toml,
                "reload": true
            })
            .to_string(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(reload_res.status().as_u16(), 200);

    let res_post_reload = client
        .get(format!("{}/api/billing/status", base_url))
        .header("x-forwarded-for", "10.5.0.2")
        .header("authorization", format!("Bearer {}", secret2))
        .send()
        .await
        .unwrap();
    assert_eq!(res_post_reload.status().as_u16(), 401);

    // -------------------------------------------------------------------------
    // E2E-7: /admin/security Workbench & /admin/api/v1/security Non-Secret Check
    // -------------------------------------------------------------------------
    let ui_res = client
        .get(format!("{}/admin/security", base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(ui_res.status().as_u16(), 200);
    let ui_html = ui_res.text().await.unwrap();
    assert!(ui_html.contains("id=\"panel-tokens\""));
    assert!(ui_html.contains("id=\"panel-rbac\""));
    assert!(ui_html.contains("id=\"panel-upstreams\""));
    assert!(ui_html.contains("id=\"panel-identity\""));

    let sec_res = client
        .get(format!("{}/admin/api/v1/security", base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(sec_res.status().as_u16(), 200);
    let sec_text = sec_res.text().await.unwrap();
    assert!(!sec_text.contains(hmac_secret), "HMAC secret must never appear in /admin/api/v1/security");
    assert!(!sec_text.contains(admin_token), "Admin token must never appear in /admin/api/v1/security");
    let sec_json: serde_json::Value = serde_json::from_str(&sec_text).unwrap();
    assert_eq!(sec_json["config_store_backend"], "file");
    assert_eq!(sec_json["admin_auth_required"], true);
}
