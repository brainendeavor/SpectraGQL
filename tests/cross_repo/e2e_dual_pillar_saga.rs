use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use hyper_util::rt::TokioIo;
use hyper_util::server::conn::auto::Builder as ServerBuilder;
use spectra_flux::http::{handle_request, FluxRouter, RouteDefinition};
use spectra_flux::storage::create_storage;
use spectra_flux::telemetry::TelemetryClient;
use spectra_flux::wasm::WasmHost;
use spectragql::HlcClock;
use spectragql::gateway::generate_command_receipt;
use tokio::net::TcpListener;

async fn start_spectral_flux_server() -> (SocketAddr, Arc<dyn spectra_flux::storage::FluxStorage>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let storage = create_storage("kevy", None).await.unwrap();
    let wasm_host = Arc::new(WasmHost::new(5, Some(storage.clone())).unwrap());

    let mut router = FluxRouter::new();
    let authn_routes = spectra_flux::http::handlers::authn::authn_routes();
    let webhook_routes = vec![
        RouteDefinition::new("GET", "/health", "Health"),
        RouteDefinition::new("GET", "/dlq", "DLQ"),
        RouteDefinition::new("POST", "/test", "Test"),
    ];

    router.register_fluxcell_routes("authn", "/authn", &authn_routes).unwrap();
    router.register_fluxcell_routes("webhook", "/webhooks", &webhook_routes).unwrap();

    let router_arc = Arc::new(std::sync::RwLock::new(router));
    let telemetry_arc = Arc::new(TelemetryClient::new(
        "test-worker-1".to_string(),
        "nats".to_string(),
        Some("spectra".to_string()),
        200,
    ));

    let storage_ret = storage.clone();

    tokio::spawn(async move {
        loop {
            let (stream, _) = match listener.accept().await {
                Ok(res) => res,
                Err(_) => break,
            };

            let io = TokioIo::new(stream);
            let r_clone = router_arc.clone();
            let t_clone = telemetry_arc.clone();
            let d_clone = wasm_host.clone();

            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req| {
                    handle_request(req, r_clone.clone(), t_clone.clone(), d_clone.clone(), None, None)
                });

                let _ = ServerBuilder::new(hyper_util::rt::TokioExecutor::new())
                    .serve_connection(io, service)
                    .await;
            });
        }
    });

    (addr, storage_ret)
}

#[tokio::test]
async fn test_full_cqrs_magic_link_saga() {
    let (flux_addr, storage) = start_spectral_flux_server().await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();

    // 1. Edge Gateway Mode B Termination Simulation
    // Client invokes mutation: requestMagicLink(email: "alice@example.com")
    let (cmd_id, hlc) = HlcClock::global().now_uuidv7();
    let receipt = generate_command_receipt("requestMagicLink", &cmd_id, &hlc, "ACCEPTED");

    assert_eq!(receipt["data"]["requestMagicLink"]["status"], "ACCEPTED");
    assert_eq!(receipt["data"]["requestMagicLink"]["commandId"], cmd_id.to_string());
    assert_eq!(receipt["data"]["requestMagicLink"]["hlc"], hlc.to_compact_string());

    // 2. Broker Event Ingestion in SpectraFlux (`authn` OTP store)
    let email = "alice@example.com";
    let issued = spectra_flux::auth_core::otp::issue_otp(
        storage.as_ref(),
        "default",
        None,
        email,
        spectra_flux::auth_core::otp::OtpPurpose::MagicLogin,
        None,
        900,
    )
    .await
    .unwrap();
    assert!(!issued.token.is_empty());
    assert_eq!(issued.code.len(), 6);

    // 3. Single-use atomic redemption (GETDEL) via `auth_core::otp`
    let redeemed = spectra_flux::auth_core::otp::redeem_otp_token(
        storage.as_ref(),
        "default",
        spectra_flux::auth_core::otp::OtpPurpose::MagicLogin,
        &issued.token,
    )
    .await
    .unwrap()
    .expect("First redemption attempt must succeed");
    assert_eq!(redeemed.email, email);

    // 4. Verify OIDC Discovery & Status endpoints on `/authn`
    let oidc_url = format!("http://{}/authn/.well-known/openid-configuration", flux_addr);
    let oidc_resp = client.get(&oidc_url).send().await.expect("Failed to call OIDC endpoint");
    assert_eq!(oidc_resp.status(), 200);
    let oidc_body: serde_json::Value = oidc_resp.json().await.unwrap();
    assert!(oidc_body["jwks_uri"].as_str().unwrap_or("").ends_with("/authn/.well-known/jwks.json"));

    let status_url = format!("http://{}/authn/status", flux_addr);
    let status_resp = client.get(&status_url).send().await.expect("Failed to call authn status");
    assert_eq!(status_resp.status(), 200);
    let status_body: serde_json::Value = status_resp.json().await.unwrap();
    assert_eq!(status_body["fluxcell"], "authn");

    // 5. Double-spend / Replay Attack Prevention (Atomic GETDEL)
    let replay = spectra_flux::auth_core::otp::redeem_otp_token(
        storage.as_ref(),
        "default",
        spectra_flux::auth_core::otp::OtpPurpose::MagicLogin,
        &issued.token,
    )
    .await
    .unwrap();
    assert!(replay.is_none(), "Second redemption attempt must be rejected");
}

#[tokio::test]
async fn test_full_cqrs_webhook_signature_and_dlq_saga() {
    let (flux_addr, _) = start_spectral_flux_server().await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();

    // 1. Webhook Signature Verification
    let secret = b"super-shared-secret-key-1234";
    let payload = r#"{"event":"order.placed","orderId":"ord-9988","amount":120.50}"#;
    let signature = fluxcell_webhook::compute_hmac_sha256(secret, payload.as_bytes());

    assert!(fluxcell_webhook::verify_signature(secret, payload.as_bytes(), &signature));
    assert!(!fluxcell_webhook::verify_signature(b"wrong-secret", payload.as_bytes(), &signature));

    // 2. Health and DLQ endpoints
    let health_url = format!("http://{}/webhooks/health", flux_addr);
    let health_resp = client.get(&health_url).send().await.expect("Failed to get health");
    assert_eq!(health_resp.status(), 200);

    let dlq_url = format!("http://{}/webhooks/dlq", flux_addr);
    let dlq_resp = client.get(&dlq_url).send().await.expect("Failed to get dlq");
    assert_eq!(dlq_resp.status(), 200);
    let dlq_entries: Vec<serde_json::Value> = dlq_resp.json().await.unwrap();
    assert_eq!(dlq_entries.len(), 0);
}

#[tokio::test]
async fn test_telemetry_worker_registration_and_logs() {
    let (flux_addr, _) = start_spectral_flux_server().await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();

    // Query /admin/logs on Spectral Flux
    let logs_url = format!("http://{}/admin/logs", flux_addr);
    let logs_resp = client.get(&logs_url).send().await.expect("Failed to get admin logs");
    assert_eq!(logs_resp.status(), 200);

    // Query /healthz probe
    let healthz_url = format!("http://{}/healthz", flux_addr);
    let healthz_resp = client.get(&healthz_url).send().await.expect("Failed to get healthz");
    assert_eq!(healthz_resp.status(), 200);
    let healthz_body: serde_json::Value = healthz_resp.json().await.unwrap();
    assert_eq!(healthz_body["status"], "ok");
}
