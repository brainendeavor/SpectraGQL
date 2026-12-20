//! Minimal static favicon and SpectraConsole handoff notice for `/admin`.
//!
//! SpectraGQL's admin plane is served by the unified `SpectraConsole` appliance
//! (either standalone or reverse-proxied on `/admin` via `[admin] console_upstream`).

use pingora::http::ResponseHeader;
use pingora::proxy::Session;

use crate::admin::AdminEngine;

pub const FAVICON_SVG: &str = include_str!("assets/favicon.svg");

impl AdminEngine {
    pub(crate) async fn handle_favicon(&self, session: &mut Session) -> pingora::Result<bool> {
        let svg = FAVICON_SVG;
        let mut header = ResponseHeader::build(200, None)?;
        let _ = header.insert_header("content-type", "image/svg+xml; charset=utf-8");
        let _ = header.insert_header("content-length", svg.len().to_string());
        let _ = header.insert_header("cache-control", "public, max-age=86400");

        if session
            .write_response_header(Box::new(header), false)
            .await
            .is_ok()
        {
            let _ = session
                .write_response_body(Some(bytes::Bytes::from_static(svg.as_bytes())), true)
                .await;
        }
        Ok(true)
    }

    pub(crate) async fn handle_dashboard(&self, session: &mut Session) -> pingora::Result<bool> {
        let body = serde_json::json!({
            "service": "spectragql",
            "version": env!("CARGO_PKG_VERSION"),
            "status": "api_only",
            "message": "SpectraGQL's embedded legacy HTML UI has been retired in favor of SpectraConsole.",
            "hint": "Attach SpectraConsole standalone (SPECTRA_TARGETS=gql=http://<host>:8000) or as a /admin sidecar via SPECTRA_CONSOLE_UPSTREAM=http://127.0.0.1:9090 and SPECTRA_CONSOLE_BASE_PATH=/admin.",
            "api_status": "/admin/api/v1/status"
        });
        self.respond_json(session, 200, &body).await
    }
}
