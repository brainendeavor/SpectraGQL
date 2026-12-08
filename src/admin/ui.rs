//! Quarantined embedded Admin UI assets & handlers (disposable leaf for Unified Console migration).
//!
//! All control-plane capabilities live under `/admin/api/v1/*`.
//! This module only serves the standalone HTML/JS/CSS dashboard and can be deleted or disabled
//! via `admin.enable_ui = false` once the external Unified Admin UI takes over.

use pingora::http::ResponseHeader;
use pingora::proxy::Session;
use super::AdminEngine;

pub const ADMIN_HTML: &str = concat!(
    "<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n",
    "  <meta charset=\"UTF-8\">\n  <meta name=\"viewport\" content=\"width=device-width, initial-scale=1.0\">\n",
    "  <title>SpectraGQL Admin Console</title>\n",
    "  <link rel=\"icon\" type=\"image/svg+xml\" href=\"/favicon.svg\">\n",
    "  <link rel=\"alternate icon\" href=\"/favicon.ico\">\n",
    "  <style>\n",
    include_str!("assets/admin.css"),
    "\n  </style>\n</head>\n<body>\n",
    include_str!("assets/admin.html"),
    "\n  <script>\n",
    include_str!("assets/js/core.js"),
    "\n",
    include_str!("assets/js/matrix.js"),
    "\n",
    include_str!("assets/js/tokens.js"),
    "\n",
    include_str!("assets/js/scheduler.js"),
    "\n",
    include_str!("assets/js/traffic.js"),
    "\n",
    include_str!("assets/js/config.js"),
    "\n",
    include_str!("assets/js/asyncapi.js"),
    "\n",
    "\n    // Initial load and periodic polling\n",
    "    updateAuthUIState();\n",
    "    refreshAll();\n",
    "    let pollingIntervalId = setInterval(refreshAll, 2000);\n",
    "  </script>\n</body>\n</html>\n"
);
pub const FAVICON_SVG: &str = include_str!("assets/favicon.svg");
pub const ASYNCAPI_HTML: &str = include_str!("assets/asyncapi.html");
pub const SECURITY_HTML: &str = concat!(
    include_str!("assets/security.html"),
    "\n  <script>\n",
    include_str!("assets/js/security.js"),
    "\n  </script>\n</body>\n</html>\n"
);

impl AdminEngine {
    pub(crate) async fn handle_favicon(&self, session: &mut Session) -> pingora::Result<bool> {
        let svg = FAVICON_SVG;
        let mut header = ResponseHeader::build(200, None)?;
        let _ = header.insert_header("content-type", "image/svg+xml");
        let _ = header.insert_header("content-length", svg.len().to_string());
        let _ = header.insert_header("cache-control", "public, max-age=86400, immutable");
        if let Err(e) = session.write_response_header(Box::new(header), false).await {
            log::debug!("Client disconnected before favicon header write: {}", e);
            return Ok(true);
        }
        if let Err(e) = session
            .write_response_body(Some(bytes::Bytes::from_static(svg.as_bytes())), true)
            .await
        {
            log::debug!("Client disconnected before favicon body write: {}", e);
            return Ok(true);
        }
        Ok(true)
    }

    pub(crate) async fn handle_dashboard(&self, session: &mut Session) -> pingora::Result<bool> {
        if self.config.enable_ui {
            let mut header = ResponseHeader::build(200, None)?;
            let _ = header.insert_header("content-type", "text/html; charset=utf-8");
            let _ = header.insert_header("content-length", ADMIN_HTML.len().to_string());
            if let Err(e) = session.write_response_header(Box::new(header), false).await {
                log::debug!("Client disconnected before dashboard header write: {}", e);
                return Ok(true);
            }
            if let Err(e) = session
                .write_response_body(Some(bytes::Bytes::from(ADMIN_HTML)), true)
                .await
            {
                log::debug!("Client disconnected before dashboard body write: {}", e);
                return Ok(true);
            }
            Ok(true)
        } else {
            let body = serde_json::json!({
                "error": "Not Found",
                "message": "Admin UI is disabled in spectra.toml (enable_ui = false)"
            });
            self.respond_json(session, 404, &body).await
        }
    }

    pub(crate) async fn handle_asyncapi_ui(&self, session: &mut Session) -> pingora::Result<bool> {
        if self.config.enable_ui {
            let mut header = ResponseHeader::build(200, None)?;
            let _ = header.insert_header("content-type", "text/html; charset=utf-8");
            let _ = header.insert_header("content-length", ASYNCAPI_HTML.len().to_string());
            if let Err(e) = session.write_response_header(Box::new(header), false).await {
                log::debug!("Client disconnected before asyncapi UI header write: {}", e);
                return Ok(true);
            }
            if let Err(e) = session
                .write_response_body(Some(bytes::Bytes::from_static(ASYNCAPI_HTML.as_bytes())), true)
                .await
            {
                log::debug!("Client disconnected before asyncapi UI body write: {}", e);
                return Ok(true);
            }
            Ok(true)
        } else {
            let body = serde_json::json!({
                "error": "Not Found",
                "message": "Admin UI is disabled in spectra.toml (enable_ui = false)"
            });
            self.respond_json(session, 404, &body).await
        }
    }

    pub(crate) async fn handle_security_ui(&self, session: &mut Session) -> pingora::Result<bool> {
        let body_bytes = SECURITY_HTML.as_bytes();
        let mut header = ResponseHeader::build(200, None)?;
        let _ = header.insert_header("content-type", "text/html; charset=utf-8");
        let _ = header.insert_header("content-length", body_bytes.len().to_string());
        let _ = header.insert_header("cache-control", "no-cache");
        if let Err(e) = session.write_response_header(Box::new(header), false).await {
            log::debug!("Client disconnected before security UI header write: {}", e);
            return Ok(true);
        }
        if let Err(e) = session
            .write_response_body(Some(bytes::Bytes::from_static(body_bytes)), true)
            .await
        {
            log::debug!("Client disconnected before security UI body write: {}", e);
        }
        Ok(true)
    }
}
