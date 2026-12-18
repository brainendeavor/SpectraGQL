use serde_json::{json, Value};

pub const DOCS_BASE_URL: &str = "https://fullspectra.io/docs/errors";

/// Unique configuration & authentication error codes for SpectraGQL (`GQL-CFG-*`).
pub struct GqlErrorCode {
    pub code: &'static str,
    pub title: &'static str,
    pub default_hint: &'static str,
}

impl GqlErrorCode {
    pub fn docs_url(&self) -> String {
        format!("{DOCS_BASE_URL}#{}", self.code.to_ascii_lowercase())
    }

    pub fn format_log(&self, detail: impl std::fmt::Display) -> String {
        format!(
            "[{}] {}: {} — {} (Docs: {})",
            self.code,
            self.title,
            detail,
            self.default_hint,
            self.docs_url()
        )
    }

    pub fn json_body(
        &self,
        error: &'static str,
        message: impl Into<String>,
        hint: Option<&str>,
    ) -> Value {
        json!({
            "error": error,
            "error_code": self.code,
            "title": self.title,
            "message": message.into(),
            "hint": hint.unwrap_or(self.default_hint),
            "docs_url": self.docs_url(),
        })
    }
}

pub const GQL_CFG_0001: GqlErrorCode = GqlErrorCode {
    code: "GQL-CFG-0001",
    title: "Admin API Token Required or Invalid",
    default_hint: "Provide a valid Authorization: Bearer <SPECTRA_ADMIN_TOKEN> header, or configure SPECTRA_ADMIN_TOKEN on SpectraConsole to match SpectraGQL.",
};

pub const GQL_CFG_0002: GqlErrorCode = GqlErrorCode {
    code: "GQL-CFG-0002",
    title: "Admin API Fail-Closed on Non-Loopback Interface",
    default_hint: "Set SPECTRA_ADMIN_TOKEN in SpectraGQL's environment when binding the admin API to a non-loopback address (0.0.0.0 or private network).",
};

pub const GQL_CFG_0003: GqlErrorCode = GqlErrorCode {
    code: "GQL-CFG-0003",
    title: "Deploy Token Not Configured or Invalid",
    default_hint: "Configure SPECTRA_DEPLOY_TOKEN (or [interceptors.deploy_guard].token) to authorize remote Fluxcell deployments.",
};

pub const GQL_CFG_0004: GqlErrorCode = GqlErrorCode {
    code: "GQL-CFG-0004",
    title: "Gateway Config File Unreadable",
    default_hint: "Verify that the spectra.toml path exists and is readable by the SpectraGQL process.",
};

pub const GQL_CFG_0005: GqlErrorCode = GqlErrorCode {
    code: "GQL-CFG-0005",
    title: "Invalid Gateway TOML Configuration",
    default_hint: "Validate spectra.toml syntax, upstream addresses, and route definitions.",
};

pub const GQL_CFG_0006: GqlErrorCode = GqlErrorCode {
    code: "GQL-CFG-0006",
    title: "Upstream Address or DNS Resolution Error",
    default_hint: "Verify upstream hostnames and ports in spectra.toml (or trigger POST /admin/api/v1/dns/rescan after upstream deploys).",
};

pub const GQL_CFG_0007: GqlErrorCode = GqlErrorCode {
    code: "GQL-CFG-0007",
    title: "Event Sink Configuration Error",
    default_hint: "Verify the configured event sink backend URL, credentials, and stream/topic settings.",
};

pub const GQL_CFG_0008: GqlErrorCode = GqlErrorCode {
    code: "GQL-CFG-0008",
    title: "Invalid SPECTRA_ADMIN_URL Configuration",
    default_hint: "Set SPECTRA_ADMIN_URL to the base origin and port only (e.g. http://spectragql.railway.internal:8000) without a trailing /admin prefix.",
};
