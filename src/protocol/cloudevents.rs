use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};

use crate::protocol::RequestInfo;

pub const CLOUDEVENTS_SPEC_VERSION: &str = "1.0";
pub const DEFAULT_CLOUDEVENTS_SOURCE: &str = "/spectragql";
pub const CLOUDEVENTS_CONTENT_TYPE: &str = "application/cloudevents+json";

/// Standard CloudEvents 1.0 JSON structured envelope with HLC and GraphQL extension attributes.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CloudEvent<T = serde_json::Value> {
    pub specversion: String,
    pub id: String,
    pub source: String,
    pub r#type: String,
    pub time: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub datacontenttype: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hlc: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<T>,
    // Backwards compatibility with consumers expecting requestId at root
    #[serde(rename = "requestId", default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spectrauserid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spectratenantid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spectrauserroles: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spectraapp: Option<String>,
}

impl<T> CloudEvent<T> {
    pub fn new(
        id: impl Into<String>,
        source: impl Into<String>,
        event_type: impl Into<String>,
        time: impl Into<String>,
        hlc: Option<String>,
        operation: Option<String>,
        data: Option<T>,
    ) -> Self {
        let id_str = id.into();
        Self {
            specversion: CLOUDEVENTS_SPEC_VERSION.to_string(),
            id: id_str.clone(),
            source: source.into(),
            r#type: event_type.into(),
            time: time.into(),
            datacontenttype: Some(CLOUDEVENTS_CONTENT_TYPE.to_string()),
            hlc,
            operation,
            data,
            request_id: Some(id_str),
            spectrauserid: None,
            spectratenantid: None,
            spectrauserroles: None,
            spectraapp: None,
        }
    }
}

impl CloudEvent<serde_json::Value> {
    /// Constructs a CloudEvent 1.0 envelope from a sanitized RequestInfo.
    pub fn from_request_info(request_info: &RequestInfo) -> Self {
        let id_str = request_info.request_id.to_string();
        let hlc_str = request_info.hlc.to_compact_string();
        let op_name = request_info
            .gql
            .as_ref()
            .and_then(|g| g.operation_name.as_deref())
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                request_info
                    .gql
                    .as_ref()
                    .and_then(|g| g.root_fields.first().map(|s| s.as_str()))
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or_else(|| {
                request_info
                    .http
                    .uri
                    .path()
                    .trim_start_matches('/')
                    .split('/')
                    .next()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("unknown")
            });

        let event_type = format!("io.spectragql.command.{}", op_name.to_lowercase());
        let time_str = Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true);

        let data = if let Some(gql) = &request_info.gql {
            gql.json_body().clone()
        } else if let Some(raw) = &request_info.raw_request_body {
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(raw) {
                v
            } else {
                serde_json::Value::String(String::from_utf8_lossy(raw).to_string())
            }
        } else {
            serde_json::Value::Null
        };

        let roles_csv = if request_info.verified_roles.is_empty() {
            None
        } else {
            Some(request_info.verified_roles.join(","))
        };

        Self {
            specversion: CLOUDEVENTS_SPEC_VERSION.to_string(),
            id: id_str.clone(),
            source: DEFAULT_CLOUDEVENTS_SOURCE.to_string(),
            r#type: event_type,
            time: time_str,
            datacontenttype: Some(CLOUDEVENTS_CONTENT_TYPE.to_string()),
            hlc: Some(hlc_str),
            operation: Some(op_name.to_string()),
            data: Some(data),
            request_id: Some(id_str),
            spectrauserid: request_info.verified_user_id.clone(),
            spectratenantid: request_info.verified_tenant_id.clone(),
            spectrauserroles: roles_csv,
            spectraapp: request_info.verified_app_id.clone(),
        }
    }

    /// Returns standard CloudEvents binary transport headers as key-value string pairs.
    pub fn binary_headers(&self) -> Vec<(&'static str, String)> {
        let mut headers = vec![
            ("ce-specversion", self.specversion.clone()),
            ("ce-id", self.id.clone()),
            ("ce-source", self.source.clone()),
            ("ce-type", self.r#type.clone()),
            ("ce-time", self.time.clone()),
            ("content-type", CLOUDEVENTS_CONTENT_TYPE.to_string()),
        ];
        if let Some(h) = &self.hlc {
            headers.push(("ce-hlc", h.clone()));
        }
        if let Some(op) = &self.operation {
            headers.push(("ce-operation", op.clone()));
        }
        if let Some(uid) = &self.spectrauserid {
            headers.push(("ce-spectrauserid", uid.clone()));
            headers.push(("x-user-id", uid.clone()));
        }
        if let Some(tid) = &self.spectratenantid {
            headers.push(("ce-spectratenantid", tid.clone()));
            headers.push(("x-tenant-id", tid.clone()));
        }
        if let Some(roles) = &self.spectrauserroles {
            headers.push(("ce-spectrauserroles", roles.clone()));
            headers.push(("x-user-roles", roles.clone()));
        }
        if let Some(app) = &self.spectraapp {
            headers.push(("ce-spectraapp", app.clone()));
            headers.push(("x-spectra-app", app.clone()));
        }
        headers
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::Request;
    use crate::core::clock::HlcClock;
    use crate::protocol::GraphQLRequestInfo;

    #[test]
    fn test_cloudevent_creation_and_headers() {
        let (request_id, hlc) = HlcClock::global().now_uuidv7();
        let req = Request::builder()
            .uri("/graphql")
            .method("POST")
            .body(())
            .unwrap();
        let (parts, _) = req.into_parts();
        let mut info = RequestInfo::new(request_id, hlc, parts);

        let gql_info = GraphQLRequestInfo::new(
            r#"{"query": "mutation recordVote { recordVote }", "operationName": "recordVote", "variables": {"candidateId": "cand-123"}}"#,
        );
        info.gql = Some(gql_info);

        let ce = CloudEvent::from_request_info(&info);
        assert_eq!(ce.specversion, "1.0");
        assert_eq!(ce.id, request_id.to_string());
        assert_eq!(ce.r#type, "io.spectragql.command.recordvote");
        assert_eq!(ce.operation.as_deref(), Some("recordVote"));
        assert_eq!(ce.data.as_ref().unwrap()["variables"]["candidateId"], "cand-123");
        assert_eq!(ce.request_id.as_deref(), Some(request_id.to_string().as_str()));

        let headers = ce.binary_headers();
        assert!(headers.iter().any(|(k, v)| *k == "ce-id" && v == &request_id.to_string()));
        assert!(headers.iter().any(|(k, v)| *k == "ce-type" && v == "io.spectragql.command.recordvote"));
        assert!(headers.iter().any(|(k, v)| *k == "ce-specversion" && v == "1.0"));
        assert!(headers.iter().any(|(k, _)| *k == "ce-hlc"));

        // JSON roundtrip check
        let json_str = serde_json::to_string(&ce).expect("Failed to serialize CloudEvent");
        let parsed: serde_json::Value = serde_json::from_str(&json_str).expect("Failed to parse JSON");
        assert_eq!(parsed["specversion"], "1.0");
        assert_eq!(parsed["id"], request_id.to_string());
        assert_eq!(parsed["requestId"], request_id.to_string());
        assert_eq!(parsed["type"], "io.spectragql.command.recordvote");
        assert_eq!(parsed["data"]["variables"]["candidateId"], "cand-123");
    }

    #[test]
    fn test_cloudevent_empty_operation_and_root_path_fallback() {
        use crate::protocol::{GraphQLDecoder, RequestDecoder};
        let (request_id, hlc) = HlcClock::global().now_uuidv7();

        // 1. Empty operationName ("") decoded via GraphQLDecoder should fall back to root_fields[0] ("submitOrder")
        let req1 = Request::builder().uri("/graphql").method("POST").body(()).unwrap();
        let (parts1, _) = req1.into_parts();
        let decoder = GraphQLDecoder::new("Mutation");
        let info1 = decoder
            .decode_request(
                request_id,
                hlc,
                parts1,
                r#"{"query": "mutation { submitOrder(itemId: 1) { id } }", "operationName": ""}"#,
            )
            .expect("GraphQLDecoder must accept empty operationName string");
        let ce1 = CloudEvent::from_request_info(&info1);
        assert_eq!(ce1.operation.as_deref(), Some("submitOrder"));
        assert_eq!(ce1.r#type, "io.spectragql.command.submitorder");

        // 2. Non-GraphQL request on root path "/" should fall back to "unknown" (never empty string)
        let req2 = Request::builder().uri("/").method("POST").body(()).unwrap();
        let (parts2, _) = req2.into_parts();
        let info2 = RequestInfo::new(request_id, hlc, parts2);
        let ce2 = CloudEvent::from_request_info(&info2);
        assert_eq!(ce2.operation.as_deref(), Some("unknown"));
        assert_eq!(ce2.r#type, "io.spectragql.command.unknown");
    }

    #[test]
    fn test_v11_mode_b_cloudevent_propagates_verified_identity_headers() {
        let (request_id, hlc) = HlcClock::global().now_uuidv7();
        let req = Request::builder().uri("/graphql").method("POST").body(()).unwrap();
        let (parts, _) = req.into_parts();
        let mut info = RequestInfo::new(request_id, hlc, parts);
        info.verified_user_id = Some("usr_verified_42".to_string());
        info.verified_tenant_id = Some("org_acme".to_string());
        info.verified_roles = vec!["editor".to_string(), "member".to_string()];
        info.verified_app_id = Some("example_app".to_string());

        let ce = CloudEvent::from_request_info(&info);
        assert_eq!(ce.spectrauserid.as_deref(), Some("usr_verified_42"));
        assert_eq!(ce.spectratenantid.as_deref(), Some("org_acme"));
        assert_eq!(ce.spectrauserroles.as_deref(), Some("editor,member"));
        assert_eq!(ce.spectraapp.as_deref(), Some("example_app"));

        let hdrs = ce.binary_headers();
        assert!(hdrs.iter().any(|(k, v)| *k == "ce-spectrauserid" && v == "usr_verified_42"));
        assert!(hdrs.iter().any(|(k, v)| *k == "x-user-id" && v == "usr_verified_42"));
        assert!(hdrs.iter().any(|(k, v)| *k == "x-tenant-id" && v == "org_acme"));
        assert!(hdrs.iter().any(|(k, v)| *k == "x-user-roles" && v == "editor,member"));
        assert!(hdrs.iter().any(|(k, v)| *k == "x-spectra-app" && v == "example_app"));
    }
}
