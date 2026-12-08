use http::HeaderMap;
use serde::Serialize;
use std::sync::Arc;

#[derive(Serialize, Debug, Clone)]
pub struct ResponseBody {
    pub json: Arc<Box<serde_json::value::RawValue>>,
    pub text: Option<String>,
}

impl ResponseBody {
    pub fn new(http_headers: &HeaderMap, raw_body: &str) -> Self {
        let mut text: Option<String> = None;
        // let text = Some(raw_body.to_string());
        let content_type = http_headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let trimmed = raw_body.trim();
        let is_json_candidate = !trimmed.is_empty()
            && (content_type.contains("json")
                || trimmed.starts_with('{')
                || trimmed.starts_with('['));
        // Zero redundant Value deserialization/re-serialization on the hot path (AGENTS.md Invariant 1)
        let raw_value_json = if is_json_candidate {
            match serde_json::value::RawValue::from_string(trimmed.to_string()) {
                Ok(raw) => raw,
                Err(_) => {
                    text = Some(raw_body.to_string());
                    Default::default()
                }
            }
        } else {
            text = Some(raw_body.to_string());
            Default::default()
        };
        ResponseBody {
            json: Arc::new(raw_value_json),
            text,
        }
    }
}
