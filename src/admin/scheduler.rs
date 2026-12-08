use std::collections::HashMap;
use anyhow::{anyhow, Context, Result};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::admin::api::{AdminScheduleCreateRequest, AdminScheduleRunResponse, AdminScheduleSummary};
use crate::core::config::SpectraSchedulerConfig;

/// Low-overhead HTTP client for Dkron and companion scheduler appliances.
/// Validates Dkron job names (`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`) to prevent URL path injection.
fn validate_scheduler_job_name(job_name: &str) -> Result<()> {
    let valid = !job_name.is_empty()
        && job_name.len() <= 128
        && job_name
            .chars()
            .next()
            .map(|c| c.is_ascii_alphanumeric())
            .unwrap_or(false)
        && job_name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if !valid {
        return Err(anyhow!(
            "Invalid scheduler job name '{}': must match ^[a-zA-Z0-9][a-zA-Z0-9._-]{{0,127}}$",
            job_name
        ));
    }
    Ok(())
}

#[derive(Clone)]
pub struct SchedulerClient {
    pub config: SpectraSchedulerConfig,
    client: Client,
    base_url: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct DkronJobPayload {
    pub name: String,
    pub schedule: String,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    pub executor: String,
    pub executor_config: HashMap<String, String>,
    #[serde(default)]
    pub disabled: bool,
}

fn default_timezone() -> String {
    "UTC".to_string()
}

impl SchedulerClient {
    pub fn new(config: SpectraSchedulerConfig) -> Self {
        let base_url = config.url.trim_end_matches('/').to_string();
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .unwrap_or_else(|_| Client::new());

        Self {
            config,
            client,
            base_url,
        }
    }

    /// Checks if the Dkron scheduler is reachable and responsive.
    pub async fn is_available(&self) -> bool {
        let url = format!("{}/v1/jobs", self.base_url);
        let mut req = self.client.get(&url);
        if let Some(token) = &self.config.auth_token {
            if !token.is_empty() {
                req = req.header("Authorization", format!("Bearer {}", token));
            }
        }
        match req.timeout(std::time::Duration::from_secs(2)).send().await {
            Ok(resp) => resp.status().is_success(),
            Err(_) => false,
        }
    }

    /// Lists all scheduled jobs registered with Dkron.
    pub async fn list_jobs(&self) -> Result<Vec<AdminScheduleSummary>> {
        let url = format!("{}/v1/jobs", self.base_url);
        let mut req = self.client.get(&url);
        if let Some(token) = &self.config.auth_token {
            if !token.is_empty() {
                req = req.header("Authorization", format!("Bearer {}", token));
            }
        }

        let resp = req.send().await.context("Failed to connect to scheduler API")?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!("Scheduler error (HTTP {}): {}", status, text));
        }

        let body_bytes = resp.bytes().await.context("Failed to read scheduler jobs response")?;
        let raw_jobs: Vec<Value> = serde_json::from_slice(&body_bytes).context("Failed to parse scheduler jobs response")?;
        let summaries = raw_jobs
            .into_iter()
            .filter_map(|val| parse_dkron_job_value(&val))
            .collect();

        Ok(summaries)
    }

    /// Registers or updates a scheduled job with Dkron.
    pub async fn create_or_update_job(
        &self,
        req: &AdminScheduleCreateRequest,
        default_gateway_url: &str,
    ) -> Result<AdminScheduleSummary> {
        let target_url = if let Some(url) = &req.target_url {
            if !url.trim().is_empty() {
                url.trim().to_string()
            } else {
                self.resolve_target_gateway_url(default_gateway_url)
            }
        } else {
            self.resolve_target_gateway_url(default_gateway_url)
        };

        // Format headers into JSON array of "Header-Name: Value" strings as expected by Dkron http executor
        let mut header_strings: Vec<String> = Vec::new();
        header_strings.push("Content-Type: application/json".to_string());

        // Default headers from config
        for (k, v) in &self.config.default_headers {
            header_strings.push(format!("{}: {}", k, v));
        }

        // Custom headers from request
        for (k, v) in &req.headers {
            if k.eq_ignore_ascii_case("content-type") {
                continue;
            }
            header_strings.push(format!("{}: {}", k, v));
        }

        let headers_json = serde_json::to_string(&header_strings).unwrap_or_else(|_| "[]".to_string());

        let mut executor_config = HashMap::new();
        executor_config.insert("method".to_string(), req.method.clone());
        executor_config.insert("url".to_string(), target_url.clone());
        executor_config.insert("headers".to_string(), headers_json);
        executor_config.insert("body".to_string(), req.body.clone().unwrap_or_default());
        executor_config.insert("timeout".to_string(), "30".to_string());

        let payload = DkronJobPayload {
            name: req.name.clone(),
            schedule: req.schedule.clone(),
            timezone: req.timezone.clone(),
            executor: "http".to_string(),
            executor_config,
            disabled: req.disabled,
        };

        let payload_bytes = serde_json::to_vec(&payload).context("Failed to serialize Dkron job payload")?;

        let url = format!("{}/v1/jobs", self.base_url);
        let mut http_req = self
            .client
            .post(&url)
            .header("Content-Type", "application/json")
            .body(payload_bytes);
        if let Some(token) = &self.config.auth_token {
            if !token.is_empty() {
                http_req = http_req.header("Authorization", format!("Bearer {}", token));
            }
        }

        let resp = http_req.send().await.context("Failed to send job to scheduler")?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!("Failed to create job in scheduler (HTTP {}): {}", status, text));
        }

        let body_bytes = resp.bytes().await.context("Failed to read created job response")?;
        let val: Value = serde_json::from_slice(&body_bytes).context("Failed to parse created job response")?;
        parse_dkron_job_value(&val)
            .ok_or_else(|| anyhow!("Scheduler returned invalid job response structure"))
    }

    /// Triggers an immediate ad-hoc execution of a registered job.
    pub async fn run_job(&self, job_name: &str) -> Result<AdminScheduleRunResponse> {
        validate_scheduler_job_name(job_name)?;
        let url = format!("{}/v1/jobs/{}", self.base_url, job_name);
        let mut req = self.client.post(&url);
        if let Some(token) = &self.config.auth_token {
            if !token.is_empty() {
                req = req.header("Authorization", format!("Bearer {}", token));
            }
        }

        let resp = req.send().await.context("Failed to trigger job execution")?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!("Failed to run job (HTTP {}): {}", status, text));
        }

        Ok(AdminScheduleRunResponse {
            success: true,
            job_name: job_name.to_string(),
            message: format!("Job '{}' triggered successfully", job_name),
        })
    }

    /// Deletes a registered job from the scheduler.
    pub async fn delete_job(&self, job_name: &str) -> Result<bool> {
        validate_scheduler_job_name(job_name)?;
        let url = format!("{}/v1/jobs/{}", self.base_url, job_name);
        let mut req = self.client.delete(&url);
        if let Some(token) = &self.config.auth_token {
            if !token.is_empty() {
                req = req.header("Authorization", format!("Bearer {}", token));
            }
        }

        let resp = req.send().await.context("Failed to delete job")?;
        if resp.status().as_u16() == 404 {
            return Ok(false);
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!("Failed to delete job (HTTP {}): {}", status, text));
        }

        Ok(true)
    }

    /// Resolves target gateway URL for the scheduled job.
    pub fn resolve_target_gateway_url(&self, default_gateway_url: &str) -> String {
        if let Some(url) = &self.config.target_gateway_url {
            if !url.trim().is_empty() {
                let trimmed = url.trim().trim_end_matches('/');
                return if trimmed.ends_with("/graphql") || trimmed.ends_with("/gql") {
                    trimmed.to_string()
                } else {
                    format!("{}/graphql", trimmed)
                };
            }
        }

        let base = if default_gateway_url.is_empty() {
            "http://localhost:8000"
        } else {
            default_gateway_url.trim_end_matches('/')
        };

        if base.ends_with("/graphql") || base.ends_with("/gql") {
            base.to_string()
        } else {
            format!("{}/graphql", base)
        }
    }
}

/// Parses a Dkron job JSON object into an AdminScheduleSummary.
fn parse_dkron_job_value(val: &Value) -> Option<AdminScheduleSummary> {
    let name = val.get("name")?.as_str()?.to_string();
    let schedule = val.get("schedule").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let timezone = val.get("timezone").and_then(|v| v.as_str()).unwrap_or("UTC").to_string();
    let disabled = val.get("disabled").and_then(|v| v.as_bool()).unwrap_or(false);

    let executor_cfg = val.get("executor_config");
    let target_url = executor_cfg
        .and_then(|c| c.get("url"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    let method = executor_cfg
        .and_then(|c| c.get("method"))
        .and_then(|v| v.as_str())
        .unwrap_or("POST")
        .to_string();

    let next_run = val
        .get("next")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty() && *s != "0001-01-01T00:00:00Z")
        .map(|s| s.to_string());

    let last_status = val
        .get("status")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());

    let success_count = val
        .get("success_count")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);

    let error_count = val
        .get("error_count")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);

    Some(AdminScheduleSummary {
        name,
        schedule,
        timezone,
        target_url,
        method,
        next_run,
        last_status,
        success_count,
        error_count,
        disabled,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_dkron_job_value() {
        let json_str = r#"{
            "name": "daily-billing",
            "schedule": "0 21 * * *",
            "timezone": "UTC",
            "executor": "http",
            "executor_config": {
                "method": "POST",
                "url": "http://spectragql:8000/graphql",
                "headers": "[\"Content-Type: application/json\", \"Authorization: Bearer st_test\"]",
                "body": "{\"query\":\"mutation { generateBilling }\"}"
            },
            "status": "success",
            "next": "2026-09-23T21:00:00Z",
            "success_count": 42,
            "error_count": 0,
            "disabled": false
        }"#;

        let val: Value = serde_json::from_str(json_str).unwrap();
        let summary = parse_dkron_job_value(&val).expect("Expected successful parse");

        assert_eq!(summary.name, "daily-billing");
        assert_eq!(summary.schedule, "0 21 * * *");
        assert_eq!(summary.timezone, "UTC");
        assert_eq!(summary.target_url, "http://spectragql:8000/graphql");
        assert_eq!(summary.method, "POST");
        assert_eq!(summary.next_run.as_deref(), Some("2026-09-23T21:00:00Z"));
        assert_eq!(summary.last_status.as_deref(), Some("success"));
        assert_eq!(summary.success_count, 42);
        assert_eq!(summary.error_count, 0);
        assert!(!summary.disabled);
    }

    #[test]
    fn test_resolve_target_gateway_url() {
        let mut cfg = SpectraSchedulerConfig::default();
        let client = SchedulerClient::new(cfg.clone());
        assert_eq!(
            client.resolve_target_gateway_url("http://localhost:8000"),
            "http://localhost:8000/graphql"
        );

        cfg.target_gateway_url = Some("http://gateway.railway.internal:8000".to_string());
        let client2 = SchedulerClient::new(cfg);
        assert_eq!(
            client2.resolve_target_gateway_url("http://localhost:8000"),
            "http://gateway.railway.internal:8000/graphql"
        );
    }
}
