use pingora::proxy::Session;
use crate::admin::AdminEngine;

impl AdminEngine {
    pub(crate) async fn handle_scheduler_status(&self, session: &mut Session) -> pingora::Result<bool> {
        let host_header = session
            .req_header()
            .headers
            .get("host")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("localhost:8000");
        let default_target = format!("http://{}/graphql", host_header);

        if let Some(client) = &self.scheduler {
            let available = client.is_available().await;
            let jobs = if available {
                client.list_jobs().await.unwrap_or_default()
            } else {
                vec![]
            };
            let resp = crate::admin::api::AdminSchedulerStatusResponse {
                enabled: client.config.enabled,
                url: client.config.url.clone(),
                available,
                target_gateway_url: client.resolve_target_gateway_url(&format!("http://{}", host_header)),
                total_jobs: jobs.len(),
            };
            self.respond_json(session, 200, &resp).await
        } else {
            let resp = crate::admin::api::AdminSchedulerStatusResponse {
                enabled: false,
                url: String::new(),
                available: false,
                target_gateway_url: default_target,
                total_jobs: 0,
            };
            self.respond_json(session, 200, &resp).await
        }
    }

    pub(crate) async fn handle_schedules_list(&self, session: &mut Session) -> pingora::Result<bool> {
        if let Some(client) = &self.scheduler {
            match client.list_jobs().await {
                Ok(jobs) => self.respond_json(session, 200, &jobs).await,
                Err(e) => {
                    let body = serde_json::json!({
                        "error": "Scheduler Unavailable",
                        "message": format!("Failed to reach scheduler at {}: {}", client.config.url, e)
                    });
                    self.respond_json(session, 502, &body).await
                }
            }
        } else {
            let body = serde_json::json!({
                "error": "Scheduler Disabled",
                "message": "Dkron scheduler integration is not enabled in spectra.toml (set [scheduler] enabled = true or SPECTRA_SCHEDULER_ENABLED=true)"
            });
            self.respond_json(session, 400, &body).await
        }
    }

    pub(crate) async fn handle_schedule_create(&self, session: &mut Session) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let client = match &self.scheduler {
            Some(c) => c,
            None => {
                let body = serde_json::json!({
                    "error": "Scheduler Disabled",
                    "message": "Dkron scheduler integration is not enabled in spectra.toml"
                });
                return self.respond_json(session, 400, &body).await;
            }
        };

        let mut body_bytes = Vec::new();
        while let Some(chunk) = session.read_request_body().await? {
            body_bytes.extend_from_slice(&chunk);
            if body_bytes.len() > 1024 * 1024 {
                break;
            }
        }

        let req: crate::admin::api::AdminScheduleCreateRequest = match serde_json::from_slice(&body_bytes) {
            Ok(r) => r,
            Err(e) => {
                let body = serde_json::json!({
                    "error": "Bad Request",
                    "message": format!("Invalid JSON request: {}", e)
                });
                return self.respond_json(session, 400, &body).await;
            }
        };

        if req.name.trim().is_empty() || req.schedule.trim().is_empty() {
            let body = serde_json::json!({
                "error": "Bad Request",
                "message": "Fields 'name' and 'schedule' are required"
            });
            return self.respond_json(session, 400, &body).await;
        }

        let host_header = session
            .req_header()
            .headers
            .get("host")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("localhost:8000");
        let default_gw = format!("http://{}", host_header);

        match client.create_or_update_job(&req, &default_gw).await {
            Ok(summary) => self.respond_json(session, 201, &summary).await,
            Err(e) => {
                let body = serde_json::json!({
                    "error": "Scheduler Error",
                    "message": format!("Failed to create schedule: {}", e)
                });
                self.respond_json(session, 502, &body).await
            }
        }
    }

    pub(crate) async fn handle_schedule_run(&self, session: &mut Session, job_name: &str) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let client = match &self.scheduler {
            Some(c) => c,
            None => {
                let body = serde_json::json!({
                    "error": "Scheduler Disabled",
                    "message": "Dkron scheduler integration is not enabled"
                });
                return self.respond_json(session, 400, &body).await;
            }
        };

        match client.run_job(job_name).await {
            Ok(resp) => self.respond_json(session, 200, &resp).await,
            Err(e) => {
                let body = serde_json::json!({
                    "error": "Scheduler Error",
                    "message": format!("Failed to trigger job '{}': {}", job_name, e)
                });
                self.respond_json(session, 502, &body).await
            }
        }
    }

    pub(crate) async fn handle_schedule_delete(&self, session: &mut Session, job_name: &str) -> pingora::Result<bool> {
        if !self.is_write_authorized(session) {
            let body = serde_json::json!({
                "error": "Unauthorized",
                "message": "Missing or invalid admin authorization token (set SPECTRA_ADMIN_TOKEN or provide valid Authorization: Bearer <token>)"
            });
            return self.respond_json(session, 401, &body).await;
        }

        let client = match &self.scheduler {
            Some(c) => c,
            None => {
                let body = serde_json::json!({
                    "error": "Scheduler Disabled",
                    "message": "Dkron scheduler integration is not enabled"
                });
                return self.respond_json(session, 400, &body).await;
            }
        };

        match client.delete_job(job_name).await {
            Ok(true) => {
                let body = serde_json::json!({
                    "success": true,
                    "deleted": true,
                    "name": job_name
                });
                self.respond_json(session, 200, &body).await
            }
            Ok(false) => {
                let body = serde_json::json!({
                    "error": "Not Found",
                    "message": format!("Job '{}' not found in scheduler", job_name)
                });
                self.respond_json(session, 404, &body).await
            }
            Err(e) => {
                let body = serde_json::json!({
                    "error": "Scheduler Error",
                    "message": format!("Failed to delete job '{}': {}", job_name, e)
                });
                self.respond_json(session, 502, &body).await
            }
        }
    }

}
