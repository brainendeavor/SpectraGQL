use pingora::proxy::Session;
use crate::admin::AdminEngine;

impl AdminEngine {
    pub(crate) async fn handle_traffic(&self, session: &mut Session) -> pingora::Result<bool> {
        let app_param = session
            .req_header()
            .uri
            .query()
            .and_then(|q| {
                q.split('&').find_map(|pair| {
                    let mut parts = pair.split('=');
                    if parts.next()? == "app" {
                        parts.next()
                    } else {
                        None
                    }
                })
            });
        let traffic_resp = self.traffic_recorder.get_response_with_filter(50, app_param);
        self.respond_json(session, 200, &traffic_resp).await
    }

    pub(crate) async fn handle_traffic_clear(&self, session: &mut Session) -> pingora::Result<bool> {
        self.traffic_recorder.clear();
        let clear_resp = serde_json::json!({ "status": "cleared" });
        self.respond_json(session, 200, &clear_resp).await
    }

    pub(crate) async fn handle_telemetry_report(&self, session: &mut Session) -> pingora::Result<bool> {
        let mut body_bytes = Vec::new();
        while let Some(chunk) = session.read_request_body().await? {
            body_bytes.extend_from_slice(&chunk);
            if body_bytes.len() > 1024 * 1024 {
                break;
            }
        }

        match serde_json::from_slice::<crate::admin::WorkerTelemetryReport>(&body_bytes) {
            Ok(report) => {
                log::debug!(
                    "Received telemetry report from worker '{}' (status: {:?}, logs: {})",
                    report.worker_id,
                    report.status,
                    report.logs.as_ref().map(|l| l.len()).unwrap_or(0)
                );
                self.worker_registry.record_report(report);
                let ok_resp = serde_json::json!({ "status": "accepted" });
                self.respond_json(session, 200, &ok_resp).await
            }
            Err(err) => {
                let err_resp = serde_json::json!({
                    "error": "Invalid telemetry report JSON",
                    "details": err.to_string()
                });
                self.respond_json(session, 400, &err_resp).await
            }
        }
    }

    pub(crate) async fn handle_workers(&self, session: &mut Session) -> pingora::Result<bool> {
        let app_param = session
            .req_header()
            .uri
            .query()
            .and_then(|q| {
                q.split('&').find_map(|pair| {
                    let mut parts = pair.split('=');
                    if parts.next()? == "app" {
                        parts.next()
                    } else {
                        None
                    }
                })
            });
        let mut workers = self.worker_registry.get_active_workers_with_filter(app_param);
        if workers.is_empty() {
            // Zero-Touch Broker-Native Discovery: Synthesize worker summaries from broker consumers
            let eventsink_resp = self.eventsink_inspector.inspect().await;
            for c in eventsink_resp.consumers {
                let status = c.status.clone().unwrap_or_else(|| c.compute_status());
                workers.push(crate::admin::WorkerSummary {
                    worker_id: c.name,
                    app_id: None,
                    sink: eventsink_resp.broker_type.clone(),
                    stream: c.stream_name,
                    status,
                    uptime_seconds: 0,
                    processed_events: c.ack_floor_seq,
                    total_errors: c.num_redelivered as u64,
                    last_seen_secs_ago: 0,
                });
            }
        }
        self.respond_json(session, 200, &workers).await
    }

    pub(crate) async fn handle_worker_logs(&self, session: &mut Session, worker_id: &str) -> pingora::Result<bool> {
        if !worker_id.is_empty() {
            // 1. Check in-memory WorkerRegistry first (works for all sinks: NATS, Kafka, Redis, SierraDB, Iggy)
            if let Some(logs_data) = self.worker_registry.get_worker_logs(worker_id, 100) {
                return self.respond_json(session, 200, &logs_data).await;
            }

            // 2. Fallback to native broker query (e.g. NATS Request-Reply SWTP)
            match self.eventsink_inspector.query_worker_logs(worker_id, 100).await {
                Ok(logs_data) => return self.respond_json(session, 200, &logs_data).await,
                Err(err) => {
                    let err_body = serde_json::json!({
                        "workerId": worker_id,
                        "status": "unavailable",
                        "error": err
                    });
                    return self.respond_json(session, 502, &err_body).await;
                }
            }
        }
        self.handle_not_found(session, &format!("/admin/api/v1/workers/{}/logs", worker_id)).await
    }
}
