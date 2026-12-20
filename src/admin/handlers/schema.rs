use pingora::proxy::Session;
use crate::admin::api::{AdminIdempotencyResponse, AdminSubscriptionsResponse};
use crate::admin::{AdminEngine, ConsumerMetrics};
use crate::idempotency::IdempotencyEngine;
use crate::subscriptions::SubscriptionHub;

impl AdminEngine {
    fn resolve_introspection_target(
        &self,
    ) -> (std::sync::Arc<std::collections::HashMap<String, crate::core::config::SpectraRouteConfig>>, Option<String>) {
        if let Some(ds) = &self.dynamic_state {
            let state = ds.load();
            let addr = state
                .default_app
                .as_ref()
                .and_then(|def_id| state.apps.iter().find(|a| &a.id == def_id))
                .and_then(|app| state.named_upstreams.get(&app.upstream))
                .or_else(|| state.named_upstreams.get("default"))
                .or_else(|| {
                    let mut names: Vec<&String> = state.named_upstreams.keys().collect();
                    names.sort();
                    names.first().and_then(|k| state.named_upstreams.get(*k))
                })
                .map(|a| a.to_string())
                .or_else(|| self.default_upstream_addr.clone());
            (state.routes.clone(), addr)
        } else {
            let addr = self.default_upstream_addr.clone().or_else(|| {
                let mut names: Vec<&String> = self.named_upstreams.keys().collect();
                names.sort();
                names.first().and_then(|k| self.named_upstreams.get(*k)).map(|a| a.to_string())
            });
            (self.routes.clone(), addr)
        }
    }

    pub(crate) async fn handle_schema(&self, session: &mut Session) -> pingora::Result<bool> {
        if let Some(coverage) = self.schema_inspector.get_coverage().await {
            return self.respond_json(session, 200, &coverage).await;
        }

        let (routes, upstream_addr_opt) = self.resolve_introspection_target();
        let Some(upstream_addr) = upstream_addr_opt else {
            let err_body = serde_json::json!({
                "error": "No GraphQL Upstream Configured",
                "details": "No upstream address is configured for schema introspection."
            });
            return self.respond_json(session, 502, &err_body).await;
        };

        // Attempt on-demand refresh
        let upstream_url = format!("http://{}/graphql", upstream_addr);
        match self
            .schema_inspector
            .refresh(&upstream_url, &routes)
            .await
        {
            Ok(coverage) => self.respond_json(session, 200, &coverage).await,
            Err(err) => {
                let err_body = serde_json::json!({
                    "error": "Upstream Introspection Unavailable",
                    "details": err,
                    "upstream_url": upstream_url,
                    "suggestion": "Ensure the upstream GraphQL service is running and accessible."
                });
                self.respond_json(session, 502, &err_body).await
            }
        }
    }

    pub(crate) async fn handle_schema_refresh(&self, session: &mut Session) -> pingora::Result<bool> {
        let (routes, upstream_addr_opt) = self.resolve_introspection_target();
        let Some(upstream_addr) = upstream_addr_opt else {
            let err_body = serde_json::json!({
                "error": "No GraphQL Upstream Configured",
                "details": "No upstream address is configured for schema introspection."
            });
            return self.respond_json(session, 502, &err_body).await;
        };
        let upstream_url = format!("http://{}/graphql", upstream_addr);
        match self
            .schema_inspector
            .refresh(&upstream_url, &routes)
            .await
        {
            Ok(coverage) => {
                self.asyncapi_generator.invalidate();
                self.respond_json(session, 200, &coverage).await
            }
            Err(err) => {
                let err_body = serde_json::json!({
                    "error": "Introspection Refresh Failed",
                    "details": err,
                    "upstream_url": upstream_url
                });
                self.respond_json(session, 502, &err_body).await
            }
        }
    }

    pub(crate) async fn handle_asyncapi(&self, session: &mut Session) -> pingora::Result<bool> {
        let introspection = self.schema_inspector.get_introspection().await;
        let doc = self.asyncapi_generator.get_or_generate(
            &self.routes,
            &self.broker_method,
            &self.broker_addr,
            &self.apps,
            introspection.as_ref(),
            None,
        );
        self.respond_json(session, 200, &*doc).await
    }

    pub(crate) async fn handle_subscriptions(
        &self,
        session: &mut Session,
        subscription_hub: &SubscriptionHub,
    ) -> pingora::Result<bool> {
        let active_conns = subscription_hub.active_connection_count().await;
        let active_topics = subscription_hub.active_topics().await;

        let subs_resp = AdminSubscriptionsResponse {
            enabled: true,
            active_connections: active_conns,
            topic_prefix: "spectra".to_string(),
            active_topics_count: active_topics.len(),
            active_topics,
        };
        self.respond_json(session, 200, &subs_resp).await
    }

    pub(crate) async fn handle_idempotency(
        &self,
        session: &mut Session,
        idempotency_engine: &IdempotencyEngine,
    ) -> pingora::Result<bool> {
        let idemp_resp = AdminIdempotencyResponse {
            backend: idempotency_engine.backend_name().to_string(),
            ttl_secs: idempotency_engine.ttl_secs(),
            max_capacity: idempotency_engine.max_capacity(),
            active_records: idempotency_engine.active_record_count(),
        };
        self.respond_json(session, 200, &idemp_resp).await
    }

    pub(crate) async fn handle_eventsink(&self, session: &mut Session) -> pingora::Result<bool> {
        let mut eventsink_resp = self.eventsink_inspector.inspect().await;

        // Merge active workers reporting via Telemetry API into consumer list if not already present
        for worker in self.worker_registry.get_active_workers() {
            if !eventsink_resp.consumers.iter().any(|c| c.name == worker.worker_id) {
                eventsink_resp.consumers.push(ConsumerMetrics {
                    name: worker.worker_id.clone(),
                    stream_name: worker.stream.clone(),
                    created: format!("via Telemetry API (uptime {}s)", worker.uptime_seconds),
                    filter_subject: Some(format!("{}.*", worker.stream)),
                    num_pending: 0,
                    num_ack_pending: 0,
                    num_redelivered: 0,
                    num_waiting: 0,
                    ack_floor_seq: 0,
                    last_delivered_seq: worker.processed_events,
                    push_bound: worker.status != "offline",
                    status: Some(worker.status.clone()),
                });
            }
        }

        self.respond_json(session, 200, &eventsink_resp).await
    }
}
