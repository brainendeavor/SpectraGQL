use pingora::proxy::Session;
use crate::admin::api::{AdminIdempotencyResponse, AdminSubscriptionsResponse};
use crate::admin::{AdminEngine, ConsumerMetrics};
use crate::idempotency::IdempotencyEngine;
use crate::subscriptions::SubscriptionHub;

impl AdminEngine {
    pub(crate) async fn handle_schema(&self, session: &mut Session) -> pingora::Result<bool> {
        if let Some(coverage) = self.schema_inspector.get_coverage().await {
            return self.respond_json(session, 200, &coverage).await;
        }

        // Read live routes & upstream from DynamicGatewayState when available
        let (routes, upstream_addr) = if let Some(ds) = &self.dynamic_state {
            let state = ds.load();
            let addr = state
                .named_upstreams
                .get("default")
                .map(|a| a.to_string())
                .unwrap_or_else(|| self.default_upstream_addr.clone());
            (state.routes.clone(), addr)
        } else {
            (self.routes.clone(), self.default_upstream_addr.clone())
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
        let upstream_url = format!("http://{}/graphql", self.default_upstream_addr);
        match self
            .schema_inspector
            .refresh(&upstream_url, &self.routes)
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
