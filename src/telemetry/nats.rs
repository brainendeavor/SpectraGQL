use std::sync::Arc;
use std::time::Duration;
use arc_swap::ArcSwapOption;
use tokio::sync::Mutex;

use crate::telemetry::DispatchHandler;
use crate::telemetry::sink::EventSink;
use crate::protocol::{RequestInfo, ResponseInfo};

#[derive(Clone)]
pub struct NatsDispatch {
    addr: String,
    jetstream: Arc<ArcSwapOption<async_nats::jetstream::Context>>,
    connect_lock: Arc<Mutex<()>>,
    initial_reconnect_ms: u64,
    max_reconnect_ms: u64,
}

impl NatsDispatch {
    pub fn new(addr: &str) -> Self {
        let is_tty = crate::core::config::SpectraDispatchConfig::is_interactive();
        let (initial_ms, max_ms): (u64, u64) = if is_tty { (250, 5000) } else { (10, 2000) };
        Self::new_with_options(addr, initial_ms, max_ms)
    }

    pub fn new_with_options(addr: &str, initial_reconnect_ms: u64, max_reconnect_ms: u64) -> Self {
        NatsDispatch {
            addr: addr.to_string(),
            jetstream: Arc::new(ArcSwapOption::empty()),
            connect_lock: Arc::new(Mutex::new(())),
            initial_reconnect_ms,
            max_reconnect_ms,
        }
    }

    pub fn supports_dispatch_method(method: &str) -> bool {
        method.to_ascii_lowercase().contains("nats")
    }

    /// Atomically retrieves the active JetStream context without locks on the hot path.
    /// If disconnected or uninitialized, lazily connects under single-flight mutex.
    async fn get_jetstream(&self) -> Result<Arc<async_nats::jetstream::Context>, async_nats::Error> {
        if let Some(js) = self.jetstream.load_full() {
            return Ok(js);
        }

        let _guard = self.connect_lock.lock().await;
        if let Some(js) = self.jetstream.load_full() {
            return Ok(js);
        }

        log::info!("Connecting to NATS at {}...", self.addr);
        let initial_ms = self.initial_reconnect_ms;
        let max_ms = self.max_reconnect_ms;

        let options = async_nats::ConnectOptions::new()
            .reconnect_delay_callback(move |attempts| {
                let factor = 1u64.checked_shl(attempts.min(6) as u32).unwrap_or(64);
                let delay = std::cmp::min(initial_ms.saturating_mul(factor), max_ms);
                Duration::from_millis(delay)
            })
            .event_callback(|event| async move {
                match event {
                    async_nats::Event::Disconnected => {
                        log::warn!("NATS event: broker disconnected");
                    }
                    async_nats::Event::Connected => {
                        log::info!("NATS event: broker connected");
                    }
                    async_nats::Event::SlowConsumer(cid) => {
                        log::warn!("NATS event: slow consumer on client id {}", cid);
                    }
                    _ => {}
                }
            });

        let client = async_nats::connect_with_options(&self.addr, options).await?;
        log::info!("Connected to NATS at {} successfully", self.addr);
        let js = Arc::new(async_nats::jetstream::new(client));

        // Auto-provision standard JetStream stream if not already present
        Self::ensure_default_streams(&js).await;

        self.jetstream.store(Some(js.clone()));
        Ok(js)
    }

    async fn ensure_default_streams(js: &async_nats::jetstream::Context) {
        let target_subjects = vec![
            "mutation.>".to_string(),
            "query.>".to_string(),
            "subscription.>".to_string(),
            "spectra.>".to_string(),
            "interceptors.>".to_string(),
        ];

        // 1. If stream already exists, dynamically update its subjects while preserving storage & config
        if let Ok(stream) = js.get_stream("mutations").await {
            if let Ok(info) = stream.get_info().await {
                let mut updated_cfg = info.config.clone();
                let mut needs_update = false;
                for subj in &target_subjects {
                    if !updated_cfg.subjects.contains(subj) {
                        updated_cfg.subjects.push(subj.clone());
                        needs_update = true;
                    }
                }
                if needs_update {
                    match js.update_stream(updated_cfg).await {
                        Ok(_) => {
                            log::info!(
                                "NATS JetStream stream 'mutations' subjects updated to: {:?}",
                                target_subjects
                            );
                        }
                        Err(e) => {
                            log::warn!("Failed to update NATS JetStream stream 'mutations': {}", e);
                        }
                    }
                } else {
                    log::info!(
                        "NATS JetStream stream 'mutations' ready (subjects: {:?})",
                        info.config.subjects
                    );
                }
                return;
            }
        }

        // 2. Stream does not exist: provision with standard defaults
        let stream_cfg = async_nats::jetstream::stream::Config {
            name: "mutations".to_string(),
            description: Some("SpectraGQL mutation and telemetry stream".to_string()),
            subjects: target_subjects.clone(),
            max_message_size: 4 * 1024 * 1024,
            ..Default::default()
        };
        match js.get_or_create_stream(stream_cfg.clone()).await {
            Ok(_) => {
                log::info!(
                    "NATS JetStream stream '{}' ready (subjects: {:?})",
                    stream_cfg.name,
                    stream_cfg.subjects
                );
            }
            Err(e) => {
                // If File storage fails on container/disk limits, fallback to Memory
                let mut mem_cfg = stream_cfg.clone();
                mem_cfg.storage = async_nats::jetstream::stream::StorageType::Memory;
                if let Ok(_) = js.get_or_create_stream(mem_cfg).await {
                    log::info!(
                        "NATS JetStream stream '{}' (Memory) ready (subjects: {:?})",
                        stream_cfg.name,
                        stream_cfg.subjects
                    );
                } else {
                    log::warn!("NATS JetStream stream provisioning note: {}", e);
                }
            }
        }
    }

    /// Atomically evicts the disconnected context to release socket from kqueue.
    fn evict_client(&self) {
        if self.jetstream.swap(None).is_some() {
            log::warn!("Evicted disconnected NATS client from cache to drop stale socket");
        }
    }

    async fn write_to_nats(&self, subject: &str, data: &str) -> pingora::Result<()> {
        let jetstream = match self.get_jetstream().await {
            Ok(js) => js,
            Err(e) => {
                log::error!("write_to_nats connect/init error: {}", e);
                return Err(pingora::Error::explain(
                    pingora::ErrorType::ConnectError,
                    format!("NATS connect error: {}", e),
                ));
            }
        };

        let ack = match jetstream
            .publish(subject.to_string(), data.to_string().into())
            .await
        {
            Ok(ack) => ack,
            Err(e) => {
                log::error!("write_to_nats publish error: {}", e);
                self.evict_client();
                return Err(pingora::Error::explain(
                    pingora::ErrorType::WriteError,
                    format!("NATS publish error: {}", e),
                ));
            }
        };

        if let Err(e) = ack.await {
            log::error!("write_to_nats ack error: {} on subject: {}", e, subject);
            return Err(pingora::Error::explain(
                pingora::ErrorType::WriteError,
                format!("NATS ack error: {}", e),
            ));
        }

        log::debug!("write_to_nats successfully published to subject: {}", subject);
        Ok(())
    }

    async fn write_to_nats_with_headers(
        &self,
        subject: &str,
        headers: async_nats::HeaderMap,
        data: bytes::Bytes,
    ) -> pingora::Result<()> {
        let jetstream = match self.get_jetstream().await {
            Ok(js) => js,
            Err(e) => {
                log::error!("write_to_nats connect/init error: {}", e);
                return Err(pingora::Error::explain(
                    pingora::ErrorType::ConnectError,
                    format!("NATS connect error: {}", e),
                ));
            }
        };

        let ack = match jetstream
            .publish_with_headers(subject.to_string(), headers, data)
            .await
        {
            Ok(ack) => ack,
            Err(e) => {
                log::error!("write_to_nats publish error: {}", e);
                self.evict_client();
                return Err(pingora::Error::explain(
                    pingora::ErrorType::WriteError,
                    format!("NATS publish error: {}", e),
                ));
            }
        };

        if let Err(e) = ack.await {
            log::error!("write_to_nats ack error: {} on subject: {}", e, subject);
            return Err(pingora::Error::explain(
                pingora::ErrorType::WriteError,
                format!("NATS ack error: {}", e),
            ));
        }

        log::debug!("write_to_nats successfully published with headers to subject: {}", subject);
        Ok(())
    }
}

#[async_trait::async_trait]
impl crate::telemetry::sink::EventSink for NatsDispatch {
    async fn publish(&self, topic: &str, payload: &[u8]) -> pingora::Result<()> {
        let data = std::str::from_utf8(payload).map_err(|e| {
            pingora::Error::explain(
                pingora::ErrorType::Custom("Utf8Error"),
                format!("Invalid UTF-8 payload: {}", e),
            )
        })?;
        self.write_to_nats(topic, data).await
    }
}

impl DispatchHandler for NatsDispatch {
    fn get_dispatch_topic(&self, request_info: &RequestInfo) -> String {
        crate::telemetry::topic::TopicResolver::resolve_dispatch_topic(request_info)
    }

    async fn dispatch_request_info(&self, request_info: &RequestInfo) -> pingora::Result<()> {
        log::info!("NatsDispatch.dispatch {}", request_info);
        let ce = crate::protocol::CloudEvent::from_request_info(request_info);
        let payload = serde_json::to_vec(&ce).map_err(|e| {
            pingora::Error::explain(
                pingora::ErrorType::Custom("SerializationError"),
                format!("CloudEvent serialization error: {}", e),
            )
        })?;
        let subject = self.get_dispatch_topic(request_info);
        log::info!("dispatch operation_info: {}", subject);

        let mut headers = async_nats::HeaderMap::new();
        for (k, v) in ce.binary_headers() {
            if let Ok(name) = k.parse::<async_nats::header::HeaderName>() {
                if let Ok(val) = v.parse::<async_nats::header::HeaderValue>() {
                    headers.insert(name, val);
                }
            }
        }

        self.write_to_nats_with_headers(&subject, headers, bytes::Bytes::from(payload)).await
    }

    async fn dispatch_response_info(
        &self,
        dispatch_topic: &str,
        response_info: &ResponseInfo,
    ) -> pingora::Result<()> {
        log::info!("NatsDispatch.dispatch ResponseInfo {:?}", response_info);
        if let Ok(payload) = serde_json::to_string(&response_info) {
            match self.publish(dispatch_topic, payload.as_bytes()).await {
                Ok(_) => {}
                Err(e) => {
                    log::error!(
                        "Failed to write_to_nats. subject: {}\nerror: {}",
                        dispatch_topic,
                        e
                    );
                }
            };
        } else {
            log::error!("Failed to queue response: {:?}", response_info);
        };
        Ok(())
    }

    async fn dispatch_terminal_event(
        &self,
        dispatch_topic: &str,
        terminal_event: &crate::telemetry::TerminalEvent,
    ) -> pingora::Result<()> {
        log::info!("NatsDispatch.dispatch TerminalEvent {:?}", terminal_event.id);
        let payload = crate::telemetry::sink::JsonEventEncoder.encode_completion(terminal_event)?;
        
        // Approach 2: unified terminal event on primary topic
        self.publish(dispatch_topic, &payload).await?;

        // Approach 3: split topic notification if failed (avoid double-publishing to .failed.failed)
        if terminal_event.status == crate::telemetry::EventStatus::Failed
            && !dispatch_topic.ends_with(".failed")
        {
            let failed_topic = crate::telemetry::topic::TopicResolver::failed_topic(dispatch_topic);
            let _ = self.publish(&failed_topic, &payload).await;
        }
        Ok(())
    }

    async fn dispatch_payload(&self, topic: &str, payload: &str) -> pingora::Result<()> {
        self.publish(topic, payload.as_bytes()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_nats_dispatch_lifecycle_and_eviction() {
        let dispatch = NatsDispatch::new_with_options("127.0.0.1:4222", 50, 1000);
        assert_eq!(dispatch.initial_reconnect_ms, 50);
        assert_eq!(dispatch.max_reconnect_ms, 1000);
        assert!(dispatch.jetstream.load().is_none());

        // Evict on empty cell is a safe no-op
        dispatch.evict_client();
        assert!(dispatch.jetstream.load().is_none());
    }

    #[test]
    fn test_nats_supports_dispatch_method() {
        assert!(NatsDispatch::supports_dispatch_method("nats"));
        assert!(NatsDispatch::supports_dispatch_method("NATS"));
        assert!(NatsDispatch::supports_dispatch_method("nats-jetstream"));
        assert!(!NatsDispatch::supports_dispatch_method("kafka"));
    }
}
