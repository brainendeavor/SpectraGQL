use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use arc_swap::ArcSwapOption;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::admin::api::SpectraAppSummary;
use crate::core::config::SpectraRouteConfig;
use crate::core::types::ExecutionStrategy;
use crate::telemetry::topic::TopicResolver;

/// Root AsyncAPI 3.0 Document Specification
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsyncApiDocument {
    pub asyncapi: String,
    pub info: AsyncApiInfo,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_content_type: Option<String>,
    pub servers: BTreeMap<String, AsyncApiServer>,
    pub channels: BTreeMap<String, AsyncApiChannel>,
    pub operations: BTreeMap<String, AsyncApiOperation>,
    pub components: AsyncApiComponents,
}

/// Information metadata for the API
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsyncApiInfo {
    pub title: String,
    pub version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// Server connection details for the underlying message broker
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsyncApiServer {
    pub host: String,
    pub protocol: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pathname: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bindings: Option<Value>,
}

/// Channel representing an event address/topic
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsyncApiChannel {
    pub address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub messages: BTreeMap<String, AsyncApiRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bindings: Option<Value>,
}

/// Operation representing sending or receiving messages
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsyncApiOperation {
    pub action: String, // "send" or "receive"
    pub channel: AsyncApiRef,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub messages: Vec<AsyncApiRef>,
}

/// JSON Reference pointer
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AsyncApiRef {
    #[serde(rename = "$ref")]
    pub ref_path: String,
}

impl AsyncApiRef {
    pub fn new(ref_path: impl Into<String>) -> Self {
        Self {
            ref_path: ref_path.into(),
        }
    }
}

/// Components container for reusable schemas and messages
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct AsyncApiComponents {
    pub messages: BTreeMap<String, AsyncApiMessage>,
    pub schemas: BTreeMap<String, Value>,
}

/// Message definition conforming to CloudEvents 1.0
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsyncApiMessage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    pub content_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bindings: Option<Value>,
}

/// Thread-safe cached AsyncAPI 3.0 document generator
pub struct AsyncApiGenerator {
    cached_doc: Arc<ArcSwapOption<AsyncApiDocument>>,
}

impl AsyncApiGenerator {
    pub fn new() -> Self {
        Self {
            cached_doc: Arc::new(ArcSwapOption::empty()),
        }
    }

    /// Invalidate in-memory cache upon configuration update or schema refresh
    pub fn invalidate(&self) {
        self.cached_doc.store(None);
    }

    /// Retrieve cached document or generate on-demand
    pub fn get_or_generate(
        &self,
        routes: &HashMap<String, SpectraRouteConfig>,
        broker_method: &str,
        broker_addr: &str,
        apps: &[SpectraAppSummary],
        introspection: Option<&Value>,
        sdl: Option<&str>,
    ) -> Arc<AsyncApiDocument> {
        if let Some(cached) = self.cached_doc.load_full() {
            return cached;
        }

        let doc = Arc::new(generate_asyncapi_document(
            routes,
            broker_method,
            broker_addr,
            apps,
            introspection,
            sdl,
        ));
        self.cached_doc.store(Some(doc.clone()));
        doc
    }
}

/// Generates a pure AsyncAPI 3.0.0 document from configured Mode B routes and GraphQL schema
pub fn generate_asyncapi_document(
    routes: &HashMap<String, SpectraRouteConfig>,
    broker_method: &str,
    broker_addr: &str,
    apps: &[SpectraAppSummary],
    introspection: Option<&Value>,
    sdl: Option<&str>,
) -> AsyncApiDocument {
    let mut servers = BTreeMap::new();
    let normalized_method = broker_method.to_lowercase();
    let protocol = match normalized_method.as_str() {
        "nats" | "nats-jetstream" => "nats",
        "kafka" | "redpanda" | "kafka-cluster" => "kafka",
        "redis" | "redis_streams" | "redis-streams" | "valkey" | "dragonfly" => "redis",
        "rabbitmq" | "amqp" => "amqp",
        "iggy" => "iggy",
        "sierradb" => "sierradb",
        "webhook" | "http" => "http",
        _ => "nats",
    };

    servers.insert(
        "primaryBroker".to_string(),
        AsyncApiServer {
            host: if broker_addr.is_empty() {
                "localhost:4222".to_string()
            } else {
                broker_addr.to_string()
            },
            protocol: protocol.to_string(),
            pathname: None,
            description: Some(format!("Primary event sink broker ({})", protocol)),
            bindings: None,
        },
    );

    let mut channels = BTreeMap::new();
    let mut operations = BTreeMap::new();
    let mut components = AsyncApiComponents::default();

    // Standard shared schemas
    components.schemas.insert(
        "CloudEventsHeaders".to_string(),
        json!({
            "type": "object",
            "description": "CNCF CloudEvents 1.0 transport headers mirrored across broker sinks",
            "properties": {
                "ce-specversion": { "type": "string", "enum": ["1.0"], "description": "CloudEvents specification version" },
                "ce-id": { "type": "string", "format": "uuid", "description": "Deterministic monotonic UUIDv7 Command ID" },
                "ce-source": { "type": "string", "description": "SpectraGQL edge gateway origin" },
                "ce-type": { "type": "string", "description": "Canonical CloudEvents event type (e.g. io.spectragql.command.<op>)" },
                "ce-hlc": { "type": "string", "description": "Monotonic Hybrid Logical Clock timestamp (physical-logical)" },
                "content-type": { "type": "string", "enum": ["application/cloudevents+json", "application/json"] }
            },
            "required": ["ce-specversion", "ce-id", "ce-source", "ce-type", "ce-hlc"]
        }),
    );

    components.schemas.insert(
        "CommandReceipt".to_string(),
        json!({
            "type": "object",
            "description": "Deterministic HTTP 200 Command Receipt issued at gateway edge in sub-millisecond wire speed",
            "properties": {
                "id": { "type": "string", "format": "uuid", "description": "UUIDv7 Command ID" },
                "hlc": { "type": "string", "description": "Hybrid Logical Clock timestamp" },
                "status": { "type": "string", "description": "Command receipt dispatch status (e.g. ACCEPTED)" },
                "operation": { "type": "string", "description": "GraphQL Operation Name" }
            },
            "required": ["id", "hlc", "status", "operation"]
        }),
    );

    components.schemas.insert(
        "InterceptorRejectionData".to_string(),
        json!({
            "type": "object",
            "description": "Structured details of edge interceptor rejection audit",
            "properties": {
                "status_code": { "type": "integer", "description": "HTTP status code rejected with" },
                "code": { "type": "string", "description": "Machine-readable rejection code (e.g. CEL_REJECTED)" },
                "reason": { "type": "string", "description": "Detailed rejection reason" },
                "client_ip": { "type": "string", "description": "Client IP address" },
                "interceptor": { "type": "string", "description": "Interceptor name or identifier" },
                "query_preview": { "type": "string", "description": "GraphQL query or variables preview" }
            },
            "required": ["status_code", "reason"]
        }),
    );

    components.schemas.insert(
        "InterceptorRejectionCloudEvent".to_string(),
        json!({
            "type": "object",
            "description": "CloudEvents 1.0 envelope published when incoming mutation is rejected at the edge",
            "properties": {
                "specversion": { "type": "string", "enum": ["1.0"] },
                "id": { "type": "string", "format": "uuid" },
                "source": { "type": "string" },
                "type": { "type": "string", "pattern": "^io\\.spectragql\\.interceptor\\.rejected\\." },
                "time": { "type": "string", "format": "date-time" },
                "datacontenttype": { "type": "string", "enum": ["application/json"] },
                "hlc": { "type": "string" },
                "operation": { "type": "string" },
                "data": { "$ref": "#/components/schemas/InterceptorRejectionData" }
            },
            "required": ["specversion", "id", "source", "type", "time", "datacontenttype", "hlc", "operation", "data"]
        }),
    );

    // Extract mutation argument schemas from Introspection JSON or SDL if available
    let mut mutation_data_schemas: HashMap<String, Value> = HashMap::new();
    if let Some(intro) = introspection {
        mutation_data_schemas.extend(extract_schemas_from_introspection(intro, &mut components.schemas));
    }
    if let Some(sdl_str) = sdl {
        mutation_data_schemas.extend(extract_schemas_from_sdl(sdl_str, &mut components.schemas));
    }

    // Process configured routes
    let mut sorted_routes: Vec<(&String, &SpectraRouteConfig)> = routes.iter().collect();
    sorted_routes.sort_by_key(|(name, _)| (*name).clone());

    for (route_name, route) in sorted_routes {
        // Only enabled Mode B (AsyncEdgeCommand / AsyncCommandReceipt) routes produce asynchronous broker events
        if !route.enabled || route.mode != ExecutionStrategy::AsyncCommandReceipt {
            continue;
        }

        let op_name = route.operation.trim();
        if op_name.is_empty() {
            continue;
        }

        let op_lower = op_name.to_lowercase();
        let op_pascal = to_pascal_case(op_name);

        // Determine channel address/subject:
        // By convention: "mutation.<operation_lower>"
        let address = format!("mutation.{}", op_lower);
        let channel_id = format!("mutation{}", op_pascal);
        let message_id = format!("{}Command", op_pascal);
        let schema_data_id = format!("{}Data", op_pascal);
        let schema_event_id = format!("{}CloudEvent", op_pascal);

        // Broker bindings
        let channel_bindings = build_channel_bindings(&normalized_method, &address);

        // Channel definition
        let mut channel_messages = BTreeMap::new();
        channel_messages.insert(
            "command".to_string(),
            AsyncApiRef::new(format!("#/components/messages/{}", message_id)),
        );

        channels.insert(
            channel_id.clone(),
            AsyncApiChannel {
                address: address.clone(),
                title: Some(format!("{} Command Channel", op_name)),
                summary: Some(format!("Event stream for {} GraphQL mutation commands", op_name)),
                description: Some(format!(
                    "Asynchronous append-only stream for edge-terminated '{}' mutations (Route: '{}')",
                    op_name, route_name
                )),
                messages: channel_messages,
                bindings: channel_bindings,
            },
        );

        // Command Message definition
        components.messages.insert(
            message_id.clone(),
            AsyncApiMessage {
                name: Some(message_id.clone()),
                title: Some(format!("{} CloudEvent Command", op_name)),
                summary: Some(format!("CloudEvents 1.0 envelope carrying {} mutation payload", op_name)),
                content_type: "application/cloudevents+json".to_string(),
                headers: Some(json!({ "$ref": "#/components/schemas/CloudEventsHeaders" })),
                payload: Some(json!({ "$ref": format!("#/components/schemas/{}", schema_event_id) })),
                bindings: None,
            },
        );

        // Data schema (mutation arguments)
        let data_schema = mutation_data_schemas.remove(op_name).unwrap_or_else(|| {
            json!({
                "type": "object",
                "description": format!("GraphQL mutation arguments payload for '{}'", op_name),
                "additionalProperties": true
            })
        });
        components.schemas.insert(schema_data_id.clone(), data_schema);

        // CloudEvents 1.0 envelope schema for this operation
        components.schemas.insert(
            schema_event_id,
            json!({
                "type": "object",
                "description": format!("CloudEvents 1.0 envelope for '{}' mutation command", op_name),
                "properties": {
                    "specversion": { "type": "string", "enum": ["1.0"] },
                    "id": { "type": "string", "format": "uuid", "description": "Deterministic monotonic UUIDv7 Command ID" },
                    "source": { "type": "string", "description": "Originating edge gateway route or node ID" },
                    "type": { "type": "string", "enum": [format!("io.spectragql.command.{}", op_lower)] },
                    "time": { "type": "string", "format": "date-time", "description": "ISO 8601 UTC timestamp" },
                    "datacontenttype": { "type": "string", "enum": ["application/json"] },
                    "hlc": { "type": "string", "description": "Monotonic Hybrid Logical Clock timestamp" },
                    "operation": { "type": "string", "enum": [op_name] },
                    "data": { "$ref": format!("#/components/schemas/{}", schema_data_id) }
                },
                "required": ["specversion", "id", "source", "type", "time", "datacontenttype", "hlc", "operation", "data"]
            }),
        );

        // Operations:
        // 1. Gateway publishes command ("send")
        let pub_op_id = format!("publish{}Command", op_pascal);
        operations.insert(
            pub_op_id,
            AsyncApiOperation {
                action: "send".to_string(),
                channel: AsyncApiRef::new(format!("#/channels/{}", channel_id)),
                title: Some(format!("Publish {} Command", op_name)),
                summary: Some(format!("Gateway edge terminates and dispatches {} mutation command", op_name)),
                description: Some(format!(
                    "Gateway edge accepts GraphQL mutation '{}', issues deterministic CommandReceipt, and publishes CloudEvent to broker",
                    op_name
                )),
                messages: vec![AsyncApiRef::new(format!("#/channels/{}/messages/command", channel_id))],
            },
        );

        // 2. Downstream worker consumes command ("receive")
        let sub_op_id = format!("consume{}Command", op_pascal);
        operations.insert(
            sub_op_id,
            AsyncApiOperation {
                action: "receive".to_string(),
                channel: AsyncApiRef::new(format!("#/channels/{}", channel_id)),
                title: Some(format!("Consume {} Command", op_name)),
                summary: Some(format!("Downstream Fluxcell or BYOW worker consumes {} command", op_name)),
                description: Some(format!(
                    "Downstream processor subscribes to {} commands to execute write-model business logic",
                    op_name
                )),
                messages: vec![AsyncApiRef::new(format!("#/channels/{}/messages/command", channel_id))],
            },
        );

        // Rejection audit channel & operation
        let rej_channel_id = format!("rejected{}", op_pascal);
        let rej_message_id = format!("{}Rejection", op_pascal);
        let rej_address = TopicResolver::rejection_topic(op_name);

        let mut rej_channel_messages = BTreeMap::new();
        rej_channel_messages.insert(
            "rejection".to_string(),
            AsyncApiRef::new(format!("#/components/messages/{}", rej_message_id)),
        );

        channels.insert(
            rej_channel_id.clone(),
            AsyncApiChannel {
                address: rej_address.clone(),
                title: Some(format!("Rejected {} Audit Channel", op_name)),
                summary: Some(format!("Audit stream for rejected {} operations", op_name)),
                description: Some(format!(
                    "Publishes structured audit events whenever '{}' mutation is rejected at the edge by security or sanitization interceptors",
                    op_name
                )),
                messages: rej_channel_messages,
                bindings: build_channel_bindings(&normalized_method, &rej_address),
            },
        );

        components.messages.insert(
            rej_message_id.clone(),
            AsyncApiMessage {
                name: Some(rej_message_id.clone()),
                title: Some(format!("{} Interceptor Rejection Audit", op_name)),
                summary: Some(format!("Audit CloudEvent published when {} mutation is rejected", op_name)),
                content_type: "application/cloudevents+json".to_string(),
                headers: Some(json!({ "$ref": "#/components/schemas/CloudEventsHeaders" })),
                payload: Some(json!({ "$ref": "#/components/schemas/InterceptorRejectionCloudEvent" })),
                bindings: None,
            },
        );

        let pub_rej_op_id = format!("publish{}Rejection", op_pascal);
        operations.insert(
            pub_rej_op_id,
            AsyncApiOperation {
                action: "send".to_string(),
                channel: AsyncApiRef::new(format!("#/channels/{}", rej_channel_id)),
                title: Some(format!("Publish {} Interceptor Rejection", op_name)),
                summary: Some(format!("Publishes audit event when {} mutation is rejected at the edge", op_name)),
                description: Some(format!(
                    "Emitted by SpectraGQL edge interceptors when mutation '{}' fails CEL evaluation, RBAC, or WASM policy checks",
                    op_name
                )),
                messages: vec![AsyncApiRef::new(format!("#/channels/{}/messages/rejection", rej_channel_id))],
            },
        );
    }

    let title = if let Some(app) = apps.first() {
        if !app.name.is_empty() {
            format!("{} Event API", app.name)
        } else {
            "SpectraGQL Event API".to_string()
        }
    } else {
        "SpectraGQL Event API".to_string()
    };

    AsyncApiDocument {
        asyncapi: "3.0.0".to_string(),
        info: AsyncApiInfo {
            title,
            version: env!("CARGO_PKG_VERSION").to_string(),
            description: Some(
                "Wire-speed CQRS GraphQL mutation gateway and asynchronous event dispatch contracts. Conforms strictly to AsyncAPI 3.0 and CNCF CloudEvents 1.0."
                    .to_string(),
            ),
        },
        default_content_type: Some("application/json".to_string()),
        servers,
        channels,
        operations,
        components,
    }
}

/// Channel bindings builder based on broker method
fn build_channel_bindings(broker_method: &str, address: &str) -> Option<Value> {
    match broker_method {
        "nats" | "nats-jetstream" => Some(json!({
            "nats": {
                "subject": address,
                "bindingVersion": "0.1.0"
            }
        })),
        "kafka" | "redpanda" | "kafka-cluster" => Some(json!({
            "kafka": {
                "topic": format!("spectra.{}", address.replace(':', ".")),
                "partitions": 1,
                "bindingVersion": "0.5.0"
            }
        })),
        "redis" | "redis_streams" | "redis-streams" | "valkey" | "dragonfly" => Some(json!({
            "redis": {
                "channel": format!("spectra:{}", address.replace('.', ":"))
            }
        })),
        _ => None,
    }
}

/// Helper to convert a string to PascalCase for clean Schema IDs
fn to_pascal_case(s: &str) -> String {
    let mut result = String::new();
    let mut capitalize_next = true;
    for c in s.chars() {
        if c == '_' || c == '-' || c == '.' {
            capitalize_next = true;
        } else if capitalize_next {
            result.push(c.to_ascii_uppercase());
            capitalize_next = false;
        } else {
            result.push(c);
        }
    }
    result
}

/// Maps GraphQL scalar names to standard JSON Schema types
pub fn scalar_to_json_schema(name: &str) -> Value {
    match name {
        "String" => json!({ "type": "string" }),
        "Int" => json!({ "type": "integer" }),
        "Float" => json!({ "type": "number" }),
        "Boolean" => json!({ "type": "boolean" }),
        "ID" => json!({ "type": "string", "format": "uuid", "description": "Unique identifier / UUID" }),
        "DateTime" | "Date" | "Timestamp" => json!({ "type": "string", "format": "date-time" }),
        "UUID" => json!({ "type": "string", "format": "uuid" }),
        "URI" | "URL" => json!({ "type": "string", "format": "uri" }),
        "Email" => json!({ "type": "string", "format": "email" }),
        "JSON" | "JSONObject" | "Any" => json!({ "type": "object", "additionalProperties": true }),
        other => json!({
            "type": "string",
            "description": format!("GraphQL scalar {}", other)
        }),
    }
}

/// Recursively resolves a GraphQL introspection Type reference into a JSON Schema
fn resolve_introspection_type(
    type_ref: &Value,
    types_map: &HashMap<String, &Value>,
    schemas_out: &mut BTreeMap<String, Value>,
) -> (Value, bool) {
    let kind = type_ref.get("kind").and_then(|k| k.as_str()).unwrap_or("");
    match kind {
        "NON_NULL" => {
            if let Some(inner) = type_ref.get("ofType") {
                let (schema, _) = resolve_introspection_type(inner, types_map, schemas_out);
                (schema, true)
            } else {
                (json!({ "type": "string" }), true)
            }
        }
        "LIST" => {
            if let Some(inner) = type_ref.get("ofType") {
                let (item_schema, _) = resolve_introspection_type(inner, types_map, schemas_out);
                (json!({ "type": "array", "items": item_schema }), false)
            } else {
                (json!({ "type": "array" }), false)
            }
        }
        "SCALAR" => {
            let name = type_ref.get("name").and_then(|n| n.as_str()).unwrap_or("String");
            (scalar_to_json_schema(name), false)
        }
        "ENUM" => {
            let name = type_ref.get("name").and_then(|n| n.as_str()).unwrap_or("");
            if let Some(type_def) = types_map.get(name) {
                let values: Vec<Value> = type_def
                    .get("enumValues")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|ev| ev.get("name").and_then(|n| n.as_str()))
                            .map(Value::from)
                            .collect()
                    })
                    .unwrap_or_default();
                if !values.is_empty() {
                    return (json!({ "type": "string", "enum": values }), false);
                }
            }
            (json!({ "type": "string" }), false)
        }
        "INPUT_OBJECT" => {
            let name = type_ref.get("name").and_then(|n| n.as_str()).unwrap_or("");
            let schema_id = to_pascal_case(name);

            // Register input object schema in components if not present
            if !schemas_out.contains_key(&schema_id) {
                if let Some(type_def) = types_map.get(name) {
                    // Insert sentinel placeholder first to prevent infinite recursion on self-referential InputObjects
                    schemas_out.insert(schema_id.clone(), json!({ "type": "object" }));

                    let mut properties = serde_json::Map::new();
                    let mut required = Vec::new();

                    if let Some(input_fields) = type_def.get("inputFields").and_then(|f| f.as_array()) {
                        for field in input_fields {
                            if let Some(field_name) = field.get("name").and_then(|n| n.as_str()) {
                                if let Some(field_type) = field.get("type") {
                                    let (field_schema, is_req) =
                                        resolve_introspection_type(field_type, types_map, schemas_out);
                                    properties.insert(field_name.to_string(), field_schema);
                                    if is_req {
                                        required.push(Value::from(field_name));
                                    }
                                }
                            }
                        }
                    }

                    let mut input_schema = json!({
                        "type": "object",
                        "description": type_def.get("description").and_then(|d| d.as_str()).unwrap_or(""),
                        "properties": properties
                    });
                    if !required.is_empty() {
                        if let Some(obj) = input_schema.as_object_mut() {
                            obj.insert("required".to_string(), Value::Array(required));
                        }
                    }
                    schemas_out.insert(schema_id.clone(), input_schema);
                }
            }

            (json!({ "$ref": format!("#/components/schemas/{}", schema_id) }), false)
        }
        _ => (json!({ "type": "string" }), false),
    }
}

/// Extracts mutation argument schemas from GraphQL Introspection JSON
pub fn extract_schemas_from_introspection(
    introspection_json: &Value,
    schemas_out: &mut BTreeMap<String, Value>,
) -> HashMap<String, Value> {
    let mut result = HashMap::new();

    let schema_root = if let Some(data) = introspection_json.get("data") {
        data.get("__schema")
    } else {
        introspection_json.get("__schema")
    };

    let Some(schema) = schema_root else {
        return result;
    };

    // Index all types by name
    let mut types_map = HashMap::new();
    if let Some(types) = schema.get("types").and_then(|t| t.as_array()) {
        for t in types {
            if let Some(name) = t.get("name").and_then(|n| n.as_str()) {
                types_map.insert(name.to_string(), t);
            }
        }
    }

    // Process mutation fields
    let mutation_fields = schema
        .get("mutationType")
        .and_then(|m| m.get("fields"))
        .and_then(|f| f.as_array());

    if let Some(fields) = mutation_fields {
        for field in fields {
            let field_name = match field.get("name").and_then(|n| n.as_str()) {
                Some(n) if !n.is_empty() => n,
                _ => continue,
            };

            let mut properties = serde_json::Map::new();
            let mut required = Vec::new();

            if let Some(args) = field.get("args").and_then(|a| a.as_array()) {
                for arg in args {
                    if let Some(arg_name) = arg.get("name").and_then(|n| n.as_str()) {
                        if let Some(arg_type) = arg.get("type") {
                            let (arg_schema, is_req) =
                                resolve_introspection_type(arg_type, &types_map, schemas_out);
                            properties.insert(arg_name.to_string(), arg_schema);
                            if is_req {
                                required.push(Value::from(arg_name));
                            }
                        }
                    }
                }
            }

            let mut data_schema = json!({
                "type": "object",
                "description": field.get("description").and_then(|d| d.as_str()).unwrap_or(""),
                "properties": properties
            });

            if !required.is_empty() {
                if let Some(obj) = data_schema.as_object_mut() {
                    obj.insert("required".to_string(), Value::Array(required));
                }
            }

            result.insert(field_name.to_string(), data_schema);
        }
    }

    result
}

/// Resolves an apollo-parser CST Type node to JSON Schema
fn resolve_cst_type(
    ty: &apollo_parser::cst::Type,
    input_types: &HashMap<String, apollo_parser::cst::InputObjectTypeDefinition>,
    enum_types: &HashMap<String, Vec<String>>,
    schemas_out: &mut BTreeMap<String, Value>,
) -> (Value, bool) {
    use apollo_parser::cst::Type;
    match ty {
        Type::NonNullType(nn) => {
            if let Some(named) = nn.named_type() {
                let name = named.name().map(|n| n.text().to_string()).unwrap_or_default();
                let schema = resolve_cst_named_type(&name, input_types, enum_types, schemas_out);
                (schema, true)
            } else if let Some(list) = nn.list_type() {
                if let Some(inner) = list.ty() {
                    let (item_schema, _) = resolve_cst_type(&inner, input_types, enum_types, schemas_out);
                    (json!({ "type": "array", "items": item_schema }), true)
                } else {
                    (json!({ "type": "array" }), true)
                }
            } else {
                (json!({ "type": "string" }), true)
            }
        }
        Type::ListType(list) => {
            if let Some(inner) = list.ty() {
                let (item_schema, _) = resolve_cst_type(&inner, input_types, enum_types, schemas_out);
                (json!({ "type": "array", "items": item_schema }), false)
            } else {
                (json!({ "type": "array" }), false)
            }
        }
        Type::NamedType(named) => {
            let name = named.name().map(|n| n.text().to_string()).unwrap_or_default();
            let schema = resolve_cst_named_type(&name, input_types, enum_types, schemas_out);
            (schema, false)
        }
    }
}

/// Helper for named CST types (scalars, enums, or input objects)
fn resolve_cst_named_type(
    name: &str,
    input_types: &HashMap<String, apollo_parser::cst::InputObjectTypeDefinition>,
    enum_types: &HashMap<String, Vec<String>>,
    schemas_out: &mut BTreeMap<String, Value>,
) -> Value {
    if let Some(input_def) = input_types.get(name) {
        let schema_id = to_pascal_case(name);
        if !schemas_out.contains_key(&schema_id) {
            // Insert sentinel placeholder first to prevent infinite recursion on self-referential InputObjects
            schemas_out.insert(schema_id.clone(), json!({ "type": "object" }));

            let mut properties = serde_json::Map::new();
            let mut required = Vec::new();

            if let Some(fields_def) = input_def.input_fields_definition() {
                for input_val in fields_def.input_value_definitions() {
                    if let Some(arg_name) = input_val.name() {
                        let arg_str = arg_name.text().to_string();
                        if let Some(arg_type) = input_val.ty() {
                            let (schema, is_req) = resolve_cst_type(&arg_type, input_types, enum_types, schemas_out);
                            properties.insert(arg_str.clone(), schema);
                            if is_req {
                                required.push(Value::from(arg_str));
                            }
                        }
                    }
                }
            }

            let mut input_schema = json!({
                "type": "object",
                "properties": properties
            });
            if !required.is_empty() {
                if let Some(obj) = input_schema.as_object_mut() {
                    obj.insert("required".to_string(), Value::Array(required));
                }
            }
            schemas_out.insert(schema_id.clone(), input_schema);
        }
        json!({ "$ref": format!("#/components/schemas/{}", schema_id) })
    } else if let Some(variants) = enum_types.get(name) {
        if !variants.is_empty() {
            json!({ "type": "string", "enum": variants })
        } else {
            json!({ "type": "string" })
        }
    } else {
        scalar_to_json_schema(name)
    }
}

/// Extracts mutation argument schemas from GraphQL SDL (Schema Definition Language)
pub fn extract_schemas_from_sdl(
    sdl: &str,
    schemas_out: &mut BTreeMap<String, Value>,
) -> HashMap<String, Value> {
    use apollo_parser::cst::Definition;
    let mut result = HashMap::new();

    let parser = apollo_parser::Parser::new(sdl);
    let ast = parser.parse();
    let doc = ast.document();

    // 1. Index input object and enum definitions
    let mut input_types = HashMap::new();
    let mut enum_types: HashMap<String, Vec<String>> = HashMap::new();
    for def in doc.definitions() {
        match &def {
            Definition::InputObjectTypeDefinition(input) => {
                if let Some(name) = input.name() {
                    input_types.insert(name.text().to_string(), input.clone());
                }
            }
            Definition::EnumTypeDefinition(enum_def) => {
                if let Some(name) = enum_def.name() {
                    let mut values = Vec::new();
                    if let Some(vals_def) = enum_def.enum_values_definition() {
                        for val in vals_def.enum_value_definitions() {
                            if let Some(ev) = val.enum_value() {
                                if let Some(n) = ev.name() {
                                    values.push(n.text().to_string());
                                }
                            }
                        }
                    }
                    enum_types.entry(name.text().to_string()).or_default().extend(values);
                }
            }
            Definition::EnumTypeExtension(enum_ext) => {
                if let Some(name) = enum_ext.name() {
                    let mut values = Vec::new();
                    if let Some(vals_def) = enum_ext.enum_values_definition() {
                        for val in vals_def.enum_value_definitions() {
                            if let Some(ev) = val.enum_value() {
                                if let Some(n) = ev.name() {
                                    values.push(n.text().to_string());
                                }
                            }
                        }
                    }
                    enum_types.entry(name.text().to_string()).or_default().extend(values);
                }
            }
            _ => {}
        }
    }

    // 2. Locate Mutation object definition & extensions
    for def in doc.definitions() {
        let fields_def_opt = match def {
            Definition::ObjectTypeDefinition(obj) => {
                let is_mutation = obj
                    .name()
                    .map(|n| n.text().eq_ignore_ascii_case("Mutation"))
                    .unwrap_or(false);
                if is_mutation { obj.fields_definition() } else { None }
            }
            Definition::ObjectTypeExtension(ext) => {
                let is_mutation = ext
                    .name()
                    .map(|n| n.text().eq_ignore_ascii_case("Mutation"))
                    .unwrap_or(false);
                if is_mutation { ext.fields_definition() } else { None }
            }
            _ => None,
        };

        if let Some(fields_def) = fields_def_opt {
            for field in fields_def.field_definitions() {
                let field_name = match field.name() {
                    Some(n) => n.text().to_string(),
                    None => continue,
                };

                let mut properties = serde_json::Map::new();
                let mut required = Vec::new();

                if let Some(args_def) = field.arguments_definition() {
                    for arg in args_def.input_value_definitions() {
                        if let Some(arg_name) = arg.name() {
                            let arg_str = arg_name.text().to_string();
                            if let Some(arg_type) = arg.ty() {
                                let (arg_schema, is_req) =
                                    resolve_cst_type(&arg_type, &input_types, &enum_types, schemas_out);
                                properties.insert(arg_str.clone(), arg_schema);
                                if is_req {
                                    required.push(Value::from(arg_str));
                                }
                            }
                        }
                    }
                }

                let mut data_schema = json!({
                    "type": "object",
                    "properties": properties
                });
                if !required.is_empty() {
                    if let Some(obj) = data_schema.as_object_mut() {
                        obj.insert("required".to_string(), Value::Array(required));
                    }
                }

                result.insert(field_name, data_schema);
            }
        }
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_asyncapi_generator_empty_routes() {
        let routes = HashMap::new();
        let apps = vec![];
        let doc = generate_asyncapi_document(&routes, "nats", "localhost:4222", &apps, None, None);

        assert_eq!(doc.asyncapi, "3.0.0");
        assert_eq!(doc.info.title, "SpectraGQL Event API");
        assert_eq!(doc.servers.len(), 1);
        assert_eq!(doc.servers["primaryBroker"].protocol, "nats");
        assert_eq!(doc.channels.len(), 0);
        assert_eq!(doc.operations.len(), 0);
        assert!(doc.components.schemas.contains_key("CloudEventsHeaders"));
        assert!(doc.components.schemas.contains_key("CommandReceipt"));
    }

    #[test]
    fn test_asyncapi_generator_mode_b_routes() {
        let mut routes = HashMap::new();
        routes.insert(
            "record_vote_route".to_string(),
            SpectraRouteConfig {
                operation: "recordVote".to_string(),
                mode: ExecutionStrategy::AsyncCommandReceipt,
                enabled: true,
                upstream: None,
                receipt_status: "ACCEPTED".to_string(),
                interceptors: vec![],
                dispatch_policy: None,
            },
        );
        routes.insert(
            "sync_route".to_string(),
            SpectraRouteConfig {
                operation: "getUser".to_string(),
                mode: ExecutionStrategy::SyncUpstreamExecution,
                enabled: true,
                upstream: Some("default".to_string()),
                receipt_status: "ACCEPTED".to_string(),
                interceptors: vec![],
                dispatch_policy: None,
            },
        );

        let apps = vec![SpectraAppSummary {
            id: "voting_app".to_string(),
            name: "Voting Platform".to_string(),
            domains: vec!["vote.example.com".to_string()],
            upstream: "default".to_string(),
        }];

        let doc = generate_asyncapi_document(&routes, "kafka", "redpanda:9092", &apps, None, None);

        assert_eq!(doc.info.title, "Voting Platform Event API");
        assert_eq!(doc.servers["primaryBroker"].protocol, "kafka");
        assert_eq!(doc.servers["primaryBroker"].host, "redpanda:9092");

        // Sync route should NOT be in AsyncAPI (only Mode B)
        assert_eq!(doc.channels.len(), 2); // 1 command channel + 1 rejection audit channel
        assert!(doc.channels.contains_key("mutationRecordVote"));
        assert!(doc.channels.contains_key("rejectedRecordVote"));

        let ch = &doc.channels["mutationRecordVote"];
        assert_eq!(ch.address, "mutation.recordvote");
        assert_eq!(ch.messages["command"].ref_path, "#/components/messages/RecordVoteCommand");

        // Operations: publishRecordVoteCommand, consumeRecordVoteCommand, publishRecordVoteRejection
        assert_eq!(doc.operations.len(), 3);
        assert_eq!(doc.operations["publishRecordVoteCommand"].action, "send");
        assert_eq!(doc.operations["consumeRecordVoteCommand"].action, "receive");
        assert_eq!(doc.operations["publishRecordVoteRejection"].action, "send");

        // Components
        assert!(doc.components.messages.contains_key("RecordVoteCommand"));
        assert!(doc.components.schemas.contains_key("RecordVoteData"));
        assert!(doc.components.schemas.contains_key("RecordVoteCloudEvent"));
    }

    #[test]
    fn test_extract_schemas_from_introspection() {
        let introspection_json = json!({
            "data": {
                "__schema": {
                    "mutationType": {
                        "fields": [
                            {
                                "name": "recordVote",
                                "description": "Cast a candidate vote",
                                "args": [
                                    {
                                        "name": "candidateId",
                                        "description": "Candidate ID",
                                        "type": {
                                            "kind": "NON_NULL",
                                            "ofType": { "kind": "SCALAR", "name": "ID" }
                                        }
                                    },
                                    {
                                        "name": "count",
                                        "description": "Vote count",
                                        "type": { "kind": "SCALAR", "name": "Int" }
                                    },
                                    {
                                        "name": "options",
                                        "type": {
                                            "kind": "INPUT_OBJECT",
                                            "name": "VoteOptionsInput"
                                        }
                                    }
                                ]
                            }
                        ]
                    },
                    "types": [
                        {
                            "kind": "INPUT_OBJECT",
                            "name": "VoteOptionsInput",
                            "description": "Additional voting options",
                            "inputFields": [
                                {
                                    "name": "anonymous",
                                    "type": {
                                        "kind": "NON_NULL",
                                        "ofType": { "kind": "SCALAR", "name": "Boolean" }
                                    }
                                }
                            ]
                        }
                    ]
                }
            }
        });

        let mut schemas = BTreeMap::new();
        let mutation_schemas = extract_schemas_from_introspection(&introspection_json, &mut schemas);

        assert!(mutation_schemas.contains_key("recordVote"));
        let rv_schema = &mutation_schemas["recordVote"];
        assert_eq!(rv_schema["type"], "object");
        assert_eq!(rv_schema["properties"]["candidateId"]["type"], "string");
        assert_eq!(rv_schema["properties"]["candidateId"]["format"], "uuid");
        assert_eq!(rv_schema["properties"]["count"]["type"], "integer");
        assert_eq!(rv_schema["required"], json!(["candidateId"]));

        // Input object schema registered in components.schemas
        assert!(schemas.contains_key("VoteOptionsInput"));
        assert_eq!(schemas["VoteOptionsInput"]["properties"]["anonymous"]["type"], "boolean");
        assert_eq!(schemas["VoteOptionsInput"]["required"], json!(["anonymous"]));
    }

    #[test]
    fn test_extract_schemas_from_sdl() {
        let sdl = r#"
            input VoterProfileInput {
                region: String!
                age: Int
            }

            type Mutation {
                registerVoter(voterId: ID!, profile: VoterProfileInput!): CommandReceipt!
            }
        "#;

        let mut schemas = BTreeMap::new();
        let mutation_schemas = extract_schemas_from_sdl(sdl, &mut schemas);

        assert!(mutation_schemas.contains_key("registerVoter"));
        let reg_schema = &mutation_schemas["registerVoter"];
        assert_eq!(reg_schema["properties"]["voterId"]["format"], "uuid");
        assert_eq!(reg_schema["properties"]["profile"]["$ref"], "#/components/schemas/VoterProfileInput");
        assert_eq!(reg_schema["required"], json!(["voterId", "profile"]));

        assert!(schemas.contains_key("VoterProfileInput"));
        assert_eq!(schemas["VoterProfileInput"]["properties"]["region"]["type"], "string");
        assert_eq!(schemas["VoterProfileInput"]["properties"]["age"]["type"], "integer");
        assert_eq!(schemas["VoterProfileInput"]["required"], json!(["region"]));
    }

    #[test]
    fn test_asyncapi_recursive_input_object_no_stack_overflow() {
        // 1. Self-referential and mutually recursive InputObjects in SDL
        let sdl = r#"
            input FilterInput {
                field: String!
                and: [FilterInput!]
                not: FilterInput
                group: FilterGroupInput
            }

            input FilterGroupInput {
                root: FilterInput!
            }

            type Mutation {
                archiveRecords(filter: FilterInput!): CommandReceipt!
            }
        "#;

        let mut sdl_schemas = BTreeMap::new();
        let mutation_schemas = extract_schemas_from_sdl(sdl, &mut sdl_schemas);
        assert!(mutation_schemas.contains_key("archiveRecords"));
        assert!(sdl_schemas.contains_key("FilterInput"));
        assert!(sdl_schemas.contains_key("FilterGroupInput"));
        assert_eq!(
            sdl_schemas["FilterInput"]["properties"]["not"]["$ref"],
            "#/components/schemas/FilterInput"
        );
        assert_eq!(
            sdl_schemas["FilterInput"]["properties"]["and"]["items"]["$ref"],
            "#/components/schemas/FilterInput"
        );

        // 2. Self-referential InputObject in Introspection JSON
        let introspection_json = json!({
            "data": {
                "__schema": {
                    "mutationType": {
                        "fields": [
                            {
                                "name": "archiveRecords",
                                "args": [
                                    {
                                        "name": "filter",
                                        "type": {
                                            "kind": "NON_NULL",
                                            "ofType": { "kind": "INPUT_OBJECT", "name": "FilterInput" }
                                        }
                                    }
                                ]
                            }
                        ]
                    },
                    "types": [
                        {
                            "kind": "INPUT_OBJECT",
                            "name": "FilterInput",
                            "inputFields": [
                                {
                                    "name": "field",
                                    "type": {
                                        "kind": "NON_NULL",
                                        "ofType": { "kind": "SCALAR", "name": "String" }
                                    }
                                },
                                {
                                    "name": "not",
                                    "type": { "kind": "INPUT_OBJECT", "name": "FilterInput" }
                                }
                            ]
                        }
                    ]
                }
            }
        });

        let mut intro_schemas = BTreeMap::new();
        let intro_mutations = extract_schemas_from_introspection(&introspection_json, &mut intro_schemas);
        assert!(intro_mutations.contains_key("archiveRecords"));
        assert!(intro_schemas.contains_key("FilterInput"));
        assert_eq!(
            intro_schemas["FilterInput"]["properties"]["not"]["$ref"],
            "#/components/schemas/FilterInput"
        );
    }

    #[test]
    fn test_asyncapi_sdl_enums_and_mutation_extensions() {
        let sdl = r#"
            enum PriorityLevel {
                LOW
                MEDIUM
                HIGH
            }

            extend enum PriorityLevel {
                CRITICAL
            }

            type Mutation {
                createTicket(title: String!, priority: PriorityLevel!): CommandReceipt!
            }

            extend type Mutation {
                escalateTicket(ticketId: ID!, priority: PriorityLevel!): CommandReceipt!
            }
        "#;

        let mut schemas = BTreeMap::new();
        let mutation_schemas = extract_schemas_from_sdl(sdl, &mut schemas);

        assert!(mutation_schemas.contains_key("createTicket"));
        assert!(mutation_schemas.contains_key("escalateTicket"));

        let priority_schema = &mutation_schemas["escalateTicket"]["properties"]["priority"];
        assert_eq!(priority_schema["type"], "string");
        assert_eq!(priority_schema["enum"], json!(["LOW", "MEDIUM", "HIGH", "CRITICAL"]));
    }

    #[test]
    fn test_asyncapi_excludes_disabled_routes() {
        let mut routes = HashMap::new();
        routes.insert(
            "enabled_route".to_string(),
            SpectraRouteConfig {
                operation: "activeMutation".to_string(),
                mode: ExecutionStrategy::AsyncCommandReceipt,
                enabled: true,
                upstream: None,
                receipt_status: "ACCEPTED".to_string(),
                interceptors: vec![],
                dispatch_policy: None,
            },
        );
        routes.insert(
            "disabled_deploy_route".to_string(),
            SpectraRouteConfig {
                operation: "deployFluxcell".to_string(),
                mode: ExecutionStrategy::AsyncCommandReceipt,
                enabled: false,
                upstream: None,
                receipt_status: "ACCEPTED".to_string(),
                interceptors: vec![],
                dispatch_policy: None,
            },
        );

        let doc = generate_asyncapi_document(&routes, "nats", "localhost:4222", &[], None, None);
        assert!(doc.channels.contains_key("mutationActiveMutation"));
        assert!(
            !doc.channels.contains_key("mutationDeployFluxcell"),
            "Disabled route must not be exposed in AsyncAPI channels"
        );
    }
}
