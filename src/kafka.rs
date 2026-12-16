use std::{
    collections::BTreeMap,
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::StreamExt;
use rskafka::{
    client::{
        Client,
        consumer::{StartOffset, StreamConsumerBuilder},
        partition::{Compression, OffsetAt, PartitionClient, UnknownTopicHandling},
    },
    record::{Record, RecordAndOffset},
};
use serde_json::{Value, json};
use sipa_plugin_sdk::{
    ClientPlugin, FormSchema, KERNEL_API_VERSION, OperationKind, OperationSpec, Payload,
    PluginCapability, PluginCategory, PluginError, PluginManifest, PluginRequest, PluginResponse,
    PluginStream, PluginUiDefinition, StreamCommand, StreamEvent, ValueMap,
};
use tokio::{sync::mpsc, time::timeout};

use crate::{
    config::{Connection, integer, invalid, required_text, text},
    ui,
};

pub const PLUGIN_ID: &str = "sipa.kafka";
pub const LIST_TOPICS: &str = "list_topics";
pub const PRODUCE: &str = "produce";
pub const CONSUME: &str = "consume";

pub struct KafkaPlugin;

#[async_trait]
impl ClientPlugin for KafkaPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: PLUGIN_ID.into(),
            name: "Kafka".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            description: "Browse topics, publish records, and read a topic partition".into(),
            category: PluginCategory::Messaging,
            accent_color: "#e99750".into(),
            capabilities: vec![
                PluginCapability::RequestResponse,
                PluginCapability::Streaming,
                PluginCapability::PubSub,
            ],
            kernel_api_version: KERNEL_API_VERSION,
            operations: vec![
                operation(
                    LIST_TOPICS,
                    "List topics",
                    "Show topic names and partitions",
                    OperationKind::RequestResponse,
                    FormSchema::default(),
                ),
                operation(
                    PRODUCE,
                    "Publish record",
                    "Publish a record to a topic partition",
                    OperationKind::RequestResponse,
                    ui::publish_schema(),
                ),
                operation(
                    CONSUME,
                    "Consume records",
                    "Read records from a topic partition",
                    OperationKind::Stream,
                    ui::consume_schema(),
                ),
            ],
        }
    }

    fn connection_schema(&self) -> FormSchema {
        ui::connection_schema()
    }

    fn ui_definition(&self) -> PluginUiDefinition {
        ui::definition()
    }

    async fn update_editor(
        &self,
        update: sipa_plugin_sdk::ui::EditorUpdate,
    ) -> Result<sipa_plugin_sdk::ui::EditorState, PluginError> {
        ui::update_editor(update)
    }

    async fn execute(&self, request: PluginRequest) -> Result<PluginResponse, PluginError> {
        let prepared = match request.operation_id.as_str() {
            LIST_TOPICS => None,
            PRODUCE => Some((
                Target::parse(&request.params)?,
                build_record(&request.params)?,
            )),
            _ => return Err(PluginError::UnsupportedOperation(request.operation_id)),
        };
        let connection = Connection::parse(&request.connection)?;
        let started = Instant::now();
        deadline(connection.timeout, async move {
            let client = connection.connect().await?;
            match prepared {
                Some((target, record)) => publish(&client, target, record, started).await,
                None => list_topics(&client, started).await,
            }
        })
        .await
    }

    async fn open_stream(&self, request: PluginRequest) -> Result<PluginStream, PluginError> {
        if request.operation_id != CONSUME {
            return Err(PluginError::UnsupportedOperation(request.operation_id));
        }
        let connection = Connection::parse(&request.connection)?;
        let target = Target::parse(&request.params)?;
        let start = read_offset(&request.params)?;
        let (partition, offset) = deadline(connection.timeout, async {
            let client = connection.connect().await?;
            let partition = Arc::new(target.partition(&client).await?);
            let offset = match start {
                StartOffset::Earliest => partition
                    .get_offset(OffsetAt::Earliest)
                    .await
                    .map_err(execution_error)?,
                StartOffset::Latest => partition
                    .get_offset(OffsetAt::Latest)
                    .await
                    .map_err(execution_error)?,
                StartOffset::At(offset) => offset,
            };
            Ok((partition, offset))
        })
        .await?;
        Ok(consume(target, partition, offset))
    }
}

fn operation(
    id: &str,
    label: &str,
    description: &str,
    kind: OperationKind,
    input_schema: FormSchema,
) -> OperationSpec {
    OperationSpec {
        id: id.into(),
        label: label.into(),
        description: description.into(),
        kind,
        input_schema,
    }
}

struct Target {
    topic: String,
    partition: i32,
}

impl Target {
    fn parse(fields: &ValueMap) -> Result<Self, PluginError> {
        Ok(Self {
            topic: required_text(fields, "topic")?.into(),
            partition: i32::try_from(integer(fields, "partition", 0)?)
                .map_err(|_| invalid("Partition must fit in a signed 32-bit integer"))?,
        })
    }

    async fn partition(&self, client: &Client) -> Result<PartitionClient, PluginError> {
        client
            .partition_client(&self.topic, self.partition, UnknownTopicHandling::Error)
            .await
            .map_err(execution_error)
    }

    fn metadata(&self) -> BTreeMap<String, String> {
        [
            ("topic".into(), self.topic.clone()),
            ("partition".into(), self.partition.to_string()),
        ]
        .into()
    }
}

fn build_record(fields: &ValueMap) -> Result<Record, PluginError> {
    let key = fields
        .get("key")
        .and_then(|value| value.as_bytes())
        .filter(|value| !value.is_empty());
    let value = match text(fields, "value_encoding").unwrap_or("text") {
        "tombstone" => {
            if key.is_none() {
                return Err(invalid("A tombstone requires a nonempty record key"));
            }
            None
        }
        "text" => Some(
            fields
                .get("value")
                .and_then(|value| value.as_bytes())
                .unwrap_or_default()
                .to_vec(),
        ),
        "base64" => Some(
            STANDARD
                .decode(text(fields, "value").unwrap_or_default().trim())
                .map_err(|_| invalid("The record value is not valid Base64"))?,
        ),
        _ => return Err(invalid("Unknown record value encoding")),
    };

    let mut headers = BTreeMap::new();
    for (name, value) in fields
        .get("headers")
        .and_then(|value| value.as_key_values())
        .unwrap_or_default()
    {
        let name = name.trim();
        if name.is_empty() {
            return Err(invalid("Header names cannot be empty"));
        }
        if headers
            .insert(name.to_owned(), value.as_bytes().to_vec())
            .is_some()
        {
            return Err(invalid(format!("Duplicate header name: {name}")));
        }
    }
    Ok(Record {
        key: key.map(<[u8]>::to_vec),
        value,
        headers,
        timestamp: chrono::Utc::now(),
    })
}

fn read_offset(fields: &ValueMap) -> Result<StartOffset, PluginError> {
    match text(fields, "start").unwrap_or("latest") {
        "earliest" => Ok(StartOffset::Earliest),
        "latest" => Ok(StartOffset::Latest),
        "offset" => required_text(fields, "offset")?
            .parse::<i64>()
            .ok()
            .filter(|offset| *offset >= 0)
            .map(StartOffset::At)
            .ok_or_else(|| invalid("Enter a nonnegative Kafka offset")),
        _ => Err(invalid("Unknown starting offset")),
    }
}

async fn list_topics(client: &Client, started: Instant) -> Result<PluginResponse, PluginError> {
    let mut topics = client.list_topics().await.map_err(execution_error)?;
    topics.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    let payload = topics
        .iter()
        .map(|topic| {
            json!({
                "topic": topic.name,
                "partitions": topic.partitions,
            })
        })
        .collect::<Vec<_>>();
    Ok(response(
        "Topics listed",
        BTreeMap::new(),
        json!(payload),
        started,
    ))
}

async fn publish(
    client: &Client,
    target: Target,
    record: Record,
    started: Instant,
) -> Result<PluginResponse, PluginError> {
    let bytes = record.value.as_ref().map_or(0, Vec::len);
    let partition = target.partition(client).await?;
    let offsets = partition
        .produce(vec![record], Compression::NoCompression)
        .await
        .map_err(execution_error)?;
    let offset = offsets
        .first()
        .ok_or_else(|| PluginError::ExecutionFailed("Kafka returned no record offset".into()))?;
    let mut metadata = target.metadata();
    metadata.insert("offset".into(), offset.to_string());
    Ok(response(
        "Record published",
        metadata,
        json!({
            "topic": target.topic,
            "partition": target.partition,
            "offset": offset,
            "value_bytes": bytes,
        }),
        started,
    ))
}

fn consume(target: Target, partition: Arc<PartitionClient>, offset: i64) -> PluginStream {
    let (command_tx, mut commands) = mpsc::channel(8);
    let (events, event_rx) = mpsc::channel(16);
    tokio::spawn(async move {
        let mut stream = StreamConsumerBuilder::new(partition, StartOffset::At(offset)).build();
        let mut metadata = target.metadata();
        metadata.insert("start_offset".into(), offset.to_string());
        if events
            .send(StreamEvent::Connected { metadata })
            .await
            .is_err()
        {
            return;
        }

        let reason = loop {
            tokio::select! {
                biased;
                _ = events.closed() => return,
                command = commands.recv() => match command {
                    Some(StreamCommand::Close { reason }) => break reason,
                    None => break None,
                    Some(StreamCommand::Send { .. }) => {
                        if events.send(StreamEvent::Error {
                            message: "Use Publish record to write to Kafka".into(),
                        }).await.is_err() { return; }
                    }
                    Some(StreamCommand::Ping) => {}
                },
                result = stream.next() => match result {
                    Some(Ok((record, high_watermark))) => {
                        if events.send(record_event(&target, record, high_watermark)).await.is_err() { return; }
                    }
                    Some(Err(error)) => {
                        let message = error.to_string();
                        let _ = events.send(StreamEvent::Error { message: message.clone() }).await;
                        break Some(message);
                    }
                    None => break None,
                }
            }
        };
        let _ = events.send(StreamEvent::Closed { reason }).await;
    });
    PluginStream::new(command_tx, event_rx)
}

fn record_event(target: &Target, item: RecordAndOffset, high_watermark: i64) -> StreamEvent {
    let mut metadata = target.metadata();
    metadata.insert("offset".into(), item.offset.to_string());
    let record = item.record;
    let headers: BTreeMap<_, _> = record
        .headers
        .iter()
        .map(|(name, bytes)| (name, display_bytes(bytes)))
        .collect();
    let payload = json!({
        "topic": target.topic,
        "partition": target.partition,
        "offset": item.offset,
        "high_watermark": high_watermark,
        "timestamp": record.timestamp.to_rfc3339(),
        "key": record.key.as_deref().map(display_bytes),
        "value": record.value.as_deref().map(display_bytes),
        "headers": headers,
    });
    StreamEvent::Message {
        metadata,
        payload: Payload::Json(payload),
    }
}

fn display_bytes(bytes: &[u8]) -> Value {
    match std::str::from_utf8(bytes) {
        Ok(text) => Value::String(text.into()),
        Err(_) => json!({ "encoding": "base64", "data": STANDARD.encode(bytes) }),
    }
}

fn response(
    status: &str,
    metadata: BTreeMap<String, String>,
    payload: Value,
    started: Instant,
) -> PluginResponse {
    PluginResponse {
        status: status.into(),
        ok: true,
        metadata,
        size_bytes: payload.to_string().len(),
        payload: Payload::Json(payload),
        elapsed_ms: started.elapsed().as_millis() as u64,
    }
}

fn execution_error(error: rskafka::client::error::Error) -> PluginError {
    PluginError::ExecutionFailed(error.to_string())
}

async fn deadline<T>(
    duration: Duration,
    call: impl Future<Output = Result<T, PluginError>>,
) -> Result<T, PluginError> {
    timeout(duration, call)
        .await
        .map_err(|_| PluginError::Timeout("Kafka operation timed out".into()))?
}
