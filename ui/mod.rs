use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::json;
use sipa_plugin_sdk::{
    CodeFormat, FieldSpec, FieldType, FieldValue, FormSchema, PluginError, PluginUiDefinition,
    SelectOption, ValueMap,
    ui::{EditorState, EditorUpdate, InteractiveEditor, editor_rows},
};

use crate::{
    config::{DEFAULT_BROKERS, DEFAULT_TIMEOUT_MS, invalid},
    kafka::{CONSUME, LIST_TOPICS, PLUGIN_ID, PRODUCE},
};

const EDITOR_FRAME_BYTES: usize = 8 * 1024 * 1024;
const EDITOR_ENVELOPE_RESERVE: usize = 1024;
const MAX_JSON_BYTES_PER_CHAR: usize = 6;

pub fn definition() -> PluginUiDefinition {
    PluginUiDefinition::slint(
        PLUGIN_ID,
        "KafkaPluginView",
        include_str!("kafka_view.slint"),
    )
    .with_interactive_editor(InteractiveEditor {
        assets: [
            (
                "icons/plus.svg".into(),
                include_str!("icons/plus.svg").into(),
            ),
            (
                "icons/save.svg".into(),
                include_str!("icons/save.svg").into(),
            ),
            (
                "icons/send.svg".into(),
                include_str!("icons/send.svg").into(),
            ),
            (
                "icons/trash.svg".into(),
                include_str!("icons/trash.svg").into(),
            ),
        ]
        .into(),
        display_order: 4,
        details_label: "Metadata".into(),
        count_details: false,
        dump_note: "Plugin metadata and payload".into(),
    })
}

pub fn update_editor(update: EditorUpdate) -> Result<EditorState, PluginError> {
    let mut headers = update.resolve(|request| {
        request
            .params
            .get("headers")
            .and_then(FieldValue::as_key_values)
            .unwrap_or_default()
            .to_vec()
    })?;
    let mut request = update.request;
    if let Some(event) = update.event {
        match event.name.as_str() {
            "operation-changed" => {
                let operation = event.text(0);
                if !matches!(operation.as_str(), LIST_TOPICS | PRODUCE | CONSUME) {
                    return Err(PluginError::UnsupportedOperation(operation));
                }
                request.operation_id = operation;
            }
            "tls-changed" => {
                request
                    .connection
                    .insert("tls".into(), FieldValue::Boolean(event.checked()));
            }
            "field-changed" => {
                let key = event.text(0);
                let fields = match key.as_str() {
                    "brokers" | "client_id" | "timeout_ms" | "authentication" | "username"
                    | "password" => &mut request.connection,
                    "topic" | "partition" | "key" | "value_encoding" | "value" | "start"
                    | "offset" => &mut request.params,
                    _ => return Err(invalid("Unknown Kafka editor field")),
                };
                let text = event.text(1);
                let value = if matches!(key.as_str(), "partition" | "timeout_ms") {
                    match text.parse::<u32>() {
                        Ok(n) => FieldValue::Number(n.into()),
                        Err(_) => FieldValue::Text(text),
                    }
                } else {
                    FieldValue::Text(text)
                };
                fields.insert(key, value);
            }
            "add-header" | "update-header-key" | "update-header-value" | "remove-header" => {
                event.edit_pairs(&mut headers);
                let pairs = headers
                    .iter()
                    .filter(|(key, value)| !key.is_empty() || !value.is_empty())
                    .cloned()
                    .collect();
                request
                    .params
                    .insert("headers".into(), FieldValue::KeyValues(pairs));
            }
            _ => return Err(invalid("Unknown Kafka editor event")),
        }
    }
    let conn = &request.connection;
    let params = &request.params;
    let properties = json!({
        "operation": request.operation_id,
        "brokers": field(conn, "brokers", DEFAULT_BROKERS),
        "client-id": field(conn, "client_id", "sipa"),
        "tls": conn.get("tls").and_then(FieldValue::as_bool).unwrap_or(false),
        "authentication": field(conn, "authentication", "none"),
        "username": field(conn, "username", ""),
        "password": field(conn, "password", ""),
        "timeout-ms": field(conn, "timeout_ms", DEFAULT_TIMEOUT_MS),
        "topic": field(params, "topic", ""),
        "partition": field(params, "partition", "0"),
        "record-key": field(params, "key", ""),
        "value-encoding": field(params, "value_encoding", "text"),
        "headers": editor_rows(&headers),
        "start-position": field(params, "start", "latest"),
        "offset": field(params, "offset", ""),
    });
    let mut state = EditorState::new(request, headers, properties)?;
    let state_bytes = serde_json::to_vec(&state)
        .map_err(|err| PluginError::Serialization(err.to_string()))?
        .len();
    let remaining = EDITOR_FRAME_BYTES
        .checked_sub(state_bytes + EDITOR_ENVELOPE_RESERVE)
        .ok_or_else(|| invalid("This request is too large for the Kafka editor"))?;
    let limit = (remaining / MAX_JSON_BYTES_PER_CHAR).min(1024 * 1024);
    let mut value = field(&state.request.params, "value", "");
    let mut large_value_bytes = 0;
    if value.chars().count() > limit {
        large_value_bytes = value.len();
        value = String::new();
    }
    state.properties.insert("value-limit".into(), json!(limit));
    state
        .properties
        .insert("large-value-bytes".into(), json!(large_value_bytes));
    state
        .properties
        .insert("record-value".into(), serde_json::Value::String(value));
    Ok(state)
}

fn field(fields: &ValueMap, key: &str, default: impl ToString) -> String {
    match fields.get(key) {
        Some(FieldValue::Text(value)) => value.clone(),
        Some(FieldValue::Number(value)) => value.to_string(),
        Some(FieldValue::Bytes(value)) => STANDARD.encode(value),
        Some(FieldValue::Json(value)) => value.to_string(),
        _ => default.to_string(),
    }
}

pub fn connection_schema() -> FormSchema {
    FormSchema::new(vec![
        FieldSpec::new("brokers", "Bootstrap brokers", FieldType::Text)
            .required()
            .with_default(FieldValue::Text(DEFAULT_BROKERS.into()))
            .with_placeholder("broker1:9092, broker2:9092"),
        FieldSpec::new("client_id", "Client ID", FieldType::Text)
            .with_default(FieldValue::Text("sipa".into())),
        FieldSpec::new("tls", "Use TLS", FieldType::Boolean)
            .with_default(FieldValue::Boolean(false)),
        select(
            "authentication",
            "Authentication",
            "none",
            [
                ("none", "None"),
                ("plain", "SASL PLAIN"),
                ("scram-sha-256", "SASL SCRAM-SHA-256"),
                ("scram-sha-512", "SASL SCRAM-SHA-512"),
            ],
        ),
        FieldSpec::new("username", "SASL username", FieldType::Text),
        FieldSpec::new("password", "SASL password", FieldType::Secret),
        FieldSpec::new("timeout_ms", "Request timeout (ms)", FieldType::Number)
            .with_default(FieldValue::Number(f64::from(DEFAULT_TIMEOUT_MS))),
    ])
}

pub fn publish_schema() -> FormSchema {
    let mut fields = target_fields();
    fields.extend([
        FieldSpec::new("key", "Record key (optional)", FieldType::Text),
        select(
            "value_encoding",
            "Value encoding",
            "text",
            [
                ("text", "UTF-8"),
                ("base64", "Base64"),
                ("tombstone", "Tombstone (null value)"),
            ],
        ),
        FieldSpec::new(
            "value",
            "Record value",
            FieldType::CodeEditor {
                format: CodeFormat::PlainText,
            },
        ),
        FieldSpec::new("headers", "Record headers", FieldType::KeyValueList),
    ]);
    FormSchema::new(fields)
}

pub fn consume_schema() -> FormSchema {
    let mut fields = target_fields();
    fields.extend([
        select(
            "start",
            "Start from",
            "latest",
            [
                ("latest", "Latest"),
                ("earliest", "Earliest"),
                ("offset", "Specific offset"),
            ],
        ),
        FieldSpec::new(
            "offset",
            "Offset (when using Specific offset)",
            FieldType::Text,
        )
        .with_placeholder("0"),
    ]);
    FormSchema::new(fields)
}

fn target_fields() -> Vec<FieldSpec> {
    vec![
        FieldSpec::new("topic", "Topic", FieldType::Text).required(),
        FieldSpec::new("partition", "Partition", FieldType::Number)
            .with_default(FieldValue::Number(0.0)),
    ]
}

fn select<const N: usize>(
    key: &str,
    label: &str,
    default: &str,
    options: [(&str, &str); N],
) -> FieldSpec {
    FieldSpec::new(
        key,
        label,
        FieldType::Select {
            options: options
                .into_iter()
                .map(|(value, label)| SelectOption::new(value, label))
                .collect(),
        },
    )
    .with_default(FieldValue::Text(default.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sipa_plugin_sdk::{PluginRequest, ui::EditorEvent};

    fn edit(state: EditorState, name: &str, args: Vec<serde_json::Value>) -> EditorState {
        update_editor(EditorUpdate {
            request: state.request,
            draft: Some(state.draft),
            event: Some(EditorEvent {
                name: name.into(),
                args,
            }),
        })
        .unwrap()
    }

    #[test]
    fn switching_operations_preserves_saved_fields_and_exact_offsets() {
        let mut request = PluginRequest::new(PRODUCE);
        request
            .params
            .insert("value".into(), FieldValue::Bytes(vec![0, 255]));
        let state = update_editor(EditorUpdate {
            request,
            draft: None,
            event: None,
        })
        .unwrap();
        let state = edit(state, "tls-changed", vec![json!(true)]);
        let state = edit(state, "field-changed", vec![json!("partition"), json!("4")]);
        let state = edit(state, "operation-changed", vec![json!(CONSUME)]);
        let state = edit(
            state,
            "field-changed",
            vec![json!("start"), json!("offset")],
        );
        let offset = "9007199254740993";
        let state = edit(state, "field-changed", vec![json!("offset"), json!(offset)]);
        assert_eq!(state.request.operation_id, CONSUME);
        assert_eq!(state.request.params["offset"].as_str(), Some(offset));
        assert_eq!(state.request.params["partition"], FieldValue::Number(4.0));
        assert_eq!(state.request.connection["tls"], FieldValue::Boolean(true));
        let state = edit(state, "operation-changed", vec![json!(PRODUCE)]);
        assert_eq!(
            state.request.params["value"],
            FieldValue::Bytes(vec![0, 255])
        );
    }

    #[test]
    fn empty_header_draft_stays_editable_without_sending_a_blank_header() {
        let state = update_editor(EditorUpdate {
            request: PluginRequest::new(PRODUCE),
            draft: None,
            event: None,
        })
        .unwrap();
        let state = edit(state, "add-header", vec![]);
        assert_eq!(
            state.request.params["headers"],
            FieldValue::KeyValues(vec![])
        );
        let state = edit(state, "update-header-key", vec![json!(0), json!("source")]);
        let state = edit(state, "update-header-value", vec![json!(0), json!("web")]);
        assert_eq!(
            state.request.params["headers"],
            FieldValue::KeyValues(vec![("source".into(), "web".into())])
        );
        let state = edit(state, "remove-header", vec![json!(0)]);
        assert_eq!(state.properties["headers"], json!([]));
    }

    #[test]
    fn large_records_are_kept_intact_without_echoing_them_to_the_editor() {
        for value in ["x".repeat(4 * 1024 * 1024), "\u{1}".repeat(800_000)] {
            let mut request = PluginRequest::new(PRODUCE);
            request
                .params
                .insert("value".into(), FieldValue::Text(value.clone()));
            let state = update_editor(EditorUpdate {
                request,
                draft: None,
                event: None,
            })
            .unwrap();
            let state = edit(
                state,
                "field-changed",
                vec![json!("topic"), json!("orders")],
            );
            assert_eq!(state.properties["record-value"], "");
            assert_eq!(state.properties["large-value-bytes"], value.len());
            assert_eq!(state.request.params["value"].as_str(), Some(value.as_str()));
            assert!(serde_json::to_vec(&state).unwrap().len() < EDITOR_FRAME_BYTES);
            let state = edit(state, "field-changed", vec![json!("value"), json!("")]);
            assert_eq!(state.properties["large-value-bytes"], 0);
            assert_eq!(state.request.params["value"].as_str(), Some(""));
        }
    }
}
