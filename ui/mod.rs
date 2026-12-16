use sipa_plugin_sdk::{
    CodeFormat, FieldSpec, FieldType, FieldValue, FormSchema, PluginManifest, PluginUiDefinition,
    SelectOption, editor::form_editor,
};

use crate::config::{DEFAULT_BROKERS, DEFAULT_TIMEOUT_MS};

pub fn definition(manifest: PluginManifest, connection: FormSchema) -> PluginUiDefinition {
    form_editor(manifest, connection, "KafkaPluginView")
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
