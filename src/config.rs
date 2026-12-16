use std::{sync::Arc, time::Duration};

use rskafka::client::{Client, ClientBuilder, Credentials, SaslConfig};
use sipa_plugin_sdk::{FieldValue, PluginError, ValueMap};

pub const DEFAULT_BROKERS: &str = "localhost:9092";
pub const DEFAULT_TIMEOUT_MS: u32 = 10_000;

pub struct Connection {
    brokers: Vec<String>,
    tls: bool,
    sasl: Option<SaslConfig>,
    client_id: String,
    pub timeout: Duration,
}

impl Connection {
    pub fn parse(fields: &ValueMap) -> Result<Self, PluginError> {
        let brokers = text(fields, "brokers")
            .unwrap_or(DEFAULT_BROKERS)
            .split(',')
            .map(str::trim)
            .map(str::to_owned)
            .collect::<Vec<_>>();
        for broker in &brokers {
            let valid = broker.rsplit_once(':').is_some_and(|(host, port)| {
                !host.is_empty()
                    && !host.chars().any(char::is_whitespace)
                    && !host.contains('/')
                    && port.parse::<u16>().is_ok_and(|port| port != 0)
            });
            if !valid {
                return Err(invalid(
                    "Enter bootstrap brokers as comma-separated host:port addresses",
                ));
            }
        }

        let tls = fields
            .get("tls")
            .and_then(FieldValue::as_bool)
            .unwrap_or(false);
        let sasl = match text(fields, "authentication").unwrap_or("none") {
            "none" => None,
            mechanism @ ("plain" | "scram-sha-256" | "scram-sha-512") => {
                let username = required_text(fields, "username")?;
                let password = text(fields, "password")
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| invalid("A password is required for SASL"))?;
                let credentials = Credentials::new(username.into(), password.into());
                Some(match mechanism {
                    "plain" => SaslConfig::Plain(credentials),
                    "scram-sha-256" => SaslConfig::ScramSha256(credentials),
                    _ => SaslConfig::ScramSha512(credentials),
                })
            }
            _ => return Err(invalid("Unknown SASL authentication mechanism")),
        };
        let timeout_ms = integer(fields, "timeout_ms", DEFAULT_TIMEOUT_MS)?;
        if timeout_ms == 0 {
            return Err(invalid("The timeout must be greater than zero"));
        }
        Ok(Self {
            brokers,
            tls,
            sasl,
            client_id: text(fields, "client_id")
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .unwrap_or("sipa")
                .into(),
            timeout: Duration::from_millis(timeout_ms.into()),
        })
    }

    pub async fn connect(self) -> Result<Client, PluginError> {
        let mut builder = ClientBuilder::new(self.brokers).client_id(self.client_id);
        if self.tls {
            builder = builder.tls_config(Arc::new(tls_config()?));
        }
        if let Some(sasl) = self.sasl {
            builder = builder.sasl_config(sasl);
        }
        builder
            .build()
            .await
            .map_err(|error| PluginError::ConnectionFailed(error.to_string()))
    }
}

fn tls_config() -> Result<rustls::ClientConfig, PluginError> {
    let certificates = rustls_native_certs::load_native_certs();
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(certificates.certs);
    if roots.is_empty() {
        return Err(PluginError::ConnectionFailed(
            "The system trust store has no usable certificates".into(),
        ));
    }
    Ok(rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|error| PluginError::ConnectionFailed(error.to_string()))?
    .with_root_certificates(roots)
    .with_no_client_auth())
}

pub fn text<'a>(fields: &'a ValueMap, key: &str) -> Option<&'a str> {
    fields.get(key).and_then(FieldValue::as_str)
}

pub fn required_text<'a>(fields: &'a ValueMap, key: &str) -> Result<&'a str, PluginError> {
    text(fields, key)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(format!("Enter a value for {key}")))
}

pub fn integer(fields: &ValueMap, key: &str, default: u32) -> Result<u32, PluginError> {
    match fields.get(key) {
        None | Some(FieldValue::Null) => return Ok(default),
        Some(FieldValue::Text(value)) if value.trim().is_empty() => return Ok(default),
        Some(FieldValue::Text(value)) => value.trim().parse::<u32>().ok(),
        Some(FieldValue::Number(n))
            if (0.0..=f64::from(u32::MAX)).contains(n) && n.fract() == 0.0 =>
        {
            Some(*n as u32)
        }
        _ => None,
    }
    .ok_or_else(|| invalid(format!("{key} must be a nonnegative whole number")))
}

pub fn invalid(message: impl Into<String>) -> PluginError {
    PluginError::InvalidInput(message.into())
}
