# Sipa Kafka plugin

This external Sipa plugin lists topics and partitions, publishes records with optional keys and headers, and streams records from a selected partition. Use the earliest retained offset, the end of the partition, or a specific offset. Streams read directly from the partition without joining a consumer group or committing offsets.

Connect with a comma-separated list of bootstrap brokers. TLS uses the system trust store. Supported authentication options are SASL PLAIN, SCRAM-SHA-256, and SCRAM-SHA-512.

Publish UTF-8 text, Base64-encoded bytes, or a tombstone with a key. Consumed records show the key, headers, timestamp, offset, and high watermark. Values that are not UTF-8 are shown as Base64.

## Build and install

Run `cargo build --release --locked` from this checkout, with the Sipa SDK available in `../../core/crates/sipa-plugin-sdk`.

Place the executable and a manifest named `plugin.toml` in `~/.sipa/plugins/sipa.kafka/0.1.1/`. On Windows, use `sipa-plugin-kafka.exe` for the binary name. On other platforms, use `sipa-plugin-kafka`.

```toml
id = "sipa.kafka"
version = "0.1.1"
binary = "sipa-plugin-kafka.exe"
kernel_api_version = 1
sha256 = "<SHA-256 of the executable>"
```

Restart Sipa and open a Kafka request.
