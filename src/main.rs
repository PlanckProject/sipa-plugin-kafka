mod config;
mod kafka;
#[path = "../ui/mod.rs"]
mod ui;

#[tokio::main]
async fn main() -> Result<(), sipa_plugin_sdk::PluginError> {
    sipa_plugin_sdk::serve_stdio(kafka::KafkaPlugin).await
}
