use anyhow::{anyhow, Result};
use serde::Deserialize;
use std::env;

fn default_confirmation_depth() -> u64 {
    2
}

fn default_poll_interval_ms() -> u64 {
    1_000
}

fn default_batch_size() -> u64 {
    2_000
}

fn default_rate_limit_per_sec() -> u32 {
    20
}

fn default_max_concurrent_requests() -> usize {
    4
}

fn default_database_url() -> String {
    "sqlite://univ3.db".to_string()
}

fn default_metrics_addr() -> String {
    "0.0.0.0:9090".to_string()
}

fn default_log_level() -> String {
    "info".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    #[serde(default)]
    pub rpc_http_endpoints: Vec<String>,
    #[serde(default)]
    pub rpc_ws_endpoints: Vec<String>,
    #[serde(default)]
    pub start_block: Option<u64>,
    #[serde(default = "default_confirmation_depth")]
    pub confirmation_depth: u64,
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    #[serde(default = "default_batch_size")]
    pub batch_size: u64,
    #[serde(default = "default_rate_limit_per_sec")]
    pub rate_limit_per_sec: u32,
    #[serde(default = "default_max_concurrent_requests")]
    pub max_concurrent_requests: usize,
    #[serde(default = "default_database_url")]
    pub database_url: String,
    #[serde(default = "default_metrics_addr")]
    pub metrics_addr: String,
    #[serde(default = "default_log_level")]
    pub log_level: String,
}

pub fn load() -> Result<AppConfig> {
    dotenvy::dotenv().ok();

    let cfg = config::Config::builder()
        .add_source(config::File::with_name("config").required(false))
        .add_source(config::Environment::with_prefix("UNIV3").separator("__"))
        .build()?;

    let mut settings: AppConfig = cfg.try_deserialize()?;

    if settings.rpc_http_endpoints.is_empty() {
        if let Ok(raw) = env::var("UNIV3_RPC_HTTP_ENDPOINTS") {
            settings.rpc_http_endpoints = parse_csv(&raw);
        }
    }

    if settings.rpc_ws_endpoints.is_empty() {
        if let Ok(raw) = env::var("UNIV3_RPC_WS_ENDPOINTS") {
            settings.rpc_ws_endpoints = parse_csv(&raw);
        }
    }

    if settings.rpc_http_endpoints.is_empty() {
        return Err(anyhow!(
            "rpc_http_endpoints is empty; set UNIV3__RPC_HTTP_ENDPOINTS"
        ));
    }

    Ok(settings)
}

fn parse_csv(input: &str) -> Vec<String> {
    input
        .split(',')
        .map(|item| item.trim())
        .filter(|item| !item.is_empty())
        .map(|item| item.to_string())
        .collect()
}
