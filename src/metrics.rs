use anyhow::Result;
use axum::{
    http::header,
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use prometheus::{Encoder, IntCounter, IntGauge, Registry, TextEncoder};
use std::{net::SocketAddr, sync::Arc};

pub struct Metrics {
    registry: Registry,
    pub pools_total: IntCounter,
    pub events_total: IntCounter,
    pub rpc_errors_total: IntCounter,
    pub last_synced_block: IntGauge,
    pub sync_lag_blocks: IntGauge,
}

impl Metrics {
    pub fn new() -> Result<Self> {
        let registry = Registry::new();
        let pools_total = IntCounter::new("indexer_pools_total", "Total pools inserted")?;
        let events_total = IntCounter::new("indexer_events_total", "Total events processed")?;
        let rpc_errors_total = IntCounter::new("indexer_rpc_errors_total", "RPC errors")?;
        let last_synced_block =
            IntGauge::new("indexer_last_synced_block", "Last synced block")?;
        let sync_lag_blocks =
            IntGauge::new("indexer_sync_lag_blocks", "Lag between head and sync")?;

        registry.register(Box::new(pools_total.clone()))?;
        registry.register(Box::new(events_total.clone()))?;
        registry.register(Box::new(rpc_errors_total.clone()))?;
        registry.register(Box::new(last_synced_block.clone()))?;
        registry.register(Box::new(sync_lag_blocks.clone()))?;

        Ok(Self {
            registry,
            pools_total,
            events_total,
            rpc_errors_total,
            last_synced_block,
            sync_lag_blocks,
        })
    }

    pub fn render(&self) -> Result<String> {
        let encoder = TextEncoder::new();
        let metric_families = self.registry.gather();
        let mut buffer = Vec::new();
        encoder.encode(&metric_families, &mut buffer)?;
        Ok(String::from_utf8_lossy(&buffer).to_string())
    }
}

pub async fn serve(addr: SocketAddr, metrics: Arc<Metrics>) -> Result<()> {
    let app = Router::new().route(
        "/metrics",
        get(move || {
            let metrics = metrics.clone();
            async move { metrics_response(metrics) }
        }),
    );

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

fn metrics_response(metrics: Arc<Metrics>) -> Response {
    match metrics.render() {
        Ok(body) => (
            [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
            body,
        )
            .into_response(),
        Err(err) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("metrics error: {err}"),
        )
            .into_response(),
    }
}
