mod abi;
mod config;
mod db;
mod indexer;
mod metrics;
mod models;

use anyhow::Result;
use std::{net::SocketAddr, sync::Arc};
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

use crate::{config::load, db::Db, indexer::Indexer, metrics::Metrics};

#[tokio::main]
async fn main() -> Result<()> {
    let config = load()?;

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(config.log_level.clone()));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    info!("starting univ3 watcher");

    let db = Db::new(&config.database_url).await?;
    db.init().await?;

    let metrics = Arc::new(Metrics::new()?);
    let metrics_addr: SocketAddr = config.metrics_addr.parse()?;
    let metrics_handle = {
        let metrics = metrics.clone();
        tokio::spawn(async move {
            if let Err(err) = metrics::serve(metrics_addr, metrics).await {
                error!("metrics server failed: {}", err);
            }
        })
    };

    let indexer = Indexer::new(config, db, metrics.clone())?;
    if let Err(err) = indexer.run().await {
        error!("indexer stopped: {}", err);
    }

    metrics_handle.abort();
    Ok(())
}
