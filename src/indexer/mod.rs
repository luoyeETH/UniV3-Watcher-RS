mod parser;

use anyhow::{anyhow, Result};
use alloy::{
    primitives::Address,
    providers::ProviderBuilder,
    rpc::types::{BlockNumberOrTag, Filter, FilterId, Log},
};
use futures::{stream::FuturesUnordered, Stream, StreamExt};
use std::{
    collections::BTreeMap,
    pin::Pin,
    str::FromStr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::MissedTickBehavior,
};
use tracing::{info, warn};

use crate::{config::AppConfig, db::Db, metrics::Metrics, models::PoolCreatedEvent};
use parser::{parse_pool_created, pool_created_topic};

const FACTORY_ADDRESS: &str = "0xdB1d10011AD0Ff90774D0C6Bb92e5C5c8b4461F7";

#[derive(Clone)]
struct RateLimiter {
    semaphore: Arc<Semaphore>,
    max_permits: usize,
}

impl RateLimiter {
    fn new(rate_per_sec: u32) -> Self {
        let max_permits = rate_per_sec.max(1) as usize;
        Self {
            semaphore: Arc::new(Semaphore::new(max_permits)),
            max_permits,
        }
    }

    fn spawn_refill(&self) {
        let semaphore = self.semaphore.clone();
        let max_permits = self.max_permits;
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                let available = semaphore.available_permits();
                if available < max_permits {
                    semaphore.add_permits(max_permits - available);
                }
            }
        });
    }

    async fn acquire(&self) -> OwnedSemaphorePermit {
        self.semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("rate limiter closed")
    }
}

#[derive(Clone)]
struct RpcManager {
    http_endpoints: Arc<Vec<String>>,
    ws_endpoints: Arc<Vec<String>>,
    http_index: Arc<AtomicUsize>,
    ws_index: Arc<AtomicUsize>,
    limiter: Arc<RateLimiter>,
    metrics: Arc<Metrics>,
}

impl RpcManager {
    fn new(
        http_endpoints: Vec<String>,
        ws_endpoints: Vec<String>,
        limiter: Arc<RateLimiter>,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            http_endpoints: Arc::new(http_endpoints),
            ws_endpoints: Arc::new(ws_endpoints),
            http_index: Arc::new(AtomicUsize::new(0)),
            ws_index: Arc::new(AtomicUsize::new(0)),
            limiter,
            metrics,
        }
    }

    fn has_ws(&self) -> bool {
        !self.ws_endpoints.is_empty()
    }

    async fn get_block_number(&self) -> Result<u64> {
        let total = self.http_endpoints.len();
        let mut attempts = 0;
        let mut last_err = None;

        while attempts < total {
            let idx = self.http_index.load(Ordering::Relaxed) % total;
            let url = self.http_endpoints[idx].clone();
            let _permit = self.limiter.acquire().await;
            let provider = ProviderBuilder::new().on_http(url.as_str());

            match provider.get_block_number().await {
                Ok(block) => return to_u64(block),
                Err(err) => {
                    self.metrics.rpc_errors_total.inc();
                    warn!("rpc get_block_number failed for {}: {}", url, err);
                    self.http_index.fetch_add(1, Ordering::Relaxed);
                    last_err = Some(anyhow!(err));
                    attempts += 1;
                }
            }
        }

        Err(anyhow!(
            "all http endpoints failed for get_block_number: {:?}",
            last_err
        ))
    }

    async fn get_logs(&self, filter: Filter) -> Result<Vec<Log>> {
        let total = self.http_endpoints.len();
        let mut attempts = 0;
        let mut last_err = None;

        while attempts < total {
            let idx = self.http_index.load(Ordering::Relaxed) % total;
            let url = self.http_endpoints[idx].clone();
            let _permit = self.limiter.acquire().await;
            let provider = ProviderBuilder::new().on_http(url.as_str());

            match provider.get_logs(&filter).await {
                Ok(logs) => return Ok(logs),
                Err(err) => {
                    self.metrics.rpc_errors_total.inc();
                    warn!("rpc get_logs failed for {}: {}", url, err);
                    self.http_index.fetch_add(1, Ordering::Relaxed);
                    last_err = Some(anyhow!(err));
                    attempts += 1;
                }
            }
        }

        Err(anyhow!("all http endpoints failed for get_logs: {:?}", last_err))
    }

    async fn new_filter(&self, filter: Filter) -> Result<FilterId> {
        let total = self.http_endpoints.len();
        let mut attempts = 0;
        let mut last_err = None;

        while attempts < total {
            let idx = self.http_index.load(Ordering::Relaxed) % total;
            let url = self.http_endpoints[idx].clone();
            let _permit = self.limiter.acquire().await;
            let provider = ProviderBuilder::new().on_http(url.as_str());

            match provider.new_filter(filter.clone()).await {
                Ok(id) => return Ok(id),
                Err(err) => {
                    self.metrics.rpc_errors_total.inc();
                    warn!("rpc new_filter failed for {}: {}", url, err);
                    self.http_index.fetch_add(1, Ordering::Relaxed);
                    last_err = Some(anyhow!(err));
                    attempts += 1;
                }
            }
        }

        Err(anyhow!("all http endpoints failed for new_filter: {:?}", last_err))
    }

    async fn get_filter_changes(&self, filter_id: FilterId) -> Result<Vec<Log>> {
        let total = self.http_endpoints.len();
        let mut attempts = 0;
        let mut last_err = None;

        while attempts < total {
            let idx = self.http_index.load(Ordering::Relaxed) % total;
            let url = self.http_endpoints[idx].clone();
            let _permit = self.limiter.acquire().await;
            let provider = ProviderBuilder::new().on_http(url.as_str());

            match provider.get_filter_changes(filter_id).await {
                Ok(logs) => return Ok(logs),
                Err(err) => {
                    self.metrics.rpc_errors_total.inc();
                    warn!("rpc get_filter_changes failed for {}: {}", url, err);
                    self.http_index.fetch_add(1, Ordering::Relaxed);
                    last_err = Some(anyhow!(err));
                    attempts += 1;
                }
            }
        }

        Err(anyhow!(
            "all http endpoints failed for get_filter_changes: {:?}",
            last_err
        ))
    }

    async fn uninstall_filter(&self, filter_id: FilterId) -> Result<bool> {
        let total = self.http_endpoints.len();
        let mut attempts = 0;
        let mut last_err = None;

        while attempts < total {
            let idx = self.http_index.load(Ordering::Relaxed) % total;
            let url = self.http_endpoints[idx].clone();
            let _permit = self.limiter.acquire().await;
            let provider = ProviderBuilder::new().on_http(url.as_str());

            match provider.uninstall_filter(filter_id).await {
                Ok(ok) => return Ok(ok),
                Err(err) => {
                    self.metrics.rpc_errors_total.inc();
                    warn!("rpc uninstall_filter failed for {}: {}", url, err);
                    self.http_index.fetch_add(1, Ordering::Relaxed);
                    last_err = Some(anyhow!(err));
                    attempts += 1;
                }
            }
        }

        Err(anyhow!(
            "all http endpoints failed for uninstall_filter: {:?}",
            last_err
        ))
    }

    async fn subscribe_logs(&self, filter: Filter) -> Result<Pin<Box<dyn Stream<Item = Log> + Send>>> {
        if self.ws_endpoints.is_empty() {
            return Err(anyhow!("no ws endpoints configured"));
        }

        let total = self.ws_endpoints.len();
        let mut attempts = 0;
        let mut last_err = None;

        while attempts < total {
            let idx = self.ws_index.load(Ordering::Relaxed) % total;
            let url = self.ws_endpoints[idx].clone();
            let _permit = self.limiter.acquire().await;

            match ProviderBuilder::new().on_ws(url.as_str()).await {
                Ok(provider) => match provider.subscribe_logs(filter.clone()).await {
                    Ok(stream) => return Ok(Box::pin(stream)),
                    Err(err) => {
                        self.metrics.rpc_errors_total.inc();
                        warn!("rpc subscribe_logs failed for {}: {}", url, err);
                        self.ws_index.fetch_add(1, Ordering::Relaxed);
                        last_err = Some(anyhow!(err));
                        attempts += 1;
                    }
                },
                Err(err) => {
                    self.metrics.rpc_errors_total.inc();
                    warn!("rpc ws connect failed for {}: {}", url, err);
                    self.ws_index.fetch_add(1, Ordering::Relaxed);
                    last_err = Some(anyhow!(err));
                    attempts += 1;
                }
            }
        }

        Err(anyhow!(
            "all ws endpoints failed for subscribe_logs: {:?}",
            last_err
        ))
    }
}

pub struct Indexer {
    config: AppConfig,
    db: Db,
    metrics: Arc<Metrics>,
    rpc: RpcManager,
    factory: Address,
}

impl Indexer {
    pub fn new(config: AppConfig, db: Db, metrics: Arc<Metrics>) -> Result<Self> {
        let mut config = config;
        if config.batch_size == 0 {
            config.batch_size = 2_000;
        }
        if config.max_concurrent_requests == 0 {
            config.max_concurrent_requests = 1;
        }
        if config.rate_limit_per_sec == 0 {
            config.rate_limit_per_sec = 1;
        }

        let limiter = Arc::new(RateLimiter::new(config.rate_limit_per_sec));
        limiter.spawn_refill();

        let rpc = RpcManager::new(
            config.rpc_http_endpoints.clone(),
            config.rpc_ws_endpoints.clone(),
            limiter,
            metrics.clone(),
        );

        let factory = Address::from_str(FACTORY_ADDRESS)?;

        Ok(Self {
            config,
            db,
            metrics,
            rpc,
            factory,
        })
    }

    pub async fn run(&self) -> Result<()> {
        let mut last_synced = self.init_last_synced().await?;
        info!("starting indexer at block {}", last_synced);
        self.backfill(&mut last_synced).await?;

        if self.rpc.has_ws() {
            if let Err(err) = self.tail_with_ws(&mut last_synced).await {
                warn!("ws tail failed, falling back to filter polling: {}", err);
            }
        }

        self.tail_with_filter(&mut last_synced).await
    }

    async fn init_last_synced(&self) -> Result<u64> {
        if let Some(saved) = self.db.get_last_synced_block().await? {
            return Ok(saved);
        }

        if let Some(start_block) = self.config.start_block {
            return Ok(start_block.saturating_sub(1));
        }

        let latest = self.rpc.get_block_number().await?;
        let safe_head = latest.saturating_sub(self.config.confirmation_depth);
        Ok(safe_head.saturating_sub(1))
    }

    async fn backfill(&self, last_synced: &mut u64) -> Result<()> {
        loop {
            let latest = self.rpc.get_block_number().await?;
            let safe_head = latest.saturating_sub(self.config.confirmation_depth);
            if *last_synced >= safe_head {
                self.metrics
                    .sync_lag_blocks
                    .set(latest.saturating_sub(*last_synced) as i64);
                return Ok(());
            }

            let from = *last_synced + 1;
            info!("backfill range {} -> {}", from, safe_head);
            self.scan_range(from, safe_head).await?;
            *last_synced = safe_head;
            self.persist_last_synced(*last_synced).await?;
        }
    }

    async fn tail_with_ws(&self, last_synced: &mut u64) -> Result<()> {
        info!("starting ws subscription tail");
        let filter = build_filter(self.factory, last_synced.saturating_add(1), None);
        let mut stream = self.rpc.subscribe_logs(filter).await?;
        let mut pending = BTreeMap::new();
        let mut shutdown = tokio::signal::ctrl_c();
        let mut tick = tokio::time::interval(Duration::from_millis(self.config.poll_interval_ms));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    info!("shutdown signal received");
                    break;
                }
                _ = tick.tick() => {
                    let safe_head = self.sync_to_safe_head(last_synced).await?;
                    self.flush_pending(&mut pending, safe_head).await?;
                }
                maybe_log = stream.next() => {
                    match maybe_log {
                        Some(log) => {
                            self.handle_logs_into_pending(vec![log], &mut pending).await?;
                        }
                        None => {
                            warn!("ws subscription ended");
                            break;
                        }
                    }
                }
            }
        }

        Ok(())
    }

    async fn tail_with_filter(&self, last_synced: &mut u64) -> Result<()> {
        info!("starting filter polling tail");
        let mut pending = BTreeMap::new();
        let mut filter_id = None;
        let mut shutdown = tokio::signal::ctrl_c();
        let mut tick = tokio::time::interval(Duration::from_millis(self.config.poll_interval_ms));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    info!("shutdown signal received");
                    break;
                }
                _ = tick.tick() => {
                    if filter_id.is_none() {
                        let filter = build_filter(self.factory, last_synced.saturating_add(1), None);
                        match self.rpc.new_filter(filter).await {
                            Ok(id) => filter_id = Some(id),
                            Err(err) => {
                                warn!("failed to create filter: {}", err);
                                continue;
                            }
                        }
                    }

                    if let Some(id) = filter_id {
                        match self.rpc.get_filter_changes(id).await {
                            Ok(logs) => {
                                self.handle_logs_into_pending(logs, &mut pending).await?;
                            }
                            Err(err) => {
                                warn!("filter changes failed, recreating filter: {}", err);
                                filter_id = None;
                            }
                        }
                    }

                    let safe_head = self.sync_to_safe_head(last_synced).await?;
                    self.flush_pending(&mut pending, safe_head).await?;
                }
            }
        }

        if let Some(id) = filter_id {
            let _ = self.rpc.uninstall_filter(id).await;
        }

        Ok(())
    }

    async fn sync_to_safe_head(&self, last_synced: &mut u64) -> Result<u64> {
        let latest = self.rpc.get_block_number().await?;
        let safe_head = latest.saturating_sub(self.config.confirmation_depth);
        self.metrics
            .sync_lag_blocks
            .set(latest.saturating_sub(*last_synced) as i64);

        if safe_head > *last_synced {
            let from = *last_synced + 1;
            info!("sync range {} -> {}", from, safe_head);
            self.scan_range(from, safe_head).await?;
            *last_synced = safe_head;
            self.persist_last_synced(*last_synced).await?;
        }

        Ok(safe_head)
    }

    async fn scan_range(&self, from: u64, to: u64) -> Result<()> {
        if from > to {
            return Ok(());
        }

        let mut current = from;
        while current <= to {
            let mut tasks = FuturesUnordered::new();
            for _ in 0..self.config.max_concurrent_requests {
                if current > to {
                    break;
                }
                let range_from = current;
                let range_to = (current + self.config.batch_size - 1).min(to);
                current = range_to + 1;

                let rpc = self.rpc.clone();
                let db = self.db.clone();
                let metrics = self.metrics.clone();
                let filter = build_filter(self.factory, range_from, Some(range_to));

                tasks.push(async move {
                    let logs = rpc.get_logs(filter).await?;
                    process_logs(db, metrics, logs).await?;
                    Ok::<(), anyhow::Error>(())
                });
            }

            while let Some(result) = tasks.next().await {
                result?;
            }
        }

        Ok(())
    }

    async fn handle_logs_into_pending(
        &self,
        logs: Vec<Log>,
        pending: &mut BTreeMap<u64, Vec<PoolCreatedEvent>>,
    ) -> Result<()> {
        for log in logs {
            match parse_pool_created(&log) {
                Ok(event) => {
                    self.metrics.events_total.inc();
                    pending.entry(event.block_number).or_default().push(event);
                }
                Err(err) => {
                    warn!("failed to parse log: {}", err);
                }
            }
        }
        Ok(())
    }

    async fn flush_pending(
        &self,
        pending: &mut BTreeMap<u64, Vec<PoolCreatedEvent>>,
        safe_head: u64,
    ) -> Result<()> {
        let ready_blocks: Vec<u64> = pending
            .keys()
            .cloned()
            .take_while(|block| *block <= safe_head)
            .collect();

        for block in ready_blocks {
            if let Some(events) = pending.remove(&block) {
                for event in events {
                    if self.db.insert_pool(&event).await? {
                        self.metrics.pools_total.inc();
                    }
                }
            }
        }

        Ok(())
    }

    async fn persist_last_synced(&self, block: u64) -> Result<()> {
        self.db.set_last_synced_block(block).await?;
        self.metrics.last_synced_block.set(block as i64);
        Ok(())
    }
}

fn build_filter(factory: Address, from_block: u64, to_block: Option<u64>) -> Filter {
    let mut filter = Filter::new()
        .address(factory)
        .topic0(pool_created_topic())
        .from_block(BlockNumberOrTag::Number(from_block));

    if let Some(to_block) = to_block {
        filter = filter.to_block(BlockNumberOrTag::Number(to_block));
    }

    filter
}

async fn process_logs(db: Db, metrics: Arc<Metrics>, logs: Vec<Log>) -> Result<()> {
    for log in logs {
        match parse_pool_created(&log) {
            Ok(event) => {
                metrics.events_total.inc();
                if db.insert_pool(&event).await? {
                    metrics.pools_total.inc();
                }
            }
            Err(err) => {
                warn!("failed to parse log: {}", err);
            }
        }
    }
    Ok(())
}

fn to_u64<T>(value: T) -> Result<u64>
where
    T: TryInto<u64>,
    T::Error: std::fmt::Display,
{
    value.try_into().map_err(|err| anyhow!(err))
}
