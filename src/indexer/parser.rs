use anyhow::{anyhow, Result};
use alloy::{primitives::B256, rpc::types::Log, sol_types::SolEvent};

use crate::{abi::PoolCreated, models::PoolCreatedEvent};

pub fn pool_created_topic() -> B256 {
    PoolCreated::SIGNATURE_HASH
}

pub fn parse_pool_created(log: &Log) -> Result<PoolCreatedEvent> {
    let decoded = PoolCreated::decode_log(log, true)?;
    let block_number = to_u64(
        log.block_number
            .ok_or_else(|| anyhow!("log missing block_number"))?,
    )?;
    let tx_hash = log
        .transaction_hash
        .ok_or_else(|| anyhow!("log missing transaction_hash"))?;

    let fee = to_u32(decoded.fee)?;
    let tick_spacing = to_i32(decoded.tickSpacing)?;

    Ok(PoolCreatedEvent {
        token0: format!("{:#x}", decoded.token0),
        token1: format!("{:#x}", decoded.token1),
        fee,
        tick_spacing,
        pool_address: format!("{:#x}", decoded.pool),
        block_number,
        tx_hash: format!("{:#x}", tx_hash),
    })
}

fn to_u64<T>(value: T) -> Result<u64>
where
    T: TryInto<u64>,
    T::Error: std::fmt::Display,
{
    value.try_into().map_err(|err| anyhow!(err))
}

fn to_u32<T>(value: T) -> Result<u32>
where
    T: TryInto<u32>,
    T::Error: std::fmt::Display,
{
    value.try_into().map_err(|err| anyhow!(err))
}

fn to_i32<T>(value: T) -> Result<i32>
where
    T: TryInto<i32>,
    T::Error: std::fmt::Display,
{
    value.try_into().map_err(|err| anyhow!(err))
}
