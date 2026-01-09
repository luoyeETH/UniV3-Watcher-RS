#[derive(Debug, Clone)]
pub struct PoolCreatedEvent {
    pub token0: String,
    pub token1: String,
    pub fee: u32,
    pub tick_spacing: i32,
    pub pool_address: String,
    pub block_number: u64,
    pub tx_hash: String,
}
