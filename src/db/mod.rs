use anyhow::Result;
use sqlx::{sqlite::SqlitePoolOptions, Row, SqlitePool};

use crate::models::PoolCreatedEvent;

#[derive(Clone)]
pub struct Db {
    pool: SqlitePool,
}

impl Db {
    pub async fn new(database_url: &str) -> Result<Self> {
        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect(database_url)
            .await?;
        Ok(Self { pool })
    }

    pub async fn init(&self) -> Result<()> {
        sqlx::migrate!("./migrations").run(&self.pool).await?;
        Ok(())
    }

    pub async fn get_last_synced_block(&self) -> Result<Option<u64>> {
        let row = sqlx::query("SELECT last_synced_block FROM sync_state WHERE id = 1")
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|row| row.get::<i64, _>(0) as u64))
    }

    pub async fn set_last_synced_block(&self, block_number: u64) -> Result<()> {
        sqlx::query(
            "INSERT INTO sync_state (id, last_synced_block) VALUES (1, ?)
            ON CONFLICT(id) DO UPDATE SET last_synced_block = excluded.last_synced_block",
        )
        .bind(block_number as i64)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn insert_pool(&self, event: &PoolCreatedEvent) -> Result<bool> {
        let result = sqlx::query(
            "INSERT INTO pools (
                token0,
                token1,
                fee,
                tick_spacing,
                pool_address,
                block_number,
                tx_hash
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(pool_address) DO NOTHING",
        )
        .bind(&event.token0)
        .bind(&event.token1)
        .bind(event.fee as i64)
        .bind(event.tick_spacing as i64)
        .bind(&event.pool_address)
        .bind(event.block_number as i64)
        .bind(&event.tx_hash)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() > 0)
    }

    pub async fn pool_count(&self) -> Result<i64> {
        let row = sqlx::query("SELECT COUNT(1) FROM pools")
            .fetch_one(&self.pool)
            .await?;
        Ok(row.get::<i64, _>(0))
    }
}
