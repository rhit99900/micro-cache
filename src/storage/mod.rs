use anyhow::Result;
use async_trait::async_trait;

pub mod in_memory;
pub mod sled_store;

pub use in_memory::InMemoryStorage;
pub use sled_store::SledStorage;

#[async_trait]
pub trait Storage: Send + Sync {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>>;
    async fn set(&self, key: &str, value: Vec<u8>) -> Result<()>;
    async fn delete(&self, key: &str) -> Result<bool>;
}
