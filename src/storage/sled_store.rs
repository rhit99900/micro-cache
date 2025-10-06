use std::path::Path;

use anyhow::{Context, Result};
use async_trait::async_trait;
use sled::Tree;

use super::Storage;

#[derive(Clone)]
pub struct SledStorage {
    tree: Tree,
}

impl SledStorage {
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        let db = sled::open(path).context("failed to open sled database")?;
        let tree = db.open_tree("cache").context("failed to open cache tree")?;
        Ok(Self { tree })
    }
}

#[async_trait]
impl Storage for SledStorage {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let tree = self.tree.clone();
        let key = key.as_bytes().to_vec();
        let value = tokio::task::spawn_blocking(move || tree.get(key))
            .await
            .context("sled get join error")??;
        Ok(value.map(|ivec| ivec.to_vec()))
    }

    async fn set(&self, key: &str, value: Vec<u8>) -> Result<()> {
        let tree = self.tree.clone();
        let key = key.as_bytes().to_vec();
        tokio::task::spawn_blocking(move || tree.insert(key, value))
            .await
            .context("sled insert join error")??;
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<bool> {
        let tree = self.tree.clone();
        let key = key.as_bytes().to_vec();
        let removed = tokio::task::spawn_blocking(move || tree.remove(key))
            .await
            .context("sled remove join error")??;
        Ok(removed.is_some())
    }
}
