use std::sync::Arc;

use axum::http::StatusCode;
use percent_encoding::{NON_ALPHANUMERIC, percent_encode};
use reqwest::Client;
use thiserror::Error;
use tracing::trace;

use crate::cluster::{HashRing, Node};
use crate::storage::Storage;

pub const FORWARDED_HEADER: &str = "x-cache-forwarded";

#[derive(Clone)]
pub struct CacheService {
    node_id: String,
    hash_ring: Arc<HashRing>,
    storage: Arc<dyn Storage>,
    client: Client,
    replication_factor: usize,
}

#[derive(Debug, Error)]
pub enum CacheError {
    #[error("cache cluster has no nodes configured")]
    NoNodes,
    #[error("request forwarding to node {node_id} failed: {source}")]
    Forward {
        node_id: String,
        #[source]
        source: reqwest::Error,
    },
    #[error("node {node_id} returned {status}: {body}")]
    Remote {
        node_id: String,
        status: StatusCode,
        body: String,
    },
    #[error("storage error: {0}")]
    Storage(#[from] anyhow::Error),
}

impl CacheService {
    pub fn new(
        node_id: String,
        hash_ring: HashRing,
        storage: Arc<dyn Storage>,
        replication_factor: usize,
    ) -> Self {
        Self {
            node_id,
            hash_ring: Arc::new(hash_ring),
            storage,
            client: Client::new(),
            replication_factor,
        }
    }

    pub fn hash_ring(&self) -> Arc<HashRing> {
        Arc::clone(&self.hash_ring)
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn replication_factor(&self) -> usize {
        self.replication_factor
    }

    pub async fn get(&self, key: &str, forwarded: bool) -> Result<Option<Vec<u8>>, CacheError> {
        let owners = self.owner_nodes(key);
        let node = owners.first().ok_or(CacheError::NoNodes)?;

        if node.id != self.node_id && !forwarded {
            trace!(target = "cache", %key, remote = %node.id, "forwarding get");
            return self.forward_get(node, key).await;
        }

        trace!(target = "cache", %key, "serving get locally");
        let value = self.storage.get(key).await?;
        Ok(value)
    }

    pub async fn set(&self, key: &str, value: Vec<u8>, forwarded: bool) -> Result<(), CacheError> {
        let owners = self.owner_nodes(key);
        if owners.is_empty() {
            return Err(CacheError::NoNodes);
        }

        if forwarded {
            if owners.iter().any(|node| node.id == self.node_id) {
                // We only persist forwarded writes if this node is part of the
                // replica set; otherwise the call is just an extra hop.
                trace!(target = "cache", %key, "storing forwarded write locally");
                self.storage.set(key, value).await?;
            } else {
                trace!(target = "cache", %key, "forwarded write ignored; node not in replica set");
            }
            return Ok(());
        }

        let data = value;
        for node in owners {
            if node.id == self.node_id {
                trace!(target = "cache", %key, "replica write local");
                self.storage.set(key, data.clone()).await?;
            } else {
                // Fire-and-forget would risk losing replicas on network errors,
                // so we await each forward to enforce best-effort durability.
                trace!(target = "cache", %key, remote = %node.id, "replica write forward");
                self.forward_set(node, key, data.clone()).await?;
            }
        }
        Ok(())
    }

    pub async fn delete(&self, key: &str, forwarded: bool) -> Result<bool, CacheError> {
        let owners = self.owner_nodes(key);
        if owners.is_empty() {
            return Err(CacheError::NoNodes);
        }

        if forwarded {
            if owners.iter().any(|node| node.id == self.node_id) {
                // Deletions behave like writes: only replicas should remove the key.
                trace!(target = "cache", %key, "deleting forwarded key locally");
                let removed = self.storage.delete(key).await?;
                return Ok(removed);
            }
            trace!(target = "cache", %key, "forwarded delete ignored; node not in replica set");
            return Ok(false);
        }

        let mut removed_any = false;
        for node in owners {
            if node.id == self.node_id {
                trace!(target = "cache", %key, "replica delete local");
                if self.storage.delete(key).await? {
                    removed_any = true;
                }
            } else {
                trace!(target = "cache", %key, remote = %node.id, "replica delete forward");
                if self.forward_delete(node, key).await? {
                    removed_any = true;
                }
            }
        }
        Ok(removed_any)
    }

    fn owner_nodes<'a>(&'a self, key: &str) -> Vec<&'a Node> {
        if self.hash_ring.is_empty() {
            return Vec::new();
        }
        self.hash_ring.owners(key, self.replication_factor.max(1))
    }

    async fn forward_get(&self, node: &Node, key: &str) -> Result<Option<Vec<u8>>, CacheError> {
        let url = format!(
            "{}/cache/{}",
            trim_trailing_slash(&node.address),
            encode_key(key)
        );
        let response = self
            .client
            .get(url)
            .header(FORWARDED_HEADER, "1")
            .send()
            .await
            .map_err(|source| CacheError::Forward {
                node_id: node.id.clone(),
                source,
            })?;

        match response.status() {
            StatusCode::OK => {
                let bytes = response
                    .bytes()
                    .await
                    .map_err(|source| CacheError::Forward {
                        node_id: node.id.clone(),
                        source,
                    })?;
                Ok(Some(bytes.to_vec()))
            }
            StatusCode::NOT_FOUND => Ok(None),
            status => {
                let body = response
                    .text()
                    .await
                    .unwrap_or_else(|_| "<body unavailable>".to_string());
                Err(CacheError::Remote {
                    node_id: node.id.clone(),
                    status,
                    body,
                })
            }
        }
    }

    async fn forward_set(&self, node: &Node, key: &str, value: Vec<u8>) -> Result<(), CacheError> {
        let url = format!(
            "{}/cache/{}",
            trim_trailing_slash(&node.address),
            encode_key(key)
        );
        let response = self
            .client
            .put(url)
            .header(FORWARDED_HEADER, "1")
            .body(value)
            .send()
            .await
            .map_err(|source| CacheError::Forward {
                node_id: node.id.clone(),
                source,
            })?;

        if response.status().is_success() {
            Ok(())
        } else {
            let status = response.status();
            let body = response
                .text()
                .await
                .unwrap_or_else(|_| "<body unavailable>".to_string());
            Err(CacheError::Remote {
                node_id: node.id.clone(),
                status,
                body,
            })
        }
    }

    async fn forward_delete(&self, node: &Node, key: &str) -> Result<bool, CacheError> {
        let url = format!(
            "{}/cache/{}",
            trim_trailing_slash(&node.address),
            encode_key(key)
        );
        let response = self
            .client
            .delete(url)
            .header(FORWARDED_HEADER, "1")
            .send()
            .await
            .map_err(|source| CacheError::Forward {
                node_id: node.id.clone(),
                source,
            })?;

        match response.status() {
            StatusCode::NOT_FOUND => Ok(false),
            status if status.is_success() => Ok(true),
            status => {
                let body = response
                    .text()
                    .await
                    .unwrap_or_else(|_| "<body unavailable>".to_string());
                Err(CacheError::Remote {
                    node_id: node.id.clone(),
                    status,
                    body,
                })
            }
        }
    }
}

fn encode_key(key: &str) -> String {
    percent_encode(key.as_bytes(), NON_ALPHANUMERIC).to_string()
}

fn trim_trailing_slash(address: &str) -> &str {
    address.trim_end_matches('/')
}
