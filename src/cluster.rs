use std::collections::{BTreeMap, HashSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq, Ord, PartialOrd)]
pub struct Node {
    pub id: String,
    pub address: String,
}

#[derive(Clone, Debug)]
pub struct HashRing {
    ring: BTreeMap<u64, Node>,
    nodes: Vec<Node>,
    replicas: usize,
}

impl HashRing {
    pub fn with_replicas(nodes: Vec<Node>, replicas: usize) -> Self {
        let mut ring = BTreeMap::new();
        for node in &nodes {
            for replica in 0..replicas {
                let virtual_key = format!("{}::{}", node.id, replica);
                let hash = hash_bytes(virtual_key.as_bytes());
                ring.insert(hash, node.clone());
            }
        }
        Self {
            ring,
            nodes,
            replicas,
        }
    }

    pub fn owners<'a>(&'a self, key: &str, count: usize) -> Vec<&'a Node> {
        if self.ring.is_empty() || count == 0 {
            return Vec::new();
        }
        let max = count.min(self.nodes.len());
        let hash = hash_bytes(key.as_bytes());
        let mut owners = Vec::with_capacity(max);
        let mut seen: HashSet<&str> = HashSet::new();

        // Walk the ring starting at the hash of the key and wrap once so we
        // deterministically collect up to `count` distinct physical nodes.
        for node in self
            .ring
            .range(hash..)
            .map(|(_, node)| node)
            .chain(self.ring.values())
        {
            if seen.insert(node.id.as_str()) {
                owners.push(node);
                if owners.len() == max {
                    break;
                }
            }
        }

        owners
    }

    pub fn nodes(&self) -> &[Node] {
        &self.nodes
    }

    pub fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }

    pub fn replicas(&self) -> usize {
        self.replicas
    }
}

fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let result = hasher.finalize();
    let mut array = [0u8; 8];
    array.copy_from_slice(&result[..8]);
    u64::from_be_bytes(array)
}
