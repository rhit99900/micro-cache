mod cluster;
mod service;
mod storage;

use std::{collections::HashSet, net::SocketAddr, path::PathBuf, sync::Arc};

use anyhow::{Context, Result, bail};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::get,
};
use clap::{Parser, ValueEnum};
use service::{CacheError, CacheService, FORWARDED_HEADER};
use storage::{InMemoryStorage, SledStorage, Storage};
use tokio::signal;
use tracing::info;
use tracing_subscriber::{EnvFilter, fmt, layer::SubscriberExt, util::SubscriberInitExt};
use url::Url;

use crate::cluster::{HashRing, Node};

#[derive(Clone)]
struct AppState {
    service: CacheService,
}

#[derive(Parser, Debug)]
#[command(author, version, about = "Distributed cache service", long_about = None)]
struct Cli {
    /// Address to bind the HTTP server to (e.g. 0.0.0.0:4000)
    #[arg(long, default_value = "127.0.0.1:4000")]
    listen_addr: SocketAddr,

    /// Publicly reachable base URL for this node (defaults to http://listen_addr)
    #[arg(long)]
    advertise_addr: Option<String>,

    /// Unique identifier for this node
    #[arg(long)]
    node_id: String,

    /// Additional peer nodes in the form id=http://host:port
    #[arg(long = "peer", value_parser = parse_node)]
    peers: Vec<Node>,

    /// Storage backend to use
    #[arg(long, default_value_t = StoreBackend::InMemory, value_enum)]
    store: StoreBackend,

    /// Directory for persistent storage when using the sled backend
    #[arg(long)]
    data_dir: Option<PathBuf>,

    /// Number of virtual nodes on the hash ring
    #[arg(long, default_value_t = 128)]
    virtual_nodes: usize,

    /// Number of replicas for each key (must be <= cluster size)
    #[arg(long, default_value_t = 1)]
    replication_factor: usize,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum StoreBackend {
    InMemory,
    Sled,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();

    let cli = Cli::parse();

    if cli.virtual_nodes == 0 {
        bail!("virtual-nodes must be greater than zero");
    }

    if cli.replication_factor == 0 {
        bail!("replication-factor must be greater than zero");
    }

    let advertise_addr = cli
        .advertise_addr
        .clone()
        .unwrap_or_else(|| format!("http://{}", cli.listen_addr));

    let mut cluster_nodes = cli.peers.clone();
    cluster_nodes.push(Node {
        id: cli.node_id.clone(),
        address: advertise_addr.clone(),
    });

    ensure_unique_ids(&cluster_nodes)?;

    if cli.replication_factor > cluster_nodes.len() {
        // Without enough distinct nodes we cannot satisfy the requested
        // replication guarantees, so fail fast instead of starting partially.
        bail!(
            "replication-factor ({}) cannot exceed cluster size ({})",
            cli.replication_factor,
            cluster_nodes.len()
        );
    }

    let storage: Arc<dyn Storage> = match cli.store {
        StoreBackend::InMemory => Arc::new(InMemoryStorage::new()),
        StoreBackend::Sled => {
            let path = cli
                .data_dir
                .clone()
                .unwrap_or_else(|| PathBuf::from("./data"));
            std::fs::create_dir_all(&path).with_context(|| {
                format!("failed to create data directory at {}", path.display())
            })?;
            Arc::new(SledStorage::new(&path)?)
        }
    };

    let hash_ring = HashRing::with_replicas(cluster_nodes.clone(), cli.virtual_nodes);
    let service = CacheService::new(
        cli.node_id.clone(),
        hash_ring,
        storage,
        cli.replication_factor,
    );

    info!("node_id" = %cli.node_id, %advertise_addr, "starting cache node");
    for node in cluster_nodes {
        info!(cluster_node_id = %node.id, cluster_address = %node.address, "cluster member");
    }

    let state = AppState { service };

    let app = Router::new()
        .route(
            "/cache/:key",
            get(get_cache).put(put_cache).delete(delete_cache),
        )
        .route("/health", get(health))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(cli.listen_addr)
        .await
        .context("failed to bind listener")?;

    info!("listening" = %cli.listen_addr, "waiting for requests");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("server error")?;

    Ok(())
}

async fn get_cache(
    State(state): State<AppState>,
    Path(key): Path<String>,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    let forwarded = headers.contains_key(FORWARDED_HEADER);
    match state.service.get(&key, forwarded).await? {
        Some(value) => {
            let response = Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "application/octet-stream")
                .body(Body::from(value))
                .map_err(|err| AppError::Internal(err.to_string()))?;
            Ok(response)
        }
        None => Err(AppError::NotFound),
    }
}

async fn put_cache(
    State(state): State<AppState>,
    Path(key): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AppError> {
    if body.is_empty() {
        return Err(AppError::BadRequest("body must not be empty".to_string()));
    }

    let forwarded = headers.contains_key(FORWARDED_HEADER);
    state.service.set(&key, body.to_vec(), forwarded).await?;

    Ok(StatusCode::OK.into_response())
}

async fn delete_cache(
    State(state): State<AppState>,
    Path(key): Path<String>,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    let forwarded = headers.contains_key(FORWARDED_HEADER);
    let removed = state.service.delete(&key, forwarded).await?;
    let status = if removed {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    Ok(status.into_response())
}

async fn health(State(state): State<AppState>) -> impl IntoResponse {
    let hash_ring = state.service.hash_ring();
    let response = HealthResponse {
        node_id: state.service.node_id().to_string(),
        virtual_nodes: hash_ring.replicas(),
        replication_factor: state.service.replication_factor(),
        members: hash_ring.nodes().to_vec(),
    };
    Json(response)
}

#[derive(serde::Serialize)]
struct HealthResponse {
    node_id: String,
    virtual_nodes: usize,
    replication_factor: usize,
    members: Vec<Node>,
}

#[derive(Debug)]
enum AppError {
    NotFound,
    BadRequest(String),
    Internal(String),
    Cache(CacheError),
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, message) = match self {
            AppError::NotFound => (StatusCode::NOT_FOUND, "key not found".to_string()),
            AppError::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg),
            AppError::Internal(msg) => (StatusCode::INTERNAL_SERVER_ERROR, msg),
            AppError::Cache(err) => match err {
                CacheError::NoNodes => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "cache cluster is not configured".to_string(),
                ),
                CacheError::Forward { node_id, source } => (
                    StatusCode::BAD_GATEWAY,
                    format!("failed to reach node {}: {}", node_id, source),
                ),
                CacheError::Remote {
                    node_id,
                    status,
                    body,
                } => (
                    StatusCode::BAD_GATEWAY,
                    format!("node {} responded with {}: {}", node_id, status, body),
                ),
                CacheError::Storage(err) => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("storage error: {}", err),
                ),
            },
        };

        let payload = serde_json::json!({
            "error": message,
        });
        (status, Json(payload)).into_response()
    }
}

impl From<CacheError> for AppError {
    fn from(value: CacheError) -> Self {
        Self::Cache(value)
    }
}

fn init_tracing() {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(env_filter)
        .with(fmt::layer())
        .init();
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{SignalKind, signal};

        let mut sigterm =
            signal(SignalKind::terminate()).expect("failed to install signal handler");
        sigterm.recv().await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    info!("shutdown signal received");
}

fn ensure_unique_ids(nodes: &[Node]) -> Result<()> {
    let mut seen = HashSet::new();
    for node in nodes {
        if !seen.insert(node.id.clone()) {
            bail!("duplicate node id: {}", node.id);
        }
    }
    Ok(())
}

fn parse_node(input: &str) -> Result<Node, String> {
    let (id, address) = input
        .split_once('=')
        .ok_or_else(|| "expected format id=http://host:port".to_string())?;
    if id.trim().is_empty() {
        return Err("node id must not be empty".into());
    }

    let normalized = normalize_address(address)?;

    Ok(Node {
        id: id.trim().to_string(),
        address: normalized,
    })
}

fn normalize_address(address: &str) -> Result<String, String> {
    let parsed =
        Url::parse(address).map_err(|err| format!("invalid address {}: {}", address, err))?;
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return Err(format!("unsupported scheme {}", parsed.scheme()));
    }
    Ok(parsed.to_string().trim_end_matches('/').to_string())
}
