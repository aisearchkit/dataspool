// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2026 Dataspool Contributors

//! Cross-cluster federation tests using independent Raft groups and real mTLS gRPC.

use super::*;
use crate::{
    FederatedTrustRotationCoordinator,
    federation::{
        FederatedCluster, FederatedClusterStatus, FederatedMigration,
        FederatedRemoteOperationState, MigrationState, MigrationTimeoutPolicy,
    },
    raft::{Command, RaftNode, raft_config, raft_router, test_router_with_shared_raft},
    storage::RocksDbStore,
    task::TaskStore,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use openraft::BasicNode;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    net::{TcpListener, TcpSocket},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken as ShutdownToken;
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};
use tower::{Layer, Service};

const CLIENT_CERT: &[u8] = include_bytes!("../../../tests/fixtures/federation-test-client.pem");
const SERVER_CERT: &[u8] = include_bytes!("../../../tests/fixtures/federation-test-server.pem");
const SERVER_KEY: &[u8] = include_bytes!("../../../tests/fixtures/federation-test-server.key.pem");
const CA_CERT: &[u8] = include_bytes!("../../../tests/fixtures/federation-test-ca.pem");
const ROTATION_CA: &[u8] = include_bytes!("../../../tests/fixtures/federation-rotation/ca.pem");
const ROTATION_SERVER_CERT: &[u8] =
    include_bytes!("../../../tests/fixtures/federation-rotation/server.pem");
const ROTATION_SERVER_KEY: &[u8] =
    include_bytes!("../../../tests/fixtures/federation-rotation/server.key.pem");
const ROTATION_OLD_CLIENT_CERT: &[u8] =
    include_bytes!("../../../tests/fixtures/federation-rotation/old-client.pem");
const ROTATION_OLD_CLIENT_KEY: &[u8] =
    include_bytes!("../../../tests/fixtures/federation-rotation/old-client.key.pem");
const ROTATION_NEW_CLIENT_CERT: &[u8] =
    include_bytes!("../../../tests/fixtures/federation-rotation/new-client.pem");
const ROTATION_NEW_CLIENT_KEY: &[u8] =
    include_bytes!("../../../tests/fixtures/federation-rotation/new-client.key.pem");

fn cert_der(pem: &[u8]) -> Vec<u8> {
    let encoded = std::str::from_utf8(pem)
        .unwrap()
        .lines()
        .filter(|line| !line.starts_with("-----"))
        .collect::<String>();
    STANDARD.decode(encoded).unwrap()
}

fn client_fingerprint() -> String {
    format!("{:x}", Sha256::digest(cert_der(CLIENT_CERT)))
}

fn rotation_old_client_fingerprint() -> String {
    format!("{:x}", Sha256::digest(cert_der(ROTATION_OLD_CLIENT_CERT)))
}

fn rotation_new_client_fingerprint() -> String {
    format!("{:x}", Sha256::digest(cert_der(ROTATION_NEW_CLIENT_CERT)))
}

struct TestRaftCluster {
    _directory: TempDir,
    store: RocksDbStore,
    task_store: Arc<TaskStore<RocksDbStore>>,
    node: Option<RaftNode>,
    node_id: u64,
    raft_addr: String,
    raft_token: String,
    raft_server: Option<JoinHandle<()>>,
}

impl TestRaftCluster {
    async fn start(cluster_id: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let store = RocksDbStore::open(directory.path().join("app")).unwrap();
        let task_store = Arc::new(TaskStore::new(store.clone()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let raft_addr = listener.local_addr().unwrap().to_string();
        let node_id = crate::raft::stable_node_id(cluster_id);
        let raft_token = format!("{cluster_id}-raft-test-token-0123456789");
        let node = RaftNode::new(
            node_id,
            directory.path().join("raft"),
            TaskStore::new(store.clone()),
            raft_config(Duration::from_millis(120), Duration::from_millis(500)),
            raft_token.clone(),
        )
        .await
        .unwrap();
        let router = raft_router(node.handle(), raft_token.clone());
        let raft_server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        node.initialize(BTreeMap::from([(
            node_id,
            BasicNode::new(raft_addr.clone()),
        )]))
        .await
        .unwrap();
        node.wait_for_leader(Duration::from_secs(10)).await.unwrap();
        node.ensure_linearizable().await.unwrap();
        Self {
            _directory: directory,
            store,
            task_store,
            node: Some(node),
            node_id,
            raft_addr,
            raft_token,
            raft_server: Some(raft_server),
        }
    }

    fn node(&self) -> &RaftNode {
        self.node.as_ref().expect("test Raft node is running")
    }

    async fn restart(&mut self) {
        if let Some(server) = self.raft_server.take() {
            server.abort();
            let _ = server.await;
        }
        let old_node = self.node.take().expect("test Raft node is running");
        old_node.shutdown().await.unwrap();
        drop(old_node);
        let listener = TcpListener::bind(&self.raft_addr).await.unwrap();
        // OpenRaft shutdown completes before its RocksDB handle is necessarily
        // released by every background task. Retry only the transient local
        // RocksDB LOCK contention instead of making this crash/restart E2E flaky.
        let mut lock_retries = 0;
        let node = loop {
            match RaftNode::new(
                self.node_id,
                self._directory.path().join("raft"),
                TaskStore::new(self.store.clone()),
                raft_config(Duration::from_millis(120), Duration::from_millis(500)),
                self.raft_token.clone(),
            )
            .await
            {
                Ok(node) => break node,
                Err(error)
                    if lock_retries < 20 && format!("{error:?}").contains("No locks available") =>
                {
                    lock_retries += 1;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("failed to reopen Raft after shutdown: {error}"),
            }
        };
        let router = raft_router(node.handle(), self.raft_token.clone());
        self.raft_server = Some(tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        }));
        node.wait_for_leader(Duration::from_secs(15)).await.unwrap();
        node.ensure_linearizable().await.unwrap();
        self.node = Some(node);
    }

    async fn shutdown(&mut self) {
        if let Some(server) = self.raft_server.take() {
            server.abort();
            let _ = server.await;
        }
        if let Some(node) = self.node.take() {
            node.shutdown().await.unwrap();
        }
    }

    async fn register_peer(&self, peer_id: &str, endpoint: String) {
        let now = chrono::Utc::now().timestamp_millis();
        let response = self
            .node()
            .propose(Command::UpsertFederatedCluster {
                cluster: FederatedCluster {
                    cluster_id: peer_id.into(),
                    endpoint,
                    identity_fingerprint: client_fingerprint(),
                    previous_identity_fingerprint: None,
                    previous_identity_expires_at_ms: None,
                    pending_identity_fingerprint: None,
                    rotation_started_at_ms: None,
                    pending_rotation_grace_period_ms: None,
                    trust_bundle_pem: None,
                    trust_bundle_fingerprint: None,
                    pending_trust_bundle_pem: None,
                    pending_trust_bundle_fingerprint: None,
                    trust_bundle_staged_at_ms: None,
                    previous_trust_bundle_pem: None,
                    previous_trust_bundle_fingerprint: None,
                    previous_trust_bundle_expires_at_ms: None,
                    retired_trust_bundle_fingerprints: Vec::new(),
                    version: env!("CARGO_PKG_VERSION").into(),
                    capabilities: BTreeSet::from([
                        "task-provisioning".into(),
                        "checkpoint-exchange".into(),
                        "distributed-commit".into(),
                    ]),
                    status: FederatedClusterStatus::Healthy,
                    last_seen_at_ms: now,
                    updated_at_ms: now,
                },
                request_id: format!("register-peer:{peer_id}"),
                actor: "e2e-test".into(),
            })
            .await
            .unwrap();
        assert!(response.success, "{}", response.message);
    }
}

#[derive(Clone)]
struct AckFaults {
    prepare: Arc<AtomicBool>,
    commit: Arc<AtomicBool>,
    rotation_stage: Arc<AtomicBool>,
    rotation_proof: Arc<AtomicBool>,
    receive_batch: Arc<AtomicBool>,
    receive_batch_dropped: Arc<AtomicBool>,
    prepare_dropped: Arc<AtomicBool>,
    commit_dropped: Arc<AtomicBool>,
    rotation_stage_dropped: Arc<AtomicBool>,
    rotation_proof_dropped: Arc<AtomicBool>,
    observed_paths: Arc<Mutex<Vec<String>>>,
}

impl Default for AckFaults {
    fn default() -> Self {
        Self {
            prepare: Arc::new(AtomicBool::new(false)),
            commit: Arc::new(AtomicBool::new(false)),
            rotation_stage: Arc::new(AtomicBool::new(false)),
            rotation_proof: Arc::new(AtomicBool::new(false)),
            receive_batch: Arc::new(AtomicBool::new(false)),
            receive_batch_dropped: Arc::new(AtomicBool::new(false)),
            prepare_dropped: Arc::new(AtomicBool::new(false)),
            commit_dropped: Arc::new(AtomicBool::new(false)),
            rotation_stage_dropped: Arc::new(AtomicBool::new(false)),
            rotation_proof_dropped: Arc::new(AtomicBool::new(false)),
            observed_paths: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

#[derive(Clone)]
struct DropFederationAckLayer(AckFaults);

impl<S> Layer<S> for DropFederationAckLayer {
    type Service = DropFederationAck<S>;

    fn layer(&self, inner: S) -> Self::Service {
        DropFederationAck {
            inner,
            faults: self.0.clone(),
        }
    }
}

#[derive(Clone)]
struct DropFederationAck<S> {
    inner: S,
    faults: AckFaults,
}

impl<S, B> Service<tonic::codegen::http::Request<B>> for DropFederationAck<S>
where
    S: Service<
            tonic::codegen::http::Request<B>,
            Response = tonic::codegen::http::Response<tonic::body::BoxBody>,
        > + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    B: Send + 'static,
{
    type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
    type Error = S::Error;
    type Future =
        Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: tonic::codegen::http::Request<B>) -> Self::Future {
        let path = request.uri().path().to_string();
        let mut inner = self.inner.clone();
        let faults = self.faults.clone();
        Box::pin(async move {
            let mut response = inner.call(request).await?;
            faults.observed_paths.lock().unwrap().push(path.clone());
            let lowered = path.to_ascii_lowercase();
            let drop_ack = if lowered.contains("receivefederatedbatch") {
                let drop = faults.receive_batch.swap(false, Ordering::SeqCst);
                if drop {
                    faults.receive_batch_dropped.store(true, Ordering::SeqCst);
                }
                drop
            } else if lowered.contains("preparefederatedcommit") {
                let drop = faults.prepare.swap(false, Ordering::SeqCst);
                if drop {
                    faults.prepare_dropped.store(true, Ordering::SeqCst);
                }
                drop
            } else if lowered.contains("commitfederatedmigration") {
                let drop = faults.commit.swap(false, Ordering::SeqCst);
                if drop {
                    faults.commit_dropped.store(true, Ordering::SeqCst);
                }
                drop
            } else if lowered.contains("stagefederatedcertificaterotation") {
                let drop = faults.rotation_stage.swap(false, Ordering::SeqCst);
                if drop {
                    faults.rotation_stage_dropped.store(true, Ordering::SeqCst);
                }
                drop
            } else if lowered.contains("provefederatedcertificaterotation") {
                let drop = faults.rotation_proof.swap(false, Ordering::SeqCst);
                if drop {
                    faults.rotation_proof_dropped.store(true, Ordering::SeqCst);
                }
                drop
            } else {
                false
            };
            if drop_ack {
                // Return a transport failure without the original gRPC trailers;
                // changing only HTTP status would leave grpc-status=0 in the
                // response and Tonic could correctly treat that as success.
                response = tonic::codegen::http::Response::builder()
                    .status(tonic::codegen::http::StatusCode::SERVICE_UNAVAILABLE)
                    .body(tonic::body::empty_body())
                    .expect("fault response is valid");
            }
            Ok(response)
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChaosEvent {
    Delay(u64),
    Partition,
    Heal,
    DropCommitAck,
    CrashSourceFollower,
    RestartSourceFollower,
    CrashTargetFollower,
    RestartTargetFollower,
    DuplicateReconcile,
}

#[derive(Clone, Copy, Debug)]
struct ChaosConfig {
    rounds: usize,
    max_delay_ms: u64,
    partition_weight: u32,
    ack_loss_weight: u32,
    crash_restart_weight: u32,
    duplicate_reconcile_weight: u32,
}

impl Default for ChaosConfig {
    fn default() -> Self {
        Self {
            rounds: 32,
            max_delay_ms: 20,
            partition_weight: 2,
            ack_loss_weight: 2,
            crash_restart_weight: 2,
            duplicate_reconcile_weight: 2,
        }
    }
}

/// Small deterministic PRNG so a failing chaos sequence can be replayed by seed.
struct ChaosScheduler {
    seed: u64,
    state: u64,
    config: ChaosConfig,
    emitted: usize,
}

impl ChaosScheduler {
    fn new(seed: u64, config: ChaosConfig) -> Self {
        assert!(
            config.partition_weight
                + config.ack_loss_weight
                + config.crash_restart_weight
                + config.duplicate_reconcile_weight
                <= 10,
            "chaos event weights must sum to at most 10"
        );
        assert!(
            config.rounds > 0 && config.rounds <= 512,
            "chaos rounds must be between 1 and 512"
        );
        assert!(
            config.max_delay_ms <= 5_000,
            "chaos delay must not exceed 5000ms"
        );
        Self {
            seed,
            state: if seed == 0 {
                0x9e37_79b9_7f4a_7c15
            } else {
                seed
            },
            config,
            emitted: 0,
        }
    }

    fn next_u64(&mut self) -> u64 {
        // xorshift64*: deterministic across platforms and Rust versions.
        let mut value = self.state;
        value ^= value >> 12;
        value ^= value << 25;
        value ^= value >> 27;
        self.state = value;
        value.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn next_event(&mut self) -> Option<ChaosEvent> {
        if self.emitted >= self.config.rounds {
            return None;
        }
        self.emitted += 1;
        let bucket = self.next_u64() % 100;
        let partition_end = self.config.partition_weight as u64 * 10;
        let ack_end = partition_end + self.config.ack_loss_weight as u64 * 10;
        let restart_end = ack_end + self.config.crash_restart_weight as u64 * 10;
        let duplicate_end = restart_end + self.config.duplicate_reconcile_weight as u64 * 10;
        let event = if bucket < partition_end {
            if self.next_u64() & 1 == 0 {
                ChaosEvent::Partition
            } else {
                ChaosEvent::Heal
            }
        } else if bucket < ack_end {
            ChaosEvent::DropCommitAck
        } else if bucket < restart_end {
            match self.next_u64() % 4 {
                0 => ChaosEvent::CrashSourceFollower,
                1 => ChaosEvent::RestartSourceFollower,
                2 => ChaosEvent::CrashTargetFollower,
                _ => ChaosEvent::RestartTargetFollower,
            }
        } else if bucket < duplicate_end {
            ChaosEvent::DuplicateReconcile
        } else {
            ChaosEvent::Delay(self.next_u64() % (self.config.max_delay_ms + 1))
        };
        Some(event)
    }

    fn seed(&self) -> u64 {
        self.seed
    }
}

fn chaos_env_u64(name: &str, default: u64) -> u64 {
    let Ok(value) = std::env::var(name) else {
        return default;
    };
    let parsed = value
        .strip_prefix("0x")
        .map(|hex| u64::from_str_radix(hex, 16))
        .unwrap_or_else(|| value.parse::<u64>());
    parsed.unwrap_or_else(|error| panic!("invalid {name}={value:?}: {error}"))
}

struct ChaosArtifactRecorder {
    seed: u64,
    config: ChaosConfig,
    events: Vec<String>,
    source_snapshot: Vec<String>,
    target_snapshot: Vec<String>,
    path: Option<PathBuf>,
}

impl ChaosArtifactRecorder {
    fn new(seed: u64, config: ChaosConfig) -> Self {
        let path = std::env::var_os("FEDERATION_CHAOS_ARTIFACT_DIR").map(|directory| {
            PathBuf::from(directory).join(format!("federation-chaos-seed-{seed:016x}.json"))
        });
        Self {
            seed,
            config,
            events: Vec::new(),
            source_snapshot: Vec::new(),
            target_snapshot: Vec::new(),
            path,
        }
    }

    fn record_event(&mut self, event: ChaosEvent) {
        self.record_note(format!("{event:?}"));
    }

    fn record_note(&mut self, note: String) {
        self.events
            .push(format!("{:04}: {note}", self.events.len() + 1));
        self.persist();
    }

    async fn capture(&mut self, source: &TestRaftGroup, target: &TestRaftGroup) {
        self.source_snapshot = source
            .diagnostic_snapshot("ha-leader-change-migration")
            .await;
        self.target_snapshot = target
            .diagnostic_snapshot("ha-leader-change-migration")
            .await;
        self.persist();
    }

    fn persist(&self) {
        let Some(path) = &self.path else {
            return;
        };
        if let Some(parent) = path.parent()
            && let Err(error) = std::fs::create_dir_all(parent)
        {
            eprintln!("failed to create chaos artifact directory: {error}");
            return;
        }
        let payload = serde_json::json!({
            "schema_version": 1,
            "seed": format!("0x{:016x}", self.seed),
            "seed_decimal": self.seed,
            "config": {
                "rounds": self.config.rounds,
                "max_delay_ms": self.config.max_delay_ms,
                "partition_weight": self.config.partition_weight,
                "ack_loss_weight": self.config.ack_loss_weight,
                "crash_restart_weight": self.config.crash_restart_weight,
                "duplicate_reconcile_weight": self.config.duplicate_reconcile_weight,
            },
            "events": self.events,
            "source_raft_members": self.source_snapshot,
            "target_raft_members": self.target_snapshot,
            "replay": format!(
                "FEDERATION_CHAOS_SEED=0x{:016x} FEDERATION_CHAOS_ROUNDS={} FEDERATION_CHAOS_ARTIFACT_DIR=artifacts/federation-chaos cargo test --lib --all-features comms::server::federation_e2e_tests::federation_mtls_recovery_survives_two_source_and_target_leader_changes -- --exact --nocapture",
                self.seed,
                self.config.rounds,
            ),
        });
        let temporary = path.with_extension("json.tmp");
        match serde_json::to_vec_pretty(&payload)
            .map_err(std::io::Error::other)
            .and_then(|bytes| std::fs::write(&temporary, bytes))
            .and_then(|()| std::fs::rename(&temporary, path))
        {
            Ok(()) => {}
            Err(error) => eprintln!(
                "failed to persist chaos artifact {}: {error}",
                path.display()
            ),
        }
    }
}

struct TcpFaultProxy {
    endpoint: String,
    blocked: Arc<AtomicBool>,
    delay_ms: Arc<AtomicU64>,
    connections: Arc<Mutex<Vec<JoinHandle<()>>>>,
    task: JoinHandle<()>,
}

impl TcpFaultProxy {
    async fn start(backend: String) -> Self {
        Self::start_with_tls_host(backend, "localhost").await
    }

    async fn start_with_tls_host(backend: String, tls_host: &str) -> Self {
        Self::start_with_scheme(backend, "https", tls_host).await
    }

    async fn start_http(backend: String) -> Self {
        Self::start_with_scheme(backend, "http", "127.0.0.1").await
    }

    async fn start_with_scheme(backend: String, scheme: &str, host: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!(
            "{scheme}://{host}:{}",
            listener.local_addr().unwrap().port()
        );
        let blocked = Arc::new(AtomicBool::new(false));
        let delay_ms = Arc::new(AtomicU64::new(0));
        let connections = Arc::new(Mutex::new(Vec::<JoinHandle<()>>::new()));
        let gate = blocked.clone();
        let delay_gate = delay_ms.clone();
        let active_connections = connections.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else {
                    break;
                };
                if gate.load(Ordering::SeqCst) {
                    drop(inbound);
                    continue;
                }
                let backend = backend.clone();
                let delay_gate = delay_gate.clone();
                let connection = tokio::spawn(async move {
                    let delay = delay_gate.load(Ordering::SeqCst);
                    if delay > 0 {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    if let Ok(mut outbound) = tokio::net::TcpStream::connect(&backend).await {
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                    }
                });
                active_connections.lock().unwrap().push(connection);
            }
        });
        Self {
            endpoint,
            blocked,
            delay_ms,
            connections,
            task,
        }
    }

    fn set_partitioned(&self, partitioned: bool) {
        self.blocked.store(partitioned, Ordering::SeqCst);
        if partitioned {
            // Abort already-established bidirectional streams as well as
            // rejecting new accepts: this models a real link break, not only
            // a connection-establishment failure.
            for connection in self.connections.lock().unwrap().drain(..) {
                connection.abort();
            }
        }
    }

    fn set_delay(&self, delay: Duration) {
        self.delay_ms
            .store(delay.as_millis() as u64, Ordering::SeqCst);
    }
}

async fn start_target_grpc(
    target: &TestRaftCluster,
    faults: AckFaults,
) -> (String, ShutdownToken, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task_service = Arc::new(RwLock::new(TaskServiceImpl {
        task_store: target.task_store.clone(),
        raft_node: Some(Arc::new(target.node().clone())),
    }));
    // The AWS SDK and tonic can enable different rustls providers in the same
    // test binary. Select ring explicitly before tonic builds its TLS config.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let tls = ServerTlsConfig::new()
        .identity(Identity::from_pem(SERVER_CERT, SERVER_KEY))
        .client_ca_root(Certificate::from_pem(CA_CERT));
    let shutdown = ShutdownToken::new();
    let server_shutdown = shutdown.clone();
    let task = tokio::spawn(async move {
        Server::builder()
            .layer(DropFederationAckLayer(faults))
            .tls_config(tls)
            .unwrap()
            .add_service(task::task_service_server::TaskServiceServer::new(
                task_service,
            ))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                server_shutdown.cancelled_owned(),
            )
            .await
            .unwrap();
    });
    (address.to_string(), shutdown, task)
}

async fn complete_remote_task(target: &TestRaftCluster, task_id: &str) {
    let parsed: crate::types::TaskId = task_id.parse().unwrap();
    let (_, shards) = target
        .task_store
        .get_task_with_aggregate_and_shards(&parsed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(shards.len(), 1, "test migration must create one shard");
    let shard = &shards[0];
    let now = chrono::Utc::now().timestamp_millis();
    let claim = target
        .node()
        .propose(Command::ClaimShard {
            shard_id: shard.shard_id.to_string(),
            node_id: "e2e-worker".into(),
            claim_id: "e2e-claim-1".into(),
            issued_at_ms: now,
            lease_expires_at_ms: now + 60_000,
        })
        .await
        .unwrap();
    assert!(claim.success, "{}", claim.message);
    let claimed = target
        .task_store
        .get_shard(&shard.shard_id)
        .await
        .unwrap()
        .unwrap();
    let complete = target
        .node()
        .propose(Command::CompleteShard {
            shard_id: shard.shard_id.to_string(),
            node_id: "e2e-worker".into(),
            fencing_token: claimed.fencing_token,
            issued_at_ms: chrono::Utc::now().timestamp_millis(),
            total_records: 3,
        })
        .await
        .unwrap();
    assert!(complete.success, "{}", complete.message);
}

#[test]
fn federation_chaos_schedule_is_reproducible_and_bounded() {
    let config = ChaosConfig {
        rounds: 256,
        max_delay_ms: 17,
        ..ChaosConfig::default()
    };
    let mut first = ChaosScheduler::new(0xCAFE_BABE_2026, config);
    let mut replay = ChaosScheduler::new(0xCAFE_BABE_2026, config);
    let mut alternate_seed = ChaosScheduler::new(0xCAFE_BABE_2027, config);
    let first_events = std::iter::from_fn(|| first.next_event()).collect::<Vec<_>>();
    let replay_events = std::iter::from_fn(|| replay.next_event()).collect::<Vec<_>>();
    let alternate_events = std::iter::from_fn(|| alternate_seed.next_event()).collect::<Vec<_>>();
    assert_eq!(
        first_events, replay_events,
        "same seed must replay exact event order"
    );
    assert_eq!(first_events.len(), config.rounds);
    assert_ne!(
        first_events, alternate_events,
        "different seeds should vary the schedule"
    );
    assert!(
        first_events
            .iter()
            .any(|event| matches!(event, ChaosEvent::Delay(ms) if *ms <= config.max_delay_ms))
    );
    assert!(first_events.contains(&ChaosEvent::Partition));
    assert!(first_events.contains(&ChaosEvent::Heal));
    assert!(first_events.contains(&ChaosEvent::DropCommitAck));
    assert!(first_events.contains(&ChaosEvent::CrashSourceFollower));
    assert!(first_events.contains(&ChaosEvent::RestartSourceFollower));
    assert!(first_events.contains(&ChaosEvent::CrashTargetFollower));
    assert!(first_events.contains(&ChaosEvent::RestartTargetFollower));
    assert!(first_events.contains(&ChaosEvent::DuplicateReconcile));
    assert!(
        first.next_event().is_none(),
        "scheduler must stop at configured round count"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_raft_clusters_recover_from_partition_lost_acks_and_source_crash() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut source = TestRaftCluster::start("federation-source-e2e").await;
    let mut target = TestRaftCluster::start("federation-target-e2e").await;
    let faults = AckFaults::default();
    let (target_addr, target_shutdown, target_server) =
        start_target_grpc(&target, faults.clone()).await;
    let proxy = TcpFaultProxy::start(target_addr).await;

    // The registry stores both the local cluster identity and its federation
    // peers; migration creation validates both endpoints are registered/healthy.
    source
        .register_peer("federation-source-e2e", "https://127.0.0.1:1".into())
        .await;
    source
        .register_peer("federation-target-e2e", proxy.endpoint.clone())
        .await;
    target
        .register_peer("federation-target-e2e", "https://127.0.0.1:1".into())
        .await;
    target
        .register_peer("federation-source-e2e", "https://127.0.0.1:1".into())
        .await;

    let now = chrono::Utc::now().timestamp_millis();
    let migration = FederatedMigration {
        migration_id: "e2e-migration-commit-loss".into(),
        source_cluster: "federation-source-e2e".into(),
        target_cluster: "federation-target-e2e".into(),
        task_id: "e2e-logical-task".into(),
        required_capabilities: BTreeSet::from(["task-provisioning".into()]),
        state: MigrationState::Planned,
        generation: 0,
        created_at_ms: now,
        updated_at_ms: now,
        last_error: None,
        task_name: "federated-e2e-task".into(),
        source_config: "{}".into(),
        sink_config: "{}".into(),
        transform_config: None,
        sharding_strategy: None,
        priority: 1,
        tags: HashMap::new(),
        source_task_id: None,
        remote_task_id: None,
        remote_task_state: None,
        remote_checkpoint: None,
        last_reconciled_at_ms: None,
        deadline_at_ms: None,
        execution_budget_ms: None,
        retry_budget: Some(3),
        timeout_policy: MigrationTimeoutPolicy::Fail,
    };
    let created = source
        .node()
        .propose(Command::CreateFederatedMigration {
            migration: Box::new(migration),
            request_id: "e2e-create-migration".into(),
            actor: "e2e-test".into(),
        })
        .await
        .unwrap();
    assert!(created.success, "{}", created.message);

    let cert_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let ca = cert_dir.join("federation-test-ca.pem");
    let client_cert = cert_dir.join("federation-test-client.pem");
    let client_key = cert_dir.join("federation-test-client.key.pem");
    let orchestrator = crate::federation::orchestrator::FederatedOrchestrator::new(
        source.task_store.clone(),
        Arc::new(source.node().clone()),
        "federation-source-e2e",
        ca.clone(),
        client_cert.clone(),
        client_key.clone(),
    );

    // First prove a symmetric TCP partition: the source cannot establish the
    // mTLS gRPC channel, and no target task is provisioned while isolated.
    orchestrator.reconcile_once().await.unwrap(); // Planned -> Preparing
    proxy.set_partitioned(true);
    orchestrator.reconcile_once().await.unwrap();
    assert!(target.task_store.list_tasks().await.unwrap().is_empty());
    proxy.set_partitioned(false);
    orchestrator.reconcile_once().await.unwrap(); // provision exactly one task

    let mut persisted = source
        .task_store
        .get_federated_migration("e2e-migration-commit-loss")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.state, MigrationState::Running);
    let remote_task_id = persisted.remote_task_id.clone().unwrap();
    let source_task_id: crate::types::TaskId = persisted
        .source_task_id
        .as_deref()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(target.task_store.list_tasks().await.unwrap().len(), 1);

    // A manual pause is a bilateral operation: the source state transition
    // must be reconciled to the target over the real mTLS TaskService channel.
    let paused = source
        .node()
        .propose(Command::TransitionFederatedMigration {
            migration_id: "e2e-migration-commit-loss".into(),
            next_state: MigrationState::Paused,
            expected_generation: 0,
            at_ms: chrono::Utc::now().timestamp_millis(),
            error: None,
            request_id: "e2e-manual-pause".into(),
            actor: "e2e-operator".into(),
        })
        .await
        .unwrap();
    assert!(paused.success, "{}", paused.message);
    orchestrator.reconcile_once().await.unwrap();
    let remote_task = target.task_store.list_tasks().await.unwrap().remove(0);
    let source_task = source
        .task_store
        .get_task(&source_task_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(source_task.state, crate::types::TaskState::Paused);
    assert_eq!(remote_task.state, crate::types::TaskState::Paused);
    assert_eq!(
        source
            .task_store
            .get_federated_migration("e2e-migration-commit-loss")
            .await
            .unwrap()
            .unwrap()
            .remote_task_state
            .as_deref(),
        Some("paused")
    );

    let resumed = source
        .node()
        .propose(Command::TransitionFederatedMigration {
            migration_id: "e2e-migration-commit-loss".into(),
            next_state: MigrationState::Preparing,
            expected_generation: 0,
            at_ms: chrono::Utc::now().timestamp_millis(),
            error: None,
            request_id: "e2e-manual-resume".into(),
            actor: "e2e-operator".into(),
        })
        .await
        .unwrap();
    assert!(resumed.success, "{}", resumed.message);
    orchestrator.reconcile_once().await.unwrap();
    let remote_task = target.task_store.list_tasks().await.unwrap().remove(0);
    assert!(matches!(
        remote_task.state,
        crate::types::TaskState::Running { .. }
    ));
    let source_task = source
        .task_store
        .get_task(&source_task_id)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        source_task.state,
        crate::types::TaskState::Running { .. }
    ));
    persisted = source
        .task_store
        .get_federated_migration("e2e-migration-commit-loss")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.state, MigrationState::Running);

    complete_remote_task(&target, &remote_task_id).await;

    // Drop the real gRPC Prepare response only after the target handler has
    // committed Prepared to its independent Raft group.
    faults.prepare.store(true, Ordering::SeqCst);
    orchestrator.reconcile_once().await.unwrap();
    let prepared = target
        .task_store
        .get_federated_remote_operation("e2e-migration-commit-loss", 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(prepared.state, FederatedRemoteOperationState::Prepared);
    assert!(
        faults.prepare_dropped.load(Ordering::SeqCst),
        "Prepare response fault was not triggered; observed gRPC paths: {:?}",
        faults.observed_paths.lock().unwrap()
    );
    persisted = source
        .task_store
        .get_federated_migration("e2e-migration-commit-loss")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.state, MigrationState::Running);

    // Retry Prepare with the same idempotency key and advance to Committing.
    orchestrator.reconcile_once().await.unwrap();
    persisted = source
        .task_store
        .get_federated_migration("e2e-migration-commit-loss")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.state, MigrationState::Committing);

    // Commit is durably applied on target, but the response is dropped by the
    // gRPC fault layer. The source must remain Committing until reconciliation.
    faults.commit.store(true, Ordering::SeqCst);
    orchestrator.reconcile_once().await.unwrap();
    let committed = target
        .task_store
        .get_federated_remote_operation("e2e-migration-commit-loss", 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(committed.state, FederatedRemoteOperationState::Committed);
    assert!(faults.commit_dropped.load(Ordering::SeqCst));
    persisted = source
        .task_store
        .get_federated_migration("e2e-migration-commit-loss")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.state, MigrationState::Committing);

    // Simulate a source process crash after target commit and before source
    // acknowledgement persistence. Restart from the same durable RocksDB/Raft log.
    drop(orchestrator);
    source.restart().await;
    let recovered = crate::federation::orchestrator::FederatedOrchestrator::new(
        source.task_store.clone(),
        Arc::new(source.node().clone()),
        "federation-source-e2e",
        ca,
        client_cert,
        client_key,
    );
    recovered.reconcile_once().await.unwrap();
    let completed = source
        .task_store
        .get_federated_migration("e2e-migration-commit-loss")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.state, MigrationState::Completed);
    assert_eq!(
        completed.remote_task_id.as_deref(),
        Some(remote_task_id.as_str())
    );
    assert_eq!(target.task_store.list_tasks().await.unwrap().len(), 1);
    assert_eq!(
        target
            .task_store
            .get_federated_remote_operation("e2e-migration-commit-loss", 0)
            .await
            .unwrap()
            .unwrap()
            .state,
        FederatedRemoteOperationState::Committed
    );

    // A further leader reconciliation is a no-op: no duplicate remote task and
    // no second migration execution can be scheduled.
    recovered.reconcile_once().await.unwrap();
    assert_eq!(target.task_store.list_tasks().await.unwrap().len(), 1);

    proxy.task.abort();
    target_shutdown.cancel();
    let _ = target_server.await;
    if let Some(server) = source.raft_server.take() {
        server.abort();
    }
    if let Some(server) = target.raft_server.take() {
        server.abort();
    }
    source.node().shutdown().await.unwrap();
    target.node().shutdown().await.unwrap();
}

/// Three-member Raft group used to exercise federation recovery across actual
/// leader replacement (rather than restarting the same single-member group).
struct TestRaftGroup {
    directories: Vec<TempDir>,
    stores: Vec<RocksDbStore>,
    nodes: Vec<Option<RaftNode>>,
    tokens: String,
    servers: Vec<Option<JoinHandle<()>>>,
    server_shutdowns: Vec<Option<ShutdownToken>>,
    raft_handles: Vec<Arc<RwLock<Option<Arc<crate::raft::Raft>>>>>,
    ids: [u64; 3],
}

impl TestRaftGroup {
    async fn start(token: &str) -> Self {
        let mut directories = Vec::new();
        let mut stores = Vec::new();
        let mut listeners = Vec::new();
        let mut addresses = Vec::new();
        for _ in 0..3 {
            let directory = tempfile::tempdir().unwrap();
            stores.push(RocksDbStore::open(directory.path().join("app")).unwrap());
            let socket = TcpSocket::new_v4().unwrap();
            socket.set_reuseaddr(true).unwrap();
            socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let listener = socket.listen(1024).unwrap();
            addresses.push(listener.local_addr().unwrap().to_string());
            directories.push(directory);
            listeners.push(listener);
        }
        let ids = [11, 22, 33];
        let members = ids
            .iter()
            .zip(&addresses)
            .map(|(id, address)| (*id, BasicNode::new(address.clone())))
            .collect::<BTreeMap<_, _>>();
        let config = raft_config(Duration::from_millis(150), Duration::from_millis(600));
        let mut nodes = Vec::new();
        let mut servers = Vec::new();
        let mut server_shutdowns = Vec::new();
        let mut raft_handles = Vec::new();
        for index in 0..3 {
            let node = RaftNode::new(
                ids[index],
                directories[index].path().join("raft"),
                TaskStore::new(stores[index].clone()),
                config.clone(),
                token.to_string(),
            )
            .await
            .unwrap();
            let raft_handle = Arc::new(RwLock::new(Some(node.handle())));
            let router = test_router_with_shared_raft(raft_handle.clone(), token.to_string());
            let listener = listeners.remove(0);
            let shutdown = ShutdownToken::new();
            let server_shutdown = shutdown.clone();
            servers.push(Some(tokio::spawn(async move {
                let _ = axum::serve(listener, router)
                    .with_graceful_shutdown(server_shutdown.cancelled_owned())
                    .await;
            })));
            server_shutdowns.push(Some(shutdown));
            raft_handles.push(raft_handle);
            nodes.push(Some(node));
        }
        nodes[0]
            .as_ref()
            .unwrap()
            .initialize(members)
            .await
            .unwrap();
        let group = Self {
            directories,
            stores,
            nodes,
            tokens: token.to_string(),
            servers,
            server_shutdowns,
            raft_handles,
            ids,
        };
        group.wait_for_leader(None).await;
        group
    }

    fn node(&self, index: usize) -> &RaftNode {
        self.nodes[index].as_ref().expect("Raft member is running")
    }

    fn task_store(&self, index: usize) -> Arc<TaskStore<RocksDbStore>> {
        Arc::new(TaskStore::new(self.stores[index].clone()))
    }

    async fn diagnostic_snapshot(&self, migration_id: &str) -> Vec<String> {
        let mut members = Vec::with_capacity(self.stores.len());
        for index in 0..self.stores.len() {
            let store = self.task_store(index);
            let migration = store
                .get_federated_migration(migration_id)
                .await
                .map(|value| format!("{value:#?}"))
                .unwrap_or_else(|error| format!("read_error: {error}"));
            let remote_operation = store
                .get_federated_remote_operation(migration_id, 0)
                .await
                .map(|value| format!("{value:#?}"))
                .unwrap_or_else(|error| format!("read_error: {error}"));
            let tasks = store
                .list_tasks()
                .await
                .map(|value| format!("{value:#?}"))
                .unwrap_or_else(|error| format!("read_error: {error}"));
            let raft_metrics = self.nodes[index]
                .as_ref()
                .map(|node| format!("{:#?}", node.handle().metrics().borrow().clone()))
                .unwrap_or_else(|| "offline".to_string());
            members.push(format!(
                "member_id={} running={} raft_metrics={} migration={} remote_operation={} tasks={}",
                self.ids[index],
                self.nodes[index].is_some(),
                raft_metrics,
                migration,
                remote_operation,
                tasks,
            ));
        }
        members
    }

    async fn wait_for_leader(&self, excluded: Option<usize>) -> usize {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                for (index, node) in self.nodes.iter().enumerate() {
                    if Some(index) != excluded
                        && let Some(node) = node
                        && node.is_leader().await
                    {
                        return index;
                    }
                }
                tokio::time::sleep(Duration::from_millis(75)).await;
            }
        })
        .await
        .expect("three-member Raft group did not elect a leader")
    }

    async fn stop(&mut self, index: usize) {
        if let Some(node) = self.nodes[index].take() {
            node.shutdown().await.unwrap();
            drop(node);
        }
        *self.raft_handles[index].write().await = None;
    }

    async fn restart(&mut self, index: usize) {
        // Drop the old, shut-down Raft handle before reopening its RocksDB path.
        *self.raft_handles[index].write().await = None;
        let node = RaftNode::new(
            self.ids[index],
            self.directories[index].path().join("raft"),
            TaskStore::new(self.stores[index].clone()),
            raft_config(Duration::from_millis(150), Duration::from_millis(600)),
            self.tokens.clone(),
        )
        .await
        .unwrap();
        *self.raft_handles[index].write().await = Some(node.handle());
        self.nodes[index] = Some(node);
    }

    async fn restart_all(&mut self) {
        for index in 0..3 {
            self.stop(index).await;
        }
        for index in 0..3 {
            self.restart(index).await;
        }
        let leader = self.wait_for_leader(None).await;
        self.node(leader).ensure_linearizable().await.unwrap();
    }

    async fn shutdown_all(&mut self) {
        for index in 0..3 {
            self.stop(index).await;
        }
        for shutdown in self.server_shutdowns.iter_mut().filter_map(Option::take) {
            shutdown.cancel();
        }
        for server in self.servers.iter_mut().filter_map(Option::take) {
            server.abort();
            let _ = server.await;
        }
    }

    async fn wait_replicated_migration(&self, migration_id: &str, expected: MigrationState) {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let mut all = true;
                for (index, store) in self.stores.iter().enumerate() {
                    if self.nodes[index].is_none() {
                        continue;
                    }
                    let value = TaskStore::new(store.clone())
                        .get_federated_migration(migration_id)
                        .await
                        .unwrap();
                    if value.is_none_or(|migration| migration.state != expected) {
                        all = false;
                        break;
                    }
                }
                if all {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("federated migration did not replicate to every Raft member");
    }

    async fn wait_replicated_remote_operation(
        &self,
        migration_id: &str,
        generation: u64,
        expected: FederatedRemoteOperationState,
    ) {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let mut all = true;
                for (index, store) in self.stores.iter().enumerate() {
                    if self.nodes[index].is_none() {
                        continue;
                    }
                    let value = TaskStore::new(store.clone())
                        .get_federated_remote_operation(migration_id, generation)
                        .await
                        .unwrap();
                    if value.is_none_or(|operation| operation.state != expected) {
                        all = false;
                        break;
                    }
                }
                if all {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("remote operation did not replicate to every Raft member");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn federated_certificate_rotation_recovers_across_independent_raft_failover_and_lost_acks() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut source = TestRaftGroup::start("federation-rotation-source-ha").await;
    let mut target = TestRaftGroup::start("federation-rotation-target-ha").await;
    let source_leader = source.wait_for_leader(None).await;
    let target_leader = target.wait_for_leader(None).await;
    let old_fingerprint = rotation_old_client_fingerprint();
    let new_fingerprint = rotation_new_client_fingerprint();

    for (group, leader, peer_id) in [
        (&source, source_leader, "rotation-target-ha"),
        (&target, target_leader, "rotation-source-ha"),
    ] {
        let now = chrono::Utc::now().timestamp_millis();
        let result = group
            .node(leader)
            .propose(Command::UpsertFederatedCluster {
                cluster: FederatedCluster {
                    cluster_id: peer_id.into(),
                    endpoint: "https://127.0.0.1:1".into(),
                    identity_fingerprint: old_fingerprint.clone(),
                    previous_identity_fingerprint: None,
                    previous_identity_expires_at_ms: None,
                    pending_identity_fingerprint: None,
                    rotation_started_at_ms: None,
                    pending_rotation_grace_period_ms: None,
                    trust_bundle_pem: None,
                    trust_bundle_fingerprint: None,
                    pending_trust_bundle_pem: None,
                    pending_trust_bundle_fingerprint: None,
                    trust_bundle_staged_at_ms: None,
                    previous_trust_bundle_pem: None,
                    previous_trust_bundle_fingerprint: None,
                    previous_trust_bundle_expires_at_ms: None,
                    retired_trust_bundle_fingerprints: Vec::new(),
                    version: env!("CARGO_PKG_VERSION").into(),
                    capabilities: BTreeSet::new(),
                    status: FederatedClusterStatus::Healthy,
                    last_seen_at_ms: now,
                    updated_at_ms: now,
                },
                request_id: format!("register:{peer_id}"),
                actor: "rotation-ha-e2e".into(),
            })
            .await
            .unwrap();
        assert!(result.success, "{}", result.message);
    }

    let tls = ServerTlsConfig::new()
        .identity(Identity::from_pem(
            ROTATION_SERVER_CERT,
            ROTATION_SERVER_KEY,
        ))
        .client_ca_root(Certificate::from_pem(ROTATION_CA));
    let source_service = Arc::new(RwLock::new(TaskServiceImpl {
        task_store: source.task_store(source_leader),
        raft_node: Some(Arc::new(source.node(source_leader).clone())),
    }));
    let target_service = Arc::new(RwLock::new(TaskServiceImpl {
        task_store: target.task_store(target_leader),
        raft_node: Some(Arc::new(target.node(target_leader).clone())),
    }));
    let source_faults = AckFaults::default();
    let target_faults = AckFaults::default();
    let source_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source_backend = source_listener.local_addr().unwrap().to_string();
    let target_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_backend = target_listener.local_addr().unwrap().to_string();
    let source_shutdown = ShutdownToken::new();
    let target_shutdown = ShutdownToken::new();
    let source_server_shutdown = source_shutdown.clone();
    let target_server_shutdown = target_shutdown.clone();
    let source_server_service = source_service.clone();
    let target_server_service = target_service.clone();
    let source_server_faults = source_faults.clone();
    let target_server_faults = target_faults.clone();
    let source_tls = tls.clone();
    let source_server = tokio::spawn(async move {
        Server::builder()
            .layer(DropFederationAckLayer(source_server_faults))
            .tls_config(source_tls)
            .unwrap()
            .add_service(task::task_service_server::TaskServiceServer::new(
                source_server_service,
            ))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(source_listener),
                source_server_shutdown.cancelled_owned(),
            )
            .await
            .unwrap();
    });
    let target_server = tokio::spawn(async move {
        Server::builder()
            .layer(DropFederationAckLayer(target_server_faults))
            .tls_config(tls)
            .unwrap()
            .add_service(task::task_service_server::TaskServiceServer::new(
                target_server_service,
            ))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(target_listener),
                target_server_shutdown.cancelled_owned(),
            )
            .await
            .unwrap();
    });
    // The rotation test server certificate is intentionally IP-SAN-only.
    let source_proxy = TcpFaultProxy::start_with_tls_host(source_backend, "127.0.0.1").await;
    let target_proxy = TcpFaultProxy::start_with_tls_host(target_backend, "127.0.0.1").await;
    let source_endpoint = source_proxy.endpoint.clone();
    let target_endpoint = target_proxy.endpoint.clone();

    let directory = tempfile::tempdir().unwrap();
    let write = |name: &str, bytes: &[u8]| {
        let path = directory.path().join(name);
        std::fs::write(&path, bytes).unwrap();
        path
    };
    let ca = write("ca.pem", ROTATION_CA);
    let old_cert = write("old-client.pem", ROTATION_OLD_CLIENT_CERT);
    let old_key = write("old-client.key.pem", ROTATION_OLD_CLIENT_KEY);
    let new_cert = write("new-client.pem", ROTATION_NEW_CLIENT_CERT);
    let new_key = write("new-client.key.pem", ROTATION_NEW_CLIENT_KEY);

    // Both independent clusters stage the peer's replacement leaf certificate
    // using the currently trusted identity. A lost Stage response is retried
    // with the same request ID and must not create a second transition.
    let mut old_to_target =
        crate::comms::client::GrpcClient::connect_mtls(&target_endpoint, &ca, &old_cert, &old_key)
            .await
            .unwrap();
    target_faults.rotation_stage.store(true, Ordering::SeqCst);
    assert!(
        old_to_target
            .stage_federated_certificate_rotation(
                "rotation-source-ha",
                &new_fingerprint,
                "target-stage-ha",
                120_000,
            )
            .await
            .is_err()
    );
    assert!(target_faults.rotation_stage_dropped.load(Ordering::SeqCst));
    let staged_target = old_to_target
        .stage_federated_certificate_rotation(
            "rotation-source-ha",
            &new_fingerprint,
            "target-stage-ha",
            120_000,
        )
        .await
        .unwrap();
    assert!(staged_target.accepted, "{}", staged_target.message);

    let mut old_to_source =
        crate::comms::client::GrpcClient::connect_mtls(&source_endpoint, &ca, &old_cert, &old_key)
            .await
            .unwrap();
    let staged_source = old_to_source
        .stage_federated_certificate_rotation(
            "rotation-target-ha",
            &new_fingerprint,
            "source-stage-ha",
            120_000,
        )
        .await
        .unwrap();
    assert!(staged_source.accepted, "{}", staged_source.message);

    // Break both inter-cluster TCP paths while each side elects a new Raft
    // leader. The registry must remain locally durable and no proof can pass
    // until the independent links are restored.
    source_proxy.set_partitioned(true);
    target_proxy.set_partitioned(true);

    // Stop each current leader while the staged state is durable, elect new
    // leaders independently, then restart the old leaders from their Raft logs.
    source.stop(source_leader).await;
    target.stop(target_leader).await;
    let source_leader_2 = source.wait_for_leader(Some(source_leader)).await;
    let target_leader_2 = target.wait_for_leader(Some(target_leader)).await;
    *source_service.write().await = TaskServiceImpl {
        task_store: source.task_store(source_leader_2),
        raft_node: Some(Arc::new(source.node(source_leader_2).clone())),
    };
    *target_service.write().await = TaskServiceImpl {
        task_store: target.task_store(target_leader_2),
        raft_node: Some(Arc::new(target.node(target_leader_2).clone())),
    };
    source.restart(source_leader).await;
    target.restart(target_leader).await;
    source_proxy.set_partitioned(false);
    target_proxy.set_partitioned(false);

    for (group, peer_id) in [
        (&source, "rotation-target-ha"),
        (&target, "rotation-source-ha"),
    ] {
        for member in 0..3 {
            let cluster = group
                .task_store(member)
                .get_federated_cluster(peer_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                cluster.pending_identity_fingerprint.as_deref(),
                Some(new_fingerprint.as_str())
            );
            assert_eq!(cluster.identity_fingerprint, old_fingerprint);
        }
    }

    // The new certificate proves possession against both clusters. On the
    // target, deliberately lose the Proof response after the Raft commit.
    let mut new_to_target =
        crate::comms::client::GrpcClient::connect_mtls(&target_endpoint, &ca, &new_cert, &new_key)
            .await
            .unwrap();
    target_faults.rotation_proof.store(true, Ordering::SeqCst);
    assert!(
        new_to_target
            .prove_federated_certificate_rotation(
                "rotation-source-ha",
                &new_fingerprint,
                "target-proof-ha",
            )
            .await
            .is_err()
    );
    assert!(target_faults.rotation_proof_dropped.load(Ordering::SeqCst));
    let committed_target = target
        .task_store(target_leader_2)
        .get_federated_cluster("rotation-source-ha")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(committed_target.identity_fingerprint, new_fingerprint);
    let target_expiry = committed_target.previous_identity_expires_at_ms.unwrap();

    // Restart the target leader after the commit but before the client sees an
    // ACK. Retrying the exact proof request must return the original deadline.
    target.stop(target_leader_2).await;
    let target_leader_3 = target.wait_for_leader(Some(target_leader_2)).await;
    *target_service.write().await = TaskServiceImpl {
        task_store: target.task_store(target_leader_3),
        raft_node: Some(Arc::new(target.node(target_leader_3).clone())),
    };
    target.restart(target_leader_2).await;
    let replay_target = new_to_target
        .prove_federated_certificate_rotation(
            "rotation-source-ha",
            &new_fingerprint,
            "target-proof-ha",
        )
        .await
        .unwrap();
    assert!(replay_target.accepted, "{}", replay_target.message);
    assert_eq!(
        replay_target.previous_fingerprint_expires_at_ms,
        target_expiry
    );

    let mut new_to_source =
        crate::comms::client::GrpcClient::connect_mtls(&source_endpoint, &ca, &new_cert, &new_key)
            .await
            .unwrap();
    let proved_source = new_to_source
        .prove_federated_certificate_rotation(
            "rotation-target-ha",
            &new_fingerprint,
            "source-proof-ha",
        )
        .await
        .unwrap();
    assert!(proved_source.accepted, "{}", proved_source.message);

    // Verify both registries have converged on every replica. The previous
    // fingerprint remains valid only until the committed deadline; pending
    // state is cleared and replay cannot move that deadline forward.
    for (group, peer_id) in [
        (&source, "rotation-target-ha"),
        (&target, "rotation-source-ha"),
    ] {
        for member in 0..3 {
            let cluster = group
                .task_store(member)
                .get_federated_cluster(peer_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(cluster.identity_fingerprint, new_fingerprint);
            assert_eq!(
                cluster.previous_identity_fingerprint.as_deref(),
                Some(old_fingerprint.as_str())
            );
            assert!(cluster.pending_identity_fingerprint.is_none());
            assert!(cluster.previous_identity_expires_at_ms.is_some());
            assert!(
                cluster
                    .accepts_fingerprint(&old_fingerprint, chrono::Utc::now().timestamp_millis())
            );
            assert!(
                cluster
                    .accepts_fingerprint(&new_fingerprint, chrono::Utc::now().timestamp_millis())
            );
            assert!(!cluster.accepts_fingerprint(
                &old_fingerprint,
                cluster.previous_identity_expires_at_ms.unwrap()
            ));
        }
    }

    // A late old-certificate request is still within the overlap TLS window,
    // but cannot stage another rotation because it is no longer the active pin.
    let late_old_stage = old_to_target
        .stage_federated_certificate_rotation(
            "rotation-source-ha",
            &"d".repeat(64),
            "old-cert-stale-stage",
            120_000,
        )
        .await
        .unwrap();
    assert!(!late_old_stage.accepted);

    source_shutdown.cancel();
    target_shutdown.cancel();
    source_proxy.task.abort();
    target_proxy.task.abort();
    source_server.await.unwrap();
    target_server.await.unwrap();
    source.shutdown_all().await;
    target.shutdown_all().await;
}

fn trust_bundle_old_client_fingerprint() -> String {
    format!(
        "{:x}",
        Sha256::digest(cert_der(include_bytes!(
            "../../../tests/fixtures/federation-trust-bundle/old-client.pem"
        )))
    )
}

fn trust_bundle_new_client_fingerprint() -> String {
    format!(
        "{:x}",
        Sha256::digest(cert_der(include_bytes!(
            "../../../tests/fixtures/federation-trust-bundle/new-client.pem"
        )))
    )
}

async fn spawn_managed_trust_server(
    group: &TestRaftGroup,
    leader: usize,
    address: &str,
    certificate: &std::path::Path,
    private_key: &std::path::Path,
    configured_ca: &std::path::Path,
) -> (ShutdownToken, JoinHandle<()>) {
    let server = GrpcServer::new(
        address,
        group.task_store(leader),
        Some(Arc::new(group.node(leader).clone())),
    )
    .await
    .unwrap()
    .with_mtls_files(certificate, private_key, configured_ca)
    .await
    .unwrap();
    let shutdown = ShutdownToken::new();
    let server_shutdown = shutdown.clone();
    let task = tokio::spawn(async move {
        server.serve_until_cancelled(server_shutdown).await.unwrap();
    });
    (shutdown, task)
}

async fn connect_trust_bundle_client(
    endpoint: &str,
    ca: &std::path::Path,
    certificate: &std::path::Path,
    key: &std::path::Path,
) -> crate::comms::GrpcClient {
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            match crate::comms::GrpcClient::connect_mtls(endpoint, ca, certificate, key).await {
                Ok(client) => return client,
                Err(_) => tokio::time::sleep(Duration::from_millis(75)).await,
            }
        }
    })
    .await
    .expect("managed trust bundle gRPC endpoint did not accept mTLS")
}

async fn propose_ca_stage_and_activate(
    group: &TestRaftGroup,
    peer_id: &str,
    old_ca: &str,
    new_ca: &str,
    old_ca_fingerprint: &str,
    new_ca_fingerprint: &str,
    at_ms: i64,
) -> i64 {
    let leader = group.wait_for_leader(None).await;
    let stage = group
        .node(leader)
        .propose(Command::StageFederatedTrustBundle {
            cluster_id: peer_id.into(),
            current_fingerprint: old_ca_fingerprint.into(),
            bundle_pem: new_ca.into(),
            bundle_fingerprint: new_ca_fingerprint.into(),
            at_ms,
            request_id: format!("trust-stage-{peer_id}"),
            actor: "trust-bundle-ha-e2e".into(),
        })
        .await
        .unwrap();
    assert!(stage.success, "{}", stage.message);
    let activate_at = at_ms + 1;
    let activation = group
        .node(leader)
        .propose(Command::ActivateFederatedTrustBundle {
            cluster_id: peer_id.into(),
            bundle_fingerprint: new_ca_fingerprint.into(),
            at_ms: activate_at,
            overlap_ms: 60_000,
            request_id: format!("trust-activate-{peer_id}"),
            actor: "trust-bundle-ha-e2e".into(),
        })
        .await
        .unwrap();
    assert!(activation.success, "{}", activation.message);
    let expiry = activate_at + 60_000;
    let replay = group
        .node(leader)
        .propose(Command::ActivateFederatedTrustBundle {
            cluster_id: peer_id.into(),
            bundle_fingerprint: new_ca_fingerprint.into(),
            at_ms: expiry + 60_000,
            overlap_ms: 60_000,
            request_id: format!("trust-activate-{peer_id}"),
            actor: "lost-ack-replay".into(),
        })
        .await
        .unwrap();
    assert!(replay.success, "{}", replay.message);
    let cluster = group
        .task_store(leader)
        .get_federated_cluster(peer_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cluster.previous_trust_bundle_expires_at_ms, Some(expiry));
    assert_eq!(cluster.previous_trust_bundle_pem.as_deref(), Some(old_ca));
    expiry
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn federated_trust_bundle_rotation_converges_across_two_three_member_raft_groups_and_live_mtls()
 {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut source = TestRaftGroup::start("federation-trust-source-ha").await;
    let mut target = TestRaftGroup::start("federation-trust-target-ha").await;
    let source_leader = source.wait_for_leader(None).await;
    let target_leader = target.wait_for_leader(None).await;

    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/federation-trust-bundle");
    let old_ca = std::fs::read(fixture.join("old-ca.pem")).unwrap();
    let new_ca = std::fs::read(fixture.join("new-ca.pem")).unwrap();
    let old_ca_pem = String::from_utf8(old_ca.clone()).unwrap();
    let new_ca_pem = String::from_utf8(new_ca.clone()).unwrap();
    let old_ca_fingerprint = crate::federation::validate_trust_bundle(&old_ca_pem).unwrap();
    let new_ca_fingerprint = crate::federation::validate_trust_bundle(&new_ca_pem).unwrap();
    let old_client_fingerprint = trust_bundle_old_client_fingerprint();
    let new_client_fingerprint = trust_bundle_new_client_fingerprint();

    for (group, leader, peer_id) in [
        (&source, source_leader, "trust-target"),
        (&target, target_leader, "trust-source"),
    ] {
        let now = chrono::Utc::now().timestamp_millis();
        let result = group
            .node(leader)
            .propose(Command::UpsertFederatedCluster {
                cluster: FederatedCluster {
                    cluster_id: peer_id.into(),
                    endpoint: "https://127.0.0.1:1".into(),
                    identity_fingerprint: old_client_fingerprint.clone(),
                    previous_identity_fingerprint: None,
                    previous_identity_expires_at_ms: None,
                    pending_identity_fingerprint: None,
                    rotation_started_at_ms: None,
                    pending_rotation_grace_period_ms: None,
                    trust_bundle_pem: Some(old_ca_pem.clone()),
                    trust_bundle_fingerprint: Some(old_ca_fingerprint.clone()),
                    pending_trust_bundle_pem: None,
                    pending_trust_bundle_fingerprint: None,
                    trust_bundle_staged_at_ms: None,
                    previous_trust_bundle_pem: None,
                    previous_trust_bundle_fingerprint: None,
                    previous_trust_bundle_expires_at_ms: None,
                    retired_trust_bundle_fingerprints: Vec::new(),
                    version: env!("CARGO_PKG_VERSION").into(),
                    capabilities: BTreeSet::new(),
                    status: FederatedClusterStatus::Healthy,
                    last_seen_at_ms: now,
                    updated_at_ms: now,
                },
                request_id: format!("register-{peer_id}"),
                actor: "trust-bundle-ha-e2e".into(),
            })
            .await
            .unwrap();
        assert!(result.success, "{}", result.message);
    }

    let source_dir = tempfile::tempdir().unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let write_material = |dir: &std::path::Path, name: &str, bytes: &[u8]| {
        let path = dir.join(name);
        std::fs::write(&path, bytes).unwrap();
        path
    };
    let source_server_cert = write_material(
        source_dir.path(),
        "server.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-server.pem"),
    );
    let source_server_key = write_material(
        source_dir.path(),
        "server.key.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-server.key.pem"),
    );
    let source_configured_ca = write_material(source_dir.path(), "configured-ca.pem", &old_ca);
    let target_server_cert = write_material(
        target_dir.path(),
        "server.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-server.pem"),
    );
    let target_server_key = write_material(
        target_dir.path(),
        "server.key.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-server.key.pem"),
    );
    let target_configured_ca = write_material(target_dir.path(), "configured-ca.pem", &old_ca);

    let source_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source_addr = source_probe.local_addr().unwrap().to_string();
    drop(source_probe);
    let target_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_addr = target_probe.local_addr().unwrap().to_string();
    drop(target_probe);
    let (source_shutdown, source_server) = spawn_managed_trust_server(
        &source,
        source_leader,
        &source_addr,
        &source_server_cert,
        &source_server_key,
        &source_configured_ca,
    )
    .await;
    let (target_shutdown, target_server) = spawn_managed_trust_server(
        &target,
        target_leader,
        &target_addr,
        &target_server_cert,
        &target_server_key,
        &target_configured_ca,
    )
    .await;

    let old_client_cert = write_material(
        source_dir.path(),
        "old-client.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-client.pem"),
    );
    let old_client_key = write_material(
        source_dir.path(),
        "old-client.key.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-client.key.pem"),
    );
    let new_client_cert = write_material(
        source_dir.path(),
        "new-client.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-client.pem"),
    );
    let new_client_key = write_material(
        source_dir.path(),
        "new-client.key.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-client.key.pem"),
    );
    let old_client_ca = write_material(source_dir.path(), "old-client-ca.pem", &old_ca);
    let old_and_new_ca = write_material(
        source_dir.path(),
        "old-and-new-ca.pem",
        &[old_ca.clone(), new_ca.clone()].concat(),
    );
    let new_client_ca = write_material(source_dir.path(), "new-client-ca.pem", &new_ca);

    let mut old_to_source = connect_trust_bundle_client(
        &format!("https://{source_addr}"),
        &old_client_ca,
        &old_client_cert,
        &old_client_key,
    )
    .await;
    assert!(
        old_to_source
            .get_remote_task("00000000-0000-0000-0000-000000000001", "trust-target")
            .await
            .unwrap()
            .is_none()
    );
    let mut old_to_target = connect_trust_bundle_client(
        &format!("https://{target_addr}"),
        &old_client_ca,
        &old_client_cert,
        &old_client_key,
    )
    .await;
    assert!(
        old_to_target
            .get_remote_task("00000000-0000-0000-0000-000000000001", "trust-source")
            .await
            .unwrap()
            .is_none()
    );

    let now = chrono::Utc::now().timestamp_millis();
    let source_expiry = propose_ca_stage_and_activate(
        &source,
        "trust-target",
        &old_ca_pem,
        &new_ca_pem,
        &old_ca_fingerprint,
        &new_ca_fingerprint,
        now,
    )
    .await;
    let target_expiry = propose_ca_stage_and_activate(
        &target,
        "trust-source",
        &old_ca_pem,
        &new_ca_pem,
        &old_ca_fingerprint,
        &new_ca_fingerprint,
        now,
    )
    .await;
    assert_eq!(source_expiry, target_expiry);

    // Complete the peer leaf identity switch in Raft while the old identity and
    // old CA remain valid during the bounded overlap.
    for (group, peer_id) in [(&source, "trust-target"), (&target, "trust-source")] {
        let leader = group.wait_for_leader(None).await;
        let stage = group
            .node(leader)
            .propose(Command::StageFederatedCertificateRotation {
                cluster_id: peer_id.into(),
                current_fingerprint: old_client_fingerprint.clone(),
                new_fingerprint: new_client_fingerprint.clone(),
                at_ms: now + 2,
                grace_period_ms: 300_000,
                request_id: format!("leaf-stage-{peer_id}"),
                actor: "trust-bundle-ha-e2e".into(),
            })
            .await
            .unwrap();
        assert!(stage.success, "{}", stage.message);
        let complete = group
            .node(leader)
            .propose(Command::CompleteFederatedCertificateRotation {
                cluster_id: peer_id.into(),
                new_fingerprint: new_client_fingerprint.clone(),
                at_ms: now + 3,
                request_id: format!("leaf-complete-{peer_id}"),
                actor: "trust-bundle-ha-e2e".into(),
            })
            .await
            .unwrap();
        assert!(complete.success, "{}", complete.message);
    }

    // Atomically replace both server identities while both Raft-managed CA
    // bundles are in overlap; the file-backed listeners must reload in place.
    for (dir, cert, key) in [
        (
            source_dir.path(),
            include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-server.pem")
                .as_slice(),
            include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-server.key.pem")
                .as_slice(),
        ),
        (
            target_dir.path(),
            include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-server.pem")
                .as_slice(),
            include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-server.key.pem")
                .as_slice(),
        ),
    ] {
        std::fs::write(dir.join("server.pem.next"), cert).unwrap();
        std::fs::rename(dir.join("server.pem.next"), dir.join("server.pem")).unwrap();
        std::fs::write(dir.join("server.key.pem.next"), key).unwrap();
        std::fs::rename(dir.join("server.key.pem.next"), dir.join("server.key.pem")).unwrap();
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    for (endpoint, peer_id) in [
        (&source_addr, "trust-target"),
        (&target_addr, "trust-source"),
    ] {
        let mut new_client = connect_trust_bundle_client(
            &format!("https://{endpoint}"),
            &old_and_new_ca,
            &new_client_cert,
            &new_client_key,
        )
        .await;
        assert!(
            new_client
                .get_remote_task("00000000-0000-0000-0000-000000000001", peer_id)
                .await
                .unwrap()
                .is_none()
        );
        let mut old_client = connect_trust_bundle_client(
            &format!("https://{endpoint}"),
            &old_and_new_ca,
            &old_client_cert,
            &old_client_key,
        )
        .await;
        assert!(
            old_client
                .get_remote_task("00000000-0000-0000-0000-000000000001", peer_id)
                .await
                .unwrap()
                .is_none()
        );
    }

    // Wait for the committed CA overlap to expire, then prove the old root is
    // rejected by a fresh TLS handshake (not merely by the application pin).
    tokio::time::sleep(Duration::from_secs(61)).await;
    for (group, peer_id, expiry) in [
        (&source, "trust-target", source_expiry),
        (&target, "trust-source", target_expiry),
    ] {
        let leader = group.wait_for_leader(None).await;
        let retired = group
            .node(leader)
            .propose(Command::RetireFederatedTrustBundle {
                cluster_id: peer_id.into(),
                at_ms: expiry,
                request_id: format!("trust-retire-{peer_id}"),
                actor: "trust-bundle-ha-e2e".into(),
            })
            .await
            .unwrap();
        assert!(retired.success, "{}", retired.message);
    }
    for (endpoint, peer_id) in [
        (&source_addr, "trust-target"),
        (&target_addr, "trust-source"),
    ] {
        match crate::comms::GrpcClient::connect_mtls(
            &format!("https://{endpoint}"),
            &old_and_new_ca,
            &old_client_cert,
            &old_client_key,
        )
        .await
        {
            Err(_) => {}
            Ok(mut old_client) => assert!(
                old_client
                    .get_remote_task("00000000-0000-0000-0000-000000000001", peer_id)
                    .await
                    .is_err(),
                "old CA client completed an authenticated RPC after the trust expiry at {endpoint}"
            ),
        }
        let mut new_client = connect_trust_bundle_client(
            &format!("https://{endpoint}"),
            &new_client_ca,
            &new_client_cert,
            &new_client_key,
        )
        .await;
        assert!(
            new_client
                .get_remote_task("00000000-0000-0000-0000-000000000001", peer_id)
                .await
                .unwrap()
                .is_none()
        );
    }

    // Stop both three-member groups and both gRPC listeners together, reopen all
    // six Raft members from disk, then rebuild listeners against the new leaders.
    source_shutdown.cancel();
    target_shutdown.cancel();
    source_server.await.unwrap();
    target_server.await.unwrap();
    let ((), ()) = tokio::join!(source.restart_all(), target.restart_all());
    let source_leader = source.wait_for_leader(None).await;
    let target_leader = target.wait_for_leader(None).await;
    for (group, peer_id) in [(&source, "trust-target"), (&target, "trust-source")] {
        for member in 0..3 {
            let cluster = group
                .task_store(member)
                .get_federated_cluster(peer_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                cluster.trust_bundle_fingerprint.as_deref(),
                Some(new_ca_fingerprint.as_str())
            );
            assert!(cluster.previous_trust_bundle_pem.is_none());
            assert!(cluster.previous_trust_bundle_expires_at_ms.is_none());
            assert_eq!(cluster.identity_fingerprint, new_client_fingerprint);
        }
    }
    let (source_shutdown, source_server) = spawn_managed_trust_server(
        &source,
        source_leader,
        &source_addr,
        &source_server_cert,
        &source_server_key,
        &source_configured_ca,
    )
    .await;
    let (target_shutdown, target_server) = spawn_managed_trust_server(
        &target,
        target_leader,
        &target_addr,
        &target_server_cert,
        &target_server_key,
        &target_configured_ca,
    )
    .await;
    for (endpoint, peer_id) in [
        (&source_addr, "trust-target"),
        (&target_addr, "trust-source"),
    ] {
        let mut new_client = connect_trust_bundle_client(
            &format!("https://{endpoint}"),
            &new_client_ca,
            &new_client_cert,
            &new_client_key,
        )
        .await;
        assert!(
            new_client
                .get_remote_task("00000000-0000-0000-0000-000000000001", peer_id)
                .await
                .unwrap()
                .is_none()
        );
        match crate::comms::GrpcClient::connect_mtls(
            &format!("https://{endpoint}"),
            &new_client_ca,
            &old_client_cert,
            &old_client_key,
        )
        .await
        {
            Err(_) => {}
            Ok(mut old_client) => assert!(
                old_client
                    .get_remote_task("00000000-0000-0000-0000-000000000001", peer_id)
                    .await
                    .is_err(),
                "old CA client completed an authenticated RPC after restart at {endpoint}"
            ),
        }
    }

    source_shutdown.cancel();
    target_shutdown.cancel();
    source_server.await.unwrap();
    target_server.await.unwrap();
    source.shutdown_all().await;
    target.shutdown_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn bilateral_trust_rotation_coordinator_proves_new_leaves_and_activates_both_clusters() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut source = TestRaftGroup::start("federation-coordinator-source").await;
    let mut target = TestRaftGroup::start("federation-coordinator-target").await;
    let source_leader = source.wait_for_leader(None).await;
    let target_leader = target.wait_for_leader(None).await;

    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/federation-trust-bundle");
    let old_ca = std::fs::read(fixture.join("old-ca.pem")).unwrap();
    let new_ca = std::fs::read(fixture.join("new-ca.pem")).unwrap();
    let old_ca_pem = String::from_utf8(old_ca.clone()).unwrap();
    let new_ca_pem = String::from_utf8(new_ca.clone()).unwrap();
    let old_ca_fingerprint = crate::federation::validate_trust_bundle(&old_ca_pem).unwrap();
    let new_ca_fingerprint = crate::federation::validate_trust_bundle(&new_ca_pem).unwrap();
    let old_leaf_fingerprint = trust_bundle_old_client_fingerprint();
    let new_leaf_fingerprint = trust_bundle_new_client_fingerprint();

    let source_dir = tempfile::tempdir().unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let write = |directory: &std::path::Path, name: &str, bytes: &[u8]| {
        let path = directory.join(name);
        std::fs::write(&path, bytes).unwrap();
        path
    };
    let source_server_cert = write(
        source_dir.path(),
        "server.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-server.pem"),
    );
    let source_server_key = write(
        source_dir.path(),
        "server.key.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-server.key.pem"),
    );
    let source_client_cert = write(
        source_dir.path(),
        "client.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-client.pem"),
    );
    let source_client_key = write(
        source_dir.path(),
        "client.key.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-client.key.pem"),
    );
    let old_source_client_cert = write(
        source_dir.path(),
        "old-client.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-client.pem"),
    );
    let old_source_client_key = write(
        source_dir.path(),
        "old-client.key.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-client.key.pem"),
    );
    let source_ca = write(source_dir.path(), "ca.pem", &old_ca);
    let target_server_cert = write(
        target_dir.path(),
        "server.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-server.pem"),
    );
    let target_server_key = write(
        target_dir.path(),
        "server.key.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-server.key.pem"),
    );
    let target_client_cert = write(
        target_dir.path(),
        "client.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-client.pem"),
    );
    let target_client_key = write(
        target_dir.path(),
        "client.key.pem",
        include_bytes!("../../../tests/fixtures/federation-trust-bundle/old-client.key.pem"),
    );
    let target_ca = write(target_dir.path(), "ca.pem", &old_ca);

    let source_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source_addr = source_probe.local_addr().unwrap().to_string();
    drop(source_probe);
    let target_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_addr = target_probe.local_addr().unwrap().to_string();
    drop(target_probe);

    for (group, leader, peer_id, endpoint) in [
        (
            &source,
            source_leader,
            "target",
            format!("https://{target_addr}"),
        ),
        (
            &target,
            target_leader,
            "source",
            format!("https://{source_addr}"),
        ),
    ] {
        let now = chrono::Utc::now().timestamp_millis();
        let result = group
            .node(leader)
            .propose(Command::UpsertFederatedCluster {
                cluster: FederatedCluster {
                    cluster_id: peer_id.into(),
                    endpoint,
                    identity_fingerprint: old_leaf_fingerprint.clone(),
                    previous_identity_fingerprint: None,
                    previous_identity_expires_at_ms: None,
                    pending_identity_fingerprint: None,
                    rotation_started_at_ms: None,
                    pending_rotation_grace_period_ms: None,
                    trust_bundle_pem: Some(old_ca_pem.clone()),
                    trust_bundle_fingerprint: Some(old_ca_fingerprint.clone()),
                    pending_trust_bundle_pem: None,
                    pending_trust_bundle_fingerprint: None,
                    trust_bundle_staged_at_ms: None,
                    previous_trust_bundle_pem: None,
                    previous_trust_bundle_fingerprint: None,
                    previous_trust_bundle_expires_at_ms: None,
                    retired_trust_bundle_fingerprints: Vec::new(),
                    version: env!("CARGO_PKG_VERSION").into(),
                    capabilities: BTreeSet::new(),
                    status: FederatedClusterStatus::Healthy,
                    last_seen_at_ms: now,
                    updated_at_ms: now,
                },
                request_id: format!("register-coordinator-{peer_id}"),
                actor: "trust-rotation-e2e".into(),
            })
            .await
            .unwrap();
        assert!(result.success, "{}", result.message);
    }

    let (source_shutdown, source_server) = spawn_managed_trust_server(
        &source,
        source_leader,
        &source_addr,
        &source_server_cert,
        &source_server_key,
        &source_ca,
    )
    .await;
    let (target_shutdown, target_server) = spawn_managed_trust_server(
        &target,
        target_leader,
        &target_addr,
        &target_server_cert,
        &target_server_key,
        &target_ca,
    )
    .await;

    let source_coordinator = FederatedTrustRotationCoordinator::new(
        source.task_store(source_leader),
        Arc::new(source.node(source_leader).clone()),
        "source",
        source_ca.clone(),
        source_client_cert.clone(),
        source_client_key.clone(),
    );
    let target_coordinator = FederatedTrustRotationCoordinator::new(
        target.task_store(target_leader),
        Arc::new(target.node(target_leader).clone()),
        "target",
        target_ca.clone(),
        target_client_cert.clone(),
        target_client_key.clone(),
    );

    // Archive both independent Raft audit streams and exchange peer attestations over mTLS.
    let source_events = source
        .task_store(source_leader)
        .list_all_audit_events()
        .await
        .unwrap();
    let target_events = target
        .task_store(target_leader)
        .list_all_audit_events()
        .await
        .unwrap();
    let archive_digest = |events: &[crate::task::AuditEvent]| {
        let segment = Sha256::digest(serde_json::to_vec(events).unwrap());
        let segment_hex = segment
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let chained = Sha256::digest(format!("{}:{segment_hex}", "0".repeat(64)).as_bytes());
        chained
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    let source_through = source_events.last().unwrap().log_index;
    let target_through = target_events.last().unwrap().log_index;
    let source_digest = archive_digest(&source_events);
    let target_digest = archive_digest(&target_events);
    let source_manifest = "https://archive.example/e2e/source/manifest-1.json?versionId=source-v1";
    let target_manifest = "https://archive.example/e2e/target/manifest-1.json?versionId=target-v1";
    let source_checkpoint = source
        .node(source_leader)
        .propose(Command::RecordAuditArchiveCheckpoint {
            source_cluster_id: "source".into(),
            through_log_index: source_through,
            sha256: source_digest.clone(),
            manifest_id: source_manifest.into(),
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: "source-archive-checkpoint".into(),
            actor: "approver".into(),
        })
        .await
        .unwrap();
    assert!(source_checkpoint.success, "{}", source_checkpoint.message);
    let target_checkpoint = target
        .node(target_leader)
        .propose(Command::RecordAuditArchiveCheckpoint {
            source_cluster_id: "target".into(),
            through_log_index: target_through,
            sha256: target_digest.clone(),
            manifest_id: target_manifest.into(),
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: "target-archive-checkpoint".into(),
            actor: "approver".into(),
        })
        .await
        .unwrap();
    assert!(target_checkpoint.success, "{}", target_checkpoint.message);
    let target_imported_source = target
        .node(target_leader)
        .propose(Command::RecordAuditArchiveCheckpoint {
            source_cluster_id: "source".into(),
            through_log_index: source_through,
            sha256: source_digest.clone(),
            manifest_id: source_manifest.into(),
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: "target-imported-source-archive".into(),
            actor: "approver".into(),
        })
        .await
        .unwrap();
    assert!(
        target_imported_source.success,
        "{}",
        target_imported_source.message
    );
    let source_imported_target = source
        .node(source_leader)
        .propose(Command::RecordAuditArchiveCheckpoint {
            source_cluster_id: "target".into(),
            through_log_index: target_through,
            sha256: target_digest.clone(),
            manifest_id: target_manifest.into(),
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: "source-imported-target-archive".into(),
            actor: "approver".into(),
        })
        .await
        .unwrap();
    assert!(
        source_imported_target.success,
        "{}",
        source_imported_target.message
    );

    // Each receiving cluster independently verifies the remote WORM manifest
    // before it is allowed to attest to the source over mTLS.
    let target_verified_source = target
        .node(target_leader)
        .propose(Command::RecordAuditArchiveVerification {
            report: Box::new(crate::task::AuditArchiveVerification {
                source_cluster_id: "source".into(),
                peer_cluster_id: "target".into(),
                through_log_index: source_through,
                manifest_id: source_manifest.into(),
                sha256: source_digest.clone(),
                verified_at_ms: chrono::Utc::now().timestamp_millis(),
                duration_ms: 11,
                status: "verified".into(),
                objects_checked: 1,
                bytes_checked: 1024,
                missing_objects: 0,
                tampered_objects: 0,
                immutable_objects: 1,
                watermark_regressed: false,
                error: None,
                request_id: String::new(),
                raft_log_index: 0,
                independent_attestation: None,
            }),
            request_id: "target-verifies-source-archive".into(),
            actor: "system:audit-archive-verifier".into(),
        })
        .await
        .unwrap();
    assert!(
        target_verified_source.success,
        "{}",
        target_verified_source.message
    );
    let source_verified_target = source
        .node(source_leader)
        .propose(Command::RecordAuditArchiveVerification {
            report: Box::new(crate::task::AuditArchiveVerification {
                source_cluster_id: "target".into(),
                peer_cluster_id: "source".into(),
                through_log_index: target_through,
                manifest_id: target_manifest.into(),
                sha256: target_digest.clone(),
                verified_at_ms: chrono::Utc::now().timestamp_millis(),
                duration_ms: 13,
                status: "verified".into(),
                objects_checked: 1,
                bytes_checked: 2048,
                missing_objects: 0,
                tampered_objects: 0,
                immutable_objects: 1,
                watermark_regressed: false,
                error: None,
                request_id: String::new(),
                raft_log_index: 0,
                independent_attestation: None,
            }),
            request_id: "source-verifies-target-archive".into(),
            actor: "system:audit-archive-verifier".into(),
        })
        .await
        .unwrap();
    assert!(
        source_verified_target.success,
        "{}",
        source_verified_target.message
    );

    let source_ack = target_coordinator
        .acknowledge_peer_audit_archive(
            "source",
            source_through,
            &source_digest,
            source_manifest,
            "target-acks-source-archive",
        )
        .await
        .unwrap();
    assert_eq!(source_ack["accepted"], true);
    let target_ack = source_coordinator
        .acknowledge_peer_audit_archive(
            "target",
            target_through,
            &target_digest,
            target_manifest,
            "source-acks-target-archive",
        )
        .await
        .unwrap();
    assert_eq!(target_ack["accepted"], true);
    assert!(
        source
            .task_store(source_leader)
            .get_peer_audit_archive_ack("source", "target")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        target
            .task_store(target_leader)
            .get_peer_audit_archive_ack("target", "source")
            .await
            .unwrap()
            .is_some()
    );

    let rotation = source_coordinator
        .start_rotation(
            "bilateral-ca-rotation-e2e",
            "target",
            new_ca_pem.clone(),
            new_ca_pem.clone(),
            &new_leaf_fingerprint,
            &new_leaf_fingerprint,
            60_000,
            "start-bilateral-rotation",
            "operator",
        )
        .await
        .unwrap();
    assert_eq!(
        rotation.phase,
        crate::federation::FederatedTrustRotationPhase::AwaitingDeployment
    );
    for (group, peer_id) in [(&source, "target"), (&target, "source")] {
        let peer = group
            .task_store(group.wait_for_leader(None).await)
            .get_federated_cluster(peer_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            peer.pending_trust_bundle_fingerprint.as_deref(),
            Some(new_ca_fingerprint.as_str())
        );
        assert_eq!(
            peer.pending_identity_fingerprint.as_deref(),
            Some(new_leaf_fingerprint.as_str())
        );
    }

    // Deploy the new server and client leaf certificates while both old and staged
    // CA roots are accepted. Readiness is proven by a real new-leaf mTLS RPC.
    for (directory, server_cert, server_key, client_cert, client_key) in [
        (
            source_dir.path(),
            include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-server.pem")
                .as_slice(),
            include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-server.key.pem")
                .as_slice(),
            include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-client.pem")
                .as_slice(),
            include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-client.key.pem")
                .as_slice(),
        ),
        (
            target_dir.path(),
            include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-server.pem")
                .as_slice(),
            include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-server.key.pem")
                .as_slice(),
            include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-client.pem")
                .as_slice(),
            include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-client.key.pem")
                .as_slice(),
        ),
    ] {
        for (name, bytes) in [
            ("server.pem", server_cert),
            ("server.key.pem", server_key),
            ("client.pem", client_cert),
            ("client.key.pem", client_key),
        ] {
            let next = directory.join(format!("{name}.next"));
            std::fs::write(&next, bytes).unwrap();
            std::fs::rename(next, directory.join(name)).unwrap();
        }
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    let source_ready = source_coordinator
        .mark_local_deployment_ready(
            "bilateral-ca-rotation-e2e",
            "source-deployment-ready",
            "operator",
        )
        .await
        .unwrap();
    assert_eq!(
        source_ready.phase,
        crate::federation::FederatedTrustRotationPhase::AwaitingDeployment
    );
    let target_ready = target_coordinator
        .mark_local_deployment_ready(
            "bilateral-ca-rotation-e2e",
            "target-deployment-ready",
            "operator",
        )
        .await
        .unwrap();
    assert_eq!(
        target_ready.phase,
        crate::federation::FederatedTrustRotationPhase::ActivationBarrier
    );
    let source_ready = source_coordinator
        .get_rotation("bilateral-ca-rotation-e2e")
        .await
        .unwrap();
    assert_eq!(
        source_ready.phase,
        crate::federation::FederatedTrustRotationPhase::ActivationBarrier
    );
    assert_eq!(source_ready.local_leaf_fingerprint, new_leaf_fingerprint);
    assert_eq!(source_ready.peer_leaf_fingerprint, new_leaf_fingerprint);

    // A background reconciliation pass must not manufacture operator consent:
    // ActivationBarrier on only one Raft side is not an activation authorization.
    source_coordinator.reconcile_once().await.unwrap();
    let before_authorization = source_coordinator
        .get_rotation("bilateral-ca-rotation-e2e")
        .await
        .unwrap();
    assert_eq!(
        before_authorization.phase,
        crate::federation::FederatedTrustRotationPhase::ActivationBarrier
    );
    assert!(!before_authorization.activation_barrier_committed);
    let premature_activation = source_coordinator
        .activate_both(
            "bilateral-ca-rotation-e2e",
            "reject-premature-activation",
            "reconciler-guard-test",
        )
        .await;
    assert!(
        premature_activation.is_err(),
        "activation must be rejected until both Raft groups commit the authorization barrier"
    );
    for (group, peer_id) in [(&source, "target"), (&target, "source")] {
        let peer = group
            .task_store(group.wait_for_leader(None).await)
            .get_federated_cluster(peer_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            peer.trust_bundle_fingerprint.as_deref(),
            Some(old_ca_fingerprint.as_str()),
            "a reconciliation pass or premature activation attempt changed the active CA"
        );
    }

    let authorized = source_coordinator
        .authorize_activation(
            "bilateral-ca-rotation-e2e",
            "authorize-bilateral-activation",
            "operator",
        )
        .await
        .unwrap();
    assert_eq!(
        authorized.phase,
        crate::federation::FederatedTrustRotationPhase::Activating
    );
    let authorized_replay = source_coordinator
        .authorize_activation(
            "bilateral-ca-rotation-e2e",
            "authorize-bilateral-activation-replay",
            "operator",
        )
        .await
        .unwrap();
    assert_eq!(
        authorized_replay.phase,
        crate::federation::FederatedTrustRotationPhase::Activating
    );
    let activated = source_coordinator
        .activate_both(
            "bilateral-ca-rotation-e2e",
            "activate-bilateral-ca",
            "operator",
        )
        .await
        .unwrap();
    assert_eq!(
        activated.phase,
        crate::federation::FederatedTrustRotationPhase::Overlap
    );
    assert_eq!(
        activated.local_activation_expires_at_ms,
        activated.peer_activation_expires_at_ms
    );
    let replayed = source_coordinator
        .activate_both(
            "bilateral-ca-rotation-e2e",
            "activate-bilateral-ca-replay",
            "operator",
        )
        .await
        .unwrap();
    assert_eq!(
        replayed.local_activation_expires_at_ms,
        activated.local_activation_expires_at_ms
    );
    assert_eq!(
        replayed.peer_activation_expires_at_ms,
        activated.peer_activation_expires_at_ms
    );

    let deadline = activated
        .local_activation_expires_at_ms
        .unwrap()
        .max(activated.peer_activation_expires_at_ms.unwrap());
    let wait_ms = deadline
        .saturating_sub(chrono::Utc::now().timestamp_millis())
        .max(0) as u64
        + 100;
    tokio::time::sleep(Duration::from_millis(wait_ms)).await;
    let completed = source_coordinator
        .retire_both(
            "bilateral-ca-rotation-e2e",
            "retire-bilateral-ca",
            "operator",
        )
        .await
        .unwrap();
    assert_eq!(
        completed.phase,
        crate::federation::FederatedTrustRotationPhase::Completed
    );
    for (group, peer_id) in [(&source, "target"), (&target, "source")] {
        let peer = group
            .task_store(group.wait_for_leader(None).await)
            .get_federated_cluster(peer_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            peer.trust_bundle_fingerprint.as_deref(),
            Some(new_ca_fingerprint.as_str())
        );
        assert!(peer.previous_trust_bundle_pem.is_none());
        assert!(peer.pending_trust_bundle_pem.is_none());
        assert_eq!(peer.identity_fingerprint, new_leaf_fingerprint);
        assert!(!peer.accepts_fingerprint(&old_leaf_fingerprint, deadline + 1));
    }

    // Exercise the pre-activation rollback path with a third, never-retired CA.
    // Reusing old_ca here would now be an invalid trust resurrection attempt.
    let rollback_ca_pem = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/federation-rotation/ca.pem"),
    )
    .unwrap();
    let rollback_leaf_fingerprint = rotation_new_client_fingerprint();
    let rollback_rotation = source_coordinator
        .start_rotation(
            "bilateral-ca-rollback-e2e",
            "target",
            rollback_ca_pem.clone(),
            rollback_ca_pem.clone(),
            &rollback_leaf_fingerprint,
            &rollback_leaf_fingerprint,
            60_000,
            "start-bilateral-rollback-test",
            "operator",
        )
        .await
        .unwrap();
    assert_eq!(
        rollback_rotation.phase,
        crate::federation::FederatedTrustRotationPhase::AwaitingDeployment
    );
    for directory in [source_dir.path(), target_dir.path()] {
        for (name, bytes) in [
            (
                "server.pem",
                include_bytes!("../../../tests/fixtures/federation-rotation/server.pem").as_slice(),
            ),
            (
                "server.key.pem",
                include_bytes!("../../../tests/fixtures/federation-rotation/server.key.pem")
                    .as_slice(),
            ),
            (
                "client.pem",
                include_bytes!("../../../tests/fixtures/federation-rotation/new-client.pem")
                    .as_slice(),
            ),
            (
                "client.key.pem",
                include_bytes!("../../../tests/fixtures/federation-rotation/new-client.key.pem")
                    .as_slice(),
            ),
        ] {
            let next = directory.join(format!("{name}.rollback-next"));
            std::fs::write(&next, bytes).unwrap();
            std::fs::rename(next, directory.join(name)).unwrap();
        }
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    source_coordinator
        .mark_local_deployment_ready(
            "bilateral-ca-rollback-e2e",
            "source-rollback-deployment-ready",
            "operator",
        )
        .await
        .unwrap();
    let rollback_ready = target_coordinator
        .mark_local_deployment_ready(
            "bilateral-ca-rollback-e2e",
            "target-rollback-deployment-ready",
            "operator",
        )
        .await
        .unwrap();
    assert_eq!(
        rollback_ready.phase,
        crate::federation::FederatedTrustRotationPhase::ActivationBarrier
    );

    // Restore the pre-rotation (currently active) leaves before rolling back the
    // trust/identity pins. The old candidate remains staged and handshake-trusted.
    for directory in [source_dir.path(), target_dir.path()] {
        for (name, bytes) in [
            (
                "server.pem",
                include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-server.pem")
                    .as_slice(),
            ),
            (
                "server.key.pem",
                include_bytes!(
                    "../../../tests/fixtures/federation-trust-bundle/new-server.key.pem"
                )
                .as_slice(),
            ),
            (
                "client.pem",
                include_bytes!("../../../tests/fixtures/federation-trust-bundle/new-client.pem")
                    .as_slice(),
            ),
            (
                "client.key.pem",
                include_bytes!(
                    "../../../tests/fixtures/federation-trust-bundle/new-client.key.pem"
                )
                .as_slice(),
            ),
        ] {
            let next = directory.join(format!("{name}.restore-next"));
            std::fs::write(&next, bytes).unwrap();
            std::fs::rename(next, directory.join(name)).unwrap();
        }
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    let rolled_back = source_coordinator
        .rollback_before_activation(
            "bilateral-ca-rollback-e2e",
            "candidate deployment failed validation",
            "rollback-bilateral-trust-rotation",
            "operator",
        )
        .await
        .unwrap();
    assert_eq!(
        rolled_back.phase,
        crate::federation::FederatedTrustRotationPhase::RolledBack
    );
    // A coordinator restart may replay rollback after one side's final ACK was
    // lost. Repeating the complete rollback must converge without resurrecting
    // staged CA or leaf state on either independent Raft group.
    let rollback_replay = source_coordinator
        .rollback_before_activation(
            "bilateral-ca-rollback-e2e",
            "candidate deployment failed validation",
            "rollback-bilateral-trust-rotation-replay",
            "restart-reconciler",
        )
        .await
        .unwrap();
    assert_eq!(
        rollback_replay.phase,
        crate::federation::FederatedTrustRotationPhase::RolledBack
    );
    for (group, peer_id) in [(&source, "target"), (&target, "source")] {
        let peer = group
            .task_store(group.wait_for_leader(None).await)
            .get_federated_cluster(peer_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            peer.trust_bundle_fingerprint.as_deref(),
            Some(new_ca_fingerprint.as_str())
        );
        assert!(peer.pending_trust_bundle_pem.is_none());
        assert_eq!(peer.identity_fingerprint, new_leaf_fingerprint);
        assert!(peer.pending_identity_fingerprint.is_none());
        assert!(peer.previous_identity_fingerprint.is_none());
    }

    let old_and_new_ca = write(
        source_dir.path(),
        "old-and-new-ca.pem",
        &[old_ca, new_ca].concat(),
    );
    match crate::comms::GrpcClient::connect_mtls(
        &format!("https://{target_addr}"),
        &old_and_new_ca,
        &old_source_client_cert,
        &old_source_client_key,
    )
    .await
    {
        Err(_) => {}
        Ok(mut old_client) => assert!(
            old_client
                .get_remote_task("00000000-0000-0000-0000-000000000001", "source")
                .await
                .is_err(),
            "old CA client completed an authenticated RPC after bilateral rollback",
        ),
    }
    let mut new_client = connect_trust_bundle_client(
        &format!("https://{target_addr}"),
        &old_and_new_ca,
        &source_client_cert,
        &source_client_key,
    )
    .await;
    assert!(
        new_client
            .get_remote_task("00000000-0000-0000-0000-000000000001", "source")
            .await
            .unwrap()
            .is_none()
    );

    source_shutdown.cancel();
    target_shutdown.cancel();
    source_server.await.unwrap();
    target_server.await.unwrap();
    source.shutdown_all().await;
    target.shutdown_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn federated_certificate_rotation_requires_new_mtls_proof_and_keeps_bounded_overlap() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut raft = TestRaftCluster::start("federation-rotation-test-token").await;
    let now = chrono::Utc::now().timestamp_millis();
    let registered = raft
        .node()
        .propose(Command::UpsertFederatedCluster {
            cluster: FederatedCluster {
                cluster_id: "rotation-source".into(),
                endpoint: "https://127.0.0.1:1".into(),
                identity_fingerprint: rotation_old_client_fingerprint(),
                previous_identity_fingerprint: None,
                previous_identity_expires_at_ms: None,
                pending_identity_fingerprint: None,
                rotation_started_at_ms: None,
                pending_rotation_grace_period_ms: None,
                trust_bundle_pem: None,
                trust_bundle_fingerprint: None,
                pending_trust_bundle_pem: None,
                pending_trust_bundle_fingerprint: None,
                trust_bundle_staged_at_ms: None,
                previous_trust_bundle_pem: None,
                previous_trust_bundle_fingerprint: None,
                previous_trust_bundle_expires_at_ms: None,
                retired_trust_bundle_fingerprints: Vec::new(),
                version: env!("CARGO_PKG_VERSION").into(),
                capabilities: BTreeSet::new(),
                status: FederatedClusterStatus::Healthy,
                last_seen_at_ms: now,
                updated_at_ms: now,
            },
            request_id: "register-rotation-source".into(),
            actor: "rotation-e2e".into(),
        })
        .await
        .unwrap();
    assert!(registered.success, "{}", registered.message);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let tls = ServerTlsConfig::new()
        .identity(Identity::from_pem(
            ROTATION_SERVER_CERT,
            ROTATION_SERVER_KEY,
        ))
        .client_ca_root(Certificate::from_pem(ROTATION_CA));
    let service = Arc::new(RwLock::new(TaskServiceImpl {
        task_store: raft.task_store.clone(),
        raft_node: Some(Arc::new(raft.node().clone())),
    }));
    let shutdown = ShutdownToken::new();
    let server_shutdown = shutdown.clone();
    let server = tokio::spawn(async move {
        Server::builder()
            .tls_config(tls)
            .unwrap()
            .add_service(task::task_service_server::TaskServiceServer::new(service))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                server_shutdown.cancelled_owned(),
            )
            .await
            .unwrap();
    });

    let directory = tempfile::tempdir().unwrap();
    let write = |name: &str, bytes: &[u8]| {
        let path = directory.path().join(name);
        std::fs::write(&path, bytes).unwrap();
        path
    };
    let ca = write("ca.pem", ROTATION_CA);
    let old_cert = write("old-client.pem", ROTATION_OLD_CLIENT_CERT);
    let old_key = write("old-client.key.pem", ROTATION_OLD_CLIENT_KEY);
    let new_cert = write("new-client.pem", ROTATION_NEW_CLIENT_CERT);
    let new_key = write("new-client.key.pem", ROTATION_NEW_CLIENT_KEY);
    let endpoint = format!("https://{address}");

    let mut old_client =
        crate::comms::client::GrpcClient::connect_mtls(&endpoint, &ca, &old_cert, &old_key)
            .await
            .unwrap();
    let staged = old_client
        .stage_federated_certificate_rotation(
            "rotation-source",
            &rotation_new_client_fingerprint(),
            "rotation-stage-e2e",
            120_000,
        )
        .await
        .unwrap();
    assert!(staged.accepted, "{}", staged.message);

    // The staged identity is not trusted for ordinary RPCs; it can only prove possession.
    let mut new_client =
        crate::comms::client::GrpcClient::connect_mtls(&endpoint, &ca, &new_cert, &new_key)
            .await
            .unwrap();
    let proved = new_client
        .prove_federated_certificate_rotation(
            "rotation-source",
            &rotation_new_client_fingerprint(),
            "rotation-proof-e2e",
        )
        .await
        .unwrap();
    assert!(proved.accepted, "{}", proved.message);
    assert_eq!(proved.state, "active_with_overlap");

    let registered = raft
        .task_store
        .get_federated_cluster("rotation-source")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        registered.identity_fingerprint,
        rotation_new_client_fingerprint()
    );
    assert_eq!(
        registered.previous_identity_fingerprint.as_deref(),
        Some(rotation_old_client_fingerprint().as_str())
    );
    assert!(registered.accepts_fingerprint(
        &rotation_old_client_fingerprint(),
        chrono::Utc::now().timestamp_millis()
    ));

    // The old certificate remains accepted during overlap, but cannot stage another rotation.
    let old_identity_attempt = old_client
        .stage_federated_certificate_rotation(
            "rotation-source",
            &"c".repeat(64),
            "old-identity-cannot-rotate",
            120_000,
        )
        .await
        .unwrap();
    assert!(!old_identity_attempt.accepted);

    // A replay after a lost response is idempotent and does not extend the overlap window.
    let replay = new_client
        .prove_federated_certificate_rotation(
            "rotation-source",
            &rotation_new_client_fingerprint(),
            "rotation-proof-e2e",
        )
        .await
        .unwrap();
    assert!(replay.accepted);
    assert_eq!(
        replay.previous_fingerprint_expires_at_ms,
        proved.previous_fingerprint_expires_at_ms
    );

    shutdown.cancel();
    server.await.unwrap();
    raft.node.take().unwrap().shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn federation_mtls_recovery_survives_two_source_and_target_leader_changes() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut source = TestRaftGroup::start("federation-source-ha-token").await;
    let mut target = TestRaftGroup::start("federation-target-ha-token").await;
    let source_leader = source.wait_for_leader(None).await;
    let target_leader = target.wait_for_leader(None).await;

    let target_service = Arc::new(RwLock::new(TaskServiceImpl {
        task_store: target.task_store(target_leader),
        raft_node: Some(Arc::new(target.node(target_leader).clone())),
    }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_addr = listener.local_addr().unwrap().to_string();
    let tls = ServerTlsConfig::new()
        .identity(Identity::from_pem(SERVER_CERT, SERVER_KEY))
        .client_ca_root(Certificate::from_pem(CA_CERT));
    let shutdown = ShutdownToken::new();
    let server_shutdown = shutdown.clone();
    let faults = AckFaults::default();
    let server_faults = faults.clone();
    let server_service = target_service.clone();
    let server = tokio::spawn(async move {
        Server::builder()
            .layer(DropFederationAckLayer(server_faults))
            .tls_config(tls)
            .unwrap()
            .add_service(task::task_service_server::TaskServiceServer::new(
                server_service,
            ))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                server_shutdown.cancelled_owned(),
            )
            .await
            .unwrap();
    });

    let proxy = TcpFaultProxy::start(target_addr.clone()).await;
    let endpoint = proxy.endpoint.clone();
    for (group, local, peer, peer_endpoint) in [
        (
            &source,
            "federation-source-ha",
            "federation-target-ha",
            endpoint.clone(),
        ),
        (
            &target,
            "federation-target-ha",
            "federation-source-ha",
            "https://127.0.0.1:1".into(),
        ),
    ] {
        for index in 0..3 {
            let node = group.node(index);
            let now = chrono::Utc::now().timestamp_millis();
            for (cluster_id, cluster_endpoint) in [
                (local, "https://127.0.0.1:1".to_string()),
                (peer, peer_endpoint.clone()),
            ] {
                let result = node
                    .propose(Command::UpsertFederatedCluster {
                        cluster: FederatedCluster {
                            cluster_id: cluster_id.into(),
                            endpoint: cluster_endpoint,
                            identity_fingerprint: client_fingerprint(),
                            previous_identity_fingerprint: None,
                            previous_identity_expires_at_ms: None,
                            pending_identity_fingerprint: None,
                            rotation_started_at_ms: None,
                            pending_rotation_grace_period_ms: None,
                            trust_bundle_pem: None,
                            trust_bundle_fingerprint: None,
                            pending_trust_bundle_pem: None,
                            pending_trust_bundle_fingerprint: None,
                            trust_bundle_staged_at_ms: None,
                            previous_trust_bundle_pem: None,
                            previous_trust_bundle_fingerprint: None,
                            previous_trust_bundle_expires_at_ms: None,
                            retired_trust_bundle_fingerprints: Vec::new(),
                            version: env!("CARGO_PKG_VERSION").into(),
                            capabilities: BTreeSet::from([
                                "task-provisioning".into(),
                                "checkpoint-exchange".into(),
                                "distributed-commit".into(),
                            ]),
                            status: FederatedClusterStatus::Healthy,
                            last_seen_at_ms: now,
                            updated_at_ms: now,
                        },
                        request_id: format!("ha-register:{cluster_id}"),
                        actor: "e2e-ha".into(),
                    })
                    .await
                    .unwrap();
                assert!(result.success, "{}", result.message);
            }
        }
    }

    let now = chrono::Utc::now().timestamp_millis();
    let migration = FederatedMigration {
        migration_id: "ha-leader-change-migration".into(),
        source_cluster: "federation-source-ha".into(),
        target_cluster: "federation-target-ha".into(),
        task_id: "ha-logical-task".into(),
        required_capabilities: BTreeSet::from(["task-provisioning".into()]),
        state: MigrationState::Planned,
        generation: 0,
        created_at_ms: now,
        updated_at_ms: now,
        last_error: None,
        task_name: "ha-federated-task".into(),
        source_config: "{}".into(),
        sink_config: "{}".into(),
        transform_config: None,
        sharding_strategy: None,
        priority: 1,
        tags: HashMap::new(),
        source_task_id: None,
        remote_task_id: None,
        remote_task_state: None,
        remote_checkpoint: None,
        last_reconciled_at_ms: None,
        deadline_at_ms: None,
        execution_budget_ms: None,
        retry_budget: Some(5),
        timeout_policy: MigrationTimeoutPolicy::Fail,
    };
    let created = source
        .node(source_leader)
        .propose(Command::CreateFederatedMigration {
            migration: Box::new(migration),
            request_id: "ha-create-migration".into(),
            actor: "e2e-ha".into(),
        })
        .await
        .unwrap();
    assert!(created.success, "{}", created.message);
    source
        .wait_replicated_migration("ha-leader-change-migration", MigrationState::Planned)
        .await;

    let cert_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let orchestrator = |index: usize, group: &TestRaftGroup| {
        crate::federation::orchestrator::FederatedOrchestrator::new(
            group.task_store(index),
            Arc::new(group.node(index).clone()),
            "federation-source-ha",
            cert_dir.join("federation-test-ca.pem"),
            cert_dir.join("federation-test-client.pem"),
            cert_dir.join("federation-test-client.key.pem"),
        )
    };
    // A source follower may run the reconciliation entry point, but it must
    // not perform remote side effects or provision a second copy of the task.
    let follower_index = (source_leader + 1) % 3;
    let follower = orchestrator(follower_index, &source);
    follower.reconcile_once().await.unwrap();
    assert!(
        target
            .task_store(target_leader)
            .list_tasks()
            .await
            .unwrap()
            .is_empty()
    );
    drop(follower);

    let first = orchestrator(source_leader, &source);
    first.reconcile_once().await.unwrap(); // Planned -> Preparing
    proxy.set_partitioned(true);
    first.reconcile_once().await.unwrap();
    assert!(
        target
            .task_store(target_leader)
            .list_tasks()
            .await
            .unwrap()
            .is_empty()
    );
    proxy.set_partitioned(false);
    first.reconcile_once().await.unwrap();
    first.reconcile_once().await.unwrap();
    let remote_id = source
        .task_store(source_leader)
        .get_federated_migration("ha-leader-change-migration")
        .await
        .unwrap()
        .unwrap()
        .remote_task_id
        .unwrap();
    complete_remote_task_on_member(&target, target_leader, &remote_id).await;

    // Prepare is acknowledged, but the Commit response is deliberately lost
    // after the target has durably committed. This leaves source in Committing.
    first.reconcile_once().await.unwrap();
    faults.commit.store(true, Ordering::SeqCst);
    first.reconcile_once().await.unwrap();
    assert!(faults.commit_dropped.load(Ordering::SeqCst));
    let source_before_crash = source
        .task_store(source_leader)
        .get_federated_migration("ha-leader-change-migration")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(source_before_crash.state, MigrationState::Committing);
    let committed = target
        .task_store(target_leader)
        .get_federated_remote_operation("ha-leader-change-migration", 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(committed.state, FederatedRemoteOperationState::Committed);

    // Ensure the durable target commit has reached every member before the
    // original leader is stopped; the new leader must recover that same record.
    target
        .wait_replicated_remote_operation(
            "ha-leader-change-migration",
            0,
            FederatedRemoteOperationState::Committed,
        )
        .await;

    // Partition the inter-cluster link, then replace both leaders while each
    // Raft group retains its own quorum. Neither side may infer remote progress
    // from an unreachable peer.
    proxy.set_partitioned(true);
    target.stop(target_leader).await;
    source.stop(source_leader).await;
    let target_leader_2 = target.wait_for_leader(Some(target_leader)).await;
    let source_leader_2 = source.wait_for_leader(Some(source_leader)).await;
    *target_service.write().await = TaskServiceImpl {
        task_store: target.task_store(target_leader_2),
        raft_node: Some(Arc::new(target.node(target_leader_2).clone())),
    };
    target
        .wait_replicated_remote_operation(
            "ha-leader-change-migration",
            0,
            FederatedRemoteOperationState::Committed,
        )
        .await;
    target.restart(target_leader).await;
    target
        .wait_replicated_remote_operation(
            "ha-leader-change-migration",
            0,
            FederatedRemoteOperationState::Committed,
        )
        .await;
    source.restart(source_leader).await;
    source
        .wait_replicated_migration("ha-leader-change-migration", MigrationState::Committing)
        .await;

    // Source leader #1 crashes after target commit. Replacement leader recovers
    // the source state machine and completes the migration via the target's
    // durable idempotent Commit response.
    drop(first);
    let second = orchestrator(source_leader_2, &source);
    // The peer remains partitioned: source must stay Committing, not create a
    // replacement task or incorrectly mark the migration complete.
    second.reconcile_once().await.unwrap();
    let isolated = source
        .task_store(source_leader_2)
        .get_federated_migration("ha-leader-change-migration")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(isolated.state, MigrationState::Committing);

    // Deterministic chaos schedule: every emitted event is reproducible from
    // its seed. While the commit is in-doubt, an open link always loses its ACK;
    // a partitioned link fails before reaching the target. This keeps the
    // scenario in the recovery window until the schedule has been exhausted.
    let mut config = ChaosConfig::default();
    config.rounds = chaos_env_u64("FEDERATION_CHAOS_ROUNDS", config.rounds as u64) as usize;
    config.max_delay_ms = chaos_env_u64("FEDERATION_CHAOS_MAX_DELAY_MS", config.max_delay_ms);
    let seed = chaos_env_u64("FEDERATION_CHAOS_SEED", 0xDADA_2026_1124);
    let mut chaos = ChaosScheduler::new(seed, config);
    let mut artifacts = ChaosArtifactRecorder::new(seed, config);
    artifacts.capture(&source, &target).await;
    let source_follower = (0..3)
        .find(|index| *index != source_leader && *index != source_leader_2)
        .expect("source group has one non-leader member");
    let target_follower = (0..3)
        .find(|index| *index != target_leader && *index != target_leader_2)
        .expect("target group has one non-leader member");
    let mut partitioned = true;
    let mut source_follower_running = true;
    let mut target_follower_running = true;
    let mut source_crash_used = false;
    let mut target_crash_used = false;
    let mut event_log = Vec::new();
    while let Some(event) = chaos.next_event() {
        event_log.push(format!("{event:?}"));
        artifacts.record_event(event);
        match event {
            ChaosEvent::Delay(milliseconds) => {
                proxy.set_delay(Duration::from_millis(milliseconds));
            }
            ChaosEvent::Partition => {
                partitioned = true;
                proxy.set_partitioned(true);
            }
            ChaosEvent::Heal => {
                partitioned = false;
                proxy.set_partitioned(false);
            }
            ChaosEvent::DropCommitAck => {
                faults.commit.store(true, Ordering::SeqCst);
            }
            ChaosEvent::CrashSourceFollower => {
                if source_follower_running && !source_crash_used {
                    source.stop(source_follower).await;
                    source_follower_running = false;
                    source_crash_used = true;
                }
            }
            ChaosEvent::RestartSourceFollower => {
                if !source_follower_running && source_crash_used {
                    source.restart(source_follower).await;
                    source_follower_running = true;
                    source
                        .wait_replicated_migration(
                            "ha-leader-change-migration",
                            MigrationState::Committing,
                        )
                        .await;
                }
            }
            ChaosEvent::CrashTargetFollower => {
                if target_follower_running && !target_crash_used {
                    target.stop(target_follower).await;
                    target_follower_running = false;
                    target_crash_used = true;
                }
            }
            ChaosEvent::RestartTargetFollower => {
                if !target_follower_running && target_crash_used {
                    target.restart(target_follower).await;
                    target_follower_running = true;
                    target
                        .wait_replicated_remote_operation(
                            "ha-leader-change-migration",
                            0,
                            FederatedRemoteOperationState::Committed,
                        )
                        .await;
                }
            }
            ChaosEvent::DuplicateReconcile => {
                // Duplicate retries are exercised while isolated so neither
                // call can accidentally close the in-doubt commit window.
                partitioned = true;
                proxy.set_partitioned(true);
                let leader = source.wait_for_leader(None).await;
                let replay = orchestrator(leader, &source);
                replay.reconcile_once().await.unwrap();
                replay.reconcile_once().await.unwrap();
            }
        }

        let leader = source.wait_for_leader(None).await;
        let current_orchestrator = orchestrator(leader, &source);
        if !partitioned {
            // Force one durable target commit with a lost response. A duplicate
            // Commit is idempotent and must not create another remote task.
            faults.commit.store(true, Ordering::SeqCst);
        }
        current_orchestrator.reconcile_once().await.unwrap();
        let current = source
            .task_store(leader)
            .get_federated_migration("ha-leader-change-migration")
            .await
            .unwrap()
            .unwrap();
        artifacts.capture(&source, &target).await;
        assert_eq!(
            current.state,
            MigrationState::Committing,
            "seed {} event {} ({event:?}) must remain in-doubt; log={event_log:?}",
            chaos.seed(),
            event_log.len()
        );
        assert_eq!(
            target
                .task_store(target_leader_2)
                .list_tasks()
                .await
                .unwrap()
                .len(),
            1,
            "seed {} event {} duplicated remote task; log={event_log:?}",
            chaos.seed(),
            event_log.len()
        );
        proxy.set_delay(Duration::ZERO);
    }
    if !source_follower_running {
        source.restart(source_follower).await;
        source_follower_running = true;
    }
    if !target_follower_running {
        target.restart(target_follower).await;
    }
    // A DropCommitAck event that occurred while partitioned cannot be consumed
    // by an RPC. Do not carry that pending one-shot fault into the explicit
    // network-healed recovery phase; the final retry must be allowed to observe
    // the target's durable Committed response.
    faults.prepare.store(false, Ordering::SeqCst);
    faults.commit.store(false, Ordering::SeqCst);
    proxy.set_partitioned(false);
    second.reconcile_once().await.unwrap();
    target
        .wait_replicated_remote_operation(
            "ha-leader-change-migration",
            0,
            FederatedRemoteOperationState::Committed,
        )
        .await;
    for member in 0..3 {
        assert_eq!(
            target.task_store(member).list_tasks().await.unwrap().len(),
            1,
            "target member {member} must converge to exactly one provisioned task"
        );
    }
    source
        .wait_replicated_migration("ha-leader-change-migration", MigrationState::Completed)
        .await;

    // Ensure the chaos follower is back online and has applied the terminal
    // record, whether the seeded schedule restarted it earlier or left it
    // offline until this point.
    if !source_follower_running {
        source.restart(source_follower).await;
    }
    source
        .wait_replicated_migration("ha-leader-change-migration", MigrationState::Completed)
        .await;
    artifacts.capture(&source, &target).await;

    // Crash the replacement leader as well: a second election must preserve the
    // terminal state and reconciliation must remain a no-op on the new leader.
    second.reconcile_once().await.unwrap();
    source.stop(source_leader_2).await;
    let source_leader_3 = source.wait_for_leader(Some(source_leader_2)).await;
    let third = orchestrator(source_leader_3, &source);
    third.reconcile_once().await.unwrap();
    source
        .wait_replicated_migration("ha-leader-change-migration", MigrationState::Completed)
        .await;
    assert_eq!(
        target
            .task_store(target_leader_2)
            .list_tasks()
            .await
            .unwrap()
            .len(),
        1,
        "leader changes must not duplicate remote task provisioning"
    );
    assert_eq!(
        target
            .task_store(target_leader_2)
            .get_federated_remote_operation("ha-leader-change-migration", 0)
            .await
            .unwrap()
            .unwrap()
            .state,
        FederatedRemoteOperationState::Committed
    );
    artifacts.capture(&source, &target).await;

    // A stale generation from the pre-failover reconciler cannot mutate the
    // completed migration. Replaying an identical request ID is idempotent;
    // reusing that ID for a different payload is rejected.
    let stale_transition = Command::TransitionFederatedMigration {
        migration_id: "ha-leader-change-migration".into(),
        next_state: MigrationState::Failed,
        expected_generation: 99,
        at_ms: chrono::Utc::now().timestamp_millis(),
        error: Some("stale old-leader report".into()),
        request_id: "ha-stale-generation-transition".into(),
        actor: "stale-leader".into(),
    };
    assert!(
        !source
            .node(source_leader_3)
            .propose(stale_transition.clone())
            .await
            .unwrap()
            .success
    );
    assert!(
        !source
            .node(source_leader_3)
            .propose(stale_transition)
            .await
            .unwrap()
            .success
    );
    let conflicting_reuse = Command::TransitionFederatedMigration {
        migration_id: "ha-leader-change-migration".into(),
        next_state: MigrationState::Cancelled,
        expected_generation: 99,
        at_ms: chrono::Utc::now().timestamp_millis(),
        error: None,
        request_id: "ha-stale-generation-transition".into(),
        actor: "stale-leader".into(),
    };
    assert!(
        !source
            .node(source_leader_3)
            .propose(conflicting_reuse)
            .await
            .unwrap()
            .success
    );
    assert_eq!(
        source
            .task_store(source_leader_3)
            .get_federated_migration("ha-leader-change-migration")
            .await
            .unwrap()
            .unwrap()
            .state,
        MigrationState::Completed
    );

    // Repeatedly flap the inter-cluster TCP path and run terminal reconciliation.
    // The operation must converge without recreating tasks or changing terminal state.
    for cycle in 0..20 {
        artifacts.record_note(format!("terminal_reconcile_flap cycle={cycle}"));
        proxy.set_partitioned(true);
        third.reconcile_once().await.unwrap();
        proxy.set_partitioned(false);
        third.reconcile_once().await.unwrap();
        assert_eq!(
            target
                .task_store(target_leader_2)
                .list_tasks()
                .await
                .unwrap()
                .len(),
            1,
            "fault cycle {cycle} must not duplicate target task"
        );
        assert_eq!(
            source
                .task_store(source_leader_3)
                .get_federated_migration("ha-leader-change-migration")
                .await
                .unwrap()
                .unwrap()
                .state,
            MigrationState::Completed
        );
        artifacts.capture(&source, &target).await;
    }

    artifacts.record_note("stale_fencing_token_rejection_check".to_string());
    // Old shard fencing tokens must not be able to mutate the completed shard.
    let parsed: crate::types::TaskId = remote_id.parse().unwrap();
    let (_, shards) = target
        .task_store(target_leader_2)
        .get_task_with_aggregate_and_shards(&parsed)
        .await
        .unwrap()
        .unwrap();
    let shard = &shards[0];
    let current = target
        .task_store(target_leader_2)
        .get_shard(&shard.shard_id)
        .await
        .unwrap()
        .unwrap();
    let stale_fence = target
        .node(target_leader_2)
        .propose(Command::CompleteShard {
            shard_id: shard.shard_id.to_string(),
            node_id: "ha-e2e-worker".into(),
            fencing_token: current.fencing_token.saturating_sub(1),
            issued_at_ms: chrono::Utc::now().timestamp_millis(),
            total_records: 999,
        })
        .await
        .unwrap();
    assert!(!stale_fence.success, "stale fencing token must be rejected");
    let unchanged = target
        .task_store(target_leader_2)
        .get_shard(&shard.shard_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        unchanged.records_processed, 3,
        "stale fencing token changed committed shard data"
    );
    artifacts.capture(&source, &target).await;

    proxy.set_partitioned(true);
    proxy.task.abort();
    shutdown.cancel();
    let _ = server.await;
    source.shutdown_all().await;
    target.shutdown_all().await;
}

async fn complete_remote_task_on_member(group: &TestRaftGroup, member: usize, task_id: &str) {
    let parsed: crate::types::TaskId = task_id.parse().unwrap();
    let (_, shards) = group
        .task_store(member)
        .get_task_with_aggregate_and_shards(&parsed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(shards.len(), 1);
    let shard = &shards[0];
    let now = chrono::Utc::now().timestamp_millis();
    let claimed = group
        .node(member)
        .propose(Command::ClaimShard {
            shard_id: shard.shard_id.to_string(),
            node_id: "ha-e2e-worker".into(),
            claim_id: "ha-e2e-claim".into(),
            issued_at_ms: now,
            lease_expires_at_ms: now + 60_000,
        })
        .await
        .unwrap();
    assert!(claimed.success, "{}", claimed.message);
    let state = group
        .task_store(member)
        .get_shard(&shard.shard_id)
        .await
        .unwrap()
        .unwrap();
    let completed = group
        .node(member)
        .propose(Command::CompleteShard {
            shard_id: shard.shard_id.to_string(),
            node_id: "ha-e2e-worker".into(),
            fencing_token: state.fencing_token,
            issued_at_ms: chrono::Utc::now().timestamp_millis(),
            total_records: 3,
        })
        .await
        .unwrap();
    assert!(completed.success, "{}", completed.message);
}

/// Exercises the complete business path: two independent Dataspool/Raft clusters,
/// mTLS federation orchestration, and a real Elasticsearch source-to-target worker.
#[tokio::test]
#[ignore = "requires two live Elasticsearch clusters; run federation-live-es-e2e workflow"]
async fn federated_live_elasticsearch_migration_runs_across_independent_clusters() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_test_writer()
        .try_init();
    use crate::{
        agent::WorkerPool,
        storage::index::{TieredConfig, TieredIndexStore},
    };

    let source_es = std::env::var("DATASPOOL_LIVE_FEDERATION_SOURCE_ES_URL")
        .expect("source Elasticsearch URL must be configured");
    let target_es = std::env::var("DATASPOOL_LIVE_FEDERATION_TARGET_ES_URL")
        .expect("target Elasticsearch URL must be configured");
    let source_index = format!("dataspool-federation-source-{}", uuid::Uuid::new_v4());
    let target_index = format!("dataspool-federation-target-{}", uuid::Uuid::new_v4());
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    async fn create_index(client: &reqwest::Client, base: &str, index: &str) {
        let response = client
            .put(format!("{base}/{index}"))
            .json(&serde_json::json!({
                "settings": {"number_of_shards": 1, "number_of_replicas": 0}
            }))
            .send()
            .await
            .unwrap();
        assert!(
            response.status().is_success(),
            "create index {index}: {}",
            response.text().await.unwrap_or_default()
        );
    }

    async fn delete_index(client: &reqwest::Client, base: &str, index: &str) {
        let _ = client.delete(format!("{base}/{index}")).send().await;
    }

    async fn seed_source(client: &reqwest::Client, base: &str, index: &str) {
        let mut body = String::new();
        for id in 1..=5 {
            body.push_str(
                &serde_json::json!({"index":{"_index":index,"_id":format!("doc-{id}")}})
                    .to_string(),
            );
            body.push('\n');
            body.push_str(
                &serde_json::json!({
                    "ordinal": id,
                    "message": format!("federated-document-{id}"),
                    "nested": {"verified": true, "sequence": id * 10}
                })
                .to_string(),
            );
            body.push('\n');
        }
        let response = client
            .post(format!("{base}/_bulk?refresh=true"))
            .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
            .body(body)
            .send()
            .await
            .unwrap();
        assert!(
            response.status().is_success(),
            "bulk seed failed: {}",
            response.text().await.unwrap_or_default()
        );
        let result: serde_json::Value = response.json().await.unwrap();
        assert_eq!(
            result["errors"], false,
            "bulk seed reported item failures: {result}"
        );
    }

    async fn count(client: &reqwest::Client, base: &str, index: &str) -> u64 {
        client
            .get(format!("{base}/{index}/_count"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<serde_json::Value>()
            .await
            .unwrap()["count"]
            .as_u64()
            .unwrap()
    }

    async fn wait_for_es(client: &reqwest::Client, base: &str) {
        for _ in 0..90 {
            if client
                .get(format!(
                    "{base}/_cluster/health?wait_for_status=yellow&timeout=1s"
                ))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                return;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        panic!("Elasticsearch did not become healthy: {base}");
    }

    wait_for_es(&http, &source_es).await;
    wait_for_es(&http, &target_es).await;
    create_index(&http, &source_es, &source_index).await;
    create_index(&http, &target_es, &target_index).await;
    seed_source(&http, &source_es, &source_index).await;
    assert_eq!(count(&http, &source_es, &source_index).await, 5);

    let mut source = TestRaftCluster::start("federation-live-es-source").await;
    let mut target = TestRaftCluster::start("federation-live-es-target").await;
    let receive_ack_faults = AckFaults::default();
    let (target_grpc, target_shutdown, target_server) =
        start_target_grpc(&target, receive_ack_faults.clone()).await;
    source
        .register_peer("federation-live-es-source", "https://127.0.0.1:1".into())
        .await;
    source
        .register_peer(
            "federation-live-es-target",
            format!("https://{target_grpc}"),
        )
        .await;
    target
        .register_peer("federation-live-es-source", "https://127.0.0.1:1".into())
        .await;

    // The browser wizard creates the migration through the authenticated operator
    // API; the orchestrator and workers below consume the Raft-committed plan.
    let api_token = "live-federation-browser-token-0123456789";
    let api_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api_address = api_listener.local_addr().unwrap();
    let api_router = crate::DlqApi::new(source.task_store.clone(), api_token)
        .unwrap()
        .with_raft(Arc::new(source.node().clone()))
        .router();
    let api_server = tokio::spawn(async move {
        axum::serve(api_listener, api_router).await.unwrap();
    });
    let target_api_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_api_address = target_api_listener.local_addr().unwrap();
    let target_api_router = crate::DlqApi::new(target.task_store.clone(), api_token)
        .unwrap()
        .with_raft(Arc::new(target.node().clone()))
        .router();
    let target_api_server = tokio::spawn(async move {
        axum::serve(target_api_listener, target_api_router)
            .await
            .unwrap();
    });

    let cert_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let orchestrator = crate::federation::orchestrator::FederatedOrchestrator::new(
        source.task_store.clone(),
        Arc::new(source.node().clone()),
        "federation-live-es-source",
        cert_dir.join("federation-test-ca.pem"),
        cert_dir.join("federation-test-client.pem"),
        cert_dir.join("federation-test-client.key.pem"),
    );
    let migration_id = format!("live-es-{}", uuid::Uuid::new_v4());
    let logical_task_id = format!("logical-{migration_id}");
    let create_script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("scripts/create_federated_migration_browser.mjs");
    let create_result = tokio::time::timeout(
        Duration::from_secs(120),
        tokio::process::Command::new("node")
            .arg(&create_script)
            .arg(format!("http://{api_address}"))
            .arg(api_token)
            .arg(&migration_id)
            .arg("federation-live-es-source")
            .arg("federation-live-es-target")
            .arg(&source_es)
            .arg(&target_es)
            .arg(&source_index)
            .arg(&target_index)
            .arg(&logical_task_id)
            .output(),
    )
    .await
    .expect("live migration creation browser E2E exceeded its execution limit")
    .expect("start live migration creation browser E2E");
    assert!(
        create_result.status.success(),
        "live migration creation browser E2E failed; stdout={} stderr={}",
        String::from_utf8_lossy(&create_result.stdout),
        String::from_utf8_lossy(&create_result.stderr)
    );
    let persisted_plan = source
        .task_store
        .get_federated_migration(&migration_id)
        .await
        .unwrap()
        .expect("browser-created migration must be committed to source Raft");
    assert_eq!(persisted_plan.state, MigrationState::Preparing);
    assert_eq!(persisted_plan.task_id, logical_task_id);
    assert_eq!(persisted_plan.source_cluster, "federation-live-es-source");
    assert_eq!(persisted_plan.target_cluster, "federation-live-es-target");
    let persisted_source_config: serde_json::Value =
        serde_json::from_str(&persisted_plan.source_config).unwrap();
    let persisted_sink_config: serde_json::Value =
        serde_json::from_str(&persisted_plan.sink_config).unwrap();
    assert_eq!(persisted_source_config["index"], source_index);
    assert_eq!(persisted_source_config["batch_size"], 2);
    assert_eq!(persisted_source_config["force_scroll"], true);
    assert_eq!(persisted_sink_config["index"], target_index);
    assert_eq!(persisted_sink_config["batch_size"], 2);

    // The browser already committed Planned -> Preparing. Reconciliation now
    // provisions the independent TargetReceiver from that committed state.
    tokio::time::timeout(Duration::from_secs(20), orchestrator.reconcile_once())
        .await
        .expect("target task provisioning stalled")
        .unwrap();
    let persisted = source
        .task_store
        .get_federated_migration(&migration_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.state, MigrationState::Running);
    let remote_task_id = persisted
        .remote_task_id
        .expect("target task must be provisioned");

    let target_index_store = Arc::new(tokio::sync::RwLock::new(TieredIndexStore::new(
        TieredConfig::default(),
        Arc::new(target.store.clone()),
    )));
    let mut worker = WorkerPool::new(
        "federation-live-es-worker".into(),
        1,
        target.task_store.clone(),
        target_index_store,
        Arc::new(target.node().clone()),
    )
    .unwrap();
    let worker_shutdown = ShutdownToken::new();
    let worker_stop = worker_shutdown.clone();
    let mut worker_task = tokio::spawn(async move {
        worker.run_until_cancelled(worker_stop).await.unwrap();
    });

    let source_index_store = Arc::new(tokio::sync::RwLock::new(TieredIndexStore::new(
        TieredConfig::default(),
        Arc::new(source.store.clone()),
    )));
    let mut source_worker = WorkerPool::new(
        "federation-live-es-source-worker".into(),
        1,
        source.task_store.clone(),
        source_index_store,
        Arc::new(source.node().clone()),
    )
    .unwrap()
    .with_federation_transport(
        "federation-live-es-source".into(),
        cert_dir.join("federation-test-ca.pem"),
        cert_dir.join("federation-test-client.pem"),
        cert_dir.join("federation-test-client.key.pem"),
    );
    // Drop the first transport ACK after the Target Raft commit. SourceProducer
    // must replay the same deterministic batch ID and advance only after the duplicate ACK.
    receive_ack_faults
        .receive_batch
        .store(true, Ordering::SeqCst);
    let source_worker_shutdown = ShutdownToken::new();
    let source_worker_stop = source_worker_shutdown.clone();
    let mut source_worker_task = tokio::spawn(async move {
        source_worker
            .run_until_cancelled(source_worker_stop)
            .await
            .unwrap();
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(150);
    let mut terminal = false;
    while tokio::time::Instant::now() < deadline {
        tokio::time::timeout(Duration::from_secs(15), orchestrator.reconcile_once())
            .await
            .expect("federated reconciliation RPC stalled")
            .unwrap();
        let task_id: crate::types::TaskId = remote_task_id.parse().unwrap();
        if let Some(task) = target.task_store.get_task(&task_id).await.unwrap() {
            if matches!(task.state, crate::types::TaskState::Failed { .. }) {
                panic!("target worker failed: {:?}", task.state);
            }
            if matches!(task.state, crate::types::TaskState::Completed { .. }) {
                let migration = source
                    .task_store
                    .get_federated_migration(&migration_id)
                    .await
                    .unwrap()
                    .unwrap();
                if migration.state == MigrationState::Completed {
                    terminal = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let task_id: crate::types::TaskId = remote_task_id.parse().unwrap();
    let (final_task, final_shards) = target
        .task_store
        .get_task_with_aggregate_and_shards(&task_id)
        .await
        .unwrap()
        .expect("target task disappeared before completion");
    let final_migration = source
        .task_store
        .get_federated_migration(&migration_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_task.aggregate.docs_processed, 5);
    assert_eq!(final_shards.len(), 1);
    assert_eq!(final_shards[0].records_processed, 5);
    let source_task_id: crate::types::TaskId = final_migration
        .source_task_id
        .as_deref()
        .expect("SourceProducer task ID must be persisted")
        .parse()
        .unwrap();
    let source_task = source
        .task_store
        .get_task(&source_task_id)
        .await
        .unwrap()
        .unwrap();
    let (_, source_shards) = source
        .task_store
        .get_task_with_aggregate_and_shards(&source_task_id)
        .await
        .unwrap()
        .unwrap();
    let source_task_events = source
        .task_store
        .list_all_audit_events()
        .await
        .unwrap()
        .into_iter()
        .filter(|event| event.resource_id == source_task_id.to_string())
        .rev()
        .take(30)
        .map(|event| {
            (
                event.log_index,
                event.action,
                event.from_state,
                event.to_state,
                event.outcome,
            )
        })
        .collect::<Vec<_>>();
    let source_role_tasks = source
        .task_store
        .list_tasks()
        .await
        .unwrap()
        .into_iter()
        .filter(|task| {
            task.metadata
                .get(crate::task::meta::EXECUTION_ROLE_METADATA_KEY)
                .is_some_and(|role| role == crate::task::meta::EXECUTION_ROLE_SOURCE_PRODUCER)
        })
        .map(|task| (task.task_id, task.state, task.aggregate))
        .collect::<Vec<_>>();
    assert!(
        matches!(
            &source_task.state,
            crate::types::TaskState::Completed { .. }
        ),
        "SourceProducer task did not remain Completed after migration commit: generation={}, task_id={}, state={:?}, aggregate={:?}, shards={:?}, source_role_tasks={:?}, source_task_events={:?}",
        final_migration.generation,
        source_task_id,
        source_task.state,
        source_task.aggregate,
        source_shards
            .iter()
            .map(|shard| (&shard.state, shard.records_processed, &shard.offset))
            .collect::<Vec<_>>(),
        source_role_tasks,
        source_task_events
    );
    assert_eq!(source_task.aggregate.docs_processed, 5);
    assert_eq!(source_shards.len(), 1);
    assert_eq!(source_shards[0].records_processed, 5);
    match &source_shards[0].offset {
        crate::pipeline::OffsetValue::Custom(offset) => {
            assert_eq!(offset["driver"], "elasticsearch_scroll");
            assert_eq!(offset["docs_read"], 5);
            assert!(
                offset["scroll_id"]
                    .as_str()
                    .is_some_and(|value| !value.is_empty())
            );
        }
        offset => panic!("Expected a persisted Elasticsearch scroll checkpoint, got {offset:?}"),
    }
    assert!(
        target
            .task_store
            .is_federated_source_complete(&remote_task_id)
            .await
            .unwrap()
    );
    assert_eq!(
        target
            .task_store
            .federated_inbox_record_count(&remote_task_id)
            .await
            .unwrap(),
        5
    );
    assert!(
        target
            .task_store
            .list_federated_inbox_batches(&remote_task_id, 10)
            .await
            .unwrap()
            .is_empty()
    );
    worker_shutdown.cancel();
    source_worker_shutdown.cancel();
    match tokio::time::timeout(Duration::from_secs(20), &mut source_worker_task).await {
        Ok(result) => result.expect("source WorkerPool task panicked"),
        Err(_) => {
            source_worker_task.abort();
            panic!("source WorkerPool did not stop after cancellation");
        }
    }
    assert!(
        receive_ack_faults
            .receive_batch_dropped
            .load(Ordering::SeqCst),
        "the E2E did not exercise the lost durable inbox ACK"
    );
    match tokio::time::timeout(Duration::from_secs(20), &mut worker_task).await {
        Ok(result) => result.expect("target WorkerPool task panicked"),
        Err(_) => {
            worker_task.abort();
            panic!("target WorkerPool did not stop after cancellation");
        }
    }
    assert!(
        terminal,
        "federated migration did not reach Completed; target state={:?}, shards={:?}, migration state={:?}, remote state={:?}",
        final_task.state,
        final_shards
            .iter()
            .map(|shard| (&shard.state, shard.records_processed))
            .collect::<Vec<_>>(),
        final_migration.state,
        final_migration.remote_task_state
    );

    http.post(format!("{target_es}/{target_index}/_refresh"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(
        count(&http, &target_es, &target_index).await,
        5,
        "target document count mismatch"
    );
    let mget = http
        .post(format!("{target_es}/{target_index}/_mget"))
        .json(&serde_json::json!({"ids": ["doc-1", "doc-2", "doc-3", "doc-4", "doc-5"]}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<serde_json::Value>()
        .await
        .unwrap();
    let docs = mget["docs"].as_array().unwrap();
    assert_eq!(docs.len(), 5);
    for (position, doc) in docs.iter().enumerate() {
        let ordinal = position as u64 + 1;
        assert_eq!(doc["_id"], format!("doc-{ordinal}"));
        assert_eq!(doc["found"], true);
        assert_eq!(doc["_source"]["ordinal"], ordinal);
        assert_eq!(
            doc["_source"]["message"],
            format!("federated-document-{ordinal}")
        );
        assert_eq!(doc["_source"]["nested"]["verified"], true);
        assert_eq!(doc["_source"]["nested"]["sequence"], ordinal * 10);
    }
    let completed = source
        .task_store
        .get_federated_migration(&migration_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.state, MigrationState::Completed);
    assert_eq!(completed.remote_task_state.as_deref(), Some("completed"));
    let target_task_id: crate::types::TaskId = remote_task_id.parse().unwrap();
    assert!(matches!(
        target
            .task_store
            .get_task(&target_task_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        crate::types::TaskState::Completed { .. }
    ));

    // Run a second migration with real SourceProducer and TargetReceiver pools.
    // The HTTP proxy delays upstream connection establishment to create a
    // deterministic in-flight lease window for browser lifecycle operations.
    let lifecycle_source_proxy = TcpFaultProxy::start_http(source_es.clone()).await;
    lifecycle_source_proxy.set_delay(Duration::from_secs(12));
    let lifecycle_migration_id = format!("live-lifecycle-{}", uuid::Uuid::new_v4());
    let lifecycle_task_id = format!("logical-{lifecycle_migration_id}");
    let lifecycle_stop = ShutdownToken::new();
    let lifecycle_stop_task = lifecycle_stop.clone();
    let lifecycle_orchestrator = orchestrator.clone();
    let lifecycle_runner = tokio::spawn(async move {
        lifecycle_orchestrator
            .run_until_cancelled(lifecycle_stop_task)
            .await;
    });
    let lifecycle_create = tokio::time::timeout(
        Duration::from_secs(120),
        tokio::process::Command::new("node")
            .arg(&create_script)
            .arg(format!("http://{api_address}"))
            .arg(api_token)
            .arg(&lifecycle_migration_id)
            .arg("federation-live-es-source")
            .arg("federation-live-es-target")
            .arg(&lifecycle_source_proxy.endpoint)
            .arg(&target_es)
            .arg(&source_index)
            .arg(&target_index)
            .arg(&lifecycle_task_id)
            .output(),
    )
    .await
    .expect("lifecycle migration creation browser E2E exceeded its execution limit")
    .expect("start lifecycle migration creation browser E2E");
    assert!(
        lifecycle_create.status.success(),
        "lifecycle migration creation failed; stdout={} stderr={}",
        String::from_utf8_lossy(&lifecycle_create.stdout),
        String::from_utf8_lossy(&lifecycle_create.stderr)
    );
    let lifecycle_target_index_store = Arc::new(tokio::sync::RwLock::new(TieredIndexStore::new(
        TieredConfig::default(),
        Arc::new(target.store.clone()),
    )));
    let mut lifecycle_target_worker = WorkerPool::new(
        "federation-live-es-lifecycle-target-worker".into(),
        1,
        target.task_store.clone(),
        lifecycle_target_index_store,
        Arc::new(target.node().clone()),
    )
    .unwrap();
    let lifecycle_target_shutdown = ShutdownToken::new();
    let lifecycle_target_stop = lifecycle_target_shutdown.clone();
    let lifecycle_target_worker_task = tokio::spawn(async move {
        lifecycle_target_worker
            .run_until_cancelled(lifecycle_target_stop)
            .await
            .unwrap();
    });
    let lifecycle_source_index_store = Arc::new(tokio::sync::RwLock::new(TieredIndexStore::new(
        TieredConfig::default(),
        Arc::new(source.store.clone()),
    )));
    let mut lifecycle_source_worker = WorkerPool::new(
        "federation-live-es-lifecycle-source-worker".into(),
        1,
        source.task_store.clone(),
        lifecycle_source_index_store,
        Arc::new(source.node().clone()),
    )
    .unwrap()
    .with_federation_transport(
        "federation-live-es-source".into(),
        cert_dir.join("federation-test-ca.pem"),
        cert_dir.join("federation-test-client.pem"),
        cert_dir.join("federation-test-client.key.pem"),
    );
    let lifecycle_source_shutdown = ShutdownToken::new();
    let lifecycle_source_stop = lifecycle_source_shutdown.clone();
    let lifecycle_source_worker_task = tokio::spawn(async move {
        lifecycle_source_worker
            .run_until_cancelled(lifecycle_source_stop)
            .await
            .unwrap();
    });
    let lifecycle_script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("scripts/lifecycle_federated_migration_browser.mjs");
    let lifecycle_result = tokio::time::timeout(
        Duration::from_secs(180),
        tokio::process::Command::new("node")
            .arg(lifecycle_script)
            .arg(format!("http://{api_address}"))
            .arg(api_token)
            .arg(format!("http://{target_api_address}"))
            .arg(api_token)
            .arg(&lifecycle_migration_id)
            .output(),
    )
    .await
    .expect("migration lifecycle browser E2E exceeded its execution limit")
    .expect("start migration lifecycle browser E2E");
    lifecycle_stop.cancel();
    lifecycle_runner
        .await
        .expect("federated lifecycle reconciler task panicked");
    lifecycle_source_shutdown.cancel();
    lifecycle_target_shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(20), lifecycle_source_worker_task)
        .await
        .expect("lifecycle SourceProducer WorkerPool shutdown timed out")
        .expect("lifecycle SourceProducer WorkerPool panicked");
    tokio::time::timeout(Duration::from_secs(20), lifecycle_target_worker_task)
        .await
        .expect("lifecycle TargetReceiver WorkerPool shutdown timed out")
        .expect("lifecycle TargetReceiver WorkerPool panicked");
    assert!(
        lifecycle_result.status.success(),
        "migration lifecycle browser E2E failed; stdout={} stderr={}",
        String::from_utf8_lossy(&lifecycle_result.stdout),
        String::from_utf8_lossy(&lifecycle_result.stderr)
    );
    let lifecycle_final = source
        .task_store
        .get_federated_migration(&lifecycle_migration_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lifecycle_final.state, MigrationState::Cancelled);
    assert_eq!(lifecycle_final.generation, 1);

    // Exercise the actual operator monitor and independent data verification
    // against the live API, Elasticsearch indexes, and committed task state.
    let browser_script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("scripts/verify_federated_migration_browser.mjs");
    let browser_result = tokio::time::timeout(
        Duration::from_secs(120),
        tokio::process::Command::new("node")
            .arg(browser_script)
            .arg(format!("http://{api_address}"))
            .arg(api_token)
            .arg(&migration_id)
            .arg(&source_index)
            .arg(&target_index)
            .arg(&source_task_id.to_string())
            .arg(&remote_task_id)
            .output(),
    )
    .await
    .expect("live migration browser E2E exceeded its execution limit")
    .expect("start live migration browser E2E");
    assert!(
        browser_result.status.success(),
        "live migration browser E2E failed; stdout={} stderr={}",
        String::from_utf8_lossy(&browser_result.stdout),
        String::from_utf8_lossy(&browser_result.stderr)
    );
    assert!(
        String::from_utf8_lossy(&browser_result.stdout)
            .contains("browser-triggered full Elasticsearch verification matched"),
        "live migration browser E2E did not report its data verification assertion: {}",
        String::from_utf8_lossy(&browser_result.stdout)
    );
    api_server.abort();
    let _ = api_server.await;
    target_api_server.abort();
    let _ = target_api_server.await;

    target_shutdown.cancel();
    let _ = target_server.await;
    source.shutdown().await;
    target.shutdown().await;
    delete_index(&http, &source_es, &source_index).await;
    delete_index(&http, &target_es, &target_index).await;
}
