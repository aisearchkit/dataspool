// SPDX-License-Identifier: AGPL-3.0-or-later
//! Process-level federation recovery across independent Raft groups.
//! Covers bilateral CA lifecycle and migration commit/ACK crash recovery with real child processes.

#![cfg(unix)]

use base64::Engine as _;
use dataspool::{
    KvStore,
    comms::{GrpcClient, GrpcServer},
    federation::{
        FederatedCluster, FederatedClusterStatus, FederatedMigration,
        FederatedRemoteOperationState, FederatedTrustRotation, FederatedTrustRotationEvent,
        FederatedTrustRotationPhase, MigrationState, MigrationTimeoutPolicy,
    },
    raft::{Command, RaftNode, raft_config},
    storage::RocksDbStore,
    task::TaskStore,
};
use openraft::BasicNode;
use sha2::Digest;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::{Path, PathBuf},
    process::{Child, Command as ProcessCommand, Stdio},
    time::Duration,
};
use tempfile::TempDir;

const OLD_FINGERPRINT: &str = "bb449e4e87f0e0fbf9f14d08981ca9002cca4255d3a497d5a619efc84ad3f5b2";
const NEW_FINGERPRINT: &str = "2a4be85981a297ad770d988445905efea9af66b726b8e5a42c4de8618e7bd06b";
const ASYMMETRIC_OLD_FINGERPRINT: &str =
    "88e8f585081ffc39c65db45d4c7d16c119f7b2e7fcc6053acddba9843a2b32f1";
const ASYMMETRIC_SOURCE_CA_FINGERPRINT: &str =
    "b677d0d9e58c62a5ff88b9ec987b203270a887028795e9e2ea43fcc4ced6a836";
const OLD_FINGERPRINT_CA: &str = "3b97b354a97ed41e7b6cbfc79dc0f76bf105128e32e42e72adbbaaa50e67d365";
const NEW_CA_FINGERPRINT: &str = "cc000414290fd64c9bc3cb369ed3047fd41a52d7ae89a6049bbbed6c38274f4b";
const ROTATION_CA: &[u8] = include_bytes!("fixtures/federation-rotation/ca.pem");
const ROTATION_SERVER_CERT: &[u8] = include_bytes!("fixtures/federation-rotation/server.pem");
const ROTATION_SERVER_KEY: &[u8] = include_bytes!("fixtures/federation-rotation/server.key.pem");
const ROTATION_OLD_CERT: &[u8] = include_bytes!("fixtures/federation-rotation/old-client.pem");
const ROTATION_OLD_KEY: &[u8] = include_bytes!("fixtures/federation-rotation/old-client.key.pem");
const ROTATION_NEW_CA: &[u8] = include_bytes!("fixtures/federation-trust-bundle/new-ca.pem");
const ASYMMETRIC_SOURCE_CA: &[u8] = include_bytes!("fixtures/federation-trust-bundle/old-ca.pem");
const ASYMMETRIC_SOURCE_CERT: &[u8] =
    include_bytes!("fixtures/federation-trust-bundle/old-server.pem");
const ASYMMETRIC_SOURCE_KEY: &[u8] =
    include_bytes!("fixtures/federation-trust-bundle/old-server.key.pem");
const ASYMMETRIC_SOURCE_CLIENT: &[u8] =
    include_bytes!("fixtures/federation-trust-bundle/old-client.pem");
const ASYMMETRIC_SOURCE_CLIENT_KEY: &[u8] =
    include_bytes!("fixtures/federation-trust-bundle/old-client.key.pem");
const ASYMMETRIC_TARGET_CA: &[u8] = include_bytes!("fixtures/federation-trust-bundle/new-ca.pem");
const ASYMMETRIC_TARGET_CERT: &[u8] =
    include_bytes!("fixtures/federation-trust-bundle/new-server.pem");
const ASYMMETRIC_TARGET_KEY: &[u8] =
    include_bytes!("fixtures/federation-trust-bundle/new-server.key.pem");
const ASYMMETRIC_TARGET_CLIENT: &[u8] =
    include_bytes!("fixtures/federation-trust-bundle/new-client.pem");
const ASYMMETRIC_TARGET_CLIENT_KEY: &[u8] =
    include_bytes!("fixtures/federation-trust-bundle/new-client.key.pem");
const RAFT_TOKEN: &str = "federated-rotation-process-test-token-0123456789";

/// The two federation directions must use independent trust roots: Source
/// authenticates Target with Target's CA while Target authenticates Source
/// with Source's CA. A shared CA fixture would not catch reversed CA wiring.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn federation_mtls_accepts_asymmetric_source_and_target_roots() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let source_dir = TempDir::new().unwrap();
    let target_dir = TempDir::new().unwrap();
    let write = |dir: &TempDir, name: &str, bytes: &[u8]| {
        let path = dir.path().join(name);
        std::fs::write(&path, bytes).unwrap();
        path
    };

    let source_cert = write(&source_dir, "server.pem", ASYMMETRIC_SOURCE_CERT);
    let source_key = write(&source_dir, "server.key.pem", ASYMMETRIC_SOURCE_KEY);
    let source_client_ca = write(&source_dir, "client-ca.pem", ASYMMETRIC_TARGET_CA);
    let target_cert = write(&target_dir, "server.pem", ASYMMETRIC_TARGET_CERT);
    let target_key = write(&target_dir, "server.key.pem", ASYMMETRIC_TARGET_KEY);
    let target_client_ca = write(&target_dir, "client-ca.pem", ASYMMETRIC_SOURCE_CA);
    let source_root = write(&source_dir, "source-ca.pem", ASYMMETRIC_SOURCE_CA);
    let target_root = write(&target_dir, "target-ca.pem", ASYMMETRIC_TARGET_CA);
    let source_client = write(&source_dir, "source-client.pem", ASYMMETRIC_SOURCE_CLIENT);
    let source_client_key = write(
        &source_dir,
        "source-client.key.pem",
        ASYMMETRIC_SOURCE_CLIENT_KEY,
    );
    let target_client = write(&target_dir, "target-client.pem", ASYMMETRIC_TARGET_CLIENT);
    let target_client_key = write(
        &target_dir,
        "target-client.key.pem",
        ASYMMETRIC_TARGET_CLIENT_KEY,
    );

    let source_db = RocksDbStore::open(source_dir.path().join("source-db")).unwrap();
    let target_db = RocksDbStore::open(target_dir.path().join("target-db")).unwrap();
    let source_addr = reserve_local_addr();
    let target_addr = reserve_local_addr();
    let source_server = GrpcServer::new(
        &source_addr,
        std::sync::Arc::new(TaskStore::new(source_db)),
        None,
    )
    .await
    .unwrap()
    .with_mtls_files(&source_cert, &source_key, &source_client_ca)
    .await
    .unwrap();
    let target_server = GrpcServer::new(
        &target_addr,
        std::sync::Arc::new(TaskStore::new(target_db)),
        None,
    )
    .await
    .unwrap()
    .with_mtls_files(&target_cert, &target_key, &target_client_ca)
    .await
    .unwrap();
    let source_task = tokio::spawn(async move {
        source_server.serve().await.unwrap();
    });
    let target_task = tokio::spawn(async move {
        target_server.serve().await.unwrap();
    });

    // Source -> Target: Target's server certificate is rooted at Target CA;
    // its inbound client trust is Source CA.
    let source_to_target = connect_mtls_retry(
        &format!("https://{target_addr}"),
        &target_root,
        &source_client,
        &source_client_key,
    )
    .await;
    drop(source_to_target);
    // Target -> Source exercises the opposite CA direction independently.
    let target_to_source = connect_mtls_retry(
        &format!("https://{source_addr}"),
        &source_root,
        &target_client,
        &target_client_key,
    )
    .await;
    drop(target_to_source);

    source_task.abort();
    target_task.abort();
}

fn child_process(
    role: &str,
    phase: &str,
    root: &Path,
    raft_addr: &str,
    grpc_addr: &str,
    marker: &Path,
) -> Child {
    ProcessCommand::new(std::env::current_exe().expect("integration test executable"))
        .args([
            "--exact",
            "federated_certificate_rotation_recovers_after_sigkill_across_both_raft_processes",
            "--nocapture",
        ])
        .env("DATASPOOL_ROTATION_PROCESS_ROLE", role)
        .env("DATASPOOL_ROTATION_PROCESS_PHASE", phase)
        .env("DATASPOOL_ROTATION_PROCESS_ROOT", root)
        .env("DATASPOOL_ROTATION_PROCESS_RAFT_ADDR", raft_addr)
        .env("DATASPOOL_ROTATION_PROCESS_MARKER", marker)
        .env("DATASPOOL_ROTATION_PROCESS_GRPC_ADDR", grpc_addr)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn independent Raft process")
}

async fn connect_mtls_retry(endpoint: &str, ca: &Path, cert: &Path, key: &Path) -> GrpcClient {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match GrpcClient::connect_mtls(endpoint, ca, cert, key).await {
                Ok(client) => return client,
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    })
    .await
    .expect("recovered mTLS server did not become ready")
}

async fn wait_for_marker(path: &Path, child: &mut Child) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if path.exists() {
                return;
            }
            if let Some(status) = child.try_wait().expect("poll child") {
                panic!("child exited before marker {}: {status}", path.display());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {}", path.display()));
}

fn assert_sigkill(child: &mut Child, reason: &str) {
    child.kill().expect("send SIGKILL to Raft process");
    let status = child.wait().expect("wait for killed Raft process");
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        status.signal(),
        Some(9),
        "{reason}: child must receive SIGKILL"
    );
}

async fn run_child_process() {
    // This binary enables both rustls ring and aws-lc through its dependency
    // graph; child processes must select the same provider explicitly as the
    // existing in-process mTLS federation tests do.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let role = std::env::var("DATASPOOL_ROTATION_PROCESS_ROLE").unwrap();
    let phase = std::env::var("DATASPOOL_ROTATION_PROCESS_PHASE").unwrap();
    let root = PathBuf::from(std::env::var("DATASPOOL_ROTATION_PROCESS_ROOT").unwrap());
    let raft_addr = std::env::var("DATASPOOL_ROTATION_PROCESS_RAFT_ADDR").unwrap();
    let marker = PathBuf::from(std::env::var("DATASPOOL_ROTATION_PROCESS_MARKER").unwrap());
    let grpc_addr = std::env::var("DATASPOOL_ROTATION_PROCESS_GRPC_ADDR").unwrap();
    let node_id = if role == "source" { 81_101 } else { 82_202 };
    let peer_id = if role == "source" {
        "target-process"
    } else {
        "source-process"
    };
    // Each side trusts the other side's independent CA. The new trust bundle
    // and leaf are deliberately crossed: Source moves to old-ca/old-client,
    // while Target moves to new-ca/new-client.
    let (
        current_identity,
        candidate_identity,
        current_ca_pem,
        candidate_ca_pem,
        server_cert_pem,
        server_key_pem,
        candidate_peer_cert,
        candidate_peer_key,
    ) = if role == "source" {
        (
            NEW_FINGERPRINT,
            ASYMMETRIC_OLD_FINGERPRINT,
            ASYMMETRIC_TARGET_CA,
            ASYMMETRIC_SOURCE_CA,
            ASYMMETRIC_SOURCE_CERT,
            ASYMMETRIC_SOURCE_KEY,
            ASYMMETRIC_SOURCE_CLIENT,
            ASYMMETRIC_SOURCE_CLIENT_KEY,
        )
    } else {
        (
            ASYMMETRIC_OLD_FINGERPRINT,
            NEW_FINGERPRINT,
            ASYMMETRIC_SOURCE_CA,
            ASYMMETRIC_TARGET_CA,
            ASYMMETRIC_TARGET_CERT,
            ASYMMETRIC_TARGET_KEY,
            ASYMMETRIC_TARGET_CLIENT,
            ASYMMETRIC_TARGET_CLIENT_KEY,
        )
    };
    let current_ca_fingerprint =
        dataspool::federation::validate_trust_bundle(std::str::from_utf8(current_ca_pem).unwrap())
            .unwrap();
    let candidate_ca_fingerprint = dataspool::federation::validate_trust_bundle(
        std::str::from_utf8(candidate_ca_pem).unwrap(),
    )
    .unwrap();
    assert_ne!(current_identity, candidate_identity);
    assert_ne!(current_ca_fingerprint, candidate_ca_fingerprint);
    let db = RocksDbStore::open(root.join("app")).expect("open durable application store");
    let store = TaskStore::new(db.clone());
    let node = RaftNode::new(
        node_id,
        root.join("raft"),
        store.clone(),
        raft_config(Duration::from_millis(120), Duration::from_millis(500)),
        RAFT_TOKEN.into(),
    )
    .await
    .expect("open persistent Raft node");
    let listener = tokio::net::TcpListener::bind(&raft_addr)
        .await
        .expect("bind stable Raft address");
    let router = dataspool::raft_router(node.handle(), RAFT_TOKEN.into());
    let raft_server = tokio::spawn(async move {
        axum::serve(listener, router).await.expect("serve Raft RPC");
    });
    if !node.is_initialized().await.unwrap() {
        node.initialize(BTreeMap::from([(
            node_id,
            BasicNode::new(raft_addr.clone()),
        )]))
        .await
        .expect("initialize single-member Raft group");
    }
    node.wait_for_leader(Duration::from_secs(15))
        .await
        .expect("elect Raft leader");
    node.ensure_linearizable()
        .await
        .expect("linearizable Raft read");

    if phase == "stage" {
        let now = chrono::Utc::now().timestamp_millis();
        let cluster = FederatedCluster {
            cluster_id: peer_id.into(),
            endpoint: "https://127.0.0.1:1".into(),
            identity_fingerprint: current_identity.into(),
            previous_identity_fingerprint: None,
            previous_identity_expires_at_ms: None,
            pending_identity_fingerprint: None,
            rotation_started_at_ms: None,
            pending_rotation_grace_period_ms: None,
            trust_bundle_pem: Some(String::from_utf8(current_ca_pem.to_vec()).unwrap()),
            trust_bundle_fingerprint: Some(current_ca_fingerprint.clone()),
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
        };
        let registered = node
            .propose(Command::UpsertFederatedCluster {
                cluster,
                request_id: format!("register-process-{role}"),
                actor: "process-crash-e2e".into(),
            })
            .await
            .unwrap();
        assert!(registered.success, "{}", registered.message);
        let staged = node
            .propose(Command::StageFederatedCertificateRotation {
                cluster_id: peer_id.into(),
                current_fingerprint: current_identity.into(),
                new_fingerprint: candidate_identity.into(),
                at_ms: now,
                grace_period_ms: 300_000,
                request_id: format!("stage-process-{role}"),
                actor: "old-certificate".into(),
            })
            .await
            .unwrap();
        assert!(staged.success, "{}", staged.message);
        let persisted = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
        assert_eq!(
            persisted.pending_identity_fingerprint.as_deref(),
            Some(candidate_identity)
        );
        let new_ca_pem = String::from_utf8(candidate_ca_pem.to_vec()).unwrap();
        let staged_ca = node
            .propose(Command::StageFederatedTrustBundle {
                cluster_id: peer_id.into(),
                current_fingerprint: persisted.trust_bundle_fingerprint.clone().unwrap(),
                bundle_pem: new_ca_pem,
                bundle_fingerprint: candidate_ca_fingerprint.clone(),
                at_ms: now,
                request_id: format!("stage-ca-process-{role}"),
                actor: "process-crash-e2e".into(),
            })
            .await
            .unwrap();
        assert!(staged_ca.success, "{}", staged_ca.message);
        let persisted = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
        assert_eq!(
            persisted.pending_trust_bundle_fingerprint.as_deref(),
            Some(candidate_ca_fingerprint.as_str())
        );
        std::fs::write(&marker, b"stage-committed").unwrap();
    } else if phase == "proof" {
        let staged = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
        assert_eq!(staged.identity_fingerprint, current_identity);
        assert_eq!(
            staged.pending_identity_fingerprint.as_deref(),
            Some(candidate_identity)
        );
        assert_eq!(
            staged.pending_trust_bundle_fingerprint.as_deref(),
            Some(candidate_ca_fingerprint.as_str())
        );
        let activated_at = chrono::Utc::now().timestamp_millis();
        let activated_ca = node
            .propose(Command::ActivateFederatedTrustBundle {
                cluster_id: peer_id.into(),
                bundle_fingerprint: candidate_ca_fingerprint.clone(),
                at_ms: activated_at,
                overlap_ms: 60_000,
                request_id: format!("activate-ca-process-{role}"),
                actor: "process-crash-e2e".into(),
            })
            .await
            .unwrap();
        assert!(activated_ca.success, "{}", activated_ca.message);
        let activated = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
        assert_eq!(
            activated.trust_bundle_fingerprint.as_deref(),
            Some(candidate_ca_fingerprint.as_str())
        );
        assert_eq!(
            activated.previous_trust_bundle_fingerprint.as_deref(),
            Some(current_ca_fingerprint.as_str())
        );
        assert_eq!(
            activated.previous_trust_bundle_expires_at_ms,
            Some(activated_at + 60_000)
        );
        let cert_dir = root.join("proof-certs");
        std::fs::create_dir_all(&cert_dir).unwrap();
        let server_cert = cert_dir.join("server.pem");
        let server_key = cert_dir.join("server.key.pem");
        let ca = cert_dir.join("ca.pem");
        let new_cert = cert_dir.join("new-client.pem");
        let new_key = cert_dir.join("new-client.key.pem");
        std::fs::write(&server_cert, server_cert_pem).unwrap();
        std::fs::write(&server_key, server_key_pem).unwrap();
        std::fs::write(&ca, candidate_ca_pem).unwrap();
        std::fs::write(&new_cert, candidate_peer_cert).unwrap();
        std::fs::write(&new_key, candidate_peer_key).unwrap();
        let dropped_ack = root.join("proof-ack-dropped");
        let grpc = GrpcServer::new(
            &grpc_addr,
            std::sync::Arc::new(store.clone()),
            Some(std::sync::Arc::new(node.clone())),
        )
        .await
        .unwrap()
        .with_mtls_files(&server_cert, &server_key, &ca)
        .await
        .unwrap()
        .with_rotation_proof_ack_drop_marker(dropped_ack.clone());
        tokio::spawn(async move {
            grpc.serve()
                .await
                .expect("serve proof fault-injection mTLS endpoint");
        });
        let mut new_client =
            connect_mtls_retry(&format!("https://{grpc_addr}"), &ca, &new_cert, &new_key).await;
        let proof = new_client
            .prove_federated_certificate_rotation(
                peer_id,
                candidate_identity,
                &format!("proof-process-{role}"),
            )
            .await;
        assert!(
            proof.is_err(),
            "fault proxy must hide the committed Proof response"
        );
        assert!(
            dropped_ack.exists(),
            "Proof handler must commit before ACK is dropped"
        );
        let persisted = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
        assert_eq!(persisted.identity_fingerprint, candidate_identity);
        assert_eq!(
            persisted.previous_identity_fingerprint.as_deref(),
            Some(current_identity)
        );
        // The handler committed Proof, then the test-only gRPC middleware
        // replaced its successful response with UNAVAILABLE. The parent now
        // SIGKILLs this process before the client can retry.
        std::fs::write(&marker, b"proof-committed-response-dropped").unwrap();
    } else if phase == "verify" {
        let active = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
        assert_eq!(active.identity_fingerprint, candidate_identity);
        assert_eq!(
            active.previous_identity_fingerprint.as_deref(),
            Some(current_identity)
        );
        assert!(active.pending_identity_fingerprint.is_none());
        assert_eq!(
            active.trust_bundle_fingerprint.as_deref(),
            Some(candidate_ca_fingerprint.as_str())
        );
        assert_eq!(
            active.previous_trust_bundle_fingerprint.as_deref(),
            Some(current_ca_fingerprint.as_str())
        );
        let ca_expiry = active.previous_trust_bundle_expires_at_ms.unwrap();
        assert!(
            active
                .effective_trust_bundle(ca_expiry - 1)
                .unwrap()
                .contains("BEGIN CERTIFICATE")
        );
        let replay_ca = node
            .propose(Command::ActivateFederatedTrustBundle {
                cluster_id: peer_id.into(),
                bundle_fingerprint: candidate_ca_fingerprint.clone(),
                at_ms: ca_expiry + 60_000,
                overlap_ms: 60_000,
                request_id: format!("activate-ca-process-{role}"),
                actor: "lost-ack-replay-after-restart".into(),
            })
            .await
            .unwrap();
        assert!(replay_ca.success, "{}", replay_ca.message);
        let after_ca_replay = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
        assert_eq!(
            after_ca_replay.previous_trust_bundle_expires_at_ms,
            Some(ca_expiry)
        );
        assert_eq!(
            after_ca_replay.effective_trust_bundle(ca_expiry).unwrap(),
            String::from_utf8(candidate_ca_pem.to_vec()).unwrap()
        );
        let expiry = active.previous_identity_expires_at_ms.unwrap();
        assert!(active.accepts_fingerprint(current_identity, expiry - 1));
        assert!(!active.accepts_fingerprint(current_identity, expiry));
        assert!(active.accepts_fingerprint(candidate_identity, expiry));

        // A restarted former leader replaying the old Stage operation cannot
        // re-authorize the old certificate or overwrite the committed identity.
        let stale_stage = node
            .propose(Command::StageFederatedCertificateRotation {
                cluster_id: peer_id.into(),
                current_fingerprint: current_identity.into(),
                new_fingerprint: "c".repeat(64),
                at_ms: expiry,
                grace_period_ms: 60_000,
                request_id: format!("stale-old-leader-{role}"),
                actor: "stale-old-leader".into(),
            })
            .await
            .unwrap();
        assert!(
            !stale_stage.success,
            "expired old identity must not stage another rotation"
        );

        // Replaying the already committed Proof is idempotent and cannot move
        // the overlap deadline, even after both Raft processes restarted.
        let replay = node
            .propose(Command::CompleteFederatedCertificateRotation {
                cluster_id: peer_id.into(),
                new_fingerprint: candidate_identity.into(),
                at_ms: expiry + 60_000,
                request_id: format!("proof-process-{role}"),
                actor: "proof-replay-after-restart".into(),
            })
            .await
            .unwrap();
        assert!(replay.success, "{}", replay.message);
        let after_replay = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
        assert_eq!(after_replay.previous_identity_expires_at_ms, Some(expiry));
        assert!(!after_replay.accepts_fingerprint(current_identity, expiry + 60_000));
        let cert_dir = root.join("rotation-certs");
        std::fs::create_dir_all(&cert_dir).unwrap();
        let cert = cert_dir.join("server.pem");
        let key = cert_dir.join("server.key.pem");
        let ca = cert_dir.join("ca.pem");
        std::fs::write(&cert, server_cert_pem).unwrap();
        std::fs::write(&key, server_key_pem).unwrap();
        std::fs::write(&ca, candidate_ca_pem).unwrap();
        let grpc = GrpcServer::new(
            &grpc_addr,
            std::sync::Arc::new(store.clone()),
            Some(std::sync::Arc::new(node.clone())),
        )
        .await
        .unwrap()
        .with_mtls_files(&cert, &key, &ca)
        .await
        .unwrap();
        tokio::spawn(async move {
            grpc.serve().await.expect("serve recovered mTLS endpoint");
        });
        std::fs::write(&marker, b"recovered-and-verified").unwrap();
        // Keep the recovered Raft and mTLS servers alive while the parent
        // reconnects using both expired and active leaf certificates.
        std::future::pending::<()>().await;
    } else {
        panic!("unknown child phase: {phase}");
    }

    if phase != "verify" {
        // Keep the actual Raft process alive until the parent sends SIGKILL.
        std::future::pending::<()>().await;
    }
    node.shutdown().await.unwrap();
    raft_server.abort();
}

fn reserve_local_addr() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

fn six_member_child_process(
    cluster: &str,
    member: usize,
    root: &Path,
    addresses: &str,
    ready_dir: &Path,
    control: &Path,
    markers: &Path,
) -> Child {
    ProcessCommand::new(std::env::current_exe().expect("integration test executable"))
        .args([
            "--exact",
            "federated_trust_bundle_rotation_survives_sigkill_of_both_three_member_raft_leaders",
            "--nocapture",
        ])
        .env("DATASPOOL_TRUST_HA_CHILD", "1")
        .env("DATASPOOL_TRUST_HA_CLUSTER", cluster)
        .env("DATASPOOL_TRUST_HA_MEMBER", member.to_string())
        .env("DATASPOOL_TRUST_HA_ROOT", root)
        .env("DATASPOOL_TRUST_HA_ADDRESSES", addresses)
        .env("DATASPOOL_TRUST_HA_READY_DIR", ready_dir)
        .env("DATASPOOL_TRUST_HA_CONTROL", control)
        .env("DATASPOOL_TRUST_HA_MARKERS", markers)
        .env(
            "DATASPOOL_RUNTIME_CLOUD_ACCOUNT_ID",
            "dataspool-runtime-test-account",
        )
        .env("DATASPOOL_AUDIT_ARCHIVE_MIN_RETENTION_SECS", "0")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn six-member Raft child")
}

#[allow(clippy::too_many_arguments)]
fn coordinator_raft_child_process(
    cluster: &str,
    member: usize,
    root: &Path,
    addresses: &str,
    ready_dir: &Path,
    control: &Path,
    markers: &Path,
    grpc_addr: &str,
    peer_grpc_addr: &str,
    cert_dir: &Path,
    peer_ca: PathBuf,
    seed_candidate_ca: Option<PathBuf>,
    switchable_leaf_identities: bool,
    ack_marker: &Path,
    ack_gate: &Path,
    drop_after: Option<usize>,
) -> Child {
    let mut command =
        ProcessCommand::new(std::env::current_exe().expect("integration test executable"));
    command
        .args([
            "--exact",
            "federated_trust_rotation_coordinator_process_recovers_after_local_and_remote_activate_ack_loss",
            "--nocapture",
        ])
        .env("DATASPOOL_TRUST_HA_CHILD", "1")
        .env("DATASPOOL_TRUST_HA_CLUSTER", cluster)
        .env("DATASPOOL_TRUST_HA_MEMBER", member.to_string())
        .env("DATASPOOL_TRUST_HA_ROOT", root)
        .env("DATASPOOL_TRUST_HA_ADDRESSES", addresses)
        .env("DATASPOOL_TRUST_HA_READY_DIR", ready_dir)
        .env("DATASPOOL_TRUST_HA_CONTROL", control)
        .env("DATASPOOL_TRUST_HA_MARKERS", markers)
        .env("DATASPOOL_TRUST_HA_GRPC_ADDR", grpc_addr)
        .env("DATASPOOL_TRUST_HA_PEER_GRPC_ADDR", peer_grpc_addr)
        .env("DATASPOOL_TRUST_HA_CERT_DIR", cert_dir)
        .env("DATASPOOL_TRUST_HA_PEER_SERVER_CA", &peer_ca)
        .env("DATASPOOL_TRUST_HA_INBOUND_CLIENT_CA", &peer_ca)
        .env("DATASPOOL_TRUST_HA_ACK_MARKER", ack_marker)
        .env("DATASPOOL_TRUST_HA_ACK_GATE", ack_gate)
        .env(
            "DATASPOOL_TRUST_HA_ACK_DROP_AFTER",
            drop_after.map(|value| value.to_string()).unwrap_or_default(),
        )
        .env("DATASPOOL_TRUST_HA_COORDINATOR_MODE", "1");
    if let Some(candidate_ca) = seed_candidate_ca {
        command
            .env("DATASPOOL_TRUST_HA_SEED_CURRENT_PEER_CA", &peer_ca)
            .env("DATASPOOL_TRUST_HA_SEED_LOCAL_CANDIDATE_CA", &candidate_ca)
            .env("DATASPOOL_TRUST_HA_SEED_PEER_CANDIDATE_CA", &candidate_ca)
            .env("DATASPOOL_TRUST_HA_SEED_ASYMMETRIC_LEAF_IDENTITIES", "1");
        if switchable_leaf_identities {
            command
                .env("DATASPOOL_TRUST_HA_SEED_SWITCHABLE_LEAF_IDENTITIES", "1")
                .env("DATASPOOL_TRUST_HA_OVERLAP_MS", "120000")
                .env("DATASPOOL_TRUST_HA_LEAF_GRACE_MS", "111000")
                .env("DATASPOOL_TRUST_HA_GRPC_SERVER_ALL_MEMBERS", "1");
        }
    }
    command
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn three-member Raft node with federation gRPC endpoint")
}

#[allow(clippy::too_many_arguments)]
fn operator_ui_raft_child_process(
    cluster: &str,
    member: usize,
    root: &Path,
    addresses: &str,
    ready_dir: &Path,
    control: &Path,
    markers: &Path,
    grpc_addr: &str,
    peer_grpc_addr: &str,
    cert_dir: &Path,
    peer_ca: &Path,
    local_candidate_ca: &Path,
    peer_candidate_ca: &Path,
    ack_marker: &Path,
    ack_gate: &Path,
    token: &str,
    source_http: &str,
    target_http: &str,
    source_http_ready: &Path,
    target_http_ready: &Path,
    crash_marker: &Path,
) -> Child {
    let mut command =
        ProcessCommand::new(std::env::current_exe().expect("integration test executable"));
    command
        .args([
            "--exact",
            "federated_trust_rotation_coordinator_process_recovers_after_local_and_remote_activate_ack_loss",
            "--nocapture",
        ])
        .env("DATASPOOL_TRUST_HA_CHILD", "1")
        .env("DATASPOOL_TRUST_HA_CLUSTER", cluster)
        .env("DATASPOOL_TRUST_HA_MEMBER", member.to_string())
        .env("DATASPOOL_TRUST_HA_ROOT", root)
        .env("DATASPOOL_TRUST_HA_ADDRESSES", addresses)
        .env("DATASPOOL_TRUST_HA_READY_DIR", ready_dir)
        .env("DATASPOOL_TRUST_HA_CONTROL", control)
        .env("DATASPOOL_TRUST_HA_MARKERS", markers)
        .env("DATASPOOL_TRUST_HA_GRPC_ADDR", grpc_addr)
        .env("DATASPOOL_TRUST_HA_PEER_GRPC_ADDR", peer_grpc_addr)
        .env("DATASPOOL_TRUST_HA_CERT_DIR", cert_dir)
        .env("DATASPOOL_TRUST_HA_PEER_SERVER_CA", peer_ca)
        .env("DATASPOOL_TRUST_HA_INBOUND_CLIENT_CA", peer_ca)
        .env("DATASPOOL_TRUST_HA_SEED_CURRENT_PEER_CA", peer_ca)
        .env("DATASPOOL_TRUST_HA_SEED_LOCAL_CANDIDATE_CA", local_candidate_ca)
        .env("DATASPOOL_TRUST_HA_SEED_PEER_CANDIDATE_CA", peer_candidate_ca)
        .env("DATASPOOL_TRUST_HA_ACK_MARKER", ack_marker)
        .env("DATASPOOL_TRUST_HA_ACK_GATE", ack_gate)
        .env("DATASPOOL_TRUST_HA_ACK_DROP_AFTER", "999")
        .env("DATASPOOL_TRUST_HA_COORDINATOR_MODE", "1")
        .env("DATASPOOL_TRUST_HA_UI_TOKEN", token)
        .env("DATASPOOL_TRUST_HA_UI_CRASH_MARKER", crash_marker);
    if cluster == "source" && member == 0 {
        command
            .env("DATASPOOL_TRUST_HA_UI_HTTP_ADDR", source_http)
            .env("DATASPOOL_TRUST_HA_UI_READY", source_http_ready);
    }
    if cluster == "target" && member == 0 {
        command
            .env("DATASPOOL_TRUST_HA_UI_PEER_HTTP_ADDR", target_http)
            .env("DATASPOOL_TRUST_HA_UI_PEER_READY", target_http_ready);
    }
    command
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn independent-CA operator UI Raft process")
}

async fn run_rollback_coordinator_process() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let phase = std::env::var("DATASPOOL_ROLLBACK_COORDINATOR_PHASE").unwrap();
    let source_endpoint = std::env::var("DATASPOOL_ROLLBACK_SOURCE_ENDPOINT").unwrap();
    let target_endpoint = std::env::var("DATASPOOL_ROLLBACK_TARGET_ENDPOINT").unwrap();
    let cert_dir = PathBuf::from(std::env::var("DATASPOOL_ROLLBACK_CERT_DIR").unwrap());
    let marker = PathBuf::from(std::env::var("DATASPOOL_ROLLBACK_MARKER").unwrap());
    let ca = cert_dir.join("ca.pem");
    let client_cert = cert_dir.join("client.pem");
    let client_key = cert_dir.join("client.key.pem");
    let mut coordinator = dataspool::FederatedTrustRotationProcessCoordinator::connect(
        "source",
        "target",
        "rollback-process-rotation",
        "rollback-process",
        &source_endpoint,
        &target_endpoint,
        &ca,
        &ca,
        &client_cert,
        &client_key,
        &client_cert,
        &client_key,
    )
    .await
    .unwrap();
    if phase == "wrong-reason" {
        let result = coordinator
            .rollback_before_activation("different operator rollback reason")
            .await;
        assert!(
            result.is_err(),
            "recovery must reject a changed rollback reason before touching the peer"
        );
        std::fs::write(&marker, b"changed-rollback-reason-rejected").unwrap();
        return;
    }
    if matches!(phase.as_str(), "initial" | "recover-first") {
        let result = coordinator
            .rollback_before_activation("operator requested rollback before activation")
            .await;
        let fault_boundary = if phase == "initial" {
            "source BeginRollback ACK"
        } else {
            "target rollback acknowledgement"
        };
        panic!("{fault_boundary} should be dropped after Raft commit: {result:?}");
    }
    let (source, target) = coordinator
        .rollback_before_activation("operator requested rollback before activation")
        .await
        .unwrap();
    assert_eq!(
        source.rotation.phase,
        FederatedTrustRotationPhase::RolledBack
    );
    assert_eq!(
        target.rotation.phase,
        FederatedTrustRotationPhase::RolledBack
    );
    assert!(!source.rotation.local_staged && !source.rotation.peer_staged);
    assert!(!target.rotation.local_staged && !target.rotation.peer_staged);
    assert!(source.rotation.local_activation_expires_at_ms.is_none());
    assert!(source.rotation.peer_activation_expires_at_ms.is_none());
    assert!(target.rotation.local_activation_expires_at_ms.is_none());
    assert!(target.rotation.peer_activation_expires_at_ms.is_none());

    // A replay after the terminal state is durable must be a pure read: no
    // revision changes, no new stage, and no activation deadline appears.
    let source_revision = source.rotation.revision;
    let target_revision = target.rotation.revision;
    let (source_replay, target_replay) = coordinator
        .rollback_before_activation("operator requested rollback before activation")
        .await
        .unwrap();
    assert_eq!(source_replay.rotation.revision, source_revision);
    assert_eq!(target_replay.rotation.revision, target_revision);
    assert_eq!(
        source_replay.rotation.phase,
        FederatedTrustRotationPhase::RolledBack
    );
    assert_eq!(
        target_replay.rotation.phase,
        FederatedTrustRotationPhase::RolledBack
    );
    std::fs::write(&marker, b"bilateral-rollback-recovered").unwrap();
}

fn rollback_coordinator_process_child(
    phase: &str,
    source_endpoint: &str,
    target_endpoint: &str,
    cert_dir: &Path,
    marker: &Path,
) -> Child {
    ProcessCommand::new(std::env::current_exe().expect("integration test executable"))
        .args([
            "--exact",
            "federated_trust_rotation_rollback_recovers_after_local_and_remote_ack_loss",
            "--nocapture",
        ])
        .env("DATASPOOL_ROLLBACK_COORDINATOR_PHASE", phase)
        .env("DATASPOOL_ROLLBACK_SOURCE_ENDPOINT", source_endpoint)
        .env("DATASPOOL_ROLLBACK_TARGET_ENDPOINT", target_endpoint)
        .env("DATASPOOL_ROLLBACK_CERT_DIR", cert_dir)
        .env("DATASPOOL_ROLLBACK_MARKER", marker)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn independent rollback coordinator process")
}

#[allow(clippy::too_many_arguments)]
fn rollback_raft_child_process(
    cluster: &str,
    member: usize,
    root: &Path,
    addresses: &str,
    ready_dir: &Path,
    control: &Path,
    markers: &Path,
    grpc_addr: &str,
    peer_grpc_addr: &str,
    cert_dir: &Path,
    ack_marker: &Path,
    ack_gate: &Path,
    drop_after: usize,
) -> Child {
    ProcessCommand::new(std::env::current_exe().expect("integration test executable"))
        .args([
            "--exact",
            "federated_trust_rotation_rollback_recovers_after_local_and_remote_ack_loss",
            "--nocapture",
        ])
        .env("DATASPOOL_TRUST_HA_CHILD", "1")
        .env("DATASPOOL_TRUST_HA_CLUSTER", cluster)
        .env("DATASPOOL_TRUST_HA_MEMBER", member.to_string())
        .env("DATASPOOL_TRUST_HA_ROOT", root)
        .env("DATASPOOL_TRUST_HA_ADDRESSES", addresses)
        .env("DATASPOOL_TRUST_HA_READY_DIR", ready_dir)
        .env("DATASPOOL_TRUST_HA_CONTROL", control)
        .env("DATASPOOL_TRUST_HA_MARKERS", markers)
        .env("DATASPOOL_TRUST_HA_GRPC_ADDR", grpc_addr)
        .env("DATASPOOL_TRUST_HA_PEER_GRPC_ADDR", peer_grpc_addr)
        .env("DATASPOOL_TRUST_HA_CERT_DIR", cert_dir)
        .env("DATASPOOL_TRUST_HA_ACK_MARKER", ack_marker)
        .env("DATASPOOL_TRUST_HA_ACK_GATE", ack_gate)
        .env("DATASPOOL_TRUST_HA_ACK_DROP_AFTER", drop_after.to_string())
        .env("DATASPOOL_TRUST_HA_COORDINATOR_MODE", "1")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn rollback Raft member process")
}

fn coordinator_process_child(
    phase: &str,
    source_endpoint: &str,
    target_endpoint: &str,
    source_cert_dir: &Path,
    target_cert_dir: &Path,
    expiry_file: &Path,
    marker: &Path,
) -> Child {
    ProcessCommand::new(std::env::current_exe().expect("integration test executable"))
        .args([
            "--exact",
            "federated_trust_rotation_coordinator_process_recovers_after_local_and_remote_activate_ack_loss",
            "--nocapture",
        ])
        .env("DATASPOOL_COORDINATOR_PROCESS_PHASE", phase)
        .env("DATASPOOL_COORDINATOR_SOURCE_ENDPOINT", source_endpoint)
        .env("DATASPOOL_COORDINATOR_TARGET_ENDPOINT", target_endpoint)
        .env("DATASPOOL_COORDINATOR_SOURCE_CERT_DIR", source_cert_dir)
        .env("DATASPOOL_COORDINATOR_TARGET_CERT_DIR", target_cert_dir)
        .env("DATASPOOL_COORDINATOR_EXPIRY_FILE", expiry_file)
        .env("DATASPOOL_COORDINATOR_MARKER", marker)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn independent coordinator OS process")
}

async fn start_grpc_leader_proxy(
    listen_addr: String,
    leader_file: PathBuf,
    backend_addrs: Vec<String>,
) -> tokio::task::JoinHandle<()> {
    let listener = tokio::net::TcpListener::bind(&listen_addr)
        .await
        .expect("bind federation gRPC leader proxy");
    tokio::spawn(async move {
        loop {
            let (mut downstream, _) = listener.accept().await.expect("accept gRPC proxy client");
            let leader_file = leader_file.clone();
            let backend_addrs = backend_addrs.clone();
            tokio::spawn(async move {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                loop {
                    let leader = read_marker_index(&leader_file).unwrap_or(0);
                    let Some(backend) = backend_addrs.get(leader) else {
                        return;
                    };
                    if let Ok(mut upstream) = tokio::net::TcpStream::connect(backend).await {
                        let _ = tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await;
                        return;
                    }
                    if tokio::time::Instant::now() >= deadline {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            });
        }
    })
}

fn write_control(path: &Path, value: &str) {
    let next = path.with_extension("next");
    std::fs::write(&next, value).unwrap();
    std::fs::rename(next, path).unwrap();
}

fn write_atomic_marker(path: &Path, value: &str) {
    let name = path.file_name().unwrap().to_string_lossy();
    let next = path.with_file_name(format!(".{name}.{}.tmp", std::process::id()));
    std::fs::write(&next, value).unwrap();
    std::fs::rename(next, path).unwrap();
}

fn read_marker_index(path: &Path) -> Option<usize> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

async fn wait_for_file(path: &Path, children: &mut [Child]) {
    tokio::time::timeout(Duration::from_secs(35), async {
        loop {
            if path.exists() {
                return;
            }
            for child in children.iter_mut() {
                if let Some(status) = child.try_wait().expect("poll six-member child") {
                    use std::os::unix::process::ExitStatusExt;
                    if status.signal() != Some(9) {
                        panic!(
                            "six-member child exited unexpectedly before {}: {status}",
                            path.display()
                        );
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {}", path.display()));
}

async fn seed_coordinator_rotation(
    node: &RaftNode,
    store: &TaskStore<RocksDbStore>,
    cluster_id: &str,
    peer_id: &str,
    peer_endpoint: &str,
    rotation_id: &str,
    authorize_activation: bool,
) {
    let now = chrono::Utc::now().timestamp_millis();
    let read_pem = |name: &str, fallback: &[u8]| {
        std::env::var(name)
            .ok()
            .map(std::fs::read_to_string)
            .transpose()
            .unwrap()
            .unwrap_or_else(|| String::from_utf8(fallback.to_vec()).unwrap())
    };
    let old_ca_pem = read_pem("DATASPOOL_TRUST_HA_SEED_CURRENT_PEER_CA", ROTATION_CA);
    let local_candidate_ca_pem = read_pem(
        "DATASPOOL_TRUST_HA_SEED_LOCAL_CANDIDATE_CA",
        ROTATION_NEW_CA,
    );
    let peer_candidate_ca_pem =
        read_pem("DATASPOOL_TRUST_HA_SEED_PEER_CANDIDATE_CA", ROTATION_NEW_CA);
    let old_ca_fingerprint = dataspool::federation::validate_trust_bundle(&old_ca_pem).unwrap();
    let local_candidate_fingerprint =
        dataspool::federation::validate_trust_bundle(&local_candidate_ca_pem).unwrap();
    let peer_candidate_fingerprint =
        dataspool::federation::validate_trust_bundle(&peer_candidate_ca_pem).unwrap();
    // LocalStaged acknowledges the peer CA installed in the local registry;
    // PeerStaged acknowledges this cluster's CA installed by the peer.
    let local_staged_fingerprint = peer_candidate_fingerprint.clone();
    let peer_staged_fingerprint = local_candidate_fingerprint.clone();
    let (local_leaf_candidate, peer_leaf_current, peer_leaf_candidate) =
        if std::env::var_os("DATASPOOL_TRUST_HA_SEED_SWITCHABLE_LEAF_IDENTITIES").is_some() {
            let current = if cluster_id == "source" {
                NEW_FINGERPRINT
            } else {
                ASYMMETRIC_OLD_FINGERPRINT
            };
            (OLD_FINGERPRINT, current, OLD_FINGERPRINT)
        } else if std::env::var_os("DATASPOOL_TRUST_HA_SEED_CURRENT_PEER_CA").is_some()
            || std::env::var_os("DATASPOOL_TRUST_HA_SEED_ASYMMETRIC_LEAF_IDENTITIES").is_some()
        {
            if cluster_id == "source" {
                (NEW_FINGERPRINT, NEW_FINGERPRINT, ASYMMETRIC_OLD_FINGERPRINT)
            } else {
                (
                    ASYMMETRIC_OLD_FINGERPRINT,
                    ASYMMETRIC_OLD_FINGERPRINT,
                    NEW_FINGERPRINT,
                )
            }
        } else {
            (NEW_FINGERPRINT, OLD_FINGERPRINT, NEW_FINGERPRINT)
        };
    let registered = node
        .propose(Command::UpsertFederatedCluster {
            cluster: FederatedCluster {
                cluster_id: peer_id.into(),
                endpoint: format!("https://{peer_endpoint}"),
                identity_fingerprint: peer_leaf_current.into(),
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
            request_id: format!("coordinator-process-register-{cluster_id}"),
            actor: "coordinator-process-e2e".into(),
        })
        .await
        .unwrap();
    assert!(registered.success, "{}", registered.message);
    let registered_peer = store.get_federated_cluster(peer_id).await.unwrap();
    assert!(
        registered_peer.is_some(),
        "cluster {cluster_id} did not persist peer registry entry {peer_id}"
    );
    eprintln!("operator recovery E2E seed: local={cluster_id}, registered_peer={peer_id}");

    let overlap_ms = std::env::var("DATASPOOL_TRUST_HA_OVERLAP_MS")
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(60_000);
    let rotation = FederatedTrustRotation {
        rotation_id: rotation_id.into(),
        peer_cluster_id: peer_id.into(),
        current_peer_ca_fingerprint: Some(old_ca_fingerprint.clone()),
        local_ca_bundle_pem: local_candidate_ca_pem,
        local_ca_bundle_fingerprint: local_candidate_fingerprint,
        peer_ca_bundle_pem: peer_candidate_ca_pem.clone(),
        peer_ca_bundle_fingerprint: peer_candidate_fingerprint.clone(),
        local_leaf_fingerprint: local_leaf_candidate.into(),
        peer_leaf_fingerprint: peer_leaf_candidate.into(),
        overlap_ms,
        phase: FederatedTrustRotationPhase::Staging,
        local_staged: false,
        peer_staged: false,
        local_deployment_ready: false,
        peer_deployment_ready: false,
        activation_barrier_committed: false,
        local_activation_expires_at_ms: None,
        peer_activation_expires_at_ms: None,
        local_retired: false,
        peer_retired: false,
        rollback_reason: None,
        rollback_peer_confirmed: false,
        last_error: None,
        revision: 0,
        created_at_ms: now,
        updated_at_ms: now,
    };
    let created = node
        .propose(Command::CreateFederatedTrustRotation {
            rotation: Box::new(rotation),
            at_ms: now,
            request_id: format!("coordinator-process-create-{cluster_id}"),
            actor: "coordinator-process-e2e".into(),
        })
        .await
        .unwrap();
    assert!(created.success, "{}", created.message);

    let leaf_grace_period_ms = std::env::var("DATASPOOL_TRUST_HA_LEAF_GRACE_MS")
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(60_000);
    let staged_leaf = node
        .propose(Command::StageFederatedCertificateRotation {
            cluster_id: peer_id.into(),
            current_fingerprint: peer_leaf_current.into(),
            new_fingerprint: peer_leaf_candidate.into(),
            at_ms: now,
            grace_period_ms: leaf_grace_period_ms,
            request_id: format!("coordinator-process-stage-leaf-{cluster_id}"),
            actor: "coordinator-process-e2e".into(),
        })
        .await
        .unwrap();
    assert!(staged_leaf.success, "{}", staged_leaf.message);
    let staged_ca = node
        .propose(Command::StageFederatedTrustBundle {
            cluster_id: peer_id.into(),
            current_fingerprint: old_ca_fingerprint,
            bundle_pem: peer_candidate_ca_pem,
            bundle_fingerprint: peer_candidate_fingerprint,
            at_ms: now,
            request_id: format!("coordinator-process-stage-ca-{cluster_id}"),
            actor: "coordinator-process-e2e".into(),
        })
        .await
        .unwrap();
    assert!(staged_ca.success, "{}", staged_ca.message);

    let mut events = vec![
        FederatedTrustRotationEvent::LocalStaged {
            fingerprint: local_staged_fingerprint,
        },
        FederatedTrustRotationEvent::PeerStaged {
            fingerprint: peer_staged_fingerprint,
        },
        FederatedTrustRotationEvent::LocalDeploymentReady {
            leaf_fingerprint: local_leaf_candidate.into(),
        },
        FederatedTrustRotationEvent::PeerDeploymentReady {
            leaf_fingerprint: peer_leaf_candidate.into(),
        },
    ];
    if authorize_activation {
        events.push(FederatedTrustRotationEvent::AuthorizeActivation);
    }
    for (index, event) in events.into_iter().enumerate() {
        let current = store
            .get_federated_trust_rotation(rotation_id)
            .await
            .unwrap()
            .unwrap();
        let result = node
            .propose(Command::AdvanceFederatedTrustRotation {
                rotation_id: current.rotation_id,
                expected_revision: current.revision,
                event,
                at_ms: now + index as i64,
                request_id: format!("{rotation_id}-event-{cluster_id}-{index}"),
                actor: "coordinator-process-e2e".into(),
            })
            .await
            .unwrap();
        assert!(result.success, "{}", result.message);
    }
    let final_rotation = store
        .get_federated_trust_rotation(rotation_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        final_rotation.phase,
        if authorize_activation {
            FederatedTrustRotationPhase::Activating
        } else {
            FederatedTrustRotationPhase::ActivationBarrier
        }
    );
    assert_eq!(
        final_rotation.activation_barrier_committed,
        authorize_activation
    );
}

async fn crash_api_after_recovery_handler(
    request: axum::http::Request<axum::body::Body>,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let is_recovery =
        request.method() == axum::http::Method::POST && request.uri().path().ends_with("/recover");
    let response = next.run(request).await;
    if is_recovery
        && response.status().is_success()
        && let Ok(marker) = std::env::var("DATASPOOL_TRUST_HA_UI_CRASH_MARKER")
        && !Path::new(&marker).exists()
    {
        // The handler returned only after bilateral lifecycle commits and the
        // durable operator outcome audit. Kill this real API/Raft process
        // before the response can be written to the browser socket.
        std::fs::write(
            &marker,
            b"successful-handler-returned-after-bilateral-audit-before-http-response",
        )
        .unwrap();
        let pid = std::process::id().to_string();
        let _ = ProcessCommand::new("kill")
            .args(["-KILL", pid.as_str()])
            .status();
    }
    response
}

async fn run_six_member_child() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let cluster = std::env::var("DATASPOOL_TRUST_HA_CLUSTER").unwrap();
    let asymmetric_coordinator =
        std::env::var_os("DATASPOOL_TRUST_HA_SEED_ASYMMETRIC_LEAF_IDENTITIES").is_some();
    let expected_candidate_ca_fingerprint = if asymmetric_coordinator {
        OLD_FINGERPRINT_CA
    } else {
        NEW_CA_FINGERPRINT
    };
    let expected_previous_ca_fingerprint = if asymmetric_coordinator {
        if cluster == "source" {
            NEW_CA_FINGERPRINT
        } else {
            ASYMMETRIC_SOURCE_CA_FINGERPRINT
        }
    } else {
        OLD_FINGERPRINT_CA
    };
    let member: usize = std::env::var("DATASPOOL_TRUST_HA_MEMBER")
        .unwrap()
        .parse()
        .unwrap();
    let root = PathBuf::from(std::env::var("DATASPOOL_TRUST_HA_ROOT").unwrap());
    let addresses = std::env::var("DATASPOOL_TRUST_HA_ADDRESSES")
        .unwrap()
        .split(';')
        .map(str::to_owned)
        .collect::<Vec<_>>();
    assert_eq!(addresses.len(), 3);
    let ready_dir = PathBuf::from(std::env::var("DATASPOOL_TRUST_HA_READY_DIR").unwrap());
    let control = PathBuf::from(std::env::var("DATASPOOL_TRUST_HA_CONTROL").unwrap());
    let markers = PathBuf::from(std::env::var("DATASPOOL_TRUST_HA_MARKERS").unwrap());
    let base_id = if cluster == "source" { 91_000 } else { 92_000 };
    let node_id = base_id + member as u64;
    let peer_id = if std::env::var_os("DATASPOOL_TRUST_HA_COORDINATOR_MODE").is_some() {
        if cluster == "source" {
            "target"
        } else {
            "source"
        }
    } else if cluster == "source" {
        "trust-target-ha"
    } else {
        "trust-source-ha"
    };
    let db = RocksDbStore::open(root.join("app")).expect("open member application RocksDB");
    let store = TaskStore::new(db.clone());
    let node = RaftNode::new(
        node_id,
        root.join("raft"),
        store.clone(),
        raft_config(Duration::from_millis(140), Duration::from_millis(650)),
        RAFT_TOKEN.into(),
    )
    .await
    .expect("open persistent multi-member Raft node");
    let listener = tokio::net::TcpListener::bind(&addresses[member])
        .await
        .expect("bind six-member Raft RPC listener");
    let router = dataspool::raft_router(node.handle(), RAFT_TOKEN.into());
    let _raft_server = tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("serve six-member Raft RPC");
    });
    std::fs::write(
        ready_dir.join(format!("{cluster}-{member}.ready")),
        b"ready",
    )
    .unwrap();
    if !node.is_initialized().await.unwrap() {
        for index in 0..3 {
            let ready = ready_dir.join(format!("{cluster}-{index}.ready"));
            tokio::time::timeout(Duration::from_secs(20), async {
                while !ready.exists() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("all three members must bind before initial bootstrap");
        }
    }
    let members = (0..3)
        .map(|index| {
            (
                base_id + index as u64,
                BasicNode::new(addresses[index].clone()),
            )
        })
        .collect::<BTreeMap<_, _>>();
    if member == 0 {
        node.initialize(members)
            .await
            .expect("initialize three-member Raft membership");
    }
    node.wait_for_leader(Duration::from_secs(25))
        .await
        .expect("elect multi-member Raft leader");
    let serve_grpc =
        member == 0 || std::env::var_os("DATASPOOL_TRUST_HA_GRPC_SERVER_ALL_MEMBERS").is_some();
    if serve_grpc && let Ok(grpc_addr) = std::env::var("DATASPOOL_TRUST_HA_GRPC_ADDR") {
        let cert_dir = PathBuf::from(std::env::var("DATASPOOL_TRUST_HA_CERT_DIR").unwrap());
        let server_cert = cert_dir.join("server.pem");
        let server_key = cert_dir.join("server.key.pem");
        let client_ca = std::env::var("DATASPOOL_TRUST_HA_INBOUND_CLIENT_CA")
            .map(PathBuf::from)
            .unwrap_or_else(|_| cert_dir.join("ca.pem"));
        let mut grpc = GrpcServer::new(
            &grpc_addr,
            std::sync::Arc::new(store.clone()),
            Some(std::sync::Arc::new(node.clone())),
        )
        .await
        .unwrap()
        .with_mtls_files(&server_cert, &server_key, &client_ca)
        .await
        .unwrap();
        let ack_marker = PathBuf::from(std::env::var("DATASPOOL_TRUST_HA_ACK_MARKER").unwrap());
        let drop_after = std::env::var("DATASPOOL_TRUST_HA_ACK_DROP_AFTER")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .or_else(|| (cluster == "target").then_some(1));
        if let Some(drop_after) = drop_after
            && !ack_marker.exists()
        {
            grpc = grpc
                .with_rotation_event_ack_drop_marker(ack_marker)
                .with_rotation_event_ack_gate(PathBuf::from(
                    std::env::var("DATASPOOL_TRUST_HA_ACK_GATE").unwrap(),
                ))
                .with_rotation_event_ack_drop_after(drop_after);
        }
        tokio::spawn(async move {
            grpc.serve()
                .await
                .expect("serve Raft-backed federation gRPC endpoint");
        });
        let api_addr = if cluster == "source" {
            std::env::var("DATASPOOL_TRUST_HA_UI_HTTP_ADDR").ok()
        } else {
            std::env::var("DATASPOOL_TRUST_HA_UI_PEER_HTTP_ADDR").ok()
        };
        if let Some(http_addr) = api_addr {
            let peer_ca = std::env::var("DATASPOOL_TRUST_HA_PEER_SERVER_CA")
                .map(PathBuf::from)
                .unwrap_or_else(|_| cert_dir.join("ca.pem"));
            let coordinator =
                std::sync::Arc::new(dataspool::FederatedTrustRotationCoordinator::new(
                    std::sync::Arc::new(store.clone()),
                    std::sync::Arc::new(node.clone()),
                    cluster.clone(),
                    peer_ca,
                    cert_dir.join("client.pem"),
                    cert_dir.join("client.key.pem"),
                ));
            let token = std::env::var("DATASPOOL_TRUST_HA_UI_TOKEN").unwrap();
            let api = dataspool::DlqApi::new_with_operators(
                std::sync::Arc::new(store.clone()),
                vec![("browser-operator".into(), token)],
            )
            .unwrap()
            .with_raft(std::sync::Arc::new(node.clone()))
            .with_trust_rotation_coordinator(coordinator)
            .router();
            let api = if cluster == "source" {
                api.layer(axum::middleware::from_fn(crash_api_after_recovery_handler))
            } else {
                api
            };
            let listener = tokio::net::TcpListener::bind(&http_addr)
                .await
                .expect("bind browser operator API listener");
            let ready_name = if cluster == "source" {
                "DATASPOOL_TRUST_HA_UI_READY"
            } else {
                "DATASPOOL_TRUST_HA_UI_PEER_READY"
            };
            let ready = PathBuf::from(std::env::var(ready_name).unwrap());
            std::fs::write(&ready, b"ready").unwrap();
            tokio::spawn(async move {
                axum::serve(listener, api)
                    .await
                    .expect("serve browser operator recovery API");
            });
        }
    }
    let process_id = std::process::id();
    std::fs::write(
        ready_dir.join(format!("{cluster}-{member}-{process_id}.ready")),
        b"ready",
    )
    .unwrap();

    let mut last_command = String::new();
    let mut previous_leader = None;
    loop {
        if let Some(leader) = node.current_leader().await {
            let leader_index = leader.saturating_sub(base_id) as usize;
            if previous_leader != Some(leader) {
                previous_leader = Some(leader);
                write_atomic_marker(
                    &markers.join(format!("{cluster}.member-{member}.leader")),
                    &leader_index.to_string(),
                );
            }
            // Followers may briefly observe a stale current_leader value during
            // an election. Only the elected process may publish the shared proxy
            // target, otherwise a lagging follower can overwrite the new leader.
            if node.is_current_leader().await {
                write_atomic_marker(
                    &markers.join(format!("{cluster}.leader")),
                    &member.to_string(),
                );
            }
        }
        if !markers
            .join(format!("{cluster}.auditor-revoked-{member}-{process_id}"))
            .exists()
            && let Some(bytes) = store
                .kv_store()
                .get_cf(
                    dataspool::cf::META,
                    format!("auditor_trust_key:process-auditor-key-{cluster}").as_bytes(),
                )
                .await
                .unwrap()
        {
            let key: dataspool::archive_attestation::AuditorTrustKey =
                serde_json::from_slice(&bytes).unwrap();
            // A follower can observe Pending/Active while the leader is still
            // committing the remaining lifecycle entries. Only mark completion
            // once the terminal Revoked record is applied locally.
            if key.state == dataspool::archive_attestation::AuditorTrustKeyState::Revoked {
                assert!(key.raft_log_index > 0);
                let checkpoint = store.get_audit_archive_checkpoint(&cluster).await.unwrap();
                let historical_report: dataspool::task::AuditArchiveVerification =
                    serde_json::from_slice(
                        &std::fs::read(
                            markers.join(format!("{cluster}.historical-signed-report.json")),
                        )
                        .unwrap(),
                    )
                    .unwrap();
                let expected_events: Vec<dataspool::task::AuditEvent> = serde_json::from_slice(
                    &std::fs::read(markers.join(format!("{cluster}.archive-events.json"))).unwrap(),
                )
                .unwrap();
                let local_events = store.list_all_audit_events().await.unwrap();
                let local_segment = local_events
                    .iter()
                    .filter(|event| event.log_index <= historical_report.through_log_index)
                    .cloned()
                    .collect::<Vec<_>>();
                let local_segment_digest =
                    sha2::Sha256::digest(serde_json::to_vec(&local_segment).unwrap());
                let local_segment_hex = local_segment_digest
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>();
                let local_chain_digest = sha2::Sha256::digest(
                    format!("{}:{local_segment_hex}", "0".repeat(64)).as_bytes(),
                );
                let local_chain_hex = local_chain_digest
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>();
                let local_event_ids = local_segment
                    .iter()
                    .map(|event| {
                        (
                            event.log_index,
                            event.request_id.as_str(),
                            event.action.as_str(),
                        )
                    })
                    .collect::<std::collections::HashSet<_>>();
                let missing_events = expected_events
                    .iter()
                    .filter(|event| {
                        event.log_index <= historical_report.through_log_index
                            && !local_event_ids.contains(&(
                                event.log_index,
                                event.request_id.as_str(),
                                event.action.as_str(),
                            ))
                    })
                    .map(|event| {
                        (
                            event.log_index,
                            event.request_id.clone(),
                            event.action.clone(),
                            event.actor.clone(),
                        )
                    })
                    .collect::<Vec<_>>();
                let checkpoint_request = store
                    .get_control_request(&format!("auditor-checkpoint-{cluster}"))
                    .await
                    .unwrap();
                let applied_log_index = node.last_applied_log_index();
                let local_cluster_is_registered_peer = store
                    .get_federated_cluster(&cluster)
                    .await
                    .unwrap()
                    .is_some();
                assert!(
                    checkpoint.is_some(),
                    "{cluster} member {member} applied auditor revocation at Raft index {} but lost its archive checkpoint; checkpoints={:?}, checkpoint_request={checkpoint_request:?}, local_digest={local_chain_hex}, expected_digest={}, through={}, local_event_count={}, local_last_event_index={:?}, missing_events={missing_events:?}, applied_log_index={applied_log_index:?}, local_cluster_is_registered_peer={local_cluster_is_registered_peer}",
                    key.raft_log_index,
                    store.list_audit_archive_checkpoints().await.unwrap(),
                    historical_report.sha256,
                    historical_report.through_log_index,
                    local_segment.len(),
                    local_segment.last().map(|event| event.log_index)
                );
                std::fs::write(
                    markers.join(format!("{cluster}.auditor-revoked-{member}-{process_id}")),
                    b"revoked-restored",
                )
                .unwrap();
            }
        }
        if !markers
            .join(format!("{cluster}.member-{member}-{process_id}.candidate"))
            .exists()
            && let Some(state) = store.get_federated_cluster(peer_id).await.unwrap()
            && state.pending_trust_bundle_fingerprint.as_deref()
                == Some(expected_candidate_ca_fingerprint)
        {
            std::fs::write(
                markers.join(format!("{cluster}.member-{member}-{process_id}.candidate")),
                b"candidate-recovered",
            )
            .unwrap();
        }
        let command = std::fs::read_to_string(&control).unwrap_or_default();
        if command != last_command && command == "capture-pre-auditor-snapshot" {
            let snapshot = store.export_snapshot().await.unwrap();
            let bytes = serde_json::to_vec(&snapshot).unwrap();
            std::fs::write(
                markers.join(format!("{cluster}.pre-auditor-snapshot-{member}.json")),
                bytes,
            )
            .unwrap();
            std::fs::write(
                markers.join(format!("{cluster}.pre-auditor-snapshot-{member}.ready")),
                b"captured",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command && command == "inject-stale-auditor-snapshot" {
            let snapshot_bytes = std::fs::read(
                markers.join(format!("{cluster}.pre-auditor-snapshot-{member}.json")),
            )
            .unwrap();
            let snapshot: dataspool::task::TaskStoreSnapshot =
                serde_json::from_slice(&snapshot_bytes).unwrap();
            let anchor_path = markers.join(format!("{cluster}.auditor-recovery-anchor.json"));
            let expected_sha = std::fs::read_to_string(
                markers.join(format!("{cluster}.auditor-recovery-anchor.sha256")),
            )
            .unwrap();
            let error = store
                .replace_snapshot_with_external_anchor(snapshot, &anchor_path, expected_sha.trim())
                .await
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("snapshot Raft applied index differs")
                    || error
                        .to_string()
                        .contains("snapshot Auditor Trust Store Raft index differs")
                    || error
                        .to_string()
                        .contains("snapshot rollback would move audit archive watermark backwards")
                    || error.to_string().contains(
                        "snapshot is missing or changed a committed audit retention policy"
                    ),
                "stale snapshot was not rejected by the independent trust recovery anchor: {error}"
            );
            std::fs::write(
                markers.join(format!(
                    "{cluster}.stale-snapshot-rejected-{member}-{process_id}"
                )),
                b"rollback-blocked",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command
            && command == "replay-historical-attestation"
            && node.is_current_leader().await
        {
            let bytes =
                std::fs::read(markers.join(format!("{cluster}.historical-signed-report.json")))
                    .unwrap();
            let report: dataspool::task::AuditArchiveVerification =
                serde_json::from_slice(&bytes).unwrap();
            let replay = node
                .propose(Command::RecordAuditArchiveVerification {
                    report: Box::new(report),
                    request_id: format!("historical-signature-replay-{cluster}"),
                    actor: "system:audit-archive-verifier".into(),
                })
                .await
                .unwrap();
            assert!(
                replay.success,
                "replayed proof should be durably recorded as failed: {}",
                replay.message
            );
            let current = store
                .get_audit_archive_verification(&cluster, peer_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(current.status, "failed");
            assert!(
                current
                    .error
                    .as_deref()
                    .unwrap_or_default()
                    .contains("revoked")
            );
            let available_checkpoints = store.list_audit_archive_checkpoints().await.unwrap();
            let checkpoint = store
                .get_audit_archive_checkpoint(&cluster)
                .await
                .unwrap()
                .unwrap_or_else(|| panic!(
                    "{cluster} leader member {member} lost its archive checkpoint after historical-attestation replay; checkpoints={available_checkpoints:?}"
                ));
            let ack = node
                .propose(Command::AcknowledgePeerAuditArchive {
                    source_cluster_id: cluster.clone(),
                    peer_cluster_id: peer_id.into(),
                    through_log_index: checkpoint.through_log_index,
                    sha256: checkpoint.sha256,
                    manifest_id: checkpoint.manifest_id,
                    peer_raft_log_index: 1,
                    at_ms: chrono::Utc::now().timestamp_millis(),
                    request_id: format!("revoked-auditor-peer-ack-{cluster}"),
                    actor: format!("federation-peer:{peer_id}"),
                })
                .await
                .unwrap();
            assert!(
                !ack.success,
                "revoked historical proof must not authorize a peer ACK"
            );
            assert!(
                ack.message
                    .contains("attestation is missing, invalid or revoked"),
                "{}",
                ack.message
            );
            let prune = node
                .propose(Command::PruneAuditEvents {
                    source_cluster_id: cluster.clone(),
                    peer_cluster_id: peer_id.into(),
                    through_log_index: checkpoint.through_log_index,
                    at_ms: chrono::Utc::now().timestamp_millis(),
                    request_id: format!("revoked-auditor-prune-{cluster}"),
                    actor: "process-security-admin".into(),
                })
                .await
                .unwrap();
            assert!(
                !prune.success,
                "revoked archive attestation must prevent audit pruning"
            );
            assert!(
                prune.message.contains("fresh matching WORM verification"),
                "unexpected prune rejection: {}",
                prune.message
            );
            let retention_enable = node
                .propose(Command::EnableBilateralAuditRetention {
                    local_cluster_id: cluster.clone(),
                    peer_cluster_id: format!("{peer_id}-retention-probe"),
                    at_ms: chrono::Utc::now().timestamp_millis(),
                    request_id: format!("revoked-auditor-retention-enable-{cluster}"),
                    actor: "process-security-approver".into(),
                })
                .await
                .unwrap();
            assert!(
                !retention_enable.success,
                "revoked archive attestation must prevent enabling a new retention policy"
            );
            assert!(
                retention_enable
                    .message
                    .contains("fresh successful external WORM verification"),
                "unexpected retention rejection: {}",
                retention_enable.message
            );
            let ca_lifecycle = node
                .propose(Command::StageFederatedTrustBundle {
                    cluster_id: peer_id.into(),
                    current_fingerprint: NEW_CA_FINGERPRINT.into(),
                    bundle_pem: String::from_utf8(ROTATION_CA.to_vec()).unwrap(),
                    bundle_fingerprint: OLD_FINGERPRINT_CA.into(),
                    at_ms: chrono::Utc::now().timestamp_millis(),
                    request_id: format!("revoked-auditor-ca-stage-{cluster}"),
                    actor: "process-security-admin".into(),
                })
                .await
                .unwrap();
            assert!(
                !ca_lifecycle.success,
                "revoked archive attestation must prevent CA lifecycle changes"
            );
            assert!(
                ca_lifecycle
                    .message
                    .contains("bilateral audit archive proof is missing or inconsistent"),
                "unexpected CA lifecycle rejection: {}",
                ca_lifecycle.message
            );
            std::fs::write(
                markers.join(format!("{cluster}.historical-signature-replay-rejected")),
                b"ack-prune-ca-lifecycle-rejected-after-revocation",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command
            && let Some(expected) = command.strip_prefix("verify-partial-recovery:")
        {
            let expected_expiry: i64 = expected.parse().unwrap();
            tokio::time::timeout(Duration::from_secs(25), async {
                loop {
                    let peer = store.get_federated_cluster(peer_id).await.unwrap();
                    let rotation = store.get_federated_trust_rotation("coordinator-process-rotation").await.unwrap();
                    let recovered = match (cluster.as_str(), peer, rotation) {
                        ("source", Some(peer), Some(rotation)) => {
                            rotation.phase == FederatedTrustRotationPhase::Activating
                                && rotation.local_activation_expires_at_ms == Some(expected_expiry)
                                && rotation.peer_activation_expires_at_ms.is_none()
                                && peer.trust_bundle_fingerprint.as_deref() == Some(expected_candidate_ca_fingerprint)
                                && peer.previous_trust_bundle_fingerprint.as_deref() == Some(expected_previous_ca_fingerprint)
                                && peer.pending_trust_bundle_pem.is_none()
                                && peer.previous_trust_bundle_expires_at_ms == Some(expected_expiry)
                        }
                        ("target", Some(peer), Some(rotation)) => {
                            rotation.phase == FederatedTrustRotationPhase::Overlap
                                && rotation.local_activation_expires_at_ms == Some(expected_expiry)
                                && rotation.peer_activation_expires_at_ms == Some(expected_expiry)
                                && peer.trust_bundle_fingerprint.as_deref() == Some(expected_candidate_ca_fingerprint)
                                && peer.previous_trust_bundle_fingerprint.as_deref() == Some(expected_previous_ca_fingerprint)
                                && peer.pending_trust_bundle_pem.is_none()
                                && peer.previous_trust_bundle_expires_at_ms == Some(expected_expiry)
                        }
                        _ => false,
                    };
                    if recovered {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
            })
            .await
            .expect("each restarted Raft member must recover its own durable partial-activation state before coordinator replay");
            std::fs::write(
                markers.join(format!("{cluster}.partial-recovered-{member}")),
                b"partial-state-recovered",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command == "verify-one-sided-barrier" && command != last_command {
            let peer = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
            let rotation = store
                .get_federated_trust_rotation("coordinator-process-rotation")
                .await
                .unwrap()
                .unwrap();
            if cluster == "source" {
                assert_eq!(rotation.phase, FederatedTrustRotationPhase::Activating);
                assert!(rotation.activation_barrier_committed);
            } else {
                assert_eq!(
                    rotation.phase,
                    FederatedTrustRotationPhase::ActivationBarrier
                );
                assert!(!rotation.activation_barrier_committed);
            }
            assert!(rotation.local_activation_expires_at_ms.is_none());
            assert!(rotation.peer_activation_expires_at_ms.is_none());
            assert_eq!(
                peer.trust_bundle_fingerprint.as_deref(),
                Some(expected_previous_ca_fingerprint)
            );
            assert_eq!(
                peer.pending_trust_bundle_fingerprint.as_deref(),
                Some(expected_candidate_ca_fingerprint)
            );
            assert!(peer.previous_trust_bundle_fingerprint.is_none());
            assert!(peer.previous_trust_bundle_expires_at_ms.is_none());
            std::fs::write(
                markers.join(format!("{cluster}.one-sided-barrier-verified-{member}")),
                b"one-sided-barrier-did-not-activate-ca",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command
            && let Some(expected) = command.strip_prefix("verify-coordinator:")
        {
            let expected_expiry: i64 = expected.parse().unwrap();
            tokio::time::timeout(Duration::from_secs(25), async {
                loop {
                    let peer = store.get_federated_cluster(peer_id).await.unwrap();
                    let rotation = store.get_federated_trust_rotation("coordinator-process-rotation").await.unwrap();
                    if let (Some(peer), Some(rotation)) = (peer, rotation)
                        && peer.trust_bundle_fingerprint.as_deref() == Some(expected_candidate_ca_fingerprint)
                        && peer.previous_trust_bundle_expires_at_ms == Some(expected_expiry)
                        && peer.pending_trust_bundle_pem.is_none()
                        && rotation.phase == FederatedTrustRotationPhase::Overlap
                        && rotation.local_activation_expires_at_ms == Some(expected_expiry)
                        && rotation.peer_activation_expires_at_ms == Some(expected_expiry)
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
            })
            .await
            .expect("both Raft state machine and coordinator record must converge to the same Overlap expiry");
            std::fs::write(
                markers.join(format!("{cluster}.coordinator-verified-{member}")),
                b"verified",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command
            && let Some(expected) = command.strip_prefix("verify:")
        {
            let expected_expiry: i64 = expected.parse().unwrap();
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    if let Some(state) = store.get_federated_cluster(peer_id).await.unwrap()
                        && state.trust_bundle_fingerprint.as_deref()
                            == Some(expected_candidate_ca_fingerprint)
                        && state.previous_trust_bundle_expires_at_ms == Some(expected_expiry)
                        && state.pending_trust_bundle_pem.is_none()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
            })
            .await
            .expect("local state machine must converge after leader restart");
            std::fs::write(
                markers.join(format!("{cluster}.verified-{member}")),
                b"verified",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command
            && let Some(leader_index) = command.strip_prefix("uncommitted-probe:")
        {
            let leader_index: usize = leader_index.parse().unwrap();
            assert!(leader_index < 3, "invalid isolated leader index");
            let leader_id = base_id + leader_index as u64;
            if node_id == leader_id {
                for peer_index in 0..3 {
                    let peer_id = base_id + peer_index as u64;
                    if peer_id != node_id {
                        node.set_peer_blocked(peer_id, true).await;
                    }
                }
                let now = chrono::Utc::now().timestamp_millis();
                let probe_id = format!("uncommitted-probe-{cluster}");
                let probe = Command::UpsertFederatedCluster {
                    cluster: FederatedCluster {
                        cluster_id: probe_id,
                        endpoint: "https://127.0.0.1:1".into(),
                        identity_fingerprint: OLD_FINGERPRINT.into(),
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
                    request_id: format!("uncommitted-probe-request-{cluster}"),
                    actor: "raft-uncommitted-recovery-e2e".into(),
                };
                let before = node.handle().metrics().borrow().last_log_index.unwrap_or(0);
                let _ =
                    tokio::time::timeout(Duration::from_secs(3), node.handle().client_write(probe))
                        .await;
                tokio::time::timeout(Duration::from_secs(8), async {
                    loop {
                        let metrics = node.handle().metrics();
                        let metrics = metrics.borrow();
                        let last_log = metrics.last_log_index.unwrap_or(0);
                        let last_applied = metrics.last_applied.map(|log| log.index).unwrap_or(0);
                        if last_log > before && last_applied <= before {
                            break;
                        }
                        drop(metrics);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect(
                    "isolated leader must persist an uncommitted log entry without applying it",
                );
                std::fs::write(
                    markers.join(format!("{cluster}.uncommitted-appended-{member}")),
                    b"appended-not-committed",
                )
                .unwrap();
            } else {
                node.set_peer_blocked(leader_id, true).await;
                std::fs::write(
                    markers.join(format!("{cluster}.isolated-follower-{member}")),
                    b"follower-isolated-from-old-leader",
                )
                .unwrap();
            }
            last_command = command.clone();
        }
        if command != last_command
            && let Some(expected) = command.strip_prefix("verify-no-uncommitted:")
        {
            let (expiry_value, generation) =
                expected.split_once(':').unwrap_or((expected, "default"));
            let expected_expiry: i64 = expiry_value.parse().unwrap();
            tokio::time::timeout(Duration::from_secs(25), async {
                loop {
                    let probe = store
                        .get_federated_cluster(&format!("uncommitted-probe-{cluster}"))
                        .await
                        .unwrap();
                    assert!(probe.is_none(), "uncommitted Raft command must never be applied");
                    let peer = store.get_federated_cluster(peer_id).await.unwrap();
                    let rotation = store
                        .get_federated_trust_rotation("coordinator-process-rotation")
                        .await
                        .unwrap();
                    let metrics = node.handle().metrics();
                    let metrics = metrics.borrow();
                    let log_is_fully_applied = metrics.last_log_index
                        == metrics.last_applied.map(|log| log.index);
                    drop(metrics);
                    if let (Some(peer), Some(rotation)) = (peer, rotation)
                        && peer.trust_bundle_fingerprint.as_deref() == Some(expected_candidate_ca_fingerprint)
                        && peer.previous_trust_bundle_fingerprint.as_deref() == Some(expected_previous_ca_fingerprint)
                        && peer.previous_trust_bundle_expires_at_ms == Some(expected_expiry)
                        && peer.pending_trust_bundle_pem.is_none()
                        && rotation.phase == FederatedTrustRotationPhase::Overlap
                        && rotation.local_activation_expires_at_ms == Some(expected_expiry)
                        && rotation.peer_activation_expires_at_ms == Some(expected_expiry)
                        && log_is_fully_applied
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
            })
            .await
            .expect("restarted members must discard uncommitted probe and preserve committed rotation state");
            std::fs::write(
                markers.join(format!("{cluster}.no-uncommitted-{generation}-{member}")),
                b"uncommitted-entry-not-applied",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command == "recover-retirement"
            && command != last_command
            && node.is_current_leader().await
        {
            let peer_ca =
                PathBuf::from(std::env::var("DATASPOOL_TRUST_HA_PEER_SERVER_CA").unwrap());
            let cert_dir = PathBuf::from(std::env::var("DATASPOOL_TRUST_HA_CERT_DIR").unwrap());
            let coordinator = dataspool::FederatedTrustRotationCoordinator::new(
                std::sync::Arc::new(store.clone()),
                std::sync::Arc::new(node.clone()),
                cluster.clone(),
                peer_ca,
                cert_dir.join("client.pem"),
                cert_dir.join("client.key.pem"),
            );
            let mut last_peer_state = String::from("no bilateral diagnostics received");
            let _diagnostics = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    match coordinator.inspect_bilateral("coordinator-process-rotation").await {
                        Ok(diagnostics)
                            if diagnostics.recommended_action
                                == dataspool::FederatedTrustRotationRecoveryAction::RetireBoth =>
                        {
                            break diagnostics;
                        }
                        Ok(diagnostics) => {
                            last_peer_state = format!("{:?}", diagnostics.recommended_action);
                        }
                        Err(error) => last_peer_state = error.to_string(),
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!(
                "bilateral quorum did not recover after leader replacement; last peer state: {last_peer_state}"
            ));
            std::fs::write(
                markers.join(format!("{cluster}.retirement-recovery-started")),
                b"bilateral-retirement-recovery-entered",
            )
            .unwrap();
            let recovery_gate = markers.join("source.retirement-recovery-proceed");
            tokio::time::timeout(Duration::from_secs(35), async {
                while !recovery_gate.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("operator test harness must release the Source recovery gate");
            let mut last_recovery_state =
                String::from("recovery request has not been replayed yet");
            let rotation = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    let current = match coordinator
                        .inspect_bilateral("coordinator-process-rotation")
                        .await
                    {
                        Ok(current) => current,
                        Err(error) => {
                            last_recovery_state = error.to_string();
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    };
                    if current.recommended_action
                        != dataspool::FederatedTrustRotationRecoveryAction::RetireBoth
                    {
                        last_recovery_state = format!("{:?}", current.recommended_action);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                    match coordinator
                        .recover_rotation(
                            "coordinator-process-rotation",
                            &current.recommended_action,
                            "coordinator-process-retirement-recovery",
                            "retirement-recovery-e2e",
                        )
                        .await
                    {
                        Ok(rotation) => break rotation,
                        Err(error) if error.to_string().contains("recovery precondition changed") => {
                            // A peer leader can change between the quorum probe and the
                            // Raft commit. Replay the same request ID after both quorums recover.
                            last_recovery_state = error.to_string();
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        Err(error) => panic!("bilateral retirement recovery failed: {error}"),
                    }
                }
            })
            .await
            .unwrap_or_else(|_| panic!(
                "idempotent recovery replay did not converge after leader changes: {last_recovery_state}"
            ));
            assert_eq!(rotation.phase, FederatedTrustRotationPhase::Completed);
            assert!(rotation.local_retired && rotation.peer_retired);
            let committed_expiry = rotation.local_activation_expires_at_ms;
            let committed_revision = rotation.revision;
            let terminal_diagnostics = coordinator
                .inspect_bilateral("coordinator-process-rotation")
                .await
                .unwrap();
            assert_eq!(
                terminal_diagnostics.recommended_action,
                dataspool::FederatedTrustRotationRecoveryAction::NoAction
            );
            assert_eq!(
                terminal_diagnostics.local.phase,
                FederatedTrustRotationPhase::Completed
            );
            assert_eq!(
                terminal_diagnostics.peer.as_ref().map(|peer| peer.phase),
                Some(FederatedTrustRotationPhase::Completed)
            );
            let repeated_recovery = coordinator
                .recover_rotation(
                    "coordinator-process-rotation",
                    &terminal_diagnostics.recommended_action,
                    "duplicate-recovery-request",
                    "retirement-recovery-e2e",
                )
                .await
                .unwrap();
            assert_eq!(
                repeated_recovery.phase,
                FederatedTrustRotationPhase::Completed
            );
            assert_eq!(repeated_recovery.revision, committed_revision);
            assert_eq!(
                repeated_recovery.local_activation_expires_at_ms,
                committed_expiry
            );
            assert_eq!(
                repeated_recovery.peer_activation_expires_at_ms,
                committed_expiry
            );
            let resource_id = "federated_trust_rotation:coordinator-process-rotation";
            let recovery_request_id = "retirement-recovery-e2e-request";
            coordinator
                .record_bilateral_operation_outcome(
                    "coordinator-process-rotation",
                    recovery_request_id,
                    "retirement-recovery-e2e",
                    "recover",
                    "committed",
                    "expected_action=RetireBoth",
                )
                .await
                .unwrap();
            let audit_events = store
                .list_all_audit_events_for_resource(resource_id)
                .await
                .unwrap();
            let recovery_events = audit_events
                .iter()
                .filter(|event| {
                    event.request_id == recovery_request_id
                        && event.action == "federation.trust_rotation.recover"
                        && event.outcome == "committed"
                })
                .collect::<Vec<_>>();
            assert_eq!(recovery_events.len(), 1);
            assert_eq!(recovery_events[0].actor, "retirement-recovery-e2e");
            assert!(recovery_events[0].log_index > 0);
            let audit_count = audit_events.len();
            coordinator
                .record_bilateral_operation_outcome(
                    "coordinator-process-rotation",
                    recovery_request_id,
                    "retirement-recovery-e2e",
                    "recover",
                    "committed",
                    "expected_action=RetireBoth",
                )
                .await
                .unwrap();
            assert_eq!(
                store
                    .list_all_audit_events_for_resource(resource_id)
                    .await
                    .unwrap()
                    .len(),
                audit_count,
                "replaying the same recovery outcome must not duplicate its audit event"
            );
            let repeated = coordinator
                .retire_both(
                    "coordinator-process-rotation",
                    "duplicate-retirement-request",
                    "retirement-recovery-e2e",
                )
                .await
                .unwrap();
            assert_eq!(repeated.phase, FederatedTrustRotationPhase::Completed);
            assert_eq!(repeated.local_activation_expires_at_ms, committed_expiry);
            assert_eq!(repeated.peer_activation_expires_at_ms, committed_expiry);
            assert_eq!(repeated.revision, committed_revision);
            assert_eq!(
                store
                    .list_all_audit_events_for_resource(resource_id)
                    .await
                    .unwrap()
                    .len(),
                audit_count,
                "duplicate retirement must not append another audit outcome"
            );
            std::fs::write(
                markers.join(format!("{cluster}.retirement-recovered")),
                b"retiring-recovered-to-completed-idempotently",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command
            && let Some(timestamp) = command.strip_prefix("retire-local:")
            && node.is_current_leader().await
        {
            let at_ms: i64 = timestamp.parse().unwrap();
            let retired = node
                .propose(Command::RetireFederatedTrustBundle {
                    cluster_id: peer_id.into(),
                    at_ms,
                    request_id: format!("coordinator-process-retire-local-{cluster}"),
                    actor: "post-activate-retirement-crash-e2e".into(),
                })
                .await
                .unwrap();
            assert!(retired.success, "{}", retired.message);
            let rotation = store
                .get_federated_trust_rotation("coordinator-process-rotation")
                .await
                .unwrap()
                .unwrap();
            let advanced = node
                .propose(Command::AdvanceFederatedTrustRotation {
                    rotation_id: rotation.rotation_id,
                    expected_revision: rotation.revision,
                    event: FederatedTrustRotationEvent::LocalRetired,
                    at_ms,
                    request_id: format!("coordinator-process-event-local-retired-{cluster}"),
                    actor: "post-activate-retirement-crash-e2e".into(),
                })
                .await
                .unwrap();
            assert!(advanced.success, "{}", advanced.message);
            std::fs::write(
                markers.join(format!("{cluster}.local-retirement-committed")),
                member.to_string(),
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command
            && let Some(timestamp) = command.strip_prefix("switch-leaf:")
            && node.is_current_leader().await
        {
            let at_ms: i64 = timestamp.parse().unwrap();
            let rotation = store
                .get_federated_trust_rotation("coordinator-process-rotation")
                .await
                .unwrap()
                .unwrap();
            let switched = node
                .propose(Command::CompleteFederatedCertificateRotation {
                    cluster_id: peer_id.into(),
                    new_fingerprint: rotation.peer_leaf_fingerprint.clone(),
                    at_ms,
                    request_id: format!("coordinator-process-leaf-switch-{cluster}"),
                    actor: "post-activate-leaf-switch-e2e".into(),
                })
                .await
                .unwrap();
            assert!(switched.success, "{}", switched.message);
            std::fs::write(
                markers.join(format!("{cluster}.leaf-switched")),
                rotation.peer_leaf_fingerprint.as_bytes(),
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command
            && let Some(expected) = command.strip_prefix("verify-leaf-switch:")
        {
            let expected_expiry: i64 = expected.parse().unwrap();
            let peer = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
            assert_eq!(peer.identity_fingerprint, OLD_FINGERPRINT);
            let expected_previous_identity = if cluster == "source" {
                NEW_FINGERPRINT
            } else {
                ASYMMETRIC_OLD_FINGERPRINT
            };
            assert_eq!(
                peer.previous_identity_fingerprint.as_deref(),
                Some(expected_previous_identity)
            );
            assert_eq!(peer.previous_identity_expires_at_ms, Some(expected_expiry));
            assert!(peer.pending_identity_fingerprint.is_none());
            std::fs::write(
                markers.join(format!("{cluster}.leaf-switch-verified-{member}")),
                b"new-leaf-identity-committed",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command
            && let Some(expected) = command.strip_prefix("verify-retiring:")
        {
            let expected_expiry: i64 = expected.parse().unwrap();
            let peer = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
            let rotation = store
                .get_federated_trust_rotation("coordinator-process-rotation")
                .await
                .unwrap()
                .unwrap();
            if cluster == "source" {
                assert_eq!(rotation.phase, FederatedTrustRotationPhase::Retiring);
                assert!(rotation.local_retired);
                assert!(!rotation.peer_retired);
                assert!(peer.previous_trust_bundle_fingerprint.is_none());
                assert!(peer.previous_trust_bundle_pem.is_none());
            } else {
                assert_eq!(rotation.phase, FederatedTrustRotationPhase::Overlap);
                assert!(!rotation.local_retired && !rotation.peer_retired);
                assert!(peer.previous_trust_bundle_fingerprint.is_some());
            }
            assert_eq!(
                rotation.local_activation_expires_at_ms,
                Some(expected_expiry)
            );
            assert_eq!(
                rotation.peer_activation_expires_at_ms,
                Some(expected_expiry)
            );
            std::fs::write(
                markers.join(format!("{cluster}.retiring-verified-{member}")),
                b"retiring-boundary-verified",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command
            && let Some(expected) = command
                .strip_prefix("verify-retired:")
                .or_else(|| command.strip_prefix("verify-retired-after-snapshot:"))
        {
            let expected_expiry: i64 = expected.parse().unwrap();
            let peer = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
            let rotation = store
                .get_federated_trust_rotation("coordinator-process-rotation")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                peer.trust_bundle_fingerprint.as_deref(),
                Some(OLD_FINGERPRINT_CA)
            );
            assert!(peer.previous_trust_bundle_pem.is_none());
            assert!(peer.previous_trust_bundle_fingerprint.is_none());
            assert!(peer.previous_trust_bundle_expires_at_ms.is_none());
            assert!(peer.pending_trust_bundle_pem.is_none());
            assert_eq!(peer.identity_fingerprint, OLD_FINGERPRINT);
            assert!(peer.previous_identity_fingerprint.is_some());
            assert!(
                peer.previous_identity_expires_at_ms
                    .is_some_and(|value| value <= expected_expiry)
            );
            assert_eq!(rotation.phase, FederatedTrustRotationPhase::Completed);
            assert_eq!(
                rotation.local_activation_expires_at_ms,
                Some(expected_expiry)
            );
            assert_eq!(
                rotation.peer_activation_expires_at_ms,
                Some(expected_expiry)
            );
            assert!(rotation.local_retired && rotation.peer_retired);
            std::fs::write(
                markers.join(format!("{cluster}.retired-verified-{member}")),
                command.as_bytes(),
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command && command == "partition-all" {
            for peer_index in 0..3 {
                if peer_index != member {
                    node.set_peer_blocked(base_id + peer_index as u64, true)
                        .await;
                }
            }
            std::fs::write(
                markers.join(format!("{cluster}.partitioned-{member}")),
                b"all-local-raft-peers-isolated",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command
            && command == "probe-peer-quorum"
            && cluster == "source"
            && node.is_current_leader().await
        {
            let peer_ca =
                PathBuf::from(std::env::var("DATASPOOL_TRUST_HA_PEER_SERVER_CA").unwrap());
            let cert_dir = PathBuf::from(std::env::var("DATASPOOL_TRUST_HA_CERT_DIR").unwrap());
            let coordinator = dataspool::FederatedTrustRotationCoordinator::new(
                std::sync::Arc::new(store.clone()),
                std::sync::Arc::new(node.clone()),
                cluster.clone(),
                peer_ca,
                cert_dir.join("client.pem"),
                cert_dir.join("client.key.pem"),
            );
            let diagnostics = coordinator
                .inspect_bilateral("coordinator-process-rotation")
                .await
                .unwrap();
            assert_eq!(
                diagnostics.local_quorum,
                dataspool::federation::trust_rotation::FederatedTrustRotationReachability::Available
            );
            assert_eq!(
                diagnostics.peer_reachability,
                dataspool::federation::trust_rotation::FederatedTrustRotationReachability::Available,
                "peer diagnostic transport failure: {:?}",
                diagnostics.peer_error
            );
            assert_eq!(
                diagnostics.peer_quorum,
                dataspool::federation::trust_rotation::FederatedTrustRotationReachability::Unavailable
            );
            assert!(diagnostics.peer.is_none());
            assert_eq!(
                diagnostics.recommended_action,
                dataspool::FederatedTrustRotationRecoveryAction::WaitForPeerQuorum
            );
            assert!(!diagnostics.automated_recovery_safe);
            std::fs::write(
                markers.join("source.peer-quorum-unavailable-diagnosed"),
                b"peer-grpc-reachable-peer-raft-quorum-unavailable",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command && command == "heal-all" {
            for peer_index in 0..3 {
                if peer_index != member {
                    node.set_peer_blocked(base_id + peer_index as u64, false)
                        .await;
                }
            }
            std::fs::write(
                markers.join(format!("{cluster}.partition-healed-{member}")),
                b"local-raft-connectivity-restored",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command && command == "snapshot-retired" {
            let peer = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
            let rotation = store
                .get_federated_trust_rotation("coordinator-process-rotation")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(rotation.phase, FederatedTrustRotationPhase::Completed);
            assert!(rotation.local_retired && rotation.peer_retired);
            assert_eq!(
                peer.trust_bundle_fingerprint.as_deref(),
                Some(expected_candidate_ca_fingerprint)
            );
            assert!(peer.pending_trust_bundle_pem.is_none());
            assert!(peer.pending_trust_bundle_fingerprint.is_none());
            assert!(peer.previous_trust_bundle_pem.is_none());
            assert!(peer.previous_trust_bundle_fingerprint.is_none());
            assert!(peer.previous_trust_bundle_expires_at_ms.is_none());
            if node.is_current_leader().await {
                node.trigger_snapshot_and_purge().await.unwrap();
                std::fs::write(
                    markers.join(format!("{cluster}.snapshot-retired-leader")),
                    member.to_string(),
                )
                .unwrap();
            }
            std::fs::write(
                markers.join(format!("{cluster}.snapshot-retired-{member}")),
                b"completed-state-verified-after-snapshot-request",
            )
            .unwrap();
            last_command = command.clone();
        }
        if command != last_command && node.is_current_leader().await {
            if command.strip_prefix("seed:").is_some() {
                let peer_endpoint = std::env::var("DATASPOOL_TRUST_HA_PEER_GRPC_ADDR").unwrap();
                seed_coordinator_rotation(
                    &node,
                    &store,
                    &cluster,
                    peer_id,
                    &peer_endpoint,
                    "coordinator-process-rotation",
                    true,
                )
                .await;
                std::fs::write(
                    markers.join(format!("{cluster}.coordinator-seeded")),
                    format!("peer_id={peer_id}").as_bytes(),
                )
                .unwrap();
                last_command = command;
            } else if command == "seed-one-sided-barrier" {
                let peer_endpoint = std::env::var("DATASPOOL_TRUST_HA_PEER_GRPC_ADDR").unwrap();
                seed_coordinator_rotation(
                    &node,
                    &store,
                    &cluster,
                    peer_id,
                    &peer_endpoint,
                    "coordinator-process-rotation",
                    cluster == "source",
                )
                .await;
                std::fs::write(
                    markers.join(format!("{cluster}.one-sided-barrier-seeded")),
                    b"seeded",
                )
                .unwrap();
                last_command = command;
            } else if command == "seed-rollback" {
                let peer_endpoint = std::env::var("DATASPOOL_TRUST_HA_PEER_GRPC_ADDR").unwrap();
                seed_coordinator_rotation(
                    &node,
                    &store,
                    &cluster,
                    peer_id,
                    &peer_endpoint,
                    "rollback-process-rotation",
                    false,
                )
                .await;
                std::fs::write(
                    markers.join(format!("{cluster}.rollback-seeded")),
                    b"seeded-before-activation-barrier",
                )
                .unwrap();
                last_command = command;
            } else if command == "auditor-lifecycle"
                && !markers
                    .join(format!("{cluster}.auditor-lifecycle-committed"))
                    .exists()
            {
                use base64::Engine as _;
                let key_id = format!("process-auditor-key-{cluster}");
                use ring::signature::{Ed25519KeyPair, KeyPair};
                let signing_seed = [cluster.as_bytes()[0]; 32];
                let signing_key = Ed25519KeyPair::from_seed_unchecked(&signing_seed).unwrap();
                let public_key_base64 = base64::engine::general_purpose::STANDARD
                    .encode(signing_key.public_key().as_ref());
                for command in [
                    Command::SetAuditorTrustPolicy {
                        activation_cooldown_ms: 5_000,
                        require_distinct_approver: true,
                        attestation_required: Some(true),
                        at_ms: 0,
                        request_id: format!("auditor-policy-{cluster}"),
                        actor: "process-security-admin".into(),
                    },
                    Command::RegisterAuditorTrustKey {
                        key_id: key_id.clone(),
                        public_key_base64,
                        at_ms: 1,
                        request_id: format!("register-{key_id}"),
                        actor: "process-security-admin".into(),
                    },
                    Command::ActivateAuditorTrustKey {
                        key_id: key_id.clone(),
                        at_ms: 300_002,
                        request_id: format!("activate-{key_id}"),
                        actor: "process-security-approver".into(),
                    },
                ] {
                    if matches!(&command, Command::ActivateAuditorTrustKey { .. }) {
                        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    }
                    let result = node
                        .propose(command)
                        .await
                        .expect("commit auditor trust lifecycle through Raft");
                    assert!(result.success, "{}", result.message);
                }
                // A second registered peer pair is prepared with its own valid
                // signed proof and ACK. Its retention policy is intentionally
                // left disabled until after key revocation, when enablement must
                // fail on the now-invalidated proof.
                let retention_probe_peer_id = format!("{peer_id}-retention-probe");
                let mut retention_probe_peer =
                    store.get_federated_cluster(peer_id).await.unwrap().unwrap();
                retention_probe_peer.cluster_id = retention_probe_peer_id.clone();
                retention_probe_peer.endpoint = "https://127.0.0.1:2".into();
                retention_probe_peer.identity_fingerprint = format!("{:064x}", 2);
                let registered_probe_peer = node
                    .propose(Command::UpsertFederatedCluster {
                        cluster: retention_probe_peer,
                        request_id: format!("register-{retention_probe_peer_id}"),
                        actor: "process-security-admin".into(),
                    })
                    .await
                    .unwrap();
                assert!(
                    registered_probe_peer.success,
                    "{}",
                    registered_probe_peer.message
                );

                let manifest_id =
                    format!("https://archive.example/{cluster}/manifest.json?versionId=auditor-v1");
                let events = store.list_all_audit_events().await.unwrap();
                std::fs::write(
                    markers.join(format!("{cluster}.archive-events.json")),
                    serde_json::to_vec(&events).unwrap(),
                )
                .unwrap();
                let segment_digest = sha2::Sha256::digest(serde_json::to_vec(&events).unwrap());
                let segment_hex = segment_digest
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>();
                let chain_digest =
                    sha2::Sha256::digest(format!("{}:{segment_hex}", "0".repeat(64)).as_bytes());
                let archive_sha = chain_digest
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>();
                let checkpoint = node
                    .propose(Command::RecordAuditArchiveCheckpoint {
                        source_cluster_id: cluster.clone(),
                        through_log_index: events.last().map_or(0, |event| event.log_index),
                        sha256: archive_sha.clone(),
                        manifest_id: manifest_id.clone(),
                        at_ms: chrono::Utc::now().timestamp_millis(),
                        request_id: format!("auditor-checkpoint-{cluster}"),
                        actor: "process-audit-archiver".into(),
                    })
                    .await
                    .unwrap();
                assert!(checkpoint.success, "{}", checkpoint.message);
                let verified_at_ms = chrono::Utc::now().timestamp_millis();
                let mut report = dataspool::task::AuditArchiveVerification {
                    source_cluster_id: cluster.clone(),
                    peer_cluster_id: peer_id.into(),
                    through_log_index: events.last().map_or(0, |event| event.log_index),
                    manifest_id,
                    sha256: archive_sha,
                    verified_at_ms,
                    duration_ms: 17,
                    status: "verified".into(),
                    objects_checked: 1,
                    bytes_checked: 128,
                    missing_objects: 0,
                    tampered_objects: 0,
                    immutable_objects: 1,
                    watermark_regressed: false,
                    error: None,
                    request_id: String::new(),
                    raft_log_index: 0,
                    independent_attestation: None,
                };
                // These are signed fixture claims for Raft policy validation;
                // this process E2E does not contact AWS/GCP or provision cloud resources.
                let mut attestation =
                    dataspool::archive_attestation::IndependentArchiveAttestation {
                        version: 1,
                        key_id: key_id.clone(),
                        signature: String::new(),
                        auditor_identity: format!("process-auditor:{cluster}"),
                        storage_proofs: vec![
                            dataspool::archive_attestation::ExternalWormStorageProof {
                                provider: "aws".into(),
                                cloud_account: "archive-account-a".into(),
                                region: "us-east-1".into(),
                                bucket: "audit-primary".into(),
                                objects_checked: 1,
                                compliance_locked_objects: 1,
                                versioned_objects: 1,
                                earliest_retain_until_ms: verified_at_ms + 31 * 24 * 60 * 60 * 1000,
                                control_plane_verified: true,
                            },
                            dataspool::archive_attestation::ExternalWormStorageProof {
                                provider: "gcp".into(),
                                cloud_account: "archive-account-b".into(),
                                region: "us-central1".into(),
                                bucket: "audit-secondary".into(),
                                objects_checked: 1,
                                compliance_locked_objects: 1,
                                versioned_objects: 1,
                                earliest_retain_until_ms: verified_at_ms + 31 * 24 * 60 * 60 * 1000,
                                control_plane_verified: true,
                            },
                        ],
                        attested_at_ms: verified_at_ms + 1,
                    };
                let signing_payload =
                    dataspool::archive_attestation::signing_payload(&report, &attestation).unwrap();
                attestation.signature = base64::engine::general_purpose::STANDARD
                    .encode(signing_key.sign(&signing_payload).as_ref());
                report.independent_attestation = Some(attestation);
                let mut retention_probe_report = report.clone();
                retention_probe_report.peer_cluster_id = retention_probe_peer_id.clone();
                let mut retention_probe_attestation = retention_probe_report
                    .independent_attestation
                    .clone()
                    .unwrap();
                retention_probe_attestation.signature.clear();
                let retention_probe_payload = dataspool::archive_attestation::signing_payload(
                    &retention_probe_report,
                    &retention_probe_attestation,
                )
                .unwrap();
                retention_probe_attestation.signature = base64::engine::general_purpose::STANDARD
                    .encode(signing_key.sign(&retention_probe_payload).as_ref());
                retention_probe_report.independent_attestation = Some(retention_probe_attestation);
                std::fs::write(
                    markers.join(format!("{cluster}.historical-signed-report.json")),
                    serde_json::to_vec(&report).unwrap(),
                )
                .unwrap();
                let verification = node
                    .propose(Command::RecordAuditArchiveVerification {
                        report: Box::new(report),
                        request_id: format!("auditor-verification-{cluster}"),
                        actor: "system:audit-archive-verifier".into(),
                    })
                    .await
                    .unwrap();
                assert!(verification.success, "{}", verification.message);
                let probe_verification = node
                    .propose(Command::RecordAuditArchiveVerification {
                        report: Box::new(retention_probe_report),
                        request_id: format!("auditor-verification-{cluster}-retention-probe"),
                        actor: "system:audit-archive-verifier".into(),
                    })
                    .await
                    .unwrap();
                assert!(probe_verification.success, "{}", probe_verification.message);
                let committed = store
                    .get_audit_archive_verification(&cluster, peer_id)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(committed.status, "verified", "{:?}", committed.error);
                let checkpoint = store
                    .get_audit_archive_checkpoint(&cluster)
                    .await
                    .unwrap()
                    .unwrap();
                let acknowledged_at_ms = chrono::Utc::now().timestamp_millis();
                let ack = node
                    .propose(Command::AcknowledgePeerAuditArchive {
                        source_cluster_id: cluster.clone(),
                        peer_cluster_id: peer_id.into(),
                        through_log_index: checkpoint.through_log_index,
                        sha256: checkpoint.sha256.clone(),
                        manifest_id: checkpoint.manifest_id.clone(),
                        peer_raft_log_index: 1,
                        at_ms: acknowledged_at_ms,
                        request_id: format!("auditor-peer-ack-{cluster}"),
                        actor: format!("federation-peer:{peer_id}"),
                    })
                    .await
                    .unwrap();
                assert!(ack.success, "{}", ack.message);
                let probe_ack = node
                    .propose(Command::AcknowledgePeerAuditArchive {
                        source_cluster_id: cluster.clone(),
                        peer_cluster_id: retention_probe_peer_id.clone(),
                        through_log_index: checkpoint.through_log_index,
                        sha256: checkpoint.sha256.clone(),
                        manifest_id: checkpoint.manifest_id.clone(),
                        peer_raft_log_index: 2,
                        at_ms: acknowledged_at_ms,
                        request_id: format!("auditor-peer-ack-{cluster}-retention-probe"),
                        actor: format!("federation-peer:{retention_probe_peer_id}"),
                    })
                    .await
                    .unwrap();
                assert!(probe_ack.success, "{}", probe_ack.message);
                let retention = node
                    .propose(Command::EnableBilateralAuditRetention {
                        local_cluster_id: cluster.clone(),
                        peer_cluster_id: peer_id.into(),
                        at_ms: acknowledged_at_ms + 1,
                        request_id: format!("auditor-retention-enable-{cluster}"),
                        actor: "process-security-approver".into(),
                    })
                    .await
                    .unwrap();
                assert!(retention.success, "{}", retention.message);
                let committed_policy = store
                    .get_audit_retention_policy(&cluster, peer_id)
                    .await
                    .unwrap()
                    .expect("valid bilateral archive proof must persist retention policy");
                assert!(committed_policy.raft_log_index > 0);
                std::fs::write(
                    markers.join(format!("{cluster}.auditor-lifecycle-committed")),
                    b"active-key-verified-acknowledged-retention-enabled",
                )
                .unwrap();
                last_command = command;
            } else if command == "auditor-lifecycle" {
                // A Stage-leader restart may observe the last control command
                // again. The committed marker makes this multi-command setup
                // idempotent instead of recomputing a newer checkpoint payload.
                last_command = command.clone();
            } else if command == "revoke-auditor" {
                let revoked = node
                    .propose(Command::RevokeAuditorTrustKey {
                        key_id: format!("process-auditor-key-{cluster}"),
                        at_ms: chrono::Utc::now().timestamp_millis(),
                        request_id: format!("revoke-process-auditor-key-{cluster}"),
                        actor: "process-security-admin".into(),
                    })
                    .await
                    .unwrap();
                assert!(revoked.success, "{}", revoked.message);
                let invalidated = store
                    .get_audit_archive_verification(&cluster, peer_id)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(invalidated.status, "failed");
                let invalidation_error = invalidated.error.unwrap_or_default();
                assert!(
                    invalidation_error.contains("was revoked"),
                    "unexpected post-revocation archive error: {invalidation_error}"
                );
                let probe_invalidated = store
                    .get_audit_archive_verification(&cluster, &format!("{peer_id}-retention-probe"))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(probe_invalidated.status, "failed");
                assert!(
                    probe_invalidated
                        .error
                        .as_deref()
                        .unwrap_or_default()
                        .contains("was revoked")
                );
                node.trigger_snapshot_and_purge().await.expect(
                    "snapshot committed auditor revocation before stale snapshot injection",
                );
                let checkpoint_after_snapshot =
                    store.get_audit_archive_checkpoint(&cluster).await.unwrap();
                assert!(
                    checkpoint_after_snapshot.is_some(),
                    "{cluster} member {member} lost its archive checkpoint while snapshotting/purging the revocation; checkpoints={:?}",
                    store.list_audit_archive_checkpoints().await.unwrap()
                );
                if node.is_current_leader().await {
                    let anchor = store.export_retirement_restore_anchor().await.unwrap();
                    let anchor_bytes = serde_json::to_vec(&anchor).unwrap();
                    let digest = sha2::Sha256::digest(&anchor_bytes);
                    let digest = digest
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect::<String>();
                    std::fs::write(
                        markers.join(format!("{cluster}.auditor-recovery-anchor.json")),
                        anchor_bytes,
                    )
                    .unwrap();
                    std::fs::write(
                        markers.join(format!("{cluster}.auditor-recovery-anchor.sha256")),
                        digest,
                    )
                    .unwrap();
                }
                std::fs::write(
                    markers.join(format!("{cluster}.auditor-revocation-committed")),
                    b"revoked-and-snapshotted",
                )
                .unwrap();
                last_command = command;
            } else if command == "stage" {
                let now = chrono::Utc::now().timestamp_millis();
                let old_ca = String::from_utf8(ROTATION_CA.to_vec()).unwrap();
                let registered = node
                    .propose(Command::UpsertFederatedCluster {
                        cluster: FederatedCluster {
                            cluster_id: peer_id.into(),
                            endpoint: "https://127.0.0.1:1".into(),
                            identity_fingerprint: OLD_FINGERPRINT.into(),
                            previous_identity_fingerprint: None,
                            previous_identity_expires_at_ms: None,
                            pending_identity_fingerprint: None,
                            rotation_started_at_ms: None,
                            pending_rotation_grace_period_ms: None,
                            trust_bundle_pem: Some(old_ca.clone()),
                            trust_bundle_fingerprint: Some(
                                dataspool::federation::validate_trust_bundle(&old_ca).unwrap(),
                            ),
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
                        request_id: format!("six-member-register-{cluster}"),
                        actor: "six-process-crash-e2e".into(),
                    })
                    .await
                    .unwrap();
                assert!(registered.success, "{}", registered.message);
                let staged = node
                    .propose(Command::StageFederatedTrustBundle {
                        cluster_id: peer_id.into(),
                        current_fingerprint: OLD_FINGERPRINT_CA.into(),
                        bundle_pem: String::from_utf8(ROTATION_NEW_CA.to_vec()).unwrap(),
                        bundle_fingerprint: NEW_CA_FINGERPRINT.into(),
                        at_ms: now,
                        request_id: format!("six-member-stage-{cluster}"),
                        actor: "six-process-crash-e2e".into(),
                    })
                    .await
                    .unwrap();
                assert!(staged.success, "{}", staged.message);
                // This is the durable commit marker. The parent SIGKILLs the
                // actual leader immediately after observing it.
                let committed = markers.join(format!("{cluster}.stage-committed"));
                if !committed.exists() {
                    std::fs::write(committed, member.to_string()).unwrap();
                }
                last_command = command;
            } else if let Some(timestamp) = command.strip_prefix("activate:") {
                let activated_at: i64 = timestamp.parse().unwrap();
                let activated = node
                    .propose(Command::ActivateFederatedTrustBundle {
                        cluster_id: peer_id.into(),
                        bundle_fingerprint: NEW_CA_FINGERPRINT.into(),
                        at_ms: activated_at,
                        overlap_ms: 60_000,
                        request_id: format!("six-member-activate-{cluster}"),
                        actor: "six-process-crash-e2e".into(),
                    })
                    .await
                    .unwrap();
                assert!(activated.success, "{}", activated.message);
                let state = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
                assert_eq!(
                    state.previous_trust_bundle_expires_at_ms,
                    Some(activated_at + 60_000)
                );
                // Deliberately do not publish an acknowledgement marker: the
                // parent kills this process at the commit-before-ACK boundary.
                let committed = markers.join(format!("{cluster}.activate-committed"));
                if !committed.exists() {
                    std::fs::write(committed, member.to_string()).unwrap();
                }
                last_command = command;
            } else if let Some(timestamp) = command.strip_prefix("replay:") {
                let expiry: i64 = timestamp.parse().unwrap();
                let replay = node
                    .propose(Command::ActivateFederatedTrustBundle {
                        cluster_id: peer_id.into(),
                        bundle_fingerprint: NEW_CA_FINGERPRINT.into(),
                        at_ms: expiry + 120_000,
                        overlap_ms: 60_000,
                        request_id: format!("six-member-activate-{cluster}"),
                        actor: "six-process-lost-ack-replay".into(),
                    })
                    .await
                    .unwrap();
                assert!(replay.success, "{}", replay.message);
                let state = store.get_federated_cluster(peer_id).await.unwrap().unwrap();
                assert_eq!(state.previous_trust_bundle_expires_at_ms, Some(expiry));
                std::fs::write(
                    markers.join(format!("{cluster}.replayed")),
                    member.to_string(),
                )
                .unwrap();
                last_command = command;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn federated_trust_bundle_rotation_survives_sigkill_of_both_three_member_raft_leaders() {
    if std::env::var_os("DATASPOOL_TRUST_HA_CHILD").is_some() {
        run_six_member_child().await;
        return;
    }
    let root = TempDir::new().unwrap();
    let ready = root.path().join("ready");
    let markers = root.path().join("markers");
    std::fs::create_dir_all(&ready).unwrap();
    std::fs::create_dir_all(&markers).unwrap();
    let mut groups = Vec::new();
    for cluster in ["source", "target"] {
        let cluster_root = root.path().join(cluster);
        std::fs::create_dir_all(&cluster_root).unwrap();
        let addresses = (0..3).map(|_| reserve_local_addr()).collect::<Vec<_>>();
        let address_list = addresses.join(";");
        let control = root.path().join(format!("{cluster}.control"));
        let mut children = Vec::new();
        for member in 0..3 {
            let member_root = cluster_root.join(format!("member-{member}"));
            std::fs::create_dir_all(&member_root).unwrap();
            children.push(six_member_child_process(
                cluster,
                member,
                &member_root,
                &address_list,
                &ready,
                &control,
                &markers,
            ));
        }
        groups.push((cluster.to_string(), addresses, control, children));
    }
    for (cluster, _, _, children) in &mut groups {
        for member in 0..3 {
            wait_for_file(&ready.join(format!("{cluster}-{member}.ready")), children).await;
        }
        wait_for_file(&markers.join(format!("{cluster}.leader")), children).await;
    }

    for (cluster, _, control, children) in &mut groups {
        write_control(control, "capture-pre-auditor-snapshot");
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.pre-auditor-snapshot-{member}.ready")),
                children,
            )
            .await;
        }
    }

    // Stage the CA before enabling audit retention so the archive checkpoint
    // can cover this business event. Later CA transitions must remain allowed
    // while the signed archive proof is still valid.
    for (cluster, _, control, children) in &mut groups {
        write_control(control, "stage");
        wait_for_file(
            &markers.join(format!("{cluster}.stage-committed")),
            children,
        )
        .await;
    }

    for (cluster, _, control, children) in &mut groups {
        write_control(control, "auditor-lifecycle");
        wait_for_file(
            &markers.join(format!("{cluster}.auditor-lifecycle-committed")),
            children,
        )
        .await;
    }

    let mut first_leaders = Vec::new();
    for (cluster, _, _, children) in &mut groups {
        let member: usize =
            std::fs::read_to_string(markers.join(format!("{cluster}.stage-committed")))
                .unwrap()
                .parse()
                .unwrap();
        assert_sigkill(
            &mut children[member],
            "SIGKILL leader after CA Stage commit",
        );
        first_leaders.push((cluster.clone(), member));
    }
    for (cluster, _, _, children) in &mut groups {
        let leader_file = markers.join(format!("{cluster}.leader"));
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(index) = read_marker_index(&leader_file)
                    && index < children.len()
                    && children[index].try_wait().unwrap().is_none()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .expect("quorum must elect a replacement leader after Stage SIGKILL");
    }

    for (cluster, member) in &first_leaders {
        let group = groups.iter_mut().find(|group| &group.0 == cluster).unwrap();
        let member_root = root.path().join(cluster).join(format!("member-{member}"));
        let address_list = group.1.join(";");
        group.3[*member] = six_member_child_process(
            cluster,
            *member,
            &member_root,
            &address_list,
            &ready,
            &group.2,
            &markers,
        );
        let pid = group.3[*member].id();
        wait_for_file(
            &ready.join(format!("{cluster}-{member}-{pid}.ready")),
            &mut group.3,
        )
        .await;
        wait_for_file(
            &markers.join(format!("{cluster}.member-{member}-{pid}.candidate")),
            &mut group.3,
        )
        .await;
    }

    // Verify both surviving quorum members have applied the staged candidate,
    // not merely that a replacement leader was elected.
    for (cluster, killed_member) in &first_leaders {
        let group = groups.iter_mut().find(|group| &group.0 == cluster).unwrap();
        for member in 0..3 {
            if member == *killed_member {
                continue;
            }
            let pid = group.3[member].id();
            wait_for_file(
                &markers.join(format!("{cluster}.member-{member}-{pid}.candidate")),
                &mut group.3,
            )
            .await;
        }
    }

    let activate_at = chrono::Utc::now().timestamp_millis();
    let expiry = activate_at + 60_000;
    for (cluster, _, control, children) in &mut groups {
        write_control(control, &format!("activate:{activate_at}"));
        wait_for_file(
            &markers.join(format!("{cluster}.activate-committed")),
            children,
        )
        .await;
        let member: usize =
            std::fs::read_to_string(markers.join(format!("{cluster}.activate-committed")))
                .unwrap()
                .parse()
                .unwrap();
        assert_sigkill(
            &mut children[member],
            "SIGKILL leader after CA Activate commit before ACK",
        );
    }
    for (cluster, _, control, children) in &mut groups {
        let leader_file = markers.join(format!("{cluster}.leader"));
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(index) = read_marker_index(&leader_file)
                    && index < children.len()
                    && children[index].try_wait().unwrap().is_none()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .expect("quorum must elect a replacement leader after Activate SIGKILL");
        write_control(control, &format!("replay:{expiry}"));
        wait_for_file(&markers.join(format!("{cluster}.replayed")), children).await;
    }

    // Restart the Activate-killed leaders. Stage-killed leaders were already
    // restarted and proved to have recovered their pending CA before Activate.
    for (cluster, addresses, control, children) in &mut groups {
        let activate_killed: usize =
            std::fs::read_to_string(markers.join(format!("{cluster}.activate-committed")))
                .unwrap()
                .parse()
                .unwrap();
        let member_root = root
            .path()
            .join(&*cluster)
            .join(format!("member-{activate_killed}"));
        let address_list = addresses.join(";");
        children[activate_killed] = six_member_child_process(
            &*cluster,
            activate_killed,
            &member_root,
            &address_list,
            &ready,
            control,
            &markers,
        );
        let pid = children[activate_killed].id();
        wait_for_file(
            &ready.join(format!("{cluster}-{activate_killed}-{pid}.ready")),
            children,
        )
        .await;
        write_control(control, &format!("verify:{expiry}"));
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.verified-{member}")),
                children,
            )
            .await;
        }
    }
    for (cluster, _, control, children) in &mut groups {
        write_control(control, "revoke-auditor");
        wait_for_file(
            &markers.join(format!("{cluster}.auditor-revocation-committed")),
            children,
        )
        .await;
        wait_for_file(
            &markers.join(format!("{cluster}.auditor-recovery-anchor.json")),
            children,
        )
        .await;
        for member in 0..3 {
            let pid = children[member].id();
            wait_for_file(
                &markers.join(format!("{cluster}.auditor-revoked-{member}-{pid}")),
                children,
            )
            .await;
        }
    }

    for (cluster, _, control, children) in &mut groups {
        write_control(control, "replay-historical-attestation");
        wait_for_file(
            &markers.join(format!("{cluster}.historical-signature-replay-rejected")),
            children,
        )
        .await;
    }

    // The pre-trust snapshot must be rejected by every live process after the
    // revocation anchor has been durably exported.
    for (cluster, _, control, children) in &mut groups {
        write_control(control, "inject-stale-auditor-snapshot");
        for member in 0..3 {
            let pid = children[member].id();
            wait_for_file(
                &markers.join(format!("{cluster}.stale-snapshot-rejected-{member}-{pid}")),
                children,
            )
            .await;
        }
    }

    for (_, _, _, children) in &mut groups {
        for child in children {
            if child.try_wait().unwrap().is_none() {
                assert_sigkill(child, "cleanup six-member Raft process");
            }
        }
    }
}

fn write_atomic_process_marker(path: &Path, bytes: &[u8]) {
    let temporary = path.with_extension("tmp");
    std::fs::write(&temporary, bytes).expect("write temporary process marker");
    std::fs::rename(temporary, path).expect("publish process marker atomically");
}

fn pem_certificate_der(pem: &[u8]) -> Vec<u8> {
    let encoded = std::str::from_utf8(pem)
        .expect("test certificate PEM is UTF-8")
        .lines()
        .filter(|line| !line.starts_with("-----"))
        .collect::<String>();
    base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .expect("decode test certificate DER")
}

fn migration_process_child(
    role: &str,
    phase: &str,
    root: &Path,
    raft_addr: &str,
    grpc_addr: &str,
    target_endpoint: &str,
    control: &Path,
    markers: &Path,
) -> Child {
    ProcessCommand::new(std::env::current_exe().expect("integration test executable"))
        .args([
            "--exact",
            "federated_migration_recovers_after_source_sigkill_at_target_commit_ack_boundary",
            "--nocapture",
        ])
        .env("DATASPOOL_MIGRATION_PROCESS_ROLE", role)
        .env("DATASPOOL_MIGRATION_PROCESS_PHASE", phase)
        .env("DATASPOOL_MIGRATION_PROCESS_ROOT", root)
        .env("DATASPOOL_MIGRATION_PROCESS_RAFT_ADDR", raft_addr)
        .env("DATASPOOL_MIGRATION_PROCESS_GRPC_ADDR", grpc_addr)
        .env(
            "DATASPOOL_MIGRATION_PROCESS_TARGET_ENDPOINT",
            target_endpoint,
        )
        .env("DATASPOOL_MIGRATION_PROCESS_CONTROL", control)
        .env("DATASPOOL_MIGRATION_PROCESS_MARKERS", markers)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn federated migration process")
}

async fn run_migration_process_child() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let role = std::env::var("DATASPOOL_MIGRATION_PROCESS_ROLE").unwrap();
    let phase = std::env::var("DATASPOOL_MIGRATION_PROCESS_PHASE").unwrap();
    let root = PathBuf::from(std::env::var("DATASPOOL_MIGRATION_PROCESS_ROOT").unwrap());
    let raft_addr = std::env::var("DATASPOOL_MIGRATION_PROCESS_RAFT_ADDR").unwrap();
    let grpc_addr = std::env::var("DATASPOOL_MIGRATION_PROCESS_GRPC_ADDR").unwrap();
    let target_endpoint = std::env::var("DATASPOOL_MIGRATION_PROCESS_TARGET_ENDPOINT").unwrap();
    let control = PathBuf::from(std::env::var("DATASPOOL_MIGRATION_PROCESS_CONTROL").unwrap());
    let markers = PathBuf::from(std::env::var("DATASPOOL_MIGRATION_PROCESS_MARKERS").unwrap());
    let source_id = "migration-source-process";
    let target_id = "migration-target-process";
    let migration_id = "process-migration-commit-ack-loss";
    let node_id = if role == "source" { 91_101 } else { 92_202 };
    std::fs::create_dir_all(&root).unwrap();
    std::fs::create_dir_all(&markers).unwrap();

    let db = RocksDbStore::open(root.join("app")).unwrap();
    let task_store = std::sync::Arc::new(TaskStore::new(db.clone()));
    let node = RaftNode::new(
        node_id,
        root.join("raft"),
        (*task_store).clone(),
        raft_config(Duration::from_millis(120), Duration::from_millis(500)),
        RAFT_TOKEN.to_string(),
    )
    .await
    .unwrap();
    let raft_listener = tokio::net::TcpListener::bind(&raft_addr).await.unwrap();
    let raft_router = dataspool::raft_router(node.handle(), RAFT_TOKEN.to_string());
    let raft_server = tokio::spawn(async move {
        axum::serve(raft_listener, raft_router)
            .await
            .expect("serve migration child Raft RPC");
    });
    if !node.is_initialized().await.unwrap() {
        node.initialize(BTreeMap::from([(
            node_id,
            BasicNode::new(raft_addr.clone()),
        )]))
        .await
        .unwrap();
    }
    node.wait_for_leader(Duration::from_secs(15)).await.unwrap();
    node.ensure_linearizable().await.unwrap();

    let cert_dir = root.join("federation-certs");
    std::fs::create_dir_all(&cert_dir).unwrap();
    let ca_file = cert_dir.join("ca.pem");
    let client_cert_file = cert_dir.join("client.pem");
    let client_key_file = cert_dir.join("client.key.pem");
    let server_cert_file = cert_dir.join("server.pem");
    let server_key_file = cert_dir.join("server.key.pem");
    std::fs::write(&ca_file, ROTATION_CA).unwrap();
    std::fs::write(&client_cert_file, ROTATION_OLD_CERT).unwrap();
    std::fs::write(&client_key_file, ROTATION_OLD_KEY).unwrap();
    std::fs::write(&server_cert_file, ROTATION_SERVER_CERT).unwrap();
    std::fs::write(&server_key_file, ROTATION_SERVER_KEY).unwrap();
    let identity_fingerprint = format!(
        "{:x}",
        sha2::Sha256::digest(pem_certificate_der(ROTATION_OLD_CERT))
    );
    let upsert_if_missing = |cluster_id: &'static str, endpoint: String, request_id: String| {
        let node = node.clone();
        let task_store = task_store.clone();
        let identity_fingerprint = identity_fingerprint.clone();
        async move {
            if task_store
                .get_federated_cluster(cluster_id)
                .await
                .unwrap()
                .is_some()
            {
                return;
            }
            let at_ms = chrono::Utc::now().timestamp_millis();
            let result = node
                .propose(Command::UpsertFederatedCluster {
                    cluster: FederatedCluster {
                        cluster_id: cluster_id.into(),
                        endpoint,
                        identity_fingerprint,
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
                        capabilities: BTreeSet::from(["task-provisioning".into()]),
                        status: FederatedClusterStatus::Healthy,
                        last_seen_at_ms: at_ms,
                        updated_at_ms: at_ms,
                    },
                    request_id,
                    actor: "migration-process-e2e".into(),
                })
                .await
                .unwrap();
            assert!(result.success, "{}", result.message);
        }
    };

    if role == "target" {
        upsert_if_missing(
            source_id,
            "https://127.0.0.1:1".into(),
            "register-migration-source".into(),
        )
        .await;
        let commit_marker = markers.join("target-commit-ack-dropped");
        let commit_gate = markers.join("release-target-commit-response");
        let grpc = GrpcServer::new(
            &grpc_addr,
            task_store.clone(),
            Some(std::sync::Arc::new(node.clone())),
        )
        .await
        .unwrap()
        .with_mtls_files(&server_cert_file, &server_key_file, &ca_file)
        .await
        .unwrap()
        .with_federated_commit_ack_drop_marker(commit_marker.clone(), commit_gate);
        tokio::spawn(async move {
            grpc.serve()
                .await
                .expect("serve target migration TaskService");
        });
        std::fs::write(markers.join("target-ready"), b"ready").unwrap();
        let mut completed_task = false;
        let mut committed_reported = false;
        let mut final_reported = false;
        loop {
            if !completed_task
                && control.exists()
                && std::fs::read_to_string(&control).unwrap_or_default() == "complete-target-task"
            {
                let tasks = task_store.list_tasks().await.unwrap();
                if let Some(task) = tasks.first() {
                    let (_, shards) = task_store
                        .get_task_with_aggregate_and_shards(&task.task_id)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(
                        shards.len(),
                        1,
                        "process migration fixture expects one target shard"
                    );
                    let shard = shards[0].clone();
                    let shard_id = shard.shard_id.to_string();
                    let at_ms = chrono::Utc::now().timestamp_millis();
                    let claim = node
                        .propose(Command::ClaimShard {
                            shard_id: shard_id.clone(),
                            node_id: "migration-target-worker".into(),
                            claim_id: "migration-target-worker-claim".into(),
                            issued_at_ms: at_ms,
                            lease_expires_at_ms: at_ms + 60_000,
                        })
                        .await
                        .unwrap();
                    assert!(claim.success, "{}", claim.message);
                    let claimed = task_store
                        .get_shard(&shard.shard_id)
                        .await
                        .unwrap()
                        .unwrap();
                    let complete = node
                        .propose(Command::CompleteShard {
                            shard_id,
                            node_id: "migration-target-worker".into(),
                            fencing_token: claimed.fencing_token,
                            issued_at_ms: chrono::Utc::now().timestamp_millis(),
                            total_records: 7,
                        })
                        .await
                        .unwrap();
                    assert!(complete.success, "{}", complete.message);
                    std::fs::write(markers.join("target-task-completed"), b"completed").unwrap();
                    completed_task = true;
                }
            }
            if !committed_reported && commit_marker.exists() {
                let operation = task_store
                    .get_federated_remote_operation(migration_id, 0)
                    .await
                    .unwrap()
                    .expect("target Commit must persist a remote operation before ACK loss");
                assert_eq!(operation.state, FederatedRemoteOperationState::Committed);
                write_atomic_process_marker(
                    &markers.join("target-committed.json"),
                    &serde_json::to_vec(&operation).unwrap(),
                );
                committed_reported = true;
            }
            let recovered_marker = markers.join("source-recovered.json");
            if !final_reported && recovered_marker.exists() {
                let migration: FederatedMigration =
                    serde_json::from_slice(&std::fs::read(&recovered_marker).unwrap()).unwrap();
                let tasks = task_store.list_tasks().await.unwrap();
                let operation = task_store
                    .get_federated_remote_operation(&migration.migration_id, migration.generation)
                    .await
                    .unwrap()
                    .unwrap();
                let target_task = tasks
                    .first()
                    .expect("one target task must remain after replay");
                assert_eq!(
                    tasks.len(),
                    1,
                    "source replay must not create a duplicate target task"
                );
                assert_eq!(operation.state, FederatedRemoteOperationState::Committed);
                assert!(matches!(
                    &target_task.state,
                    dataspool::types::TaskState::Completed { .. }
                ));
                write_atomic_process_marker(
                    &markers.join("target-final.json"),
                    &serde_json::to_vec(&serde_json::json!({
                        "task_count": tasks.len(),
                        "task_id": target_task.task_id.to_string(),
                        "task_completed": matches!(
                            &target_task.state,
                            dataspool::types::TaskState::Completed { .. }
                        ),
                        "operation_state": format!("{:?}", operation.state),
                        "generation": operation.generation,
                    }))
                    .unwrap(),
                );
                final_reported = true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    } else if role == "source" {
        upsert_if_missing(
            source_id,
            "https://127.0.0.1:1".into(),
            "register-migration-source".into(),
        )
        .await;
        upsert_if_missing(
            target_id,
            target_endpoint.clone(),
            "register-migration-target".into(),
        )
        .await;
        if phase == "start"
            && task_store
                .get_federated_migration(migration_id)
                .await
                .unwrap()
                .is_none()
        {
            let created_at_ms = chrono::Utc::now().timestamp_millis();
            let migration = FederatedMigration {
                migration_id: migration_id.into(),
                source_cluster: source_id.into(),
                target_cluster: target_id.into(),
                task_id: "migration-source-logical-task".into(),
                required_capabilities: BTreeSet::from(["task-provisioning".into()]),
                state: MigrationState::Planned,
                generation: 0,
                created_at_ms,
                updated_at_ms: created_at_ms,
                last_error: None,
                task_name: "process-migration-task".into(),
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
                retry_budget: Some(1),
                timeout_policy: MigrationTimeoutPolicy::Fail,
            };
            let created = node
                .propose(Command::CreateFederatedMigration {
                    migration: Box::new(migration),
                    request_id: "create-process-migration".into(),
                    actor: "migration-process-e2e".into(),
                })
                .await
                .unwrap();
            assert!(created.success, "{}", created.message);
        }
        let orchestrator = dataspool::federation::orchestrator::FederatedOrchestrator::new(
            task_store.clone(),
            std::sync::Arc::new(node.clone()),
            source_id,
            ca_file,
            client_cert_file,
            client_key_file,
        );
        std::fs::write(
            markers.join(if phase == "start" {
                "source-started"
            } else {
                "source-restarted"
            }),
            b"ready",
        )
        .unwrap();
        loop {
            if let Err(error) = orchestrator.reconcile_once().await {
                eprintln!("migration process reconciliation will retry: {error}");
            }
            let current = task_store
                .get_federated_migration(migration_id)
                .await
                .unwrap()
                .unwrap();
            if let Some(remote_task_id) = current.remote_task_id.as_ref()
                && !markers.join("source-provisioned.json").exists()
            {
                std::fs::write(
                    markers.join("source-provisioned.json"),
                    serde_json::to_vec(&serde_json::json!({
                        "migration_id": current.migration_id,
                        "remote_task_id": remote_task_id,
                        "generation": current.generation,
                    }))
                    .unwrap(),
                )
                .unwrap();
            }
            if current.state == MigrationState::Completed {
                assert_eq!(current.remote_task_state.as_deref(), Some("completed"));
                write_atomic_process_marker(
                    &markers.join("source-recovered.json"),
                    &serde_json::to_vec(&current).unwrap(),
                );
                break;
            }
            assert_ne!(
                current.state,
                MigrationState::Failed,
                "migration failed: {:?}",
                current.last_error
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        node.shutdown().await.unwrap();
        raft_server.abort();
    } else {
        panic!("unknown migration process role: {role}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn federated_migration_recovers_after_source_sigkill_at_target_commit_ack_boundary() {
    if std::env::var_os("DATASPOOL_MIGRATION_PROCESS_ROLE").is_some() {
        run_migration_process_child().await;
        return;
    }

    let root = TempDir::new().unwrap();
    let source_root = root.path().join("source");
    let target_root = root.path().join("target");
    std::fs::create_dir_all(&source_root).unwrap();
    std::fs::create_dir_all(&target_root).unwrap();
    let source_raft_addr = reserve_local_addr();
    let target_raft_addr = reserve_local_addr();
    let target_grpc_addr = reserve_local_addr();
    let target_endpoint = format!("https://{target_grpc_addr}");
    let control = root.path().join("target.control");
    let markers = root.path().join("markers");
    std::fs::create_dir_all(&markers).unwrap();

    let mut target = migration_process_child(
        "target",
        "serve",
        &target_root,
        &target_raft_addr,
        &target_grpc_addr,
        &target_endpoint,
        &control,
        &markers,
    );
    wait_for_marker(&markers.join("target-ready"), &mut target).await;

    let mut source = migration_process_child(
        "source",
        "start",
        &source_root,
        &source_raft_addr,
        "127.0.0.1:0",
        &target_endpoint,
        &control,
        &markers,
    );
    wait_for_marker(&markers.join("source-provisioned.json"), &mut source).await;
    std::fs::write(&control, b"complete-target-task").unwrap();
    wait_for_marker(&markers.join("target-task-completed"), &mut target).await;
    wait_for_marker(&markers.join("target-commit-ack-dropped"), &mut target).await;
    wait_for_marker(&markers.join("target-committed.json"), &mut target).await;

    let committed: dataspool::federation::FederatedRemoteOperation =
        serde_json::from_slice(&std::fs::read(markers.join("target-committed.json")).unwrap())
            .unwrap();
    assert_eq!(committed.state, FederatedRemoteOperationState::Committed);
    assert!(
        source.try_wait().unwrap().is_none(),
        "source must still be blocked waiting for the lost target Commit ACK"
    );
    assert_sigkill(
        &mut source,
        "SIGKILL source after target Commit is durable but before source ACK",
    );
    std::fs::write(markers.join("release-target-commit-response"), b"release").unwrap();

    let mut recovered_source = migration_process_child(
        "source",
        "recover",
        &source_root,
        &source_raft_addr,
        "127.0.0.1:0",
        &target_endpoint,
        &control,
        &markers,
    );
    wait_for_marker(
        &markers.join("source-recovered.json"),
        &mut recovered_source,
    )
    .await;
    wait_for_marker(&markers.join("target-final.json"), &mut target).await;
    let recovered: FederatedMigration =
        serde_json::from_slice(&std::fs::read(markers.join("source-recovered.json")).unwrap())
            .unwrap();
    assert_eq!(recovered.state, MigrationState::Completed);
    assert_eq!(recovered.generation, 0);
    assert_eq!(recovered.remote_task_state.as_deref(), Some("completed"));
    assert!(recovered.remote_task_id.is_some());
    let target_final: serde_json::Value =
        serde_json::from_slice(&std::fs::read(markers.join("target-final.json")).unwrap()).unwrap();
    assert_eq!(target_final["task_count"], 1);
    assert_eq!(target_final["operation_state"], "Committed");
    assert_eq!(target_final["task_completed"], true);
    assert_eq!(target_final["generation"], 0);

    let recovered_status = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::task::spawn_blocking(move || recovered_source.wait()),
    )
    .await
    .expect("recovered source process must exit after durable completion")
    .expect("recovered source wait task must join")
    .expect("wait for recovered source process");
    assert!(
        recovered_status.success(),
        "recovered source process exited with {recovered_status}"
    );
    assert_sigkill(&mut target, "cleanup target migration process");
}

async fn run_coordinator_process() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let phase = std::env::var("DATASPOOL_COORDINATOR_PROCESS_PHASE").unwrap();
    let source_endpoint = std::env::var("DATASPOOL_COORDINATOR_SOURCE_ENDPOINT").unwrap();
    let target_endpoint = std::env::var("DATASPOOL_COORDINATOR_TARGET_ENDPOINT").unwrap();
    let source_cert_dir =
        PathBuf::from(std::env::var("DATASPOOL_COORDINATOR_SOURCE_CERT_DIR").unwrap());
    let target_cert_dir =
        PathBuf::from(std::env::var("DATASPOOL_COORDINATOR_TARGET_CERT_DIR").unwrap());
    let expiry_file = PathBuf::from(std::env::var("DATASPOOL_COORDINATOR_EXPIRY_FILE").unwrap());
    let marker = PathBuf::from(std::env::var("DATASPOOL_COORDINATOR_MARKER").unwrap());
    let mut coordinator = dataspool::FederatedTrustRotationProcessCoordinator::connect(
        "source",
        "target",
        "coordinator-process-rotation",
        "coordinator-process",
        &source_endpoint,
        &target_endpoint,
        &source_cert_dir.join("ca.pem"),
        &target_cert_dir.join("ca.pem"),
        &source_cert_dir.join("client.pem"),
        &source_cert_dir.join("client.key.pem"),
        &target_cert_dir.join("client.pem"),
        &target_cert_dir.join("client.key.pem"),
    )
    .await
    .unwrap();
    if phase == "activate" {
        let expiry = chrono::Utc::now().timestamp_millis() + 120_000;
        std::fs::write(&expiry_file, expiry.to_string()).unwrap();
        let (source, target) = coordinator.activate_both_at(expiry).await.unwrap();
        assert_eq!(source.rotation.phase, FederatedTrustRotationPhase::Overlap);
        assert_eq!(target.rotation.phase, FederatedTrustRotationPhase::Overlap);
        assert_eq!(source.rotation.local_activation_expires_at_ms, Some(expiry));
        assert_eq!(target.rotation.local_activation_expires_at_ms, Some(expiry));
        std::fs::write(&marker, b"bilateral-activation-committed").unwrap();
        return;
    }
    if phase == "authorize-one-sided" {
        let result = coordinator
            .activate_both_at(chrono::Utc::now().timestamp_millis() + 60_000)
            .await;
        assert!(
            result.is_err(),
            "coordinator must reject activation when only Source committed the activation barrier"
        );
        std::fs::write(&marker, format!("rejected: {result:?}")).unwrap();
        return;
    }
    if matches!(phase.as_str(), "initial" | "recover-first") {
        let expiry = if phase == "initial" {
            let expiry = chrono::Utc::now().timestamp_millis() + 60_000;
            std::fs::write(&expiry_file, expiry.to_string()).unwrap();
            expiry
        } else {
            std::fs::read_to_string(&expiry_file)
                .unwrap()
                .parse()
                .unwrap()
        };
        let result = coordinator.activate_both_at(expiry).await;
        let boundary = if phase == "initial" {
            "Source local Activate ACK"
        } else {
            "Target remote Activate ACK"
        };
        panic!("{boundary} should remain gated after Raft commit: {result:?}");
    }
    let expiry: i64 = std::fs::read_to_string(&expiry_file)
        .unwrap()
        .parse()
        .unwrap();
    let (source, target) = coordinator.activate_both_at(expiry).await.unwrap();
    assert_eq!(source.rotation.phase, FederatedTrustRotationPhase::Overlap);
    assert_eq!(target.rotation.phase, FederatedTrustRotationPhase::Overlap);
    assert_eq!(source.rotation.local_activation_expires_at_ms, Some(expiry));
    assert_eq!(source.rotation.peer_activation_expires_at_ms, Some(expiry));
    assert_eq!(target.rotation.local_activation_expires_at_ms, Some(expiry));
    assert_eq!(target.rotation.peer_activation_expires_at_ms, Some(expiry));
    std::fs::write(&marker, b"coordinator-recovered-overlap").unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn federated_trust_rotation_coordinator_process_recovers_after_local_and_remote_activate_ack_loss()
 {
    if std::env::var_os("DATASPOOL_TRUST_HA_CHILD").is_some() {
        run_six_member_child().await;
        return;
    }
    if std::env::var_os("DATASPOOL_COORDINATOR_PROCESS_PHASE").is_some() {
        run_coordinator_process().await;
        return;
    }

    let root = TempDir::new().unwrap();
    let ready = root.path().join("ready");
    let markers = root.path().join("markers");
    let source_cert_dir = root.path().join("source-certs");
    let target_cert_dir = root.path().join("target-certs");
    let source_root_fingerprint = dataspool::federation::validate_trust_bundle(
        std::str::from_utf8(ASYMMETRIC_SOURCE_CA).unwrap(),
    )
    .unwrap();
    let target_root_fingerprint = dataspool::federation::validate_trust_bundle(
        std::str::from_utf8(ASYMMETRIC_TARGET_CA).unwrap(),
    )
    .unwrap();
    assert_ne!(source_root_fingerprint, target_root_fingerprint);
    std::fs::create_dir_all(&ready).unwrap();
    std::fs::create_dir_all(&markers).unwrap();
    std::fs::create_dir_all(&source_cert_dir).unwrap();
    std::fs::create_dir_all(&target_cert_dir).unwrap();
    let rotation_candidate_ca = root.path().join("rotation-candidate-ca.pem");
    std::fs::write(&rotation_candidate_ca, ROTATION_CA).unwrap();
    for (dir, files) in [
        (
            &source_cert_dir,
            [
                ("ca.pem", ASYMMETRIC_SOURCE_CA),
                ("server.pem", ASYMMETRIC_SOURCE_CERT),
                ("server.key.pem", ASYMMETRIC_SOURCE_KEY),
                ("client.pem", ASYMMETRIC_SOURCE_CLIENT),
                ("client.key.pem", ASYMMETRIC_SOURCE_CLIENT_KEY),
            ],
        ),
        (
            &target_cert_dir,
            [
                ("ca.pem", ASYMMETRIC_TARGET_CA),
                ("server.pem", ASYMMETRIC_TARGET_CERT),
                ("server.key.pem", ASYMMETRIC_TARGET_KEY),
                ("client.pem", ASYMMETRIC_TARGET_CLIENT),
                ("client.key.pem", ASYMMETRIC_TARGET_CLIENT_KEY),
            ],
        ),
    ] {
        for (name, bytes) in files {
            std::fs::write(dir.join(name), bytes).unwrap();
        }
    }
    let source_grpc = reserve_local_addr();
    let target_grpc = reserve_local_addr();
    let source_ack_marker = root.path().join("source-activate-committed.marker");
    let source_ack_gate = root.path().join("source-activate-ack.release");
    let target_ack_marker = root.path().join("target-activate-committed.marker");
    let target_ack_gate = root.path().join("target-activate-ack.release");
    let expiry_file = root.path().join("activation-expiry.txt");
    let initial_marker = root.path().join("coordinator-initial.marker");
    let recovered_marker = root.path().join("coordinator-recovered.marker");
    let mut groups = Vec::new();
    for cluster in ["source", "target"] {
        let cluster_root = root.path().join(cluster);
        std::fs::create_dir_all(&cluster_root).unwrap();
        let addresses = (0..3).map(|_| reserve_local_addr()).collect::<Vec<_>>();
        let address_list = addresses.join(";");
        let control = root.path().join(format!("{cluster}.control"));
        let mut children = Vec::new();
        for member in 0..3 {
            let member_root = cluster_root.join(format!("member-{member}"));
            std::fs::create_dir_all(&member_root).unwrap();
            let (grpc, peer_grpc) = if cluster == "source" {
                (&source_grpc, &target_grpc)
            } else {
                (&target_grpc, &source_grpc)
            };
            children.push(coordinator_raft_child_process(
                cluster,
                member,
                &member_root,
                &address_list,
                &ready,
                &control,
                &markers,
                grpc,
                peer_grpc,
                if cluster == "source" {
                    &source_cert_dir
                } else {
                    &target_cert_dir
                },
                if cluster == "source" {
                    target_cert_dir.join("ca.pem")
                } else {
                    source_cert_dir.join("ca.pem")
                },
                Some(rotation_candidate_ca.clone()),
                false,
                if cluster == "source" {
                    &source_ack_marker
                } else {
                    &target_ack_marker
                },
                if cluster == "source" {
                    &source_ack_gate
                } else {
                    &target_ack_gate
                },
                Some(if cluster == "source" { 0 } else { 1 }),
            ));
        }
        groups.push((cluster.to_string(), addresses, control, children));
    }
    for (cluster, _, _, children) in &mut groups {
        for member in 0..3 {
            wait_for_file(&ready.join(format!("{cluster}-{member}.ready")), children).await;
        }
        wait_for_file(&markers.join(format!("{cluster}.leader")), children).await;
    }
    for (cluster, _, control, children) in &mut groups {
        write_control(control, "seed:coordinator-process");
        wait_for_file(
            &markers.join(format!("{cluster}.coordinator-seeded")),
            children,
        )
        .await;
    }

    // The valid directional identities must not make the two trust roots
    // interchangeable: each client rejects the opposite server's CA.
    let source_wrong_root = GrpcClient::connect_mtls(
        &format!("https://{source_grpc}"),
        &target_cert_dir.join("ca.pem"),
        &target_cert_dir.join("client.pem"),
        &target_cert_dir.join("client.key.pem"),
    )
    .await;
    assert!(
        source_wrong_root.is_err(),
        "Source must reject Target CA as its server root"
    );
    let target_wrong_root = GrpcClient::connect_mtls(
        &format!("https://{target_grpc}"),
        &source_cert_dir.join("ca.pem"),
        &source_cert_dir.join("client.pem"),
        &source_cert_dir.join("client.key.pem"),
    )
    .await;
    assert!(
        target_wrong_root.is_err(),
        "Target must reject Source CA as its server root"
    );

    let mut coordinator = coordinator_process_child(
        "initial",
        &format!("https://{source_grpc}"),
        &format!("https://{target_grpc}"),
        &source_cert_dir,
        &target_cert_dir,
        &expiry_file,
        &initial_marker,
    );
    wait_for_file(&source_ack_marker, std::slice::from_mut(&mut coordinator)).await;
    let expiry: i64 = std::fs::read_to_string(&expiry_file)
        .unwrap()
        .parse()
        .unwrap();
    assert_sigkill(
        &mut coordinator,
        "SIGKILL coordinator after Source Activate committed but before ACK",
    );
    std::fs::write(&source_ack_gate, b"release").unwrap();

    let read_snapshot = |endpoint: String,
                         peer_id: &'static str,
                         server_ca_dir: PathBuf,
                         client_cert_dir: PathBuf| {
        let ca = server_ca_dir.join("ca.pem");
        let cert = client_cert_dir.join("client.pem");
        let key = client_cert_dir.join("client.key.pem");
        async move {
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    if let Ok(mut client) =
                        GrpcClient::connect_mtls(&endpoint, &ca, &cert, &key).await
                        && let Ok(response) = client
                            .get_remote_trust_rotation(peer_id, "coordinator-process-rotation")
                            .await
                        && response.accepted
                        && let Ok(snapshot) = serde_json::from_str::<
                            dataspool::federation::FederatedTrustRotationSnapshot,
                        >(&response.state_json)
                    {
                        return snapshot;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("committed coordinator crash-boundary state must be readable")
        }
    };

    // First boundary: Source Activate is committed, but the remote cluster has
    // not even recorded the peer activation event. The expiry is already fixed.
    let source_after_local_activate = read_snapshot(
        format!("https://{source_grpc}"),
        "target",
        source_cert_dir.clone(),
        target_cert_dir.clone(),
    )
    .await;
    let target_before_remote_activate = read_snapshot(
        format!("https://{target_grpc}"),
        "source",
        target_cert_dir.clone(),
        source_cert_dir.clone(),
    )
    .await;
    assert_eq!(
        source_after_local_activate.rotation.phase,
        FederatedTrustRotationPhase::Activating
    );
    assert_eq!(
        source_after_local_activate
            .rotation
            .local_activation_expires_at_ms,
        Some(expiry)
    );
    assert!(
        source_after_local_activate
            .rotation
            .peer_activation_expires_at_ms
            .is_none()
    );
    assert_eq!(
        source_after_local_activate.peer_previous_ca_expires_at_ms,
        Some(expiry)
    );
    assert_eq!(
        target_before_remote_activate.rotation.phase,
        FederatedTrustRotationPhase::Activating
    );
    assert!(
        target_before_remote_activate
            .rotation
            .local_activation_expires_at_ms
            .is_none()
    );
    assert!(
        target_before_remote_activate
            .rotation
            .peer_activation_expires_at_ms
            .is_none()
    );
    assert!(
        target_before_remote_activate
            .peer_previous_ca_expires_at_ms
            .is_none()
    );

    // Target has an independent one-shot gate. It will drop its second
    // Advance response after its local Activate and Overlap state are committed.
    let first_recovery_marker = root.path().join("coordinator-first-recovery.marker");
    let mut first_recovery = coordinator_process_child(
        "recover-first",
        &format!("https://{source_grpc}"),
        &format!("https://{target_grpc}"),
        &source_cert_dir,
        &target_cert_dir,
        &expiry_file,
        &first_recovery_marker,
    );
    wait_for_file(
        &target_ack_marker,
        std::slice::from_mut(&mut first_recovery),
    )
    .await;
    assert_sigkill(
        &mut first_recovery,
        "SIGKILL coordinator after Target Activate committed but before ACK",
    );
    std::fs::write(&target_ack_gate, b"release").unwrap();

    // Second boundary: Target has reached Overlap, while Source is still
    // Activating. Recovery must finish forward and preserve the original expiry.
    let source_before_restart = read_snapshot(
        format!("https://{source_grpc}"),
        "target",
        source_cert_dir.clone(),
        target_cert_dir.clone(),
    )
    .await;
    let target_before_restart = read_snapshot(
        format!("https://{target_grpc}"),
        "source",
        target_cert_dir.clone(),
        source_cert_dir.clone(),
    )
    .await;
    assert_eq!(
        source_before_restart.rotation.phase,
        FederatedTrustRotationPhase::Activating
    );
    assert_eq!(
        source_before_restart
            .rotation
            .local_activation_expires_at_ms,
        Some(expiry)
    );
    assert!(
        source_before_restart
            .rotation
            .peer_activation_expires_at_ms
            .is_none()
    );
    assert_eq!(
        source_before_restart.peer_previous_ca_expires_at_ms,
        Some(expiry)
    );
    assert_eq!(
        target_before_restart.rotation.phase,
        FederatedTrustRotationPhase::Overlap
    );
    assert_eq!(
        target_before_restart
            .rotation
            .local_activation_expires_at_ms,
        Some(expiry)
    );
    assert_eq!(
        target_before_restart.rotation.peer_activation_expires_at_ms,
        Some(expiry)
    );
    assert_eq!(
        target_before_restart.peer_previous_ca_expires_at_ms,
        Some(expiry)
    );

    // Stop every Raft member in both clusters as well as the coordinator.
    // No graceful shutdown is allowed here: this is a process-level power-loss
    // simulation and all six member-local RocksDB/Raft directories must survive.
    for (cluster, _, control, children) in &mut groups {
        write_control(control, "hold");
        std::fs::remove_file(markers.join(format!("{cluster}.leader"))).unwrap();
        for member in 0..3 {
            std::fs::remove_file(ready.join(format!("{cluster}-{member}.ready"))).unwrap();
        }
        for child in children {
            assert_sigkill(
                child,
                "SIGKILL all Raft members for full-cluster restart recovery",
            );
        }
    }

    // Restart all six members in a deliberately interleaved order. Each process
    // opens the exact same persistent directory and listener address; no Raft
    // state or application database is recreated.
    for cluster in ["target", "source"] {
        let group = groups.iter_mut().find(|group| group.0 == cluster).unwrap();
        for member in [2usize, 0, 1] {
            let member_root = root.path().join(cluster).join(format!("member-{member}"));
            let address_list = group.1.join(";");
            group.3[member] = coordinator_raft_child_process(
                cluster,
                member,
                &member_root,
                &address_list,
                &ready,
                &group.2,
                &markers,
                if cluster == "source" {
                    &source_grpc
                } else {
                    &target_grpc
                },
                if cluster == "source" {
                    &target_grpc
                } else {
                    &source_grpc
                },
                if cluster == "source" {
                    &source_cert_dir
                } else {
                    &target_cert_dir
                },
                if cluster == "source" {
                    target_cert_dir.join("ca.pem")
                } else {
                    source_cert_dir.join("ca.pem")
                },
                Some(rotation_candidate_ca.clone()),
                false,
                if cluster == "source" {
                    &source_ack_marker
                } else {
                    &target_ack_marker
                },
                if cluster == "source" {
                    &source_ack_gate
                } else {
                    &target_ack_gate
                },
                None,
            );
        }
    }
    for (cluster, _, _, children) in &mut groups {
        for member in 0..3 {
            let pid = children[member].id();
            wait_for_file(
                &ready.join(format!("{cluster}-{member}-{pid}.ready")),
                children,
            )
            .await;
        }
        wait_for_file(&markers.join(format!("{cluster}.leader")), children).await;
    }

    // Check the asymmetric durable commit boundary on every restarted member
    // before allowing the coordinator to issue any recovery command.
    for (cluster, _, control, children) in &mut groups {
        write_control(control, &format!("verify-partial-recovery:{expiry}"));
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.partial-recovered-{member}")),
                children,
            )
            .await;
        }
    }

    let mut recovered = coordinator_process_child(
        "recover",
        &format!("https://{source_grpc}"),
        &format!("https://{target_grpc}"),
        &source_cert_dir,
        &target_cert_dir,
        &expiry_file,
        &recovered_marker,
    );
    wait_for_file(&recovered_marker, std::slice::from_mut(&mut recovered)).await;
    let recovered_status = recovered
        .wait()
        .expect("wait for recovered coordinator process");
    assert!(
        recovered_status.success(),
        "recovered coordinator failed: {recovered_status}"
    );

    for (cluster, _, control, children) in &mut groups {
        write_control(control, &format!("verify-coordinator:{expiry}"));
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.coordinator-verified-{member}")),
                children,
            )
            .await;
        }
    }

    // A second fresh coordinator process must replay the completed operation
    // without changing either cluster's absolute overlap deadline.
    let replayed_marker = root.path().join("coordinator-replayed.marker");
    let mut replayed = coordinator_process_child(
        "recover-replay",
        &format!("https://{source_grpc}"),
        &format!("https://{target_grpc}"),
        &source_cert_dir,
        &target_cert_dir,
        &expiry_file,
        &replayed_marker,
    );
    wait_for_file(&replayed_marker, std::slice::from_mut(&mut replayed)).await;
    let replayed_status = replayed
        .wait()
        .expect("wait for idempotent coordinator replay");
    assert!(
        replayed_status.success(),
        "idempotent replay failed: {replayed_status}"
    );

    let source_after_replay = read_snapshot(
        format!("https://{source_grpc}"),
        "target",
        source_cert_dir.clone(),
        target_cert_dir.clone(),
    )
    .await;
    let target_after_replay = read_snapshot(
        format!("https://{target_grpc}"),
        "source",
        target_cert_dir.clone(),
        source_cert_dir.clone(),
    )
    .await;
    for snapshot in [&source_after_replay, &target_after_replay] {
        assert_eq!(
            snapshot.rotation.phase,
            FederatedTrustRotationPhase::Overlap
        );
        assert_eq!(
            snapshot.rotation.local_activation_expires_at_ms,
            Some(expiry)
        );
        assert_eq!(
            snapshot.rotation.peer_activation_expires_at_ms,
            Some(expiry)
        );
        assert_eq!(snapshot.peer_previous_ca_expires_at_ms, Some(expiry));
    }

    // Exercise a genuinely uncommitted Raft entry on each cluster. Isolate the
    // current leader from both followers, append a probe that cannot reach a
    // quorum, then stop that leader before stopping the follower quorum.
    for (cluster, addresses, control, children) in &mut groups {
        let leader_file = markers.join(format!("{cluster}.leader"));
        let isolated_leader = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(leader) = read_marker_index(&leader_file)
                    && leader < 3
                {
                    return leader;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("current leader marker must contain a valid member index");
        for member in 0..3 {
            std::fs::remove_file(markers.join(format!("{cluster}.isolated-follower-{member}")))
                .ok();
            std::fs::remove_file(markers.join(format!("{cluster}.uncommitted-appended-{member}")))
                .ok();
            std::fs::remove_file(markers.join(format!("{cluster}.member-{member}.leader"))).ok();
        }
        write_control(control, &format!("uncommitted-probe:{isolated_leader}"));
        wait_for_file(
            &markers.join(format!("{cluster}.uncommitted-appended-{isolated_leader}")),
            children,
        )
        .await;
        for member in 0..3 {
            if member != isolated_leader {
                wait_for_file(
                    &markers.join(format!("{cluster}.isolated-follower-{member}")),
                    children,
                )
                .await;
            }
        }
        for member in 0..3 {
            if member != isolated_leader {
                let member_leader = markers.join(format!("{cluster}.member-{member}.leader"));
                tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        if let Ok(value) = std::fs::read_to_string(&member_leader)
                            && value
                                .trim()
                                .parse::<usize>()
                                .is_ok_and(|leader| leader != isolated_leader)
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(40)).await;
                    }
                })
                .await
                .expect("both followers must observe the replacement leader");
            }
        }
        // Prevent restarted processes from replaying the fault-injection command.
        write_control(control, "hold");

        // Kill the isolated leader first so its uncommitted entry exists only
        // in its own durable log when the two-member quorum is restarted.
        assert_sigkill(
            &mut children[isolated_leader],
            "SIGKILL isolated leader with an uncommitted probe entry",
        );
        for (member, child) in children.iter_mut().enumerate() {
            if member != isolated_leader {
                assert_sigkill(child, "SIGKILL follower quorum for restart");
            }
        }
        std::fs::remove_file(&leader_file).ok();
        for member in 0..3 {
            std::fs::remove_file(ready.join(format!("{cluster}-{member}.ready"))).ok();
        }

        // Start only the two followers first. They must elect a leader using
        // their durable quorum without the isolated leader's uncommitted log.
        let follower_members = (0..3)
            .filter(|member| *member != isolated_leader)
            .collect::<Vec<_>>();
        for member in &follower_members {
            let member_root = root
                .path()
                .join(cluster.as_str())
                .join(format!("member-{member}"));
            let address_list = addresses.join(";");
            children[*member] = coordinator_raft_child_process(
                cluster.as_str(),
                *member,
                &member_root,
                &address_list,
                &ready,
                control,
                &markers,
                if cluster == "source" {
                    &source_grpc
                } else {
                    &target_grpc
                },
                if cluster == "source" {
                    &target_grpc
                } else {
                    &source_grpc
                },
                if cluster == "source" {
                    &source_cert_dir
                } else {
                    &target_cert_dir
                },
                if cluster == "source" {
                    target_cert_dir.join("ca.pem")
                } else {
                    source_cert_dir.join("ca.pem")
                },
                Some(rotation_candidate_ca.clone()),
                false,
                if cluster == "source" {
                    &source_ack_marker
                } else {
                    &target_ack_marker
                },
                if cluster == "source" {
                    &source_ack_gate
                } else {
                    &target_ack_gate
                },
                None,
            );
        }
        for member in &follower_members {
            let pid = children[*member].id();
            wait_for_file(
                &ready.join(format!("{cluster}-{member}-{pid}.ready")),
                children,
            )
            .await;
        }
        wait_for_file(&leader_file, children).await;
        let mut quorum_leader = None;
        for member in 0..3 {
            if member != isolated_leader {
                let member_leader = markers.join(format!("{cluster}.member-{member}.leader"));
                wait_for_file(&member_leader, children).await;
                let observed = tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        if let Some(leader) = read_marker_index(&member_leader)
                            && leader < 3
                        {
                            return leader;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("member leader marker must contain a valid member index");
                assert_ne!(observed, isolated_leader);
                assert!(quorum_leader.is_none_or(|leader| leader == observed));
                quorum_leader = Some(observed);
            }
        }
        write_control(control, &format!("verify-no-uncommitted:{expiry}:quorum"));
        for member in 0..3 {
            if member != isolated_leader {
                wait_for_file(
                    &markers.join(format!("{cluster}.no-uncommitted-quorum-{member}")),
                    children,
                )
                .await;
            }
        }

        // Rejoin the old leader last. Its uncommitted suffix must be truncated
        // by the elected quorum leader, never applied as a committed command.
        let member_root = root
            .path()
            .join(cluster.as_str())
            .join(format!("member-{isolated_leader}"));
        let address_list = addresses.join(";");
        children[isolated_leader] = coordinator_raft_child_process(
            cluster.as_str(),
            isolated_leader,
            &member_root,
            &address_list,
            &ready,
            control,
            &markers,
            if cluster == "source" {
                &source_grpc
            } else {
                &target_grpc
            },
            if cluster == "source" {
                &target_grpc
            } else {
                &source_grpc
            },
            if cluster == "source" {
                &source_cert_dir
            } else {
                &target_cert_dir
            },
            if cluster == "source" {
                target_cert_dir.join("ca.pem")
            } else {
                source_cert_dir.join("ca.pem")
            },
            Some(rotation_candidate_ca.clone()),
            false,
            if cluster == "source" {
                &source_ack_marker
            } else {
                &target_ack_marker
            },
            if cluster == "source" {
                &source_ack_gate
            } else {
                &target_ack_gate
            },
            None,
        );
        let pid = children[isolated_leader].id();
        wait_for_file(
            &ready.join(format!("{cluster}-{isolated_leader}-{pid}.ready")),
            children,
        )
        .await;
        write_control(control, &format!("verify-no-uncommitted:{expiry}:all"));
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.no-uncommitted-all-{member}")),
                children,
            )
            .await;
        }
    }

    for (_, _, _, children) in &mut groups {
        for child in children {
            assert!(
                child.try_wait().unwrap().is_none(),
                "a Raft member process exited during uncommitted-entry recovery"
            );
            assert_sigkill(child, "cleanup coordinator recovery Raft member process");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn post_activate_leader_crash_recovers_identity_switch_and_ca_retirement() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let root = TempDir::new().unwrap();
    let ready = root.path().join("ready");
    let markers = root.path().join("markers");
    let source_cert_dir = root.path().join("source-certs");
    let target_cert_dir = root.path().join("target-certs");
    std::fs::create_dir_all(&ready).unwrap();
    std::fs::create_dir_all(&markers).unwrap();
    std::fs::create_dir_all(&source_cert_dir).unwrap();
    std::fs::create_dir_all(&target_cert_dir).unwrap();
    let source_ca_fingerprint = dataspool::federation::validate_trust_bundle(
        std::str::from_utf8(ASYMMETRIC_SOURCE_CA).unwrap(),
    )
    .unwrap();
    let target_ca_fingerprint = dataspool::federation::validate_trust_bundle(
        std::str::from_utf8(ASYMMETRIC_TARGET_CA).unwrap(),
    )
    .unwrap();
    assert_ne!(source_ca_fingerprint, target_ca_fingerprint);
    for (dir, files) in [
        (
            &source_cert_dir,
            [
                ("ca.pem", ASYMMETRIC_SOURCE_CA),
                ("server.pem", ASYMMETRIC_SOURCE_CERT),
                ("server.key.pem", ASYMMETRIC_SOURCE_KEY),
                ("client.pem", ASYMMETRIC_SOURCE_CLIENT),
                ("client.key.pem", ASYMMETRIC_SOURCE_CLIENT_KEY),
            ],
        ),
        (
            &target_cert_dir,
            [
                ("ca.pem", ASYMMETRIC_TARGET_CA),
                ("server.pem", ASYMMETRIC_TARGET_CERT),
                ("server.key.pem", ASYMMETRIC_TARGET_KEY),
                ("client.pem", ASYMMETRIC_TARGET_CLIENT),
                ("client.key.pem", ASYMMETRIC_TARGET_CLIENT_KEY),
            ],
        ),
    ] {
        for (name, bytes) in files {
            std::fs::write(dir.join(name), bytes).unwrap();
        }
    }
    let source_old_client = root.path().join("source-old-client.pem");
    let source_old_client_key = root.path().join("source-old-client.key.pem");
    let target_old_client = root.path().join("target-old-client.pem");
    let target_old_client_key = root.path().join("target-old-client.key.pem");
    std::fs::copy(source_cert_dir.join("client.pem"), &source_old_client).unwrap();
    std::fs::copy(
        source_cert_dir.join("client.key.pem"),
        &source_old_client_key,
    )
    .unwrap();
    std::fs::copy(target_cert_dir.join("client.pem"), &target_old_client).unwrap();
    std::fs::copy(
        target_cert_dir.join("client.key.pem"),
        &target_old_client_key,
    )
    .unwrap();
    let candidate_ca = root.path().join("candidate-ca.pem");
    std::fs::write(&candidate_ca, ROTATION_CA).unwrap();

    let source_grpc = reserve_local_addr();
    let target_grpc = reserve_local_addr();
    let source_grpc_backends = (0..3).map(|_| reserve_local_addr()).collect::<Vec<_>>();
    let target_grpc_backends = (0..3).map(|_| reserve_local_addr()).collect::<Vec<_>>();
    let source_proxy = start_grpc_leader_proxy(
        source_grpc.clone(),
        markers.join("source.leader"),
        source_grpc_backends.clone(),
    )
    .await;
    let target_proxy = start_grpc_leader_proxy(
        target_grpc.clone(),
        markers.join("target.leader"),
        target_grpc_backends.clone(),
    )
    .await;
    let source_ack_marker = root.path().join("source-ack.marker");
    let source_ack_gate = root.path().join("source-ack.gate");
    let target_ack_marker = root.path().join("target-ack.marker");
    let target_ack_gate = root.path().join("target-ack.gate");
    let expiry_file = root.path().join("activation-expiry.txt");
    let activation_marker = root.path().join("activation.marker");
    let mut groups = Vec::new();
    for cluster in ["source", "target"] {
        let cluster_root = root.path().join(cluster);
        std::fs::create_dir_all(&cluster_root).unwrap();
        let addresses = (0..3).map(|_| reserve_local_addr()).collect::<Vec<_>>();
        let address_list = addresses.join(";");
        let control = root.path().join(format!("{cluster}.control"));
        let mut children = Vec::new();
        for member in 0..3 {
            let member_root = cluster_root.join(format!("member-{member}"));
            std::fs::create_dir_all(&member_root).unwrap();
            children.push(coordinator_raft_child_process(
                cluster,
                member,
                &member_root,
                &address_list,
                &ready,
                &control,
                &markers,
                if cluster == "source" {
                    &source_grpc_backends[member]
                } else {
                    &target_grpc_backends[member]
                },
                if cluster == "source" {
                    &target_grpc
                } else {
                    &source_grpc
                },
                if cluster == "source" {
                    &source_cert_dir
                } else {
                    &target_cert_dir
                },
                if cluster == "source" {
                    target_cert_dir.join("ca.pem")
                } else {
                    source_cert_dir.join("ca.pem")
                },
                Some(candidate_ca.clone()),
                true,
                if cluster == "source" {
                    &source_ack_marker
                } else {
                    &target_ack_marker
                },
                if cluster == "source" {
                    &source_ack_gate
                } else {
                    &target_ack_gate
                },
                Some(999),
            ));
        }
        groups.push((cluster.to_string(), addresses, control, children));
    }
    for (cluster, _, _, children) in &mut groups {
        for member in 0..3 {
            wait_for_file(&ready.join(format!("{cluster}-{member}.ready")), children).await;
        }
        wait_for_file(&markers.join(format!("{cluster}.leader")), children).await;
    }
    for (cluster, _, control, children) in &mut groups {
        write_control(control, "seed:coordinator-process");
        wait_for_file(
            &markers.join(format!("{cluster}.coordinator-seeded")),
            children,
        )
        .await;
    }
    // A restarted member starts with an empty in-process command cursor. Move
    // the shared control file off the one-shot seed command before any SIGKILL.
    for (_, _, control, _) in &mut groups {
        write_control(control, "hold");
    }

    let mut activate = coordinator_process_child(
        "activate",
        &format!("https://{source_grpc}"),
        &format!("https://{target_grpc}"),
        &source_cert_dir,
        &target_cert_dir,
        &expiry_file,
        &activation_marker,
    );
    wait_for_file(&activation_marker, std::slice::from_mut(&mut activate)).await;
    assert!(activate.wait().unwrap().success());
    let expiry: i64 = std::fs::read_to_string(&expiry_file)
        .unwrap()
        .parse()
        .unwrap();

    // Kill the actual Source Raft leader after bilateral Activate. Target remains
    // untouched, so this proves one-sided leader failover rather than a cluster-wide restart.
    let source_group = groups.iter_mut().find(|group| group.0 == "source").unwrap();
    let source_leader_file = markers.join("source.leader");
    let killed_leader = read_marker_index(&source_leader_file).unwrap();
    assert_sigkill(
        &mut source_group.3[killed_leader],
        "SIGKILL Source Raft leader after bilateral Activate",
    );
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(leader) = read_marker_index(&source_leader_file)
                && leader < 3
                && leader != killed_leader
                && source_group.3[leader].try_wait().unwrap().is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("Source quorum must elect a replacement after post-Activate leader SIGKILL");
    let source_root = root
        .path()
        .join("source")
        .join(format!("member-{killed_leader}"));
    let source_addresses = source_group.1.join(";");
    source_group.3[killed_leader] = coordinator_raft_child_process(
        "source",
        killed_leader,
        &source_root,
        &source_addresses,
        &ready,
        &source_group.2,
        &markers,
        &source_grpc_backends[killed_leader],
        &target_grpc,
        &source_cert_dir,
        target_cert_dir.join("ca.pem"),
        Some(candidate_ca.clone()),
        true,
        &source_ack_marker,
        &source_ack_gate,
        Some(999),
    );
    let source_pid = source_group.3[killed_leader].id();
    wait_for_file(
        &ready.join(format!("source-{killed_leader}-{source_pid}.ready")),
        &mut source_group.3,
    )
    .await;
    for (cluster, _, control, children) in &mut groups {
        write_control(control, &format!("verify-coordinator:{expiry}"));
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.coordinator-verified-{member}")),
                children,
            )
            .await;
        }
    }

    // Commit the new leaf identity in both Raft registries, then replace the
    // actual server/client certificates with the candidate-CA-signed identity.
    let leaf_switch_at = chrono::Utc::now().timestamp_millis();
    // The staged 111-second leaf grace puts expiry a few seconds before the
    // persisted 120-second CA overlap deadline, so mTLS traffic can race retirement.
    let identity_expiry = leaf_switch_at + 111_000;
    let identity_to_ca_gap = expiry.saturating_sub(identity_expiry);
    assert!(
        (1_000..=10_000).contains(&identity_to_ca_gap),
        "leaf identity expiry must be shortly before the CA overlap deadline; gap={identity_to_ca_gap}ms"
    );
    for (cluster, _, control, children) in &mut groups {
        write_control(control, &format!("switch-leaf:{leaf_switch_at}"));
        wait_for_file(&markers.join(format!("{cluster}.leaf-switched")), children).await;
        write_control(control, &format!("verify-leaf-switch:{identity_expiry}"));
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.leaf-switch-verified-{member}")),
                children,
            )
            .await;
        }
    }

    for (dir, original_ca) in [
        (&source_cert_dir, ASYMMETRIC_SOURCE_CA),
        (&target_cert_dir, ASYMMETRIC_TARGET_CA),
    ] {
        let mut overlap_roots = original_ca.to_vec();
        overlap_roots.extend_from_slice(ROTATION_CA);
        dataspool::federation::validate_trust_bundle(std::str::from_utf8(&overlap_roots).unwrap())
            .unwrap();
        std::fs::write(dir.join("ca.pem"), overlap_roots).unwrap();
        for (name, bytes) in [
            ("server.pem", ROTATION_SERVER_CERT),
            ("server.key.pem", ROTATION_SERVER_KEY),
            ("client.pem", ROTATION_OLD_CERT),
            ("client.key.pem", ROTATION_OLD_KEY),
        ] {
            std::fs::write(dir.join(name), bytes).unwrap();
        }
    }

    // Roll every Raft member to reload the new TLS leaf and dual-root trust
    // bundle. Per-member gRPC listeners sit behind a TLS pass-through proxy,
    // which always routes new connections to the current Raft leader.
    for (cluster, addresses, control, children) in &mut groups {
        for member in 0..3 {
            let old_leader = read_marker_index(&markers.join(format!("{cluster}.leader")));
            assert_sigkill(
                &mut children[member],
                "reload rotated TLS identity on Raft member",
            );
            if old_leader == Some(member) {
                tokio::time::timeout(Duration::from_secs(20), async {
                    loop {
                        if read_marker_index(&markers.join(format!("{cluster}.leader")))
                            .is_some_and(|leader| leader != member)
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(40)).await;
                    }
                })
                .await
                .expect("Raft quorum must elect a leader during rolling TLS reload");
            }
            let member_root = root
                .path()
                .join(cluster.as_str())
                .join(format!("member-{member}"));
            let address_list = addresses.join(";");
            let (grpc_addr, peer_grpc_addr, cert_dir, peer_ca, ack_marker, ack_gate) =
                if cluster == "source" {
                    (
                        &source_grpc_backends[member],
                        &target_grpc,
                        &source_cert_dir,
                        target_cert_dir.join("ca.pem"),
                        &source_ack_marker,
                        &source_ack_gate,
                    )
                } else {
                    (
                        &target_grpc_backends[member],
                        &source_grpc,
                        &target_cert_dir,
                        source_cert_dir.join("ca.pem"),
                        &target_ack_marker,
                        &target_ack_gate,
                    )
                };
            children[member] = coordinator_raft_child_process(
                cluster,
                member,
                &member_root,
                &address_list,
                &ready,
                control,
                &markers,
                grpc_addr,
                peer_grpc_addr,
                cert_dir,
                peer_ca,
                Some(candidate_ca.clone()),
                true,
                ack_marker,
                ack_gate,
                Some(999),
            );
            let pid = children[member].id();
            wait_for_file(
                &ready.join(format!("{cluster}-{member}-{pid}.ready")),
                children,
            )
            .await;
        }
    }

    // Both old and new leaf identities must authenticate while the dual-root
    // overlap is active; TLS is passed through to the current Raft leader.
    for (endpoint, endpoint_ca, peer_id, old_cert, old_key, peer_dir) in [
        (
            source_grpc.as_str(),
            source_cert_dir.join("ca.pem"),
            "target",
            target_old_client.clone(),
            target_old_client_key.clone(),
            target_cert_dir.clone(),
        ),
        (
            target_grpc.as_str(),
            target_cert_dir.join("ca.pem"),
            "source",
            source_old_client.clone(),
            source_old_client_key.clone(),
            source_cert_dir.clone(),
        ),
    ] {
        let mut old_client = GrpcClient::connect_mtls(
            &format!("https://{endpoint}"),
            &endpoint_ca,
            &old_cert,
            &old_key,
        )
        .await
        .unwrap();
        assert!(
            old_client
                .get_remote_trust_rotation(peer_id, "coordinator-process-rotation")
                .await
                .unwrap()
                .accepted
        );
        let mut new_client = GrpcClient::connect_mtls(
            &format!("https://{endpoint}"),
            &endpoint_ca,
            &peer_dir.join("client.pem"),
            &peer_dir.join("client.key.pem"),
        )
        .await
        .unwrap();
        assert!(
            new_client
                .get_remote_trust_rotation(peer_id, "coordinator-process-rotation")
                .await
                .unwrap()
                .accepted
        );
    }

    // First isolate only Target's Raft group. Source remains quorum-capable and
    // must distinguish a reachable peer gRPC endpoint from a peer group that
    // cannot confirm a quorum-backed state read.
    let target_index = groups.iter().position(|group| group.0 == "target").unwrap();
    let source_index = groups.iter().position(|group| group.0 == "source").unwrap();
    write_control(&groups[target_index].2, "partition-all");
    for member in 0..3 {
        wait_for_file(
            &markers.join(format!("target.partitioned-{member}")),
            &mut groups[target_index].3,
        )
        .await;
    }
    write_control(&groups[source_index].2, "probe-peer-quorum");
    wait_for_file(
        &markers.join("source.peer-quorum-unavailable-diagnosed"),
        &mut groups[source_index].3,
    )
    .await;
    write_control(&groups[target_index].2, "heal-all");
    for member in 0..3 {
        wait_for_file(
            &markers.join(format!("target.partition-healed-{member}")),
            &mut groups[target_index].3,
        )
        .await;
    }

    // The old leaf identity must stop authenticating at its own grace deadline,
    // while the previous CA is still trusted for the remainder of the CA overlap.
    let identity_remaining = identity_expiry - chrono::Utc::now().timestamp_millis();
    if identity_remaining > 0 {
        tokio::time::sleep(Duration::from_millis(identity_remaining as u64 + 100)).await;
    }
    for (endpoint, endpoint_ca, peer_id, old_cert, old_key, new_cert_dir) in [
        (
            source_grpc.as_str(),
            source_cert_dir.join("ca.pem"),
            "target",
            target_old_client.clone(),
            target_old_client_key.clone(),
            target_cert_dir.clone(),
        ),
        (
            target_grpc.as_str(),
            target_cert_dir.join("ca.pem"),
            "source",
            source_old_client.clone(),
            source_old_client_key.clone(),
            source_cert_dir.clone(),
        ),
    ] {
        let mut expired_identity_client = GrpcClient::connect_mtls(
            &format!("https://{endpoint}"),
            &endpoint_ca,
            &old_cert,
            &old_key,
        )
        .await
        .unwrap();
        assert!(
            expired_identity_client
                .get_remote_trust_rotation(peer_id, "coordinator-process-rotation")
                .await
                .is_err(),
            "expired previous leaf identity authenticated while its CA was still in overlap"
        );
        let mut current_identity_client = GrpcClient::connect_mtls(
            &format!("https://{endpoint}"),
            &endpoint_ca,
            &new_cert_dir.join("client.pem"),
            &new_cert_dir.join("client.key.pem"),
        )
        .await
        .unwrap();
        assert!(
            current_identity_client
                .get_remote_trust_rotation(peer_id, "coordinator-process-rotation")
                .await
                .unwrap()
                .accepted
        );
    }

    // Keep real mTLS traffic running from the moment the previous leaf expires
    // until Source commits CA retirement. The old identity must remain rejected
    // throughout the race, while the candidate identity continues to authenticate.
    let retirement_marker = markers.join("source.local-retirement-committed");
    let mut old_identity_race_client = GrpcClient::connect_mtls(
        &format!("https://{source_grpc}"),
        &source_cert_dir.join("ca.pem"),
        &target_old_client,
        &target_old_client_key,
    )
    .await
    .unwrap();
    let old_identity_race_marker = retirement_marker.clone();
    let old_identity_race_endpoint = format!("https://{source_grpc}");
    let old_identity_race_ca = source_cert_dir.join("ca.pem");
    let old_identity_race_cert = target_old_client.clone();
    let old_identity_race_key = target_old_client_key.clone();
    let old_identity_race = tokio::spawn(async move {
        let mut rejected = 0usize;
        while !old_identity_race_marker.exists() {
            match old_identity_race_client
                .get_remote_trust_rotation("target", "coordinator-process-rotation")
                .await
            {
                Ok(response) => assert!(
                    !response.accepted,
                    "previous leaf identity regained authentication during CA retirement"
                ),
                Err(error) => {
                    let message = error.to_string();
                    if message.contains("Unauthenticated") && message.contains("fingerprint") {
                        rejected += 1;
                    } else {
                        assert!(
                            message.contains("transport error")
                                || message.contains("Unavailable")
                                || message.contains("connection reset"),
                            "old-identity race received an unexpected RPC failure: {message}"
                        );
                        // A leader-proxy handoff can close an in-flight HTTP/2
                        // stream. Reconnect below and keep requiring an explicit
                        // fingerprint rejection before the retirement marker.
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            if !old_identity_race_marker.exists() {
                old_identity_race_client = connect_mtls_retry(
                    &old_identity_race_endpoint,
                    &old_identity_race_ca,
                    &old_identity_race_cert,
                    &old_identity_race_key,
                )
                .await;
            }
        }
        rejected
    });
    let mut current_identity_race_client = GrpcClient::connect_mtls(
        &format!("https://{source_grpc}"),
        &source_cert_dir.join("ca.pem"),
        &target_cert_dir.join("client.pem"),
        &target_cert_dir.join("client.key.pem"),
    )
    .await
    .unwrap();
    let current_identity_race_marker = retirement_marker.clone();
    let current_identity_race_endpoint = format!("https://{source_grpc}");
    let current_identity_race_ca = source_cert_dir.join("ca.pem");
    let current_identity_race_cert = target_cert_dir.join("client.pem");
    let current_identity_race_key = target_cert_dir.join("client.key.pem");
    let current_identity_race = tokio::spawn(async move {
        let mut accepted = 0usize;
        while !current_identity_race_marker.exists() {
            match current_identity_race_client
                .get_remote_trust_rotation("target", "coordinator-process-rotation")
                .await
            {
                Ok(response) => {
                    assert!(response.accepted);
                    accepted += 1;
                }
                Err(_) => {
                    // A transient TLS close during a listener handoff is not an
                    // identity rejection. Reconnect and require successful
                    // candidate-identity authentication before the commit marker.
                    current_identity_race_client = connect_mtls_retry(
                        &current_identity_race_endpoint,
                        &current_identity_race_ca,
                        &current_identity_race_cert,
                        &current_identity_race_key,
                    )
                    .await;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        accepted
    });

    // Wait for the persisted CA overlap deadline, not a newly calculated grace period.
    let remaining = expiry - chrono::Utc::now().timestamp_millis();
    if remaining > 0 {
        tokio::time::sleep(Duration::from_millis(remaining as u64 + 100)).await;
    }

    // Commit only Source's local retirement, preserving the valid asymmetric
    // Retiring/Overlap boundary. Both Raft groups then fail over independently.
    let retire_at = chrono::Utc::now().timestamp_millis();
    let source_group = groups.iter_mut().find(|group| group.0 == "source").unwrap();
    write_control(&source_group.2, &format!("retire-local:{retire_at}"));
    wait_for_file(&retirement_marker, &mut source_group.3).await;
    let old_identity_attempts = old_identity_race
        .await
        .expect("old-identity race task must complete");
    let current_identity_accepts = current_identity_race
        .await
        .expect("candidate-identity race task must complete");
    assert!(
        old_identity_attempts > 0,
        "old identity must be exercised during retirement"
    );
    assert!(
        current_identity_accepts > 0,
        "candidate identity must be exercised during retirement"
    );
    for (_, _, control, _) in &mut groups {
        write_control(control, "hold");
    }
    // Now partition both groups. Clear the first Target-only partition markers
    // so the following waits prove that every member applied the second command.
    for (cluster, _, _, _) in &mut groups {
        for member in 0..3 {
            std::fs::remove_file(markers.join(format!("{cluster}.partitioned-{member}"))).ok();
            std::fs::remove_file(markers.join(format!("{cluster}.partition-healed-{member}"))).ok();
        }
    }
    // Neither side may infer the other's retirement state or advance lifecycle
    // state without a quorum.
    for (_, _, control, _) in &mut groups {
        write_control(control, "partition-all");
    }
    for (cluster, _, _, children) in &mut groups {
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.partitioned-{member}")),
                children,
            )
            .await;
        }
    }
    for (cluster, _, control, _) in &mut groups {
        for member in 0..3 {
            std::fs::remove_file(markers.join(format!("{cluster}.retiring-verified-{member}")))
                .ok();
        }
        write_control(control, &format!("verify-retiring:{expiry}"));
    }
    for (cluster, _, _, children) in &mut groups {
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.retiring-verified-{member}")),
                children,
            )
            .await;
        }
    }
    for (_, _, control, _) in &mut groups {
        write_control(control, "heal-all");
    }
    for (cluster, _, _, children) in &mut groups {
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.partition-healed-{member}")),
                children,
            )
            .await;
        }
    }

    let killed_leaders = groups
        .iter()
        .map(|(cluster, _, _, _)| {
            (
                cluster.clone(),
                read_marker_index(&markers.join(format!("{cluster}.leader"))).unwrap(),
            )
        })
        .collect::<Vec<_>>();
    for (cluster, leader) in &killed_leaders {
        let group = groups.iter_mut().find(|group| &group.0 == cluster).unwrap();
        assert_sigkill(
            &mut group.3[*leader],
            &format!("terminate {cluster} leader at bilateral Retiring boundary"),
        );
    }
    for (cluster, killed_leader) in &killed_leaders {
        let group = groups.iter_mut().find(|group| &group.0 == cluster).unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if read_marker_index(&markers.join(format!("{cluster}.leader"))).is_some_and(
                    |leader| {
                        leader != *killed_leader && group.3[leader].try_wait().unwrap().is_none()
                    },
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{cluster} quorum did not elect after leader termination"));
    }
    for (cluster, killed_leader) in &killed_leaders {
        let group = groups.iter_mut().find(|group| &group.0 == cluster).unwrap();
        let member_root = root
            .path()
            .join(cluster.as_str())
            .join(format!("member-{killed_leader}"));
        let address_list = group.1.join(";");
        let (grpc_addr, peer_grpc_addr, cert_dir, peer_ca, ack_marker, ack_gate) =
            if cluster == "source" {
                (
                    &source_grpc_backends[*killed_leader],
                    &target_grpc,
                    &source_cert_dir,
                    target_cert_dir.join("ca.pem"),
                    &source_ack_marker,
                    &source_ack_gate,
                )
            } else {
                (
                    &target_grpc_backends[*killed_leader],
                    &source_grpc,
                    &target_cert_dir,
                    source_cert_dir.join("ca.pem"),
                    &target_ack_marker,
                    &target_ack_gate,
                )
            };
        group.3[*killed_leader] = coordinator_raft_child_process(
            cluster,
            *killed_leader,
            &member_root,
            &address_list,
            &ready,
            &group.2,
            &markers,
            grpc_addr,
            peer_grpc_addr,
            cert_dir,
            peer_ca,
            Some(candidate_ca.clone()),
            true,
            ack_marker,
            ack_gate,
            Some(999),
        );
        let pid = group.3[*killed_leader].id();
        wait_for_file(
            &ready.join(format!("{cluster}-{killed_leader}-{pid}.ready")),
            &mut group.3,
        )
        .await;
        write_control(&group.2, "hold");
    }

    // Start Source-side recovery and pause it after bilateral diagnostics. While
    // that recovery operation is in flight, terminate only Target's current leader,
    // wait for Target quorum failover, and restart the killed member from its store.
    let source_index = groups.iter().position(|group| group.0 == "source").unwrap();
    let target_index = groups.iter().position(|group| group.0 == "target").unwrap();
    let source_control = groups[source_index].2.clone();
    let recovery_gate = markers.join("source.retirement-recovery-proceed");
    std::fs::remove_file(&recovery_gate).ok();
    write_control(&source_control, "recover-retirement");
    wait_for_file(
        &markers.join("source.retirement-recovery-started"),
        &mut groups[source_index].3,
    )
    .await;
    {
        let target_group = &mut groups[target_index];
        let recovery_target_leader = read_marker_index(&markers.join("target.leader")).unwrap();
        assert_sigkill(
            &mut target_group.3[recovery_target_leader],
            "terminate Target leader while Source is executing Retiring recovery",
        );
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if read_marker_index(&markers.join("target.leader")).is_some_and(|leader| {
                    leader != recovery_target_leader
                        && target_group.3[leader].try_wait().unwrap().is_none()
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .expect("Target quorum must elect a replacement during Source recovery");
        let target_root = root
            .path()
            .join("target")
            .join(format!("member-{recovery_target_leader}"));
        target_group.3[recovery_target_leader] = coordinator_raft_child_process(
            "target",
            recovery_target_leader,
            &target_root,
            &target_group.1.join(";"),
            &ready,
            &target_group.2,
            &markers,
            &target_grpc_backends[recovery_target_leader],
            &source_grpc,
            &target_cert_dir,
            source_cert_dir.join("ca.pem"),
            Some(candidate_ca.clone()),
            true,
            &target_ack_marker,
            &target_ack_gate,
            Some(999),
        );
        let target_pid = target_group.3[recovery_target_leader].id();
        wait_for_file(
            &ready.join(format!(
                "target-{recovery_target_leader}-{target_pid}.ready"
            )),
            &mut target_group.3,
        )
        .await;
    }
    std::fs::write(&recovery_gate, b"resume-after-target-leader-restart").unwrap();
    wait_for_file(
        &markers.join("source.retirement-recovered"),
        &mut groups[source_index].3,
    )
    .await;

    for (cluster, _, control, children) in &mut groups {
        write_control(control, &format!("verify-retired:{expiry}"));
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.retired-verified-{member}")),
                children,
            )
            .await;
        }
    }

    // Snapshot every replica after bilateral retirement. The following SIGKILL
    // and restart cycle therefore restores the completed state from each member's
    // durable snapshot rather than relying only on an unpurged command log.
    for (cluster, _, control, children) in &mut groups {
        write_control(control, "snapshot-retired");
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.snapshot-retired-{member}")),
                children,
            )
            .await;
        }
        wait_for_file(
            &markers.join(format!("{cluster}.snapshot-retired-leader")),
            children,
        )
        .await;
    }

    // Remove the old roots from the live TLS listener trust files only after
    // both Raft registries and the bilateral lifecycle have committed cleanup.
    for dir in [&source_cert_dir, &target_cert_dir] {
        std::fs::write(dir.join("ca.pem"), ROTATION_CA).unwrap();
    }
    for (cluster, addresses, control, children) in &mut groups {
        for member in 0..3 {
            let old_leader = read_marker_index(&markers.join(format!("{cluster}.leader")));
            assert_sigkill(
                &mut children[member],
                "reload candidate-only CA trust after retirement",
            );
            if old_leader == Some(member) {
                tokio::time::timeout(Duration::from_secs(20), async {
                    loop {
                        if read_marker_index(&markers.join(format!("{cluster}.leader")))
                            .is_some_and(|leader| leader != member)
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(40)).await;
                    }
                })
                .await
                .expect("Raft quorum must elect a leader during candidate-only trust reload");
            }
            let member_root = root
                .path()
                .join(cluster.as_str())
                .join(format!("member-{member}"));
            let address_list = addresses.join(";");
            let (grpc_addr, peer_grpc_addr, cert_dir, peer_ca, ack_marker, ack_gate) =
                if cluster == "source" {
                    (
                        &source_grpc_backends[member],
                        &target_grpc,
                        &source_cert_dir,
                        target_cert_dir.join("ca.pem"),
                        &source_ack_marker,
                        &source_ack_gate,
                    )
                } else {
                    (
                        &target_grpc_backends[member],
                        &source_grpc,
                        &target_cert_dir,
                        source_cert_dir.join("ca.pem"),
                        &target_ack_marker,
                        &target_ack_gate,
                    )
                };
            children[member] = coordinator_raft_child_process(
                cluster,
                member,
                &member_root,
                &address_list,
                &ready,
                control,
                &markers,
                grpc_addr,
                peer_grpc_addr,
                cert_dir,
                peer_ca,
                Some(candidate_ca.clone()),
                true,
                ack_marker,
                ack_gate,
                Some(999),
            );
            let pid = children[member].id();
            wait_for_file(
                &ready.join(format!("{cluster}-{member}-{pid}.ready")),
                children,
            )
            .await;
        }
    }

    // Every member above was SIGKILLed and restarted from the snapshot-backed
    // RocksDB directory. Re-read the restored state on all replicas and ensure
    // neither the retired CA nor pending/previous trust slots reappear.
    for (cluster, _, control, children) in &mut groups {
        for member in 0..3 {
            std::fs::remove_file(markers.join(format!("{cluster}.retired-verified-{member}"))).ok();
        }
        write_control(control, &format!("verify-retired-after-snapshot:{expiry}"));
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.retired-verified-{member}")),
                children,
            )
            .await;
        }
    }

    for (endpoint, endpoint_ca, peer_id, new_client_dir, old_cert, old_key) in [
        (
            source_grpc.as_str(),
            source_cert_dir.join("ca.pem"),
            "target",
            target_cert_dir.clone(),
            target_old_client.clone(),
            target_old_client_key.clone(),
        ),
        (
            target_grpc.as_str(),
            target_cert_dir.join("ca.pem"),
            "source",
            source_cert_dir.clone(),
            source_old_client.clone(),
            source_old_client_key.clone(),
        ),
    ] {
        let mut new_client = GrpcClient::connect_mtls(
            &format!("https://{endpoint}"),
            &endpoint_ca,
            &new_client_dir.join("client.pem"),
            &new_client_dir.join("client.key.pem"),
        )
        .await
        .unwrap();
        assert!(
            new_client
                .get_remote_trust_rotation(peer_id, "coordinator-process-rotation")
                .await
                .unwrap()
                .accepted
        );
        let mut old_client = GrpcClient::connect_mtls(
            &format!("https://{endpoint}"),
            &endpoint_ca,
            &old_cert,
            &old_key,
        )
        .await
        .unwrap();
        assert!(
            old_client
                .get_remote_trust_rotation(peer_id, "coordinator-process-rotation")
                .await
                .is_err(),
            "old CA identity completed an authenticated RPC after retirement"
        );
    }

    for (_, _, _, children) in &mut groups {
        for child in children {
            assert_sigkill(child, "cleanup post-Activate retirement process E2E");
        }
    }
    source_proxy.abort();
    target_proxy.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coordinator_rejects_activation_when_only_one_raft_cluster_committed_barrier() {
    let root = TempDir::new().unwrap();
    let ready = root.path().join("ready");
    let markers = root.path().join("markers");
    let cert_dir = root.path().join("certs");
    std::fs::create_dir_all(&ready).unwrap();
    std::fs::create_dir_all(&markers).unwrap();
    std::fs::create_dir_all(&cert_dir).unwrap();
    for (name, bytes) in [
        ("ca.pem", ROTATION_CA),
        ("server.pem", ROTATION_SERVER_CERT),
        ("server.key.pem", ROTATION_SERVER_KEY),
        ("client.pem", ROTATION_OLD_CERT),
        ("client.key.pem", ROTATION_OLD_KEY),
    ] {
        std::fs::write(cert_dir.join(name), bytes).unwrap();
    }
    let source_grpc = reserve_local_addr();
    let target_grpc = reserve_local_addr();
    let expiry_file = root.path().join("one-sided-expiry.txt");
    let source_ack_marker = root.path().join("one-sided-source-ack.marker");
    let source_ack_gate = root.path().join("one-sided-source-ack.release");
    let target_ack_marker = root.path().join("one-sided-target-ack.marker");
    let target_ack_gate = root.path().join("one-sided-target-ack.release");
    let mut groups = Vec::new();

    for cluster in ["source", "target"] {
        let cluster_root = root.path().join(cluster);
        std::fs::create_dir_all(&cluster_root).unwrap();
        let addresses = (0..3).map(|_| reserve_local_addr()).collect::<Vec<_>>();
        let address_list = addresses.join(";");
        let control = root.path().join(format!("{cluster}.one-sided.control"));
        let mut children = Vec::new();
        for member in 0..3 {
            let member_root = cluster_root.join(format!("member-{member}"));
            std::fs::create_dir_all(&member_root).unwrap();
            children.push(coordinator_raft_child_process(
                cluster,
                member,
                &member_root,
                &address_list,
                &ready,
                &control,
                &markers,
                if cluster == "source" {
                    &source_grpc
                } else {
                    &target_grpc
                },
                if cluster == "source" {
                    &target_grpc
                } else {
                    &source_grpc
                },
                &cert_dir,
                cert_dir.join("ca.pem"),
                None,
                false,
                if cluster == "source" {
                    &source_ack_marker
                } else {
                    &target_ack_marker
                },
                if cluster == "source" {
                    &source_ack_gate
                } else {
                    &target_ack_gate
                },
                None,
            ));
        }
        groups.push((cluster.to_string(), addresses, control, children));
    }

    for (cluster, _, _, children) in &mut groups {
        for member in 0..3 {
            wait_for_file(&ready.join(format!("{cluster}-{member}.ready")), children).await;
        }
        wait_for_file(&markers.join(format!("{cluster}.leader")), children).await;
    }
    for (cluster, _, control, children) in &mut groups {
        write_control(control, "seed-one-sided-barrier");
        wait_for_file(
            &markers.join(format!("{cluster}.one-sided-barrier-seeded")),
            children,
        )
        .await;
    }

    let rejection_marker = root.path().join("one-sided-authorization-rejected.marker");
    let mut coordinator = coordinator_process_child(
        "authorize-one-sided",
        &format!("https://{source_grpc}"),
        &format!("https://{target_grpc}"),
        &cert_dir,
        &cert_dir,
        &expiry_file,
        &rejection_marker,
    );
    wait_for_file(&rejection_marker, std::slice::from_mut(&mut coordinator)).await;
    let status = coordinator
        .wait()
        .expect("wait for one-sided authorization coordinator");
    assert!(
        status.success(),
        "coordinator negative test failed: {status}"
    );

    for (cluster, _, control, children) in &mut groups {
        write_control(control, "verify-one-sided-barrier");
        for member in 0..3 {
            wait_for_file(
                &markers.join(format!("{cluster}.one-sided-barrier-verified-{member}")),
                children,
            )
            .await;
        }
    }

    for (_, _, _, children) in &mut groups {
        for child in children {
            assert_sigkill(child, "cleanup one-sided activation-barrier Raft process");
        }
    }
    eprintln!(
        "PASS: six Raft members preserved the one-sided ActivationBarrier without activating either CA"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn operator_browser_recovers_bilateral_rotation_after_api_sigkill_and_reads_both_raft_audits()
{
    if std::env::var_os("DATASPOOL_TRUST_HA_CHILD").is_some() {
        run_six_member_child().await;
        return;
    }

    let root = TempDir::new().unwrap();
    let ready = root.path().join("ready");
    let markers = root.path().join("markers");
    std::fs::create_dir_all(&ready).unwrap();
    std::fs::create_dir_all(&markers).unwrap();
    let source_certs = root.path().join("source-certs");
    let target_certs = root.path().join("target-certs");
    std::fs::create_dir_all(&source_certs).unwrap();
    std::fs::create_dir_all(&target_certs).unwrap();
    for (dir, files) in [
        (
            &source_certs,
            [
                ("ca.pem", ASYMMETRIC_SOURCE_CA),
                ("server.pem", ASYMMETRIC_SOURCE_CERT),
                ("server.key.pem", ASYMMETRIC_SOURCE_KEY),
                ("client.pem", ASYMMETRIC_SOURCE_CLIENT),
                ("client.key.pem", ASYMMETRIC_SOURCE_CLIENT_KEY),
            ],
        ),
        (
            &target_certs,
            [
                ("ca.pem", ASYMMETRIC_TARGET_CA),
                ("server.pem", ASYMMETRIC_TARGET_CERT),
                ("server.key.pem", ASYMMETRIC_TARGET_KEY),
                ("client.pem", ASYMMETRIC_TARGET_CLIENT),
                ("client.key.pem", ASYMMETRIC_TARGET_CLIENT_KEY),
            ],
        ),
    ] {
        for (name, bytes) in files {
            std::fs::write(dir.join(name), bytes).unwrap();
        }
    }
    let source_local_candidate = root.path().join("source-local-candidate-ca.pem");
    let source_peer_candidate = root.path().join("source-peer-candidate-ca.pem");
    let target_local_candidate = root.path().join("target-local-candidate-ca.pem");
    let target_peer_candidate = root.path().join("target-peer-candidate-ca.pem");
    let source_ca_pem = std::fs::read(source_certs.join("ca.pem")).unwrap();
    let target_ca_pem = std::fs::read(target_certs.join("ca.pem")).unwrap();
    std::fs::write(
        &source_local_candidate,
        [&source_ca_pem[..], &target_ca_pem[..]].concat(),
    )
    .unwrap();
    std::fs::write(
        &source_peer_candidate,
        [&target_ca_pem[..], &source_ca_pem[..]].concat(),
    )
    .unwrap();
    std::fs::write(
        &target_local_candidate,
        [&target_ca_pem[..], &source_ca_pem[..]].concat(),
    )
    .unwrap();
    std::fs::write(
        &target_peer_candidate,
        [&source_ca_pem[..], &target_ca_pem[..]].concat(),
    )
    .unwrap();
    let source_grpc = reserve_local_addr();
    let target_grpc = reserve_local_addr();
    let source_http = reserve_local_addr();
    let target_http = reserve_local_addr();
    let source_http = format!("127.0.0.1:{}", source_http.rsplit(':').next().unwrap());
    let target_http = format!("127.0.0.1:{}", target_http.rsplit(':').next().unwrap());
    let source_http_ready = root.path().join("source-http.ready");
    let target_http_ready = root.path().join("target-http.ready");
    let crash_marker = root.path().join("source-api-crashed-after-audit.marker");
    let token = "browser-operator-token-for-bilateral-recovery-e2e-0123456789";
    let mut groups = Vec::new();
    for cluster in ["source", "target"] {
        let cluster_root = root.path().join(cluster);
        std::fs::create_dir_all(&cluster_root).unwrap();
        let addresses = (0..3).map(|_| reserve_local_addr()).collect::<Vec<_>>();
        let address_list = addresses.join(";");
        let control = root.path().join(format!("{cluster}.control"));
        let mut children = Vec::new();
        for member in 0..3 {
            let member_root = cluster_root.join(format!("member-{member}"));
            std::fs::create_dir_all(&member_root).unwrap();
            let (
                grpc,
                peer_grpc,
                cert_dir,
                peer_ca,
                local_candidate,
                peer_candidate,
                ack_marker,
                ack_gate,
            ) = if cluster == "source" {
                (
                    &source_grpc,
                    &target_grpc,
                    &source_certs,
                    target_certs.join("ca.pem"),
                    &source_local_candidate,
                    &source_peer_candidate,
                    root.path().join("source-ack.marker"),
                    root.path().join("source-ack.gate"),
                )
            } else {
                (
                    &target_grpc,
                    &source_grpc,
                    &target_certs,
                    source_certs.join("ca.pem"),
                    &target_local_candidate,
                    &target_peer_candidate,
                    root.path().join("target-ack.marker"),
                    root.path().join("target-ack.gate"),
                )
            };
            children.push(operator_ui_raft_child_process(
                cluster,
                member,
                &member_root,
                &address_list,
                &ready,
                &control,
                &markers,
                grpc,
                peer_grpc,
                cert_dir,
                &peer_ca,
                local_candidate,
                peer_candidate,
                &ack_marker,
                &ack_gate,
                token,
                &source_http,
                &target_http,
                &source_http_ready,
                &target_http_ready,
                &crash_marker,
            ));
        }
        groups.push((cluster.to_string(), addresses, control, children));
    }
    for (cluster, _, _, children) in &mut groups {
        for member in 0..3 {
            wait_for_file(&ready.join(format!("{cluster}-{member}.ready")), children).await;
        }
        wait_for_file(&markers.join(format!("{cluster}.leader")), children).await;
    }
    wait_for_file(&source_http_ready, &mut groups[0].3).await;
    wait_for_file(&target_http_ready, &mut groups[1].3).await;

    for (cluster, _, control, children) in &mut groups {
        write_control(control, "seed:operator-browser-e2e");
        wait_for_file(
            &markers.join(format!("{cluster}.coordinator-seeded")),
            children,
        )
        .await;
    }
    // Do not replay the one-time seed command when a Raft member is restarted
    // after the browser-driven recovery. The persistent rotation is now live.
    for (_, _, control, _) in &mut groups {
        write_control(control, "hold");
    }

    // Validate both independent CA roots and force authenticated RPCs in both
    // directions; constructing a lazy gRPC channel alone is not a TLS proof.
    assert_ne!(
        dataspool::federation::validate_trust_bundle(
            std::str::from_utf8(ASYMMETRIC_SOURCE_CA).unwrap()
        )
        .unwrap(),
        dataspool::federation::validate_trust_bundle(
            std::str::from_utf8(ASYMMETRIC_TARGET_CA).unwrap()
        )
        .unwrap(),
        "Source and Target must use independent CA roots"
    );
    let mut source_to_target = connect_mtls_retry(
        &format!("https://{target_grpc}"),
        &target_certs.join("ca.pem"),
        &source_certs.join("client.pem"),
        &source_certs.join("client.key.pem"),
    )
    .await;
    let source_probe = source_to_target
        .get_remote_trust_rotation("source", "coordinator-process-rotation")
        .await
        .unwrap();
    assert!(
        source_probe.accepted,
        "Source -> Target mTLS identity probe failed: {}",
        source_probe.message
    );
    let mut target_to_source = connect_mtls_retry(
        &format!("https://{source_grpc}"),
        &source_certs.join("ca.pem"),
        &target_certs.join("client.pem"),
        &target_certs.join("client.key.pem"),
    )
    .await;
    let target_probe = target_to_source
        .get_remote_trust_rotation("target", "coordinator-process-rotation")
        .await
        .unwrap();
    assert!(
        target_probe.accepted,
        "Target -> Source mTLS identity probe failed: {}",
        target_probe.message
    );
    drop(source_to_target);
    drop(target_to_source);

    let browser_script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("scripts/smoke_trust_rotation_recovery_browser.mjs");
    let browser_base = format!("http://{source_http}");
    let peer_base = format!("http://{target_http}");
    let mut browser = ProcessCommand::new("node")
        .arg(browser_script)
        .arg(&browser_base)
        .arg(&peer_base)
        .arg(token)
        .arg("browser-operator")
        .arg("coordinator-process-rotation")
        .arg("browser-recovery-commit-crash-0001")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn headless Chrome operator recovery scenario");

    wait_for_file(&crash_marker, std::slice::from_mut(&mut browser)).await;
    let source_api_status = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(status) = groups[0].3[0]
                .try_wait()
                .expect("poll killed Source API process")
            {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Source API/Raft process must exit at the post-audit/pre-response fault boundary");
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        source_api_status.signal(),
        Some(9),
        "Source API process must be SIGKILLed"
    );
    std::fs::remove_file(&source_http_ready).unwrap();
    let source_group = &mut groups[0];
    let source_member_root = root.path().join("source/member-0");
    let source_addresses = source_group.1.join(";");
    source_group.3[0] = operator_ui_raft_child_process(
        "source",
        0,
        &source_member_root,
        &source_addresses,
        &ready,
        &source_group.2,
        &markers,
        &source_grpc,
        &target_grpc,
        &source_certs,
        &target_certs.join("ca.pem"),
        &source_local_candidate,
        &source_peer_candidate,
        &root.path().join("source-ack.marker"),
        &root.path().join("source-ack.gate"),
        token,
        &source_http,
        &target_http,
        &source_http_ready,
        &target_http_ready,
        &crash_marker,
    );
    let restarted_pid = source_group.3[0].id();
    wait_for_file(
        &ready.join(format!("source-0-{restarted_pid}.ready")),
        &mut source_group.3,
    )
    .await;
    wait_for_file(&source_http_ready, &mut source_group.3).await;

    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            if let Some(status) = browser.try_wait().expect("poll Chrome browser E2E") {
                assert!(
                    status.success(),
                    "headless browser E2E exited with {status}"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("browser must refresh the operator UI and verify both Raft audit logs after restart");

    for (_, _, control, children) in &mut groups {
        write_control(control, "hold");
        for child in children {
            if child.try_wait().unwrap().is_none() {
                assert_sigkill(child, "cleanup browser-driven bilateral Raft E2E process");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn federated_trust_rotation_rollback_recovers_after_local_and_remote_ack_loss() {
    if std::env::var_os("DATASPOOL_TRUST_HA_CHILD").is_some() {
        run_six_member_child().await;
        return;
    }
    if std::env::var_os("DATASPOOL_ROLLBACK_COORDINATOR_PHASE").is_some() {
        run_rollback_coordinator_process().await;
        return;
    }

    let root = TempDir::new().unwrap();
    let ready = root.path().join("ready");
    let markers = root.path().join("markers");
    let cert_dir = root.path().join("certs");
    std::fs::create_dir_all(&ready).unwrap();
    std::fs::create_dir_all(&markers).unwrap();
    std::fs::create_dir_all(&cert_dir).unwrap();
    for (name, bytes) in [
        ("ca.pem", ROTATION_CA),
        ("server.pem", ROTATION_SERVER_CERT),
        ("server.key.pem", ROTATION_SERVER_KEY),
        ("client.pem", ROTATION_OLD_CERT),
        ("client.key.pem", ROTATION_OLD_KEY),
    ] {
        std::fs::write(cert_dir.join(name), bytes).unwrap();
    }

    let source_grpc = reserve_local_addr();
    let target_grpc = reserve_local_addr();
    let source_ack_marker = root.path().join("source-rollback-begin-committed.marker");
    let source_ack_gate = root.path().join("source-rollback-begin-ack.release");
    let target_ack_marker = root.path().join("target-rollback-committed.marker");
    let target_ack_gate = root.path().join("target-rollback-ack.release");
    let initial_marker = root.path().join("rollback-coordinator-initial.marker");
    let wrong_reason_marker = root.path().join("rollback-coordinator-wrong-reason.marker");
    let recovered_marker = root.path().join("rollback-coordinator-recovered.marker");
    let mut groups = Vec::new();
    for cluster in ["source", "target"] {
        let cluster_root = root.path().join(cluster);
        std::fs::create_dir_all(&cluster_root).unwrap();
        let addresses = (0..3).map(|_| reserve_local_addr()).collect::<Vec<_>>();
        let address_list = addresses.join(";");
        let control = root.path().join(format!("{cluster}.rollback.control"));
        let mut children = Vec::new();
        for member in 0..3 {
            let member_root = cluster_root.join(format!("member-{member}"));
            std::fs::create_dir_all(&member_root).unwrap();
            let (grpc_addr, peer_grpc_addr, ack_marker, ack_gate, drop_after) =
                if cluster == "source" {
                    (
                        &source_grpc,
                        &target_grpc,
                        &source_ack_marker,
                        &source_ack_gate,
                        0,
                    )
                } else {
                    (
                        &target_grpc,
                        &source_grpc,
                        &target_ack_marker,
                        &target_ack_gate,
                        2,
                    )
                };
            children.push(rollback_raft_child_process(
                cluster,
                member,
                &member_root,
                &address_list,
                &ready,
                &control,
                &markers,
                grpc_addr,
                peer_grpc_addr,
                &cert_dir,
                ack_marker,
                ack_gate,
                drop_after,
            ));
        }
        groups.push((cluster.to_string(), addresses, control, children));
    }
    for (cluster, _, _, children) in &mut groups {
        for member in 0..3 {
            wait_for_file(&ready.join(format!("{cluster}-{member}.ready")), children).await;
        }
        wait_for_file(&markers.join(format!("{cluster}.leader")), children).await;
    }
    for (cluster, _, control, children) in &mut groups {
        write_control(control, "seed-rollback");
        wait_for_file(
            &markers.join(format!("{cluster}.rollback-seeded")),
            children,
        )
        .await;
    }

    let mut initial = rollback_coordinator_process_child(
        "initial",
        &format!("https://{source_grpc}"),
        &format!("https://{target_grpc}"),
        &cert_dir,
        &initial_marker,
    );
    wait_for_file(&source_ack_marker, std::slice::from_mut(&mut initial)).await;
    assert_sigkill(
        &mut initial,
        "SIGKILL coordinator after local BeginRollback commit before ACK",
    );
    std::fs::write(&source_ack_gate, b"release").unwrap();

    let read_snapshot = |endpoint: String, peer_id: &'static str| {
        let ca = cert_dir.join("ca.pem");
        let cert = cert_dir.join("client.pem");
        let key = cert_dir.join("client.key.pem");
        async move {
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    if let Ok(mut client) =
                        GrpcClient::connect_mtls(&endpoint, &ca, &cert, &key).await
                        && let Ok(response) = client
                            .get_remote_trust_rotation(peer_id, "rollback-process-rotation")
                            .await
                        && response.accepted
                        && let Ok(snapshot) = serde_json::from_str::<
                            dataspool::federation::FederatedTrustRotationSnapshot,
                        >(&response.state_json)
                    {
                        return snapshot;
                    }
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
            })
            .await
            .expect("rollback crash-boundary state must be readable")
        }
    };
    let source_after_crash = read_snapshot(format!("https://{source_grpc}"), "target").await;
    let target_after_crash = read_snapshot(format!("https://{target_grpc}"), "source").await;
    assert_eq!(
        source_after_crash.rotation.phase,
        FederatedTrustRotationPhase::RollingBack
    );
    assert_eq!(
        target_after_crash.rotation.phase,
        FederatedTrustRotationPhase::ActivationBarrier
    );
    assert!(
        source_after_crash
            .rotation
            .local_activation_expires_at_ms
            .is_none()
    );
    assert!(
        source_after_crash
            .rotation
            .peer_activation_expires_at_ms
            .is_none()
    );
    assert!(
        target_after_crash
            .rotation
            .local_activation_expires_at_ms
            .is_none()
    );
    assert!(
        target_after_crash
            .rotation
            .peer_activation_expires_at_ms
            .is_none()
    );

    // A new operator reason must not fork the two durable rollback records.
    let mut wrong_reason = rollback_coordinator_process_child(
        "wrong-reason",
        &format!("https://{source_grpc}"),
        &format!("https://{target_grpc}"),
        &cert_dir,
        &wrong_reason_marker,
    );
    wait_for_file(
        &wrong_reason_marker,
        std::slice::from_mut(&mut wrong_reason),
    )
    .await;
    assert!(wrong_reason.wait().unwrap().success());
    let target_after_wrong_reason = read_snapshot(format!("https://{target_grpc}"), "source").await;
    assert_eq!(
        target_after_wrong_reason.rotation.phase,
        FederatedTrustRotationPhase::ActivationBarrier,
        "a changed reason must not start rollback on the peer"
    );

    // Resume once: the peer's BeginRollback commits, then its first local
    // rollback acknowledgement commits but its response is dropped. Kill this
    // coordinator too, preserving the second partial-rollback boundary.
    let first_recovery_marker = root
        .path()
        .join("rollback-coordinator-first-recovery.marker");
    let mut first_recovery = rollback_coordinator_process_child(
        "recover-first",
        &format!("https://{source_grpc}"),
        &format!("https://{target_grpc}"),
        &cert_dir,
        &first_recovery_marker,
    );
    wait_for_file(
        &target_ack_marker,
        std::slice::from_mut(&mut first_recovery),
    )
    .await;
    assert_sigkill(
        &mut first_recovery,
        "SIGKILL coordinator after remote rollback commit before ACK",
    );
    std::fs::write(&target_ack_gate, b"release").unwrap();

    let source_after_remote_crash = read_snapshot(format!("https://{source_grpc}"), "target").await;
    let target_after_remote_crash = read_snapshot(format!("https://{target_grpc}"), "source").await;
    assert_eq!(
        source_after_remote_crash.rotation.phase,
        FederatedTrustRotationPhase::RollingBack
    );
    assert!(source_after_remote_crash.rotation.local_staged);
    assert!(source_after_remote_crash.rotation.peer_staged);
    assert_eq!(
        target_after_remote_crash.rotation.phase,
        FederatedTrustRotationPhase::RollingBack
    );
    assert!(source_after_remote_crash.rotation.rollback_peer_confirmed);
    assert!(target_after_remote_crash.rotation.rollback_peer_confirmed);
    assert!(!target_after_remote_crash.rotation.local_staged);
    assert!(target_after_remote_crash.rotation.peer_staged);
    assert!(
        target_after_remote_crash
            .peer_pending_ca_fingerprint
            .is_none()
    );
    assert!(
        target_after_remote_crash
            .peer_pending_identity_fingerprint
            .is_none()
    );
    assert_eq!(
        target_after_remote_crash
            .peer_active_ca_fingerprint
            .as_deref(),
        Some(OLD_FINGERPRINT_CA)
    );
    assert_eq!(
        target_after_remote_crash.peer_active_identity_fingerprint,
        OLD_FINGERPRINT
    );

    let mut recovered = rollback_coordinator_process_child(
        "recover-final",
        &format!("https://{source_grpc}"),
        &format!("https://{target_grpc}"),
        &cert_dir,
        &recovered_marker,
    );
    wait_for_file(&recovered_marker, std::slice::from_mut(&mut recovered)).await;
    let status = recovered
        .wait()
        .expect("wait for recovered rollback coordinator");
    assert!(
        status.success(),
        "rollback coordinator recovery failed: {status}"
    );

    let source_final = read_snapshot(format!("https://{source_grpc}"), "target").await;
    let target_final = read_snapshot(format!("https://{target_grpc}"), "source").await;
    for snapshot in [&source_final, &target_final] {
        assert_eq!(
            snapshot.rotation.phase,
            FederatedTrustRotationPhase::RolledBack
        );
        assert!(!snapshot.rotation.local_staged && !snapshot.rotation.peer_staged);
        assert!(snapshot.rotation.local_activation_expires_at_ms.is_none());
        assert!(snapshot.rotation.peer_activation_expires_at_ms.is_none());
        assert_eq!(
            snapshot.peer_active_ca_fingerprint.as_deref(),
            Some(OLD_FINGERPRINT_CA)
        );
        assert!(snapshot.peer_pending_ca_fingerprint.is_none());
        assert!(snapshot.peer_previous_ca_fingerprint.is_none());
        assert_eq!(snapshot.peer_active_identity_fingerprint, OLD_FINGERPRINT);
        assert!(snapshot.peer_pending_identity_fingerprint.is_none());
    }
    for (_, _, _, children) in &mut groups {
        for child in children {
            assert!(
                child.try_wait().unwrap().is_none(),
                "rollback must not restart or kill Raft members"
            );
            assert_sigkill(child, "cleanup rollback six-member Raft process");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn federated_certificate_rotation_recovers_after_sigkill_across_both_raft_processes() {
    if std::env::var_os("DATASPOOL_ROTATION_PROCESS_PHASE").is_some() {
        run_child_process().await;
        return;
    }

    let source_root = TempDir::new().unwrap();
    let target_root = TempDir::new().unwrap();
    let source_addr = reserve_local_addr();
    let target_addr = reserve_local_addr();
    let source_grpc_addr = reserve_local_addr();
    let target_grpc_addr = reserve_local_addr();
    let source_stage = source_root.path().join("stage.ready");
    let target_stage = target_root.path().join("stage.ready");
    let mut source = child_process(
        "source",
        "stage",
        source_root.path(),
        &source_addr,
        &source_grpc_addr,
        &source_stage,
    );
    let mut target = child_process(
        "target",
        "stage",
        target_root.path(),
        &target_addr,
        &target_grpc_addr,
        &target_stage,
    );
    wait_for_marker(&source_stage, &mut source).await;
    wait_for_marker(&target_stage, &mut target).await;

    // Stage is durably committed on both independent clusters, but Proof has
    // not happened. Kill both OS processes without running destructors.
    assert_sigkill(&mut source, "crash after Stage before Proof");
    assert_sigkill(&mut target, "crash after Stage before Proof");

    let source_proof = source_root.path().join("proof.ready");
    let target_proof = target_root.path().join("proof.ready");
    let mut source = child_process(
        "source",
        "proof",
        source_root.path(),
        &source_addr,
        &source_grpc_addr,
        &source_proof,
    );
    let mut target = child_process(
        "target",
        "proof",
        target_root.path(),
        &target_addr,
        &target_grpc_addr,
        &target_proof,
    );
    wait_for_marker(&source_proof, &mut source).await;
    wait_for_marker(&target_proof, &mut target).await;

    // Both CA Activate commands and certificate Proof commands are committed.
    // The child has not reported completion to the parent; kill both processes
    // at that commit-before-ack boundary and replay Activate after restart.
    assert_sigkill(&mut source, "crash after Proof commit before ACK");
    assert_sigkill(&mut target, "crash after Proof commit before ACK");

    // Let the protocol's minimum one-minute overlap expire in wall-clock time
    // before testing fresh mTLS reconnects with the old leaf certificate.
    tokio::time::sleep(Duration::from_secs(61)).await;

    // Restart both clusters concurrently from their original durable RocksDB
    // directories and verify the active identity, overlap deadline and replay.
    let source_verified = source_root.path().join("verified.ready");
    let target_verified = target_root.path().join("verified.ready");
    let mut source = child_process(
        "source",
        "verify",
        source_root.path(),
        &source_addr,
        &source_grpc_addr,
        &source_verified,
    );
    let mut target = child_process(
        "target",
        "verify",
        target_root.path(),
        &target_addr,
        &target_grpc_addr,
        &target_verified,
    );
    wait_for_marker(&source_verified, &mut source).await;
    wait_for_marker(&target_verified, &mut target).await;
    let cert_dir = source_root.path().join("client-certs");
    std::fs::create_dir_all(&cert_dir).unwrap();
    let write = |name: &str, bytes: &[u8]| {
        let path = cert_dir.join(name);
        std::fs::write(&path, bytes).unwrap();
        path
    };
    let source_ca = write("source-ca.pem", ASYMMETRIC_SOURCE_CA);
    let target_ca = write("target-ca.pem", ASYMMETRIC_TARGET_CA);
    let source_client = write("source-client.pem", ASYMMETRIC_SOURCE_CLIENT);
    let source_client_key = write("source-client.key.pem", ASYMMETRIC_SOURCE_CLIENT_KEY);
    let target_client = write("target-client.pem", ASYMMETRIC_TARGET_CLIENT);
    let target_client_key = write("target-client.key.pem", ASYMMETRIC_TARGET_CLIENT_KEY);

    let endpoints = [
        (
            format!("https://{source_grpc_addr}"),
            "target-process",
            &source_ca,
            &target_client,
            &target_client_key,
            &source_client,
            &source_client_key,
            ASYMMETRIC_OLD_FINGERPRINT,
        ),
        (
            format!("https://{target_grpc_addr}"),
            "source-process",
            &target_ca,
            &source_client,
            &source_client_key,
            &target_client,
            &target_client_key,
            NEW_FINGERPRINT,
        ),
    ];
    for (endpoint, peer_id, ca, old_cert, old_key, new_cert, new_key, new_fingerprint) in endpoints
    {
        // Each endpoint now trusts a different root. The old peer leaf chains
        // to the previous root and must fail a fresh mTLS handshake.
        match GrpcClient::connect_mtls(&endpoint, ca, old_cert, old_key).await {
            Err(_) => {}
            Ok(mut expired_old) => assert!(
                expired_old
                    .get_remote_task("00000000-0000-0000-0000-000000000001", peer_id)
                    .await
                    .is_err(),
                "expired old CA completed an authenticated RPC to {endpoint}"
            ),
        }

        // The role-specific new peer leaf chains to the endpoint's new active
        // trust root. Proof replay must not extend the previous-CA deadline.
        let mut active_new = connect_mtls_retry(&endpoint, ca, new_cert, new_key).await;
        let replay = active_new
            .prove_federated_certificate_rotation(
                peer_id,
                new_fingerprint,
                if peer_id == "target-process" {
                    "proof-process-source"
                } else {
                    "proof-process-target"
                },
            )
            .await
            .unwrap();
        assert!(replay.accepted, "{}", replay.message);
    }
    assert_sigkill(&mut source, "cleanup recovered source Raft process");
    assert_sigkill(&mut target, "cleanup recovered target Raft process");
}
