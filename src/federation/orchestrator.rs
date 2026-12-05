// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2026 Dataspool Contributors

//! Leader-driven federated task provisioning and recovery reconciliation.

use std::{path::PathBuf, sync::Arc, time::Duration};

use serde_json::json;
use tracing::{debug, warn};

use crate::{
    CancellationToken, GrpcClient,
    comms::task,
    federation::{
        FederatedClusterStatus, FederatedMigration, MigrationState, MigrationTimeoutPolicy,
    },
    raft::{Command, RaftNode},
    storage::RocksDbStore,
    task::{ShardGenerator, ShardingStrategy, TaskMeta, TaskPriority, TaskStore},
};

#[derive(Clone)]
pub struct FederatedOrchestrator {
    store: Arc<TaskStore<RocksDbStore>>,
    raft: Arc<RaftNode>,
    local_cluster_id: String,
    ca_file: PathBuf,
    certificate_file: PathBuf,
    private_key_file: PathBuf,
    reconcile_interval: Duration,
    operation_lock: Arc<tokio::sync::Mutex<()>>,
}

impl FederatedOrchestrator {
    pub fn new(
        store: Arc<TaskStore<RocksDbStore>>,
        raft: Arc<RaftNode>,
        local_cluster_id: impl Into<String>,
        ca_file: PathBuf,
        certificate_file: PathBuf,
        private_key_file: PathBuf,
    ) -> Self {
        Self {
            store,
            raft,
            local_cluster_id: local_cluster_id.into(),
            ca_file,
            certificate_file,
            private_key_file,
            reconcile_interval: Duration::from_secs(5),
            operation_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    pub async fn run_until_cancelled(&self, shutdown: CancellationToken) {
        let mut interval = tokio::time::interval(self.reconcile_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = interval.tick() => {
                    if let Err(error) = self.reconcile_once().await {
                        warn!(%error, "Federated migration reconciliation failed");
                    }
                }
            }
        }
    }

    /// Only the Raft leader performs remote side effects. Every remote write is
    /// keyed by migration ID and generation so a new leader can safely replay it.
    pub async fn reconcile_once(&self) -> crate::Result<()> {
        let _guard = self.operation_lock.lock().await;
        if self.raft.current_leader().await != Some(self.raft.node_id()) {
            return Ok(());
        }
        self.raft.ensure_linearizable().await?;
        for migration in self.store.list_federated_migrations().await? {
            // A migration is owned by its source cluster. Other clusters may
            // replicate the plan but must not impersonate its orchestrator.
            if migration.source_cluster != self.local_cluster_id {
                continue;
            }
            if let Err(error) = self.reconcile_migration(migration.clone()).await {
                self.mark_target_failure(&migration.target_cluster).await?;
                warn!(migration_id = %migration.migration_id, generation = migration.generation, %error,
                    "Unable to reconcile federated migration; it will be retried");
            }
        }
        Ok(())
    }

    async fn reconcile_migration(&self, migration: FederatedMigration) -> crate::Result<()> {
        if migration.state == MigrationState::Completed {
            return Ok(());
        }
        if matches!(
            migration.state,
            MigrationState::Cancelled | MigrationState::Failed
        ) {
            return self.compensate_terminal_migration(&migration).await;
        }
        if migration.state == MigrationState::Paused {
            return self.pause_remote_task(&migration).await;
        }

        if self.sla_exceeded(&migration) {
            return self.apply_timeout_policy(&migration).await;
        }

        // Recreate or verify the source-side task before touching the Target.
        // CreateTask is keyed by a generation-scoped deterministic request ID, so
        // this also repairs a crash after task creation but before identity persistence.
        if matches!(
            migration.state,
            MigrationState::Preparing | MigrationState::Running | MigrationState::Committing
        ) {
            let source_task_id = self.ensure_source_producer_task(&migration).await?;
            if migration.source_task_id.as_deref() != Some(source_task_id.as_str()) {
                self.save_remote_progress(&migration, Some(source_task_id), None, None, None)
                    .await?;
            }
        }

        match migration.state {
            MigrationState::Planned => {
                self.transition(&migration, MigrationState::Preparing, None, "prepare")
                    .await?;
            }
            MigrationState::Preparing => {
                if let Some(remote_task_id) = migration.remote_task_id.as_deref() {
                    self.control_source_task(&migration, "resume", "resume-source")
                        .await?;
                    let mut peer = self.connect_target(&migration.target_cluster).await?;
                    let request_id = format!(
                        "federation:{}:g{}:resume",
                        migration.migration_id, migration.generation
                    );
                    let response = peer
                        .control_remote_task(
                            remote_task_id,
                            &request_id,
                            &self.local_cluster_id,
                            "resume",
                        )
                        .await?;
                    if !response.success {
                        return Err(crate::DatspoolError::Internal(format!(
                            "Target task resume rejected: {}",
                            response.message
                        )));
                    }
                    self.transition(&migration, MigrationState::Running, None, "resumed")
                        .await?;
                } else {
                    self.provision_remote_task(&migration).await?;
                }
            }
            MigrationState::Running | MigrationState::Committing => {
                self.reconcile_remote_task(&migration).await?;
            }
            MigrationState::Completed
            | MigrationState::Failed
            | MigrationState::Cancelled
            | MigrationState::Paused => {}
        }
        Ok(())
    }

    async fn pause_remote_task(&self, migration: &FederatedMigration) -> crate::Result<()> {
        self.control_source_task(migration, "pause", "pause-source")
            .await?;
        let Some(remote_task_id) = migration.remote_task_id.as_deref() else {
            // A migration paused before target provisioning has no remote side effect.
            return Ok(());
        };
        let mut peer = self.connect_target(&migration.target_cluster).await?;
        let remote = peer
            .get_remote_task(remote_task_id, &self.local_cluster_id)
            .await?
            .ok_or_else(|| {
                crate::DatspoolError::Internal(format!(
                    "Paused migration target task '{remote_task_id}' is missing"
                ))
            })?;
        let remote_state = remote
            .task
            .as_ref()
            .map(|task| task.state.to_ascii_lowercase())
            .unwrap_or_default();
        if matches!(remote_state.as_str(), "completed" | "failed" | "cancelled") {
            // The target crossed a terminal boundary before the pause arrived.
            // Reconcile its durable result instead of trying to pause a terminal task.
            return self.reconcile_remote_task(migration).await;
        }
        let request_id = format!(
            "federation:{}:g{}:pause",
            migration.migration_id, migration.generation
        );
        let response = peer
            .control_remote_task(remote_task_id, &request_id, &self.local_cluster_id, "pause")
            .await?;
        if !response.success {
            return Err(crate::DatspoolError::Internal(format!(
                "Target task pause rejected: {}",
                response.message
            )));
        }
        // Persist the target's observed Paused/Pausing state and latest checkpoint.
        self.reconcile_remote_task(migration).await
    }

    fn sla_exceeded(&self, migration: &FederatedMigration) -> bool {
        // Once the target has prepared its durable commit record, finish the
        // short commit critical section rather than timing out between phases.
        if migration.state == MigrationState::Committing {
            return false;
        }
        let now = chrono::Utc::now().timestamp_millis();
        migration
            .deadline_at_ms
            .is_some_and(|deadline| now >= deadline)
            || migration.execution_budget_ms.is_some_and(|budget| {
                now.saturating_sub(migration.created_at_ms).max(0) as u64 >= budget
            })
            || migration
                .retry_budget
                .is_some_and(|budget| migration.generation > u64::from(budget))
    }

    async fn apply_timeout_policy(&self, migration: &FederatedMigration) -> crate::Result<()> {
        let remote_task_id = migration
            .remote_task_id
            .clone()
            .unwrap_or_else(|| deterministic_remote_task_id(migration));
        let mut peer = self.connect_target(&migration.target_cluster).await?;
        let remote_task_exists = if let Some(remote) = peer
            .get_remote_task(&remote_task_id, &self.local_cluster_id)
            .await?
        {
            if remote
                .task
                .as_ref()
                .is_some_and(|task| task.state.eq_ignore_ascii_case("completed"))
            {
                // The target has crossed the data-write boundary. Finish its durable
                // commit protocol instead of claiming that already-written data was cancelled.
                return self.reconcile_remote_task(migration).await;
            }
            true
        } else {
            false
        };
        if remote_task_exists {
            let action = match migration.timeout_policy {
                MigrationTimeoutPolicy::Pause => "pause",
                MigrationTimeoutPolicy::Cancel | MigrationTimeoutPolicy::Fail => "cancel",
            };
            let request_id = format!(
                "federation:{}:g{}:sla:{}",
                migration.migration_id, migration.generation, action
            );
            if action == "pause" {
                let response = peer
                    .control_remote_task(
                        &remote_task_id,
                        &request_id,
                        &self.local_cluster_id,
                        action,
                    )
                    .await?;
                if !response.success {
                    return Err(crate::DatspoolError::Internal(format!(
                        "Remote SLA action rejected: {}",
                        response.message
                    )));
                }
            } else {
                let response = peer
                    .compensate_remote_migration(
                        &migration.migration_id,
                        migration.generation,
                        &remote_task_id,
                        &request_id,
                        &self.local_cluster_id,
                    )
                    .await?;
                if !response.accepted {
                    return Err(crate::DatspoolError::Internal(format!(
                        "Remote SLA compensation rejected: {}",
                        response.message
                    )));
                }
            }
        }
        let (state, reason) = if migration.state == MigrationState::Committing {
            (
                MigrationState::Failed,
                "SLA budget exceeded during commit; migration failed",
            )
        } else {
            match migration.timeout_policy {
                MigrationTimeoutPolicy::Pause => (
                    MigrationState::Paused,
                    "SLA budget exceeded; remote task paused",
                ),
                MigrationTimeoutPolicy::Cancel => (
                    MigrationState::Cancelled,
                    "SLA budget exceeded; remote task cancelled",
                ),
                MigrationTimeoutPolicy::Fail => (
                    MigrationState::Failed,
                    "SLA budget exceeded; migration failed",
                ),
            }
        };
        self.transition(migration, state, Some(reason.to_string()), "sla-timeout")
            .await
    }

    async fn provision_remote_task(&self, migration: &FederatedMigration) -> crate::Result<()> {
        let mut peer = self.connect_target(&migration.target_cluster).await?;
        if migration.generation > 0 {
            let mut previous = migration.clone();
            previous.generation -= 1;
            let previous_task_id = deterministic_remote_task_id(&previous);
            if peer
                .get_remote_task(&previous_task_id, &self.local_cluster_id)
                .await?
                .is_some()
            {
                let compensation_request = format!(
                    "federation:{}:g{}:retry-compensate",
                    migration.migration_id, previous.generation
                );
                let compensation = peer
                    .compensate_remote_migration(
                        &migration.migration_id,
                        previous.generation,
                        &previous_task_id,
                        &compensation_request,
                        &self.local_cluster_id,
                    )
                    .await?;
                if !compensation.accepted {
                    return Err(crate::DatspoolError::Internal(format!(
                        "Previous generation compensation rejected: {}",
                        compensation.message
                    )));
                }
            }
        }
        let request_id = provision_request_id(migration);
        let mut tags = migration.tags.clone();
        tags.insert(
            "_dataspool_federation_migration_id".into(),
            migration.migration_id.clone(),
        );
        tags.insert(
            "_dataspool_federation_generation".into(),
            migration.generation.to_string(),
        );
        tags.insert(
            "_dataspool_federation_source_cluster".into(),
            self.local_cluster_id.clone(),
        );
        tags.insert(
            crate::task::meta::EXECUTION_ROLE_METADATA_KEY.into(),
            crate::task::meta::EXECUTION_ROLE_TARGET_RECEIVER.into(),
        );
        let request = task::CreateTaskRequest {
            name: if migration.task_name.is_empty() {
                migration.migration_id.clone()
            } else {
                migration.task_name.clone()
            },
            // Receiver tasks intentionally contain no source endpoint or credential.
            // The empty object is the legacy TaskMeta schema's unused source slot.
            source_config: "{}".into(),
            sink_config: migration.sink_config.clone(),
            transform_config: String::new(),
            // Inbox delivery is currently serialized through one TargetReceiver shard.
            // The source-side scan may be partitioned, but the target inbox must have
            // a single lease owner until inbox partition routing is implemented.
            sharding_strategy: serde_json::to_string(&crate::task::ShardingStrategy::None)
                .expect("serializing the unit sharding strategy cannot fail"),
            priority: migration.priority.clamp(0, 3),
            tags,
            request_id,
        };
        let response = peer
            .create_remote_task(request, &self.local_cluster_id)
            .await?;
        if !response.success || response.task_id.is_empty() {
            return Err(crate::DatspoolError::Internal(format!(
                "Target rejected task provisioning: {}",
                response.message
            )));
        }
        self.save_remote_progress(migration, None, Some(response.task_id), None, None)
            .await?;
        if migration.state == MigrationState::Preparing {
            self.transition(migration, MigrationState::Running, None, "provisioned")
                .await?;
        }
        Ok(())
    }

    async fn reconcile_remote_task(&self, migration: &FederatedMigration) -> crate::Result<()> {
        let Some(remote_task_id) = migration.remote_task_id.as_deref() else {
            return self.provision_remote_task(migration).await;
        };
        let mut peer = self.connect_target(&migration.target_cluster).await?;
        if let Some(source_task_id) = migration.source_task_id.as_deref() {
            let parsed_source_id: crate::types::TaskId =
                source_task_id.parse().map_err(|error| {
                    crate::DatspoolError::Configuration(format!(
                        "Invalid SourceProducer task ID: {error}"
                    ))
                })?;
            let source_complete =
                self.store
                    .get_task(&parsed_source_id)
                    .await?
                    .is_some_and(|task| {
                        matches!(task.state, crate::types::TaskState::Completed { .. })
                    });
            if source_complete {
                let request_id = format!(
                    "federated-source-complete:{remote_task_id}:{}",
                    migration.generation
                );
                let completion = peer
                    .complete_remote_source(
                        &migration.migration_id,
                        migration.generation,
                        remote_task_id,
                        &request_id,
                        &self.local_cluster_id,
                    )
                    .await?;
                if !completion.accepted {
                    debug!(migration_id = %migration.migration_id, message = %completion.message,
                        "TargetReceiver has not drained every durable inbox batch; source completion will be retried");
                }
            }
        }
        let Some(response) = peer
            .get_remote_task(remote_task_id, &self.local_cluster_id)
            .await?
        else {
            // A target-side data loss or incomplete restore is repaired by replaying
            // the same generation-scoped CreateTask idempotency key.
            return self.provision_remote_task(migration).await;
        };
        let info = response.task.ok_or_else(|| {
            crate::DatspoolError::Internal("Target returned an empty task record".into())
        })?;
        let checkpoints: Vec<serde_json::Value> = response.shards.into_iter().map(|shard| json!({
            "shard_id": shard.shard_id,
            "state": shard.state,
            "assigned_node": shard.assigned_node,
            "processed_records": shard.processed_records,
            "processed_bytes": shard.processed_bytes,
            "fencing_token": shard.fencing_token,
            "lease_expires_at": shard.lease_expires_at.map(|v| json!({"seconds": v.seconds, "nanos": v.nanos})),
            "checkpoint": shard.checkpoint,
            "updated_at": shard.updated_at.map(|v| json!({"seconds": v.seconds, "nanos": v.nanos})),
        })).collect();
        let checkpoint = json!({
            "task_id": info.task_id,
            "state": info.state,
            "total_shards": info.total_shards,
            "pending_shards": info.pending_shards,
            "running_shards": info.running_shards,
            "completed_shards": info.completed_shards,
            "failed_shards": info.failed_shards,
            "processed_records": info.processed_records,
            "processed_bytes": info.processed_bytes,
            "elapsed_ms": info.elapsed_ms,
            "throughput_docs_per_sec": info.throughput_docs_per_sec,
            "throughput_bytes_per_sec": info.throughput_bytes_per_sec,
            "nodes": info.nodes.iter().map(|node| json!({
                "node_id": node.node_id,
                "pending_shards": node.pending_shards,
                "running_shards": node.running_shards,
                "completed_shards": node.completed_shards,
                "failed_shards": node.failed_shards,
                "processed_records": node.processed_records,
                "processed_bytes": node.processed_bytes,
                "throughput_docs_per_sec": node.throughput_docs_per_sec,
                "throughput_bytes_per_sec": node.throughput_bytes_per_sec,
            })).collect::<Vec<_>>(),
            "shards": checkpoints,
        });
        let remote_state = info.state.to_ascii_lowercase();
        self.save_remote_progress(
            migration,
            None,
            Some(remote_task_id.to_string()),
            Some(remote_state.clone()),
            Some(checkpoint.clone()),
        )
        .await?;

        match remote_state.as_str() {
            "completed"
                if matches!(
                    &migration.state,
                    MigrationState::Running | MigrationState::Paused
                ) =>
            {
                let request_id = format!(
                    "federation:{}:g{}:prepare-commit",
                    migration.migration_id, migration.generation
                );
                let prepared = peer
                    .prepare_remote_commit(
                        &migration.migration_id,
                        migration.generation,
                        remote_task_id,
                        &request_id,
                        &self.local_cluster_id,
                    )
                    .await?;
                if !prepared.accepted || prepared.state != "prepared" {
                    return Err(crate::DatspoolError::Internal(format!(
                        "Target commit preparation rejected: {}",
                        prepared.message
                    )));
                }
                let mut checkpoint = checkpoint;
                checkpoint["federation_commit_state"] = json!("prepared");
                checkpoint["checkpoint_digest"] = json!(prepared.checkpoint_digest);
                self.save_remote_progress(
                    migration,
                    None,
                    Some(remote_task_id.to_string()),
                    Some("completed".into()),
                    Some(checkpoint),
                )
                .await?;
                self.transition(
                    migration,
                    MigrationState::Committing,
                    None,
                    "target-validated",
                )
                .await?;
            }
            "completed" if migration.state == MigrationState::Committing => {
                let request_id = format!(
                    "federation:{}:g{}:commit",
                    migration.migration_id, migration.generation
                );
                let committed = peer
                    .commit_remote_migration(
                        &migration.migration_id,
                        migration.generation,
                        remote_task_id,
                        &request_id,
                        &self.local_cluster_id,
                    )
                    .await?;
                if !committed.accepted || committed.state != "committed" {
                    return Err(crate::DatspoolError::Internal(format!(
                        "Target distributed commit rejected: {}",
                        committed.message
                    )));
                }
                let mut checkpoint = checkpoint;
                checkpoint["federation_commit_state"] = json!("committed");
                checkpoint["checkpoint_digest"] = json!(committed.checkpoint_digest);
                self.save_remote_progress(
                    migration,
                    None,
                    Some(remote_task_id.to_string()),
                    Some("completed".into()),
                    Some(checkpoint),
                )
                .await?;
                self.transition(
                    migration,
                    MigrationState::Completed,
                    None,
                    "target-committed",
                )
                .await?;
            }
            "failed" => {
                self.transition(
                    migration,
                    MigrationState::Failed,
                    Some("Target migration task failed".into()),
                    "target-failed",
                )
                .await?;
            }
            "cancelled" => {
                self.transition(
                    migration,
                    MigrationState::Cancelled,
                    Some("Target migration task was cancelled".into()),
                    "target-cancelled",
                )
                .await?;
            }
            _ => {
                debug!(migration_id = %migration.migration_id, remote_state, "Federated target task remains active")
            }
        }
        Ok(())
    }

    async fn ensure_source_producer_task(
        &self,
        migration: &FederatedMigration,
    ) -> crate::Result<String> {
        let request_id = format!(
            "federation:{}:g{}:source-provision",
            migration.migration_id, migration.generation
        );
        let task_uuid = uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_URL,
            format!("dataspool:create-task:{request_id}").as_bytes(),
        );
        let mut task = TaskMeta::new(
            if migration.task_name.is_empty() {
                migration.migration_id.clone()
            } else {
                migration.task_name.clone()
            },
            migration.source_config.clone(),
            "{}".into(),
        );
        task.task_id = crate::types::TaskId::from_uuid(task_uuid);
        task.metadata = migration.tags.clone();
        task.metadata.insert(
            crate::task::meta::EXECUTION_ROLE_METADATA_KEY.into(),
            crate::task::meta::EXECUTION_ROLE_SOURCE_PRODUCER.into(),
        );
        task.metadata.insert(
            "_dataspool_federation_migration_id".into(),
            migration.migration_id.clone(),
        );
        task.metadata.insert(
            "_dataspool_federation_generation".into(),
            migration.generation.to_string(),
        );
        task.metadata.insert(
            "_dataspool_federation_peer_cluster".into(),
            migration.target_cluster.clone(),
        );
        task.priority = match migration.priority {
            0 => TaskPriority::Low,
            2 => TaskPriority::High,
            3 => TaskPriority::Critical,
            _ => TaskPriority::Normal,
        };
        task.transform_configs = migration.transform_config.clone();
        let strategy = migration
            .sharding_strategy
            .as_deref()
            .map(serde_json::from_str::<ShardingStrategy>)
            .transpose()
            .map_err(|error| {
                crate::DatspoolError::Configuration(format!(
                    "Invalid federated source sharding strategy: {error}"
                ))
            })?
            .unwrap_or(ShardingStrategy::None);
        task.sharding_config = Some(serde_json::to_string(&strategy)?);
        let shards = ShardGenerator::generate(task.task_id, &strategy, &task.source_config);
        let task_id = task.task_id.to_string();
        let response = self
            .raft
            .propose(Command::CreateTask {
                request_id,
                actor: "federation-orchestrator".into(),
                task: Box::new(task),
                shards,
            })
            .await?;
        if !response.success {
            return Err(crate::DatspoolError::Internal(format!(
                "Source rejected producer task creation: {}",
                response.message
            )));
        }
        Ok(task_id)
    }

    async fn save_remote_progress(
        &self,
        migration: &FederatedMigration,
        source_task_id: Option<String>,
        remote_task_id: Option<String>,
        remote_task_state: Option<String>,
        remote_checkpoint: Option<serde_json::Value>,
    ) -> crate::Result<()> {
        let request_id = format!(
            "federation:{}:g{}:progress:{}",
            migration.migration_id,
            migration.generation,
            chrono::Utc::now().timestamp_millis()
        );
        self.raft
            .propose(Command::UpdateFederatedMigrationProgress {
                migration_id: migration.migration_id.clone(),
                expected_generation: migration.generation,
                source_task_id,
                remote_task_id,
                remote_task_state,
                remote_checkpoint,
                at_ms: chrono::Utc::now().timestamp_millis(),
                request_id,
                actor: "federation-reconciler".into(),
            })
            .await?;
        Ok(())
    }

    async fn transition(
        &self,
        migration: &FederatedMigration,
        next_state: MigrationState,
        error: Option<String>,
        suffix: &str,
    ) -> crate::Result<()> {
        let request_id = format!(
            "federation:{}:g{}:{}",
            migration.migration_id, migration.generation, suffix
        );
        let response = self
            .raft
            .propose(Command::TransitionFederatedMigration {
                migration_id: migration.migration_id.clone(),
                next_state,
                expected_generation: migration.generation,
                at_ms: chrono::Utc::now().timestamp_millis(),
                error,
                request_id,
                actor: "federation-reconciler".into(),
            })
            .await?;
        if !response.success {
            return Err(crate::DatspoolError::Internal(response.message));
        }
        Ok(())
    }

    async fn connect_target(&self, cluster_id: &str) -> crate::Result<GrpcClient> {
        let cluster = self
            .store
            .get_federated_cluster(cluster_id)
            .await?
            .ok_or_else(|| {
                crate::DatspoolError::Configuration(format!(
                    "Federated target '{cluster_id}' is not registered"
                ))
            })?;
        if cluster.status == FederatedClusterStatus::Offline {
            return Err(crate::DatspoolError::Internal(format!(
                "Federated target '{cluster_id}' is offline"
            )));
        }
        let peer = if let Some(bundle) =
            cluster.handshake_trust_bundle(chrono::Utc::now().timestamp_millis())
        {
            GrpcClient::connect_mtls_with_ca_pem(
                &cluster.endpoint,
                bundle.as_bytes(),
                &self.certificate_file,
                &self.private_key_file,
            )
            .await?
        } else {
            GrpcClient::connect_mtls(
                &cluster.endpoint,
                &self.ca_file,
                &self.certificate_file,
                &self.private_key_file,
            )
            .await?
        };
        self.record_target_status(&cluster, FederatedClusterStatus::Healthy)
            .await?;
        Ok(peer)
    }

    async fn mark_target_failure(&self, cluster_id: &str) -> crate::Result<()> {
        if let Some(cluster) = self.store.get_federated_cluster(cluster_id).await? {
            let age = chrono::Utc::now()
                .timestamp_millis()
                .saturating_sub(cluster.last_seen_at_ms);
            let status = if age >= self.reconcile_interval.as_millis() as i64 * 3 {
                FederatedClusterStatus::Offline
            } else {
                FederatedClusterStatus::Degraded
            };
            self.record_target_status(&cluster, status).await?;
        }
        Ok(())
    }

    async fn record_target_status(
        &self,
        cluster: &crate::federation::FederatedCluster,
        status: FederatedClusterStatus,
    ) -> crate::Result<()> {
        let now = chrono::Utc::now().timestamp_millis();
        if cluster.status == status && now.saturating_sub(cluster.last_seen_at_ms) < 15_000 {
            return Ok(());
        }
        let request_id = format!(
            "federation-health:{}:{}:{}",
            cluster.cluster_id,
            match status {
                FederatedClusterStatus::Healthy => "healthy",
                FederatedClusterStatus::Degraded => "degraded",
                FederatedClusterStatus::Offline => "offline",
            },
            now / 15_000
        );
        self.raft
            .propose(Command::HeartbeatFederatedCluster {
                cluster_id: cluster.cluster_id.clone(),
                identity_fingerprint: cluster.identity_fingerprint.clone(),
                status,
                last_seen_at_ms: now,
                request_id,
                actor: "federation-reconciler".into(),
            })
            .await?;
        Ok(())
    }

    async fn control_source_task(
        &self,
        migration: &FederatedMigration,
        action: &str,
        suffix: &str,
    ) -> crate::Result<()> {
        let Some(source_task_id) = migration.source_task_id.as_deref() else {
            return Ok(());
        };
        let task_id: crate::types::TaskId = source_task_id.parse().map_err(|error| {
            crate::DatspoolError::Internal(format!("Invalid SourceProducer task ID: {error}"))
        })?;
        let Some(task) = self.store.get_task(&task_id).await? else {
            return Ok(());
        };
        use crate::types::TaskState;
        let should_control = match action {
            "pause" => matches!(
                task.state,
                TaskState::Pending | TaskState::Running { .. } | TaskState::Pausing
            ),
            "resume" => matches!(task.state, TaskState::Paused | TaskState::Pausing),
            "cancel" => !matches!(
                task.state,
                TaskState::Completed { .. }
                    | TaskState::Failed { .. }
                    | TaskState::Cancelled { .. }
            ),
            _ => false,
        };
        if !should_control {
            return Ok(());
        }
        let response = self
            .raft
            .propose(Command::ControlTask {
                task_id: task_id.to_string(),
                action: action.to_string(),
                request_id: format!(
                    "federation:{}:g{}:{}",
                    migration.migration_id, migration.generation, suffix
                ),
                actor: "federation-orchestrator".into(),
                issued_at_ms: chrono::Utc::now().timestamp_millis(),
            })
            .await?;
        if !response.success {
            return Err(crate::DatspoolError::Internal(format!(
                "SourceProducer {action} rejected: {}",
                response.message
            )));
        }
        Ok(())
    }

    async fn compensate_terminal_migration(
        &self,
        migration: &FederatedMigration,
    ) -> crate::Result<()> {
        self.control_source_task(migration, "cancel", "cancel-source")
            .await?;
        let remote_task_id = migration
            .remote_task_id
            .clone()
            .unwrap_or_else(|| deterministic_remote_task_id(migration));
        let mut peer = self.connect_target(&migration.target_cluster).await?;
        if peer
            .get_remote_task(&remote_task_id, &self.local_cluster_id)
            .await?
            .is_none()
        {
            return Ok(());
        }
        let request_id = format!(
            "federation:{}:g{}:compensate",
            migration.migration_id, migration.generation
        );
        let response = peer
            .compensate_remote_migration(
                &migration.migration_id,
                migration.generation,
                &remote_task_id,
                &request_id,
                &self.local_cluster_id,
            )
            .await?;
        if !response.accepted {
            return Err(crate::DatspoolError::Internal(format!(
                "Remote compensation rejected: {}",
                response.message
            )));
        }
        self.save_remote_progress(
            migration,
            None,
            Some(remote_task_id),
            Some("cancelled".into()),
            None,
        )
        .await
    }
}

fn provision_request_id(migration: &FederatedMigration) -> String {
    format!(
        "federation:{}:g{}:provision",
        migration.migration_id, migration.generation
    )
}

fn deterministic_remote_task_id(migration: &FederatedMigration) -> String {
    uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_URL,
        format!("dataspool:create-task:{}", provision_request_id(migration)).as_bytes(),
    )
    .to_string()
}
