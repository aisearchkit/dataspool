// SPDX-License-Identifier: AGPL-3.0-or-later
//
// Dataspool - Hybrid-mode data migration and orchestration platform
// Copyright (C) 2026 Dataspool Contributors

//! Worker pool for concurrent shard execution

use std::sync::Arc;
use tokio::sync::{RwLock, Semaphore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::{ShardClaimer, ShardExecutor};
use crate::error::{DatspoolError, Result};
use crate::raft::RaftNode;
use crate::storage::index::TieredIndexStore;
use crate::storage::kv::KvStore;
use crate::task::store::TaskStore;

/// Resource limits for the worker pool
#[derive(Debug, Clone)]
pub struct ResourceLimits {
    pub max_concurrent_tasks: usize,
    #[allow(dead_code)]
    pub memory_limit_mb: u64,
}

/// Worker pool that manages concurrent shard execution
pub struct WorkerPool<S: KvStore> {
    node_id: String,
    limits: ResourceLimits,
    semaphore: Arc<Semaphore>,
    active_shards: Arc<RwLock<Vec<String>>>,
    task_store: Arc<TaskStore<S>>,
    raft: Arc<RaftNode>,
    claimer: ShardClaimer<S>,
    target_receiver_claimer: ShardClaimer<S>,
    executor: ShardExecutor<S>,
}

impl<S: KvStore + Clone + 'static> WorkerPool<S> {
    pub fn new(
        node_id: String,
        max_concurrent_tasks: usize,
        task_store: Arc<TaskStore<S>>,
        index_store: Arc<RwLock<TieredIndexStore<S>>>,
        raft: Arc<RaftNode>,
    ) -> Result<Self> {
        let executor_raft = raft.clone();
        Ok(Self {
            node_id: node_id.clone(),
            limits: ResourceLimits {
                max_concurrent_tasks,
                memory_limit_mb: 4096, // Default 4GB
            },
            semaphore: Arc::new(Semaphore::new(max_concurrent_tasks)),
            active_shards: Arc::new(RwLock::new(Vec::new())),
            task_store: task_store.clone(),
            raft: raft.clone(),
            claimer: ShardClaimer::new(node_id.clone(), task_store.clone(), raft.clone()),
            target_receiver_claimer: ShardClaimer::new_for_execution_role(
                node_id.clone(),
                task_store.clone(),
                raft,
                crate::task::meta::TaskExecutionRole::TargetReceiver,
            ),
            executor: ShardExecutor::new_with_raft(task_store, index_store, executor_raft),
        })
    }

    /// Start the worker pool main loop. Use run_until_cancelled when the
    /// embedding service needs coordinated shutdown.
    pub async fn run(&mut self) -> Result<()> {
        self.run_until_cancelled(CancellationToken::new()).await
    }

    /// Stop claiming work when cancelled, signal active shard executors, and
    /// wait for their in-flight writes/checkpoints and connection cleanup.
    pub async fn run_until_cancelled(&mut self, shutdown: CancellationToken) -> Result<()> {
        info!("Starting worker pool on node {}", self.node_id);
        let mut workers = JoinSet::new();
        let mut claim_failure_streak = 0_u32;
        let mut prefer_target_receiver = false;

        loop {
            while let Some(joined) = workers.try_join_next() {
                if let Err(error) = joined {
                    warn!("Shard worker task panicked: {}", error);
                }
            }

            tokio::select! {
                _ = shutdown.cancelled() => {
                    info!("Worker pool shutdown requested on node {}", self.node_id);
                    break;
                }
                permit = self.semaphore.clone().acquire_owned() => {
                    let permit = permit.map_err(|e| {
                        DatspoolError::Internal(format!("Semaphore error: {}", e))
                    })?;
                    if shutdown.is_cancelled() {
                        drop(permit);
                        break;
                    }

                    let target_first = prefer_target_receiver;
                    prefer_target_receiver = !prefer_target_receiver;
                    if target_first {
                        match self.target_receiver_claimer.try_claim().await {
                            Ok(Some(lease)) => {
                                spawn_target_receiver_worker(
                                    &mut workers,
                                    lease,
                                    permit,
                                    self.task_store.clone(),
                                    self.raft.clone(),
                                    self.target_receiver_claimer.clone(),
                                    self.active_shards.clone(),
                                    shutdown.child_token(),
                                );
                                continue;
                            }
                            Ok(None) => {}
                            Err(error) => warn!(%error, "TargetReceiver shard claim failed; trying local pipeline"),
                        }
                    }
                    match self.claimer.try_claim().await {
                        Ok(Some(lease)) => {
                            claim_failure_streak = 0;
                            let shard_id = lease.shard_id.to_string();
                            info!(shard_id, fencing_token = lease.fencing_token, expires_at = %lease.expires_at, "Claimed shard with Raft lease");
                            self.active_shards.write().await.push(shard_id.clone());

                            let executor = self.executor.clone();
                            let active_shards = self.active_shards.clone();
                            let shard_id_clone = shard_id.clone();
                            let claimer = self.claimer.clone();
                            let task_store = self.task_store.clone();
                            let worker_shutdown = shutdown.child_token();

                            workers.spawn(async move {
                                let mut lease = lease;
                                let execution_lease = lease.clone();
                                let execution_shard_id = shard_id.clone();
                                let execution_cancel = CancellationToken::new();
                                let worker_cancel = execution_cancel.clone();
                                let mut execution = tokio::spawn(async move {
                                    executor.execute_with_lease(&execution_shard_id, execution_lease, worker_cancel).await
                                });
                                let renew_interval = std::time::Duration::from_secs(8);
                                let mut shutdown_signalled = false;
                                let mut task_stop_signalled = false;
                                loop {
                                    tokio::select! {
                                        result = &mut execution => {
                                            match result {
                                                Err(error) => warn!(%error, "Shard executor task panicked"),
                                                Ok(Err(error)) => warn!(%shard_id, %error, "Shard execution failed"),
                                                Ok(Ok(_)) => {}
                                            }
                                            break;
                                        }
                                        _ = worker_shutdown.cancelled(), if !shutdown_signalled => {
                                            execution_cancel.cancel();
                                            shutdown_signalled = true;
                                        }
                                        _ = tokio::time::sleep(std::time::Duration::from_secs(1)), if !task_stop_signalled => {
                                            let should_stop = match task_store.get_shard(&lease.shard_id).await {
                                                Ok(Some(shard)) => match task_store.get_task(&shard.task_id).await {
                                                    Ok(Some(task)) => task_state_requests_stop(&task.state),
                                                    _ => false,
                                                },
                                                _ => false,
                                            };
                                            if should_stop {
                                                // Signal the executor at its next batch boundary, but keep
                                                // renewing the lease until its checkpoint and release finish.
                                                execution_cancel.cancel();
                                                task_stop_signalled = true;
                                            }
                                        }
                                        _ = tokio::time::sleep(renew_interval) => {
                                            match claimer.renew(&mut lease).await {
                                                Ok(true) => {}
                                                Ok(false) => {
                                                    warn!(%shard_id, fencing_token = lease.fencing_token, "Lease lost; cancelling stale shard worker");
                                                    execution_cancel.cancel();
                                                    break;
                                                }
                                                Err(error) => {
                                                    warn!(%shard_id, %error, "Lease renewal failed; cancelling shard worker");
                                                    execution_cancel.cancel();
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }
                                execution_cancel.cancel();
                                if !execution.is_finished() {
                                    let _ = execution.await;
                                }
                                active_shards.write().await.retain(|id| id != &shard_id_clone);
                                drop(permit);
                            });
                        }
                        Ok(None) => {
                            if !target_first {
                                match self.target_receiver_claimer.try_claim().await {
                                    Ok(Some(lease)) => {
                                        spawn_target_receiver_worker(
                                            &mut workers,
                                            lease,
                                            permit,
                                            self.task_store.clone(),
                                            self.raft.clone(),
                                            self.target_receiver_claimer.clone(),
                                            self.active_shards.clone(),
                                            shutdown.child_token(),
                                        );
                                        continue;
                                    }
                                    Ok(None) => {}
                                    Err(error) => warn!(%error, "TargetReceiver shard claim failed"),
                                }
                            }
                            claim_failure_streak = 0;
                            drop(permit);
                            tokio::select! {
                                _ = shutdown.cancelled() => break,
                                _ = tokio::time::sleep(tokio::time::Duration::from_secs(5)) => {}
                            }
                        }
                        Err(error) => {
                            claim_failure_streak = claim_failure_streak.saturating_add(1);
                            let backoff_ms = 500_u64.saturating_mul(1_u64 << claim_failure_streak.min(4));
                            let backoff = tokio::time::Duration::from_millis(backoff_ms.min(8_000));
                            let leader_id = self.claimer.leader_id().await;
                            warn!(
                                %error,
                                retry_in_ms = backoff.as_millis() as u64,
                                consecutive_failures = claim_failure_streak,
                                leader_id = ?leader_id,
                                "Shard claim failed; retrying through the current Raft leader"
                            );
                            drop(permit);
                            tokio::select! {
                                _ = shutdown.cancelled() => break,
                                _ = tokio::time::sleep(backoff) => {}
                            }
                        }
                    }
                }
            }
        }

        while let Some(joined) = workers.join_next().await {
            if let Err(error) = joined {
                warn!("Shard worker task failed during shutdown: {}", error);
            }
        }

        info!("Worker pool stopped on node {}", self.node_id);
        Ok(())
    }

    /// Get current resource usage
    pub async fn get_usage(&self) -> (usize, usize) {
        let active = self.active_shards.read().await.len();
        (active, self.limits.max_concurrent_tasks)
    }
}

fn spawn_target_receiver_worker<S: KvStore + Clone + 'static>(
    workers: &mut JoinSet<()>,
    lease: super::ShardLease,
    permit: tokio::sync::OwnedSemaphorePermit,
    task_store: Arc<TaskStore<S>>,
    raft: Arc<RaftNode>,
    claimer: ShardClaimer<S>,
    active_shards: Arc<RwLock<Vec<String>>>,
    worker_shutdown: CancellationToken,
) {
    let shard_id = lease.shard_id.to_string();
    info!(
        shard_id,
        fencing_token = lease.fencing_token,
        "Claimed TargetReceiver shard with Raft lease"
    );
    workers.spawn(async move {
        active_shards.write().await.push(shard_id.clone());
        let execution_lease = lease.clone();
        let execution_store = task_store.clone();
        let execution_raft = raft.clone();
        let execution_cancel = CancellationToken::new();
        let worker_cancel = execution_cancel.clone();
        let mut execution = tokio::spawn(async move {
            run_target_receiver_shard(
                execution_store,
                execution_raft,
                execution_lease,
                worker_cancel,
            ).await
        });
        let mut lease = lease;
        let mut shutdown_signalled = false;
        let mut task_stop_signalled = false;
        loop {
            tokio::select! {
                result = &mut execution => {
                    match result {
                        Err(error) => warn!(%error, "TargetReceiver worker task panicked"),
                        Ok(Err(error)) => warn!(%shard_id, %error, "TargetReceiver execution failed"),
                        Ok(Ok(())) => {}
                    }
                    break;
                }
                _ = worker_shutdown.cancelled(), if !shutdown_signalled => {
                    execution_cancel.cancel();
                    shutdown_signalled = true;
                }
                _ = tokio::time::sleep(std::time::Duration::from_secs(1)), if !task_stop_signalled => {
                    let should_stop = match task_store.get_shard(&lease.shard_id).await {
                        Ok(Some(shard)) => match task_store.get_task(&shard.task_id).await {
                            Ok(Some(task)) => task_state_requests_stop(&task.state),
                            _ => false,
                        },
                        _ => false,
                    };
                    if should_stop {
                        execution_cancel.cancel();
                        task_stop_signalled = true;
                    }
                }
                _ = tokio::time::sleep(std::time::Duration::from_secs(8)) => {
                    match claimer.renew(&mut lease).await {
                        Ok(true) => {}
                        Ok(false) => {
                            warn!(%shard_id, fencing_token = lease.fencing_token, "TargetReceiver lease lost; cancelling worker");
                            execution_cancel.cancel();
                            break;
                        }
                        Err(error) => {
                            warn!(%shard_id, %error, "TargetReceiver lease renewal failed; cancelling worker");
                            execution_cancel.cancel();
                            break;
                        }
                    }
                }
            }
        }
        execution_cancel.cancel();
        if !execution.is_finished() {
            let _ = execution.await;
        }
        if let Err(error) = claimer.release(&lease).await {
            warn!(%shard_id, %error, "Unable to release TargetReceiver lease; it will expire naturally");
        }
        active_shards.write().await.retain(|id| id != &shard_id);
        drop(permit);
    });
}

async fn run_target_receiver_shard<S: KvStore + Clone + 'static>(
    task_store: Arc<TaskStore<S>>,
    raft: Arc<crate::raft::RaftNode>,
    lease: super::ShardLease,
    cancellation: CancellationToken,
) -> Result<()> {
    use crate::pipeline::RecordBatch;

    let shard = task_store
        .get_shard(&lease.shard_id)
        .await?
        .ok_or_else(|| DatspoolError::Internal(format!("Shard {} not found", lease.shard_id)))?;
    if shard.task_id.to_string().is_empty() {
        return Err(DatspoolError::Internal(
            "TargetReceiver shard has no task identity".into(),
        ));
    }
    let task = task_store
        .get_task(&shard.task_id)
        .await?
        .ok_or_else(|| DatspoolError::Internal(format!("Task {} not found", shard.task_id)))?;
    if !crate::task::meta::TaskExecutionRole::TargetReceiver.matches(&task.metadata) {
        return Err(DatspoolError::Configuration(
            "TargetReceiver worker cannot execute a task with another execution role".into(),
        ));
    }
    let migration_id = task
        .metadata
        .get("_dataspool_federation_migration_id")
        .ok_or_else(|| {
            DatspoolError::Configuration("TargetReceiver migration ID is missing".into())
        })?;
    let generation = task
        .metadata
        .get("_dataspool_federation_generation")
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| {
            DatspoolError::Configuration("TargetReceiver generation is invalid".into())
        })?;
    let source_cluster = task
        .metadata
        .get("_dataspool_federation_source_cluster")
        .ok_or_else(|| {
            DatspoolError::Configuration("TargetReceiver source cluster is missing".into())
        })?;
    let sink_config: crate::drivers::factory::SinkConfig = serde_json::from_str(&task.sink_config)
        .map_err(|error| {
            DatspoolError::Configuration(format!(
                "Invalid TargetReceiver sink configuration: {error}"
            ))
        })?;
    let mut sink = crate::drivers::factory::create_sink(&sink_config)?;
    sink.connect().await?;

    let result = async {
        loop {
            if cancellation.is_cancelled() {
                break;
            }
            let pending = task_store
                .list_federated_inbox_batches(&task.task_id.to_string(), 32)
                .await?;
            if pending.is_empty() {
                break;
            }
            for (batch_id, payload) in pending {
                if cancellation.is_cancelled() {
                    break;
                }
                if payload.get("batch_id").and_then(serde_json::Value::as_str) != Some(batch_id.as_str())
                    || payload.get("migration_id").and_then(serde_json::Value::as_str) != Some(migration_id.as_str())
                    || payload.get("generation").and_then(serde_json::Value::as_u64) != Some(generation)
                    || payload.get("source_cluster").and_then(serde_json::Value::as_str) != Some(source_cluster.as_str())
                    || payload.get("target_task_id").and_then(serde_json::Value::as_str) != Some(task.task_id.to_string().as_str())
                {
                    return Err(DatspoolError::Configuration(format!("Inbox batch {batch_id} does not match TargetReceiver task identity")));
                }
                let records: Vec<crate::pipeline::Record> = serde_json::from_value(
                    payload.get("records").cloned().ok_or_else(|| DatspoolError::Serialization("Inbox batch records are missing".into()))?
                )?;
                let source_count = payload.get("source_count").and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| DatspoolError::Serialization("Inbox source_count is missing".into()))?;
                if records.is_empty() || source_count != records.len() as u64 {
                    return Err(DatspoolError::Serialization(format!("Inbox batch {batch_id} has an invalid record count")));
                }
                let record_count = records.len();
                let fencing_version = lease.next_sink_version()?;
                let write = sink.write_batch_fenced(
                    RecordBatch::from(records),
                    fencing_version,
                    &lease.shard_id.to_string(),
                    &batch_id,
                ).await?;
                if !write.is_success() || write.success_count != record_count {
                    return Err(DatspoolError::Driver(crate::error::DriverError::DataError(
                        format!("Target sink did not fully deliver inbox batch {batch_id}: expected={record_count}, success={}, failed={}, errors={:?}", write.success_count, write.failed_count, write.errors)
                    )));
                }
                sink.flush().await?;
                let issued_at_ms = chrono::Utc::now().timestamp_millis();
                let request_id = format!("federated-delivered:{}:{batch_id}", task.task_id);
                let response = raft.propose(crate::raft::Command::MarkFederatedBatchDelivered {
                    target_task_id: task.task_id.to_string(),
                    batch_id: batch_id.clone(),
                    shard_id: lease.shard_id.to_string(),
                    node_id: lease.node_id.to_string(),
                    fencing_token: lease.fencing_token,
                    issued_at_ms,
                    request_id,
                    actor: format!("worker:{}", lease.node_id),
                }).await?;
                if !response.success {
                    return Err(DatspoolError::Internal(format!("Raft rejected Delivered commit for batch {batch_id}: {}", response.message)));
                }
                tracing::info!(task_id = %task.task_id, %batch_id, records = record_count, fencing_token = lease.fencing_token, "TargetReceiver durably committed inbox delivery");
            }
        }
        Ok::<(), DatspoolError>(())
    }.await;
    let close_result = sink.close().await;
    result?;
    close_result?;
    Ok(())
}

fn task_state_requests_stop(state: &crate::types::TaskState) -> bool {
    matches!(
        state,
        crate::types::TaskState::Pausing | crate::types::TaskState::Cancelled { .. }
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::index::TieredConfig;
    use crate::storage::rocksdb::RocksDbStore;
    use tempfile::tempdir;

    #[test]
    fn cancellation_signal_propagates_for_pausing_and_cancelled_tasks() {
        assert!(task_state_requests_stop(&crate::types::TaskState::Pausing));
        assert!(task_state_requests_stop(
            &crate::types::TaskState::Cancelled {
                cancelled_at: chrono::Utc::now()
            }
        ));
        assert!(!task_state_requests_stop(
            &crate::types::TaskState::Running {
                started_at: chrono::Utc::now(),
                shard_count: 1
            }
        ));
        assert!(!task_state_requests_stop(&crate::types::TaskState::Paused));
    }

    #[tokio::test]
    async fn worker_pool_exits_when_shutdown_is_cancelled() {
        let dir = tempdir().unwrap();
        let db = RocksDbStore::open(dir.path()).unwrap();
        let task_store = Arc::new(TaskStore::new(db.clone()));
        let raft = crate::raft::RaftNode::new(
            1,
            dir.path().join("raft"),
            (*task_store).clone(),
            crate::raft::default_raft_config(),
            "test-raft-auth-token-0123456789abcdef".to_string(),
        )
        .await
        .unwrap();
        raft.initialize(std::collections::BTreeMap::from([(
            1,
            openraft::BasicNode::new("127.0.0.1:0"),
        )]))
        .await
        .unwrap();
        let index_store = Arc::new(RwLock::new(TieredIndexStore::new(
            TieredConfig::default(),
            Arc::new(db),
        )));
        let mut pool = WorkerPool::new(
            "node-shutdown-test".to_string(),
            1,
            task_store,
            index_store,
            Arc::new(raft),
        )
        .unwrap();
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        pool.run_until_cancelled(shutdown).await.unwrap();
        assert_eq!(pool.get_usage().await.0, 0);
    }
}
