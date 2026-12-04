// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2025 Dataspool Contributors

//! Task and shard metadata storage

use crate::error::Result;
use crate::storage::{KvStore, cf};
use crate::task::{ShardMeta, TaskMeta};
use crate::types::{ShardId, ShardState, TaskId};
use sha2::Digest;

/// Immutable audit record written by the committed Raft state machine.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct AuditEvent {
    pub log_index: u64,
    pub actor: String,
    pub request_id: String,
    pub action: String,
    pub resource_id: String,
    pub from_state: String,
    pub to_state: String,
    pub occurred_at_ms: i64,
    #[serde(default = "default_audit_outcome")]
    pub outcome: String,
    #[serde(default)]
    pub details: Option<String>,
}

fn default_audit_outcome() -> String {
    "committed".to_string()
}

fn applied_raft_log_index_from_bytes(bytes: Option<&[u8]>) -> Result<u64> {
    let Some(bytes) = bytes else {
        return Ok(0);
    };
    let state: serde_json::Value = serde_json::from_slice(bytes)?;
    let Some(last_applied) = state.get("last_applied_log") else {
        // Older test/backup markers used a scalar `last_applied` field.
        // Preserve its monotonic index rather than silently treating it as zero.
        return state
            .get("last_applied")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| crate::error::DatspoolError::Configuration(
                "persisted Raft applied-state marker is missing a valid applied log index; refusing recovery anchor".into(),
            ));
    };
    if last_applied.is_null() {
        return Ok(0);
    }
    last_applied
        .get("index")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| crate::error::DatspoolError::Configuration(
            "persisted Raft applied-state marker has an invalid log index; refusing recovery anchor".into(),
        ))
}

fn applied_raft_log_index(metadata: &[(Vec<u8>, Vec<u8>)]) -> Result<u64> {
    let bytes = metadata
        .iter()
        .find(|(key, _)| key.as_slice() == b"system:raft_applied_state")
        .map(|(_, value)| value.as_slice());
    applied_raft_log_index_from_bytes(bytes)
}

/// Raft-committed proof that this cluster's audit stream is durably archived.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct AuditArchiveCheckpoint {
    pub source_cluster_id: String,
    pub through_log_index: u64,
    pub sha256: String,
    pub manifest_id: String,
    pub recorded_at_ms: i64,
    pub actor: String,
    pub raft_log_index: u64,
}

/// Peer attestation that it has durably retained this source cluster's archive.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct PeerAuditArchiveAck {
    pub source_cluster_id: String,
    pub peer_cluster_id: String,
    pub through_log_index: u64,
    pub sha256: String,
    pub manifest_id: String,
    pub peer_raft_log_index: u64,
    pub acknowledged_at_ms: i64,
    pub actor: String,
    pub raft_log_index: u64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct RetirementRestoreAnchor {
    pub version: u32,
    pub clusters: std::collections::BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub audit_archive_watermarks: std::collections::BTreeMap<String, u64>,
    #[serde(default)]
    pub audit_archive_proofs: std::collections::BTreeMap<String, String>,
    /// Digests of the latest committed auditor trust-key records, including revoked tombstones.
    #[serde(default)]
    pub auditor_trust_proofs: std::collections::BTreeMap<String, String>,
    /// Highest Raft index observed in the auditor trust store and policy.
    #[serde(default)]
    pub auditor_trust_raft_index: u64,
    /// Last applied cluster Raft log index at anchor export time.
    #[serde(default)]
    pub last_raft_log_index: u64,
    /// Digest of the committed auditor policy, including attestation_required.
    #[serde(default)]
    pub auditor_policy_proof: Option<String>,
    pub sha256: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct DisasterRecoveryMetrics {
    pub restore_completed_at_ms: i64,
    pub restore_duration_ms: u64,
    pub lifecycle_unlocked_at_ms: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct AuditArchiveVerification {
    pub source_cluster_id: String,
    pub peer_cluster_id: String,
    pub through_log_index: u64,
    pub manifest_id: String,
    pub sha256: String,
    pub verified_at_ms: i64,
    pub duration_ms: u64,
    pub status: String,
    pub objects_checked: u64,
    pub bytes_checked: u64,
    pub missing_objects: u64,
    pub tampered_objects: u64,
    pub immutable_objects: u64,
    pub watermark_regressed: bool,
    pub error: Option<String>,
    pub request_id: String,
    pub raft_log_index: u64,
    #[serde(default)]
    pub independent_attestation: Option<crate::archive_attestation::IndependentArchiveAttestation>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct AuditArchiveObject {
    /// Primary immutable object URL (used by the Dataspool archive verifier).
    pub url: String,
    pub sha256: String,
    pub size_bytes: u64,
    pub immutable: bool,
    /// Additional independently stored copies. The independent auditor requires
    /// one pinned AWS S3 version and one pinned GCS generation per object.
    #[serde(default)]
    pub replica_urls: Vec<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct AuditArchiveManifest {
    pub version: u32,
    pub source_cluster_id: String,
    pub through_log_index: u64,
    pub sha256: String,
    pub objects: Vec<AuditArchiveObject>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct AuditRetentionPolicy {
    pub local_cluster_id: String,
    pub peer_cluster_id: String,
    pub enabled_at_ms: i64,
    pub enabled_by: String,
    pub raft_log_index: u64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct SnapshotRetirementManifest {
    version: u32,
    sha256: String,
    cluster_count: usize,
    #[serde(default)]
    audit_retention_sha256: String,
    #[serde(default)]
    audit_retention_enabled: bool,
    #[serde(default)]
    auditor_trust_sha256: String,
    #[serde(default)]
    auditor_trust_raft_index: u64,
    #[serde(default)]
    last_raft_log_index: u64,
}

/// Current task-level SLA status. Alerts are derived, never independently persisted.
#[derive(Debug, Clone, serde::Serialize)]
pub struct SlaAlert {
    pub task_id: String,
    pub task_name: String,
    pub state: String,
    pub breached: bool,
    pub elapsed_seconds: u64,
    pub retries: u64,
    pub reasons: Vec<String>,
}

/// Cluster-wide operational counters derived from replicated task and node metadata.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct NodeLoadMetric {
    pub node_id: String,
    pub active_shards: u64,
    pub reserved_memory_mb: u64,
    pub capacity_shards: u64,
    pub memory_capacity_mb: u64,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct OperationalMetrics {
    pub sla_tasks_at_risk: u64,
    pub sla_tasks_breached: u64,
    pub tasks_total: u64,
    pub tasks_pending: u64,
    pub tasks_running: u64,
    pub tasks_paused: u64,
    pub tasks_cancelling: u64,
    pub tasks_cancelled: u64,
    pub tasks_completed: u64,
    pub tasks_failed: u64,
    pub shards_pending: u64,
    pub shards_running: u64,
    pub shards_completed: u64,
    pub shards_failed: u64,
    pub nodes_healthy: u64,
    pub nodes_degraded: u64,
    pub nodes_paused: u64,
    pub nodes_offline: u64,
    pub retries_total: u64,
    pub oldest_pending_seconds: u64,
    pub node_load: Vec<NodeLoadMetric>,
}

/// Replicated application column-family contents included in Raft snapshots.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TaskStoreSnapshot {
    pub metadata: Vec<(Vec<u8>, Vec<u8>)>,
    pub offsets: Vec<(Vec<u8>, Vec<u8>)>,
    pub cache: Vec<(Vec<u8>, Vec<u8>)>,
    pub dead_letters: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Task metadata storage
pub struct TaskStore<S: KvStore> {
    store: S,
}

impl<S: KvStore> std::fmt::Debug for TaskStore<S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("TaskStore").finish_non_exhaustive()
    }
}

impl<S: KvStore + Clone> Clone for TaskStore<S> {
    fn clone(&self) -> Self {
        Self::new(self.store.clone())
    }
}

impl<S: KvStore> TaskStore<S> {
    /// Create a new task store
    pub fn new(store: S) -> Self {
        Self { store }
    }

    /// Borrow the underlying KV store for shard-scoped durable pipeline queues.
    pub fn kv_store(&self) -> &S {
        &self.store
    }

    /// Persist a replicated cluster node record.
    pub async fn save_node(&self, node: &crate::types::NodeMeta) -> Result<()> {
        let key = format!("node:{}", node.node_id);
        self.store
            .put_cf(cf::META, key.as_bytes(), &serde_json::to_vec(node)?)
            .await?;
        Ok(())
    }

    /// Read a replicated cluster node record.
    pub async fn get_node(
        &self,
        node_id: &crate::types::NodeId,
    ) -> Result<Option<crate::types::NodeMeta>> {
        let key = format!("node:{node_id}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|value| serde_json::from_slice(&value).map_err(Into::into))
            .transpose()
    }

    /// List all replicated cluster node records.
    pub async fn list_nodes(&self) -> Result<Vec<crate::types::NodeMeta>> {
        self.store
            .prefix_scan_cf(cf::META, b"node:")
            .await?
            .into_iter()
            .map(|(_, value)| serde_json::from_slice(&value).map_err(Into::into))
            .collect()
    }

    /// Evaluate task-level SLA policies from replicated task metadata.
    /// Supported metadata keys: sla.deadline_at (RFC3339),
    /// sla.max_duration_seconds, and sla.max_retries.
    pub async fn sla_alerts(&self) -> Result<Vec<SlaAlert>> {
        let now = chrono::Utc::now();
        let mut alerts = Vec::new();
        for task in self.list_tasks().await? {
            if matches!(
                task.state,
                crate::types::TaskState::Completed { .. }
                    | crate::types::TaskState::Cancelled { .. }
            ) {
                continue;
            }
            let started = task
                .started_at
                .unwrap_or_else(|| chrono::DateTime::<chrono::Utc>::from(task.created_at));
            let elapsed = (now - started).num_seconds().max(0) as u64;
            let retries: u64 = self
                .list_task_shards(&task.task_id)
                .await?
                .iter()
                .map(|shard| shard.retry_count)
                .sum();
            let mut reasons = Vec::new();
            let mut breached = false;
            if let Some(deadline) = task.metadata.get("sla.deadline_at")
                && let Ok(deadline) = chrono::DateTime::parse_from_rfc3339(deadline)
            {
                if now >= deadline.with_timezone(&chrono::Utc) {
                    reasons.push("deadline_exceeded".to_string());
                    breached = true;
                } else if (deadline.with_timezone(&chrono::Utc) - now).num_minutes() <= 15 {
                    reasons.push("deadline_at_risk".to_string());
                }
            }
            if let Some(limit) = task
                .metadata
                .get("sla.max_duration_seconds")
                .and_then(|v| v.parse::<u64>().ok())
            {
                if elapsed >= limit && limit > 0 {
                    reasons.push("duration_exceeded".to_string());
                    breached = true;
                } else if limit > elapsed && limit - elapsed <= 900 {
                    reasons.push("duration_at_risk".to_string());
                }
            }
            if let Some(limit_ms) = task
                .metadata
                .get("sla.execution_budget_ms")
                .and_then(|v| v.parse::<u64>().ok())
            {
                let elapsed_ms = (now - started).num_milliseconds().max(0) as u64;
                if limit_ms > 0 && elapsed_ms >= limit_ms {
                    reasons.push("execution_budget_exceeded".to_string());
                    breached = true;
                } else if limit_ms > elapsed_ms && limit_ms - elapsed_ms <= 900_000 {
                    reasons.push("execution_budget_at_risk".to_string());
                }
            }
            if let Some(limit) = task
                .metadata
                .get("sla.max_retries")
                .and_then(|v| v.parse::<u64>().ok())
            {
                if retries > limit {
                    reasons.push("retry_budget_exceeded".to_string());
                    breached = true;
                } else if retries == limit && limit > 0 {
                    reasons.push("retry_budget_exhausted".to_string());
                }
            }
            if !reasons.is_empty() {
                alerts.push(SlaAlert {
                    task_id: task.task_id.to_string(),
                    task_name: task.name,
                    state: format!("{:?}", task.state),
                    breached,
                    elapsed_seconds: elapsed,
                    retries,
                    reasons,
                });
            }
        }
        alerts.sort_by(|a, b| {
            b.breached
                .cmp(&a.breached)
                .then_with(|| a.task_id.cmp(&b.task_id))
        });
        Ok(alerts)
    }

    /// Read the newest audit events, newest first.
    pub async fn list_audit_events(&self, limit: usize) -> Result<Vec<AuditEvent>> {
        let mut events: Vec<AuditEvent> = self
            .store
            .prefix_scan_cf(cf::META, b"audit:")
            .await?
            .into_iter()
            .map(|(_, value)| serde_json::from_slice(&value))
            .collect::<std::result::Result<_, _>>()?;
        events.sort_by_key(|event| std::cmp::Reverse(event.log_index));
        events.truncate(limit.clamp(1, 1000));
        Ok(events)
    }

    /// Read a stable cursor page from the global audit stream using RocksDB reverse iteration.
    pub async fn list_audit_events_before(
        &self,
        before_log_index: Option<u64>,
        limit: usize,
    ) -> Result<Vec<AuditEvent>> {
        let cursor = before_log_index.map(|index| format!("audit:{index:020}"));
        let entries = self
            .store
            .prefix_scan_cf_before(
                cf::META,
                b"audit:",
                cursor.as_deref().map(str::as_bytes),
                limit.clamp(1, 200),
            )
            .await?;
        entries
            .into_iter()
            .map(|(_, value)| serde_json::from_slice(&value).map_err(Into::into))
            .collect()
    }

    /// Highest business audit index that must be covered before a CA lifecycle operation.
    pub async fn latest_audit_index_requiring_archive(&self) -> Result<Option<u64>> {
        Ok(self
            .list_all_audit_events()
            .await?
            .into_iter()
            .filter(|event| !event.action.starts_with("audit."))
            .map(|event| event.log_index)
            .max())
    }

    /// Read the complete persisted audit stream for deterministic metric rebuilds.
    pub async fn list_all_audit_events(&self) -> Result<Vec<AuditEvent>> {
        let mut events: Vec<AuditEvent> = self
            .store
            .prefix_scan_cf(cf::META, b"audit:")
            .await?
            .into_iter()
            .map(|(_, value)| serde_json::from_slice(&value))
            .collect::<std::result::Result<_, _>>()?;
        events.sort_by_key(|event| event.log_index);
        Ok(events)
    }

    /// Read every persisted audit event for one exact resource, newest first.
    /// Operational metrics use this unbounded view so their totals do not silently
    /// reset or undercount after the public audit API's 1,000-record page limit.
    pub async fn list_all_audit_events_for_resource(
        &self,
        resource_id: &str,
    ) -> Result<Vec<AuditEvent>> {
        let mut events: Vec<AuditEvent> = self
            .store
            .prefix_scan_cf(cf::META, b"audit:")
            .await?
            .into_iter()
            .map(|(_, value)| serde_json::from_slice(&value))
            .collect::<std::result::Result<_, _>>()?;
        events.retain(|event| event.resource_id == resource_id);
        events.sort_by_key(|event| std::cmp::Reverse(event.log_index));
        Ok(events)
    }

    /// Read a bounded newest-first resource page without scanning older pages.
    pub async fn list_audit_events_for_resource_before(
        &self,
        resource_id: &str,
        before_log_index: Option<u64>,
        limit: usize,
    ) -> Result<Vec<AuditEvent>> {
        let cursor = before_log_index.map(|index| format!("audit:{index:020}"));
        let mut events = Vec::new();
        // Resource filtering is applied to a bounded reverse window. Continue in
        // chunks only when unrelated resources occupy the current global page.
        let mut next = cursor;
        while events.len() < limit.clamp(1, 200) {
            let chunk = self
                .store
                .prefix_scan_cf_before(cf::META, b"audit:", next.as_deref().map(str::as_bytes), 256)
                .await?;
            if chunk.is_empty() {
                break;
            }
            let mut last_scanned_key = None;
            for (key, value) in chunk {
                last_scanned_key = Some(key.to_vec());
                let event: AuditEvent = serde_json::from_slice(&value)?;
                if event.resource_id == resource_id {
                    events.push(event);
                }
                if events.len() == limit.clamp(1, 200) {
                    break;
                }
            }
            next = last_scanned_key.map(|key| String::from_utf8_lossy(&key).into_owned());
            if next.is_none() {
                break;
            }
        }
        Ok(events)
    }

    /// Read a bounded newest-first page of audit events for one exact resource.
    pub async fn list_audit_events_for_resource(
        &self,
        resource_id: &str,
        limit: usize,
    ) -> Result<Vec<AuditEvent>> {
        // Internal idempotency/recovery checks retain the historical 1,000-event
        // search window; public cursor pages remain capped at 200 records.
        let mut events = self.list_all_audit_events_for_resource(resource_id).await?;
        events.truncate(limit.clamp(1, 1000));
        Ok(events)
    }

    pub async fn export_retirement_restore_anchor(&self) -> Result<RetirementRestoreAnchor> {
        let mut clusters = std::collections::BTreeMap::<String, Vec<String>>::new();
        if let Some(bytes) = self
            .store
            .get_cf(cf::META, b"system:retirement_restore_anchor")
            .await?
        {
            clusters = serde_json::from_slice(&bytes)?;
        }
        for cluster in self.list_federated_clusters().await? {
            if !cluster.retired_trust_bundle_fingerprints.is_empty() {
                clusters
                    .entry(cluster.cluster_id)
                    .or_default()
                    .extend(cluster.retired_trust_bundle_fingerprints);
            }
        }
        for fingerprints in clusters.values_mut() {
            fingerprints
                .iter_mut()
                .for_each(|value| *value = value.to_ascii_lowercase());
            fingerprints.sort();
            fingerprints.dedup();
        }
        let mut audit_archive_watermarks: std::collections::BTreeMap<String, u64> = self
            .store
            .get_cf(cf::META, b"system:audit_archive_restore_anchor")
            .await?
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()?
            .unwrap_or_default();
        let mut audit_archive_proofs: std::collections::BTreeMap<String, String> = self
            .store
            .get_cf(cf::META, b"system:audit_archive_restore_proofs")
            .await?
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()?
            .unwrap_or_default();
        for prefix in [
            b"audit_archive:checkpoint:".as_slice(),
            b"audit_archive:peer_ack:".as_slice(),
        ] {
            for (key, value) in self.store.prefix_scan_cf(cf::META, prefix).await? {
                let key = String::from_utf8_lossy(&key).into_owned();
                let watermark = if prefix == b"audit_archive:checkpoint:" {
                    serde_json::from_slice::<AuditArchiveCheckpoint>(&value)?.through_log_index
                } else {
                    serde_json::from_slice::<PeerAuditArchiveAck>(&value)?.through_log_index
                };
                let current_watermark = audit_archive_watermarks.get(&key).copied().unwrap_or(0);
                let digest = sha2::Sha256::digest(&value);
                let digest = digest
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>();
                if watermark > current_watermark {
                    audit_archive_watermarks.insert(key.clone(), watermark);
                    audit_archive_proofs.insert(key, digest);
                } else if watermark == current_watermark {
                    if let Some(previous_digest) = audit_archive_proofs.get(&key) {
                        if previous_digest != &digest {
                            return Err(crate::error::DatspoolError::Configuration(format!(
                                "local audit archive proof anchor does not match the committed record for {key}"
                            )));
                        }
                    } else {
                        audit_archive_proofs.insert(key, digest);
                    }
                }
            }
        }
        for (key, value) in self
            .store
            .prefix_scan_cf(cf::META, b"audit_archive:policy:")
            .await?
        {
            let key = String::from_utf8_lossy(&key).into_owned();
            let digest = sha2::Sha256::digest(&value);
            let digest = digest
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            if let Some(previous) = audit_archive_proofs.get(&key) {
                if previous != &digest {
                    return Err(crate::error::DatspoolError::Configuration(format!(
                        "local audit retention policy proof anchor does not match the committed record for {key}"
                    )));
                }
            } else {
                audit_archive_proofs.insert(key, digest);
            }
        }
        if audit_archive_watermarks
            .keys()
            .any(|key| !audit_archive_proofs.contains_key(key))
        {
            return Err(crate::error::DatspoolError::Configuration(
                "local audit archive watermark anchor is missing its checkpoint/ACK proof digest"
                    .into(),
            ));
        }
        if audit_archive_proofs.keys().any(|key| {
            !audit_archive_watermarks.contains_key(key) && !key.starts_with("audit_archive:policy:")
        }) {
            return Err(crate::error::DatspoolError::Configuration(
                "local audit archive proof anchor contains an orphaned checkpoint/ACK digest"
                    .into(),
            ));
        }
        let mut auditor_trust_proofs = std::collections::BTreeMap::new();
        let mut auditor_trust_raft_index = 0u64;
        for (key, value) in self
            .store
            .prefix_scan_cf(cf::META, b"auditor_trust_key:")
            .await?
        {
            let record: crate::archive_attestation::AuditorTrustKey =
                serde_json::from_slice(&value)?;
            let key = String::from_utf8_lossy(&key).into_owned();
            if key != format!("auditor_trust_key:{}", record.key_id) || record.raft_log_index == 0 {
                return Err(crate::error::DatspoolError::Configuration("auditor trust record identity or Raft index is invalid while exporting recovery anchor".into()));
            }
            auditor_trust_raft_index = auditor_trust_raft_index.max(record.raft_log_index);
            let digest = sha2::Sha256::digest(&value);
            auditor_trust_proofs.insert(
                key,
                digest.iter().map(|byte| format!("{byte:02x}")).collect(),
            );
        }
        let auditor_policy_proof = self
            .store
            .get_cf(cf::META, b"auditor_trust_policy:v1")
            .await?
            .map(|value| {
                let policy: crate::archive_attestation::AuditorTrustPolicy =
                    serde_json::from_slice(&value)?;
                if policy.raft_log_index == 0 {
                    return Err(crate::error::DatspoolError::Configuration(
                        "auditor trust policy has no committed Raft index".into(),
                    ));
                }
                auditor_trust_raft_index = auditor_trust_raft_index.max(policy.raft_log_index);
                let digest = sha2::Sha256::digest(&value);
                Ok::<String, crate::error::DatspoolError>(
                    digest.iter().map(|byte| format!("{byte:02x}")).collect(),
                )
            })
            .transpose()?;
        let applied_state = self
            .store
            .get_cf(cf::META, b"system:raft_applied_state")
            .await?;
        let last_raft_log_index = applied_raft_log_index_from_bytes(
            applied_state.as_deref().map(|value| value.as_ref()),
        )?;
        let canonical = serde_json::to_vec(&(
            clusters.clone(),
            audit_archive_watermarks.clone(),
            audit_archive_proofs.clone(),
            auditor_trust_proofs.clone(),
            auditor_trust_raft_index,
            last_raft_log_index,
            auditor_policy_proof.clone(),
        ))?;
        let digest = sha2::Sha256::digest(canonical);
        Ok(RetirementRestoreAnchor {
            version: 4,
            clusters,
            audit_archive_watermarks,
            audit_archive_proofs,
            auditor_trust_proofs,
            auditor_trust_raft_index,
            last_raft_log_index,
            auditor_policy_proof,
            sha256: digest.iter().map(|byte| format!("{byte:02x}")).collect(),
        })
    }

    pub async fn get_audit_retention_policy(
        &self,
        local_cluster_id: &str,
        peer_cluster_id: &str,
    ) -> Result<Option<AuditRetentionPolicy>> {
        let key = format!("audit_archive:policy:{local_cluster_id}:{peer_cluster_id}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|value| serde_json::from_slice(&value).map_err(Into::into))
            .transpose()
    }

    pub async fn list_audit_retention_policies(&self) -> Result<Vec<AuditRetentionPolicy>> {
        let entries = self
            .store
            .prefix_scan_cf(cf::META, b"audit_archive:policy:")
            .await?;
        let mut proofs: std::collections::BTreeMap<String, String> = self
            .store
            .get_cf(cf::META, b"system:audit_archive_restore_proofs")
            .await?
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()?
            .unwrap_or_default();
        let mut policy_keys = std::collections::BTreeSet::new();
        let mut policies = Vec::with_capacity(entries.len());
        let mut changed = false;
        for (key, value) in entries {
            let policy: AuditRetentionPolicy = serde_json::from_slice(&value)?;
            let key = String::from_utf8_lossy(&key).into_owned();
            let expected_key = format!(
                "audit_archive:policy:{}:{}",
                policy.local_cluster_id, policy.peer_cluster_id
            );
            if key != expected_key {
                return Err(crate::error::DatspoolError::Configuration(
                    "audit retention policy key does not match its committed peer pair".into(),
                ));
            }
            let digest = sha2::Sha256::digest(&value);
            let digest = digest
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            if let Some(previous) = proofs.get(&key) {
                if previous != &digest {
                    return Err(crate::error::DatspoolError::Configuration(format!(
                        "committed audit retention policy proof mismatch for {key}; refusing lifecycle operations"
                    )));
                }
            } else {
                proofs.insert(key.clone(), digest);
                changed = true;
            }
            policy_keys.insert(key);
            policies.push(policy);
        }
        if proofs
            .keys()
            .any(|key| key.starts_with("audit_archive:policy:") && !policy_keys.contains(key))
        {
            return Err(crate::error::DatspoolError::Configuration(
                "a committed audit retention policy is missing from local metadata; refusing lifecycle operations".into(),
            ));
        }
        if changed {
            let mut batch = crate::storage::WriteBatch::new();
            batch.put_cf(
                cf::META,
                b"system:audit_archive_restore_proofs".to_vec(),
                serde_json::to_vec(&proofs)?,
            );
            self.store.write_batch(batch).await?;
        }
        policies.sort_by(|a, b| {
            (&a.local_cluster_id, &a.peer_cluster_id)
                .cmp(&(&b.local_cluster_id, &b.peer_cluster_id))
        });
        Ok(policies)
    }

    pub async fn get_disaster_recovery_metrics(&self) -> Result<Option<DisasterRecoveryMetrics>> {
        let Some(completed) = self
            .store
            .get_cf(cf::META, b"system:dr_restore_completed_at_ms")
            .await?
        else {
            return Ok(None);
        };
        let Some(duration) = self
            .store
            .get_cf(cf::META, b"system:dr_restore_duration_ms")
            .await?
        else {
            return Ok(None);
        };
        let restore_completed_at_ms = serde_json::from_slice(&completed)?;
        let restore_duration_ms = serde_json::from_slice(&duration)?;
        let lifecycle_unlocked_at_ms = self
            .store
            .get_cf(cf::META, b"system:dr_lifecycle_unlocked_at_ms")
            .await?
            .map(|value| serde_json::from_slice(&value))
            .transpose()?;
        Ok(Some(DisasterRecoveryMetrics {
            restore_completed_at_ms,
            restore_duration_ms,
            lifecycle_unlocked_at_ms,
        }))
    }

    pub async fn record_disaster_recovery_unlocked(&self, at_ms: i64) -> Result<()> {
        if self
            .store
            .get_cf(cf::META, b"system:dr_restore_completed_at_ms")
            .await?
            .is_some()
            && self
                .store
                .get_cf(cf::META, b"system:dr_lifecycle_unlocked_at_ms")
                .await?
                .is_none()
        {
            self.store
                .put_cf(
                    cf::META,
                    b"system:dr_lifecycle_unlocked_at_ms",
                    &serde_json::to_vec(&at_ms)?,
                )
                .await?;
        }
        Ok(())
    }

    pub async fn get_audit_archive_verification(
        &self,
        source_cluster_id: &str,
        peer_cluster_id: &str,
    ) -> Result<Option<AuditArchiveVerification>> {
        let key = format!("audit_archive:verification:{source_cluster_id}:{peer_cluster_id}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|value| serde_json::from_slice(&value).map_err(Into::into))
            .transpose()
    }

    pub async fn list_audit_archive_verifications(&self) -> Result<Vec<AuditArchiveVerification>> {
        let mut reports = self
            .store
            .prefix_scan_cf(cf::META, b"audit_archive:verification:")
            .await?
            .into_iter()
            .map(|(_, value)| serde_json::from_slice(&value))
            .collect::<std::result::Result<Vec<AuditArchiveVerification>, _>>()?;
        reports.sort_by(|a, b| {
            (&a.source_cluster_id, &a.peer_cluster_id)
                .cmp(&(&b.source_cluster_id, &b.peer_cluster_id))
        });
        Ok(reports)
    }

    pub async fn build_audit_archive_watermark_anchor_update(
        &self,
        watermark_key: &str,
        watermark: u64,
    ) -> Result<(String, Vec<u8>)> {
        let mut anchors: std::collections::BTreeMap<String, u64> = self
            .store
            .get_cf(cf::META, b"system:audit_archive_restore_anchor")
            .await?
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()?
            .unwrap_or_default();
        anchors
            .entry(watermark_key.to_string())
            .and_modify(|current| *current = (*current).max(watermark))
            .or_insert(watermark);
        Ok((
            "system:audit_archive_restore_anchor".into(),
            serde_json::to_vec(&anchors)?,
        ))
    }

    pub async fn build_audit_archive_proof_anchor_update(
        &self,
        proof_key: &str,
        record: &[u8],
    ) -> Result<(String, Vec<u8>)> {
        let mut proofs: std::collections::BTreeMap<String, String> = self
            .store
            .get_cf(cf::META, b"system:audit_archive_restore_proofs")
            .await?
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()?
            .unwrap_or_default();
        let digest = sha2::Sha256::digest(record);
        proofs.insert(
            proof_key.to_string(),
            digest.iter().map(|byte| format!("{byte:02x}")).collect(),
        );
        Ok((
            "system:audit_archive_restore_proofs".into(),
            serde_json::to_vec(&proofs)?,
        ))
    }

    pub async fn list_audit_archive_checkpoints(&self) -> Result<Vec<AuditArchiveCheckpoint>> {
        self.store
            .prefix_scan_cf(cf::META, b"audit_archive:checkpoint:")
            .await?
            .into_iter()
            .map(|(_, value)| serde_json::from_slice(&value).map_err(Into::into))
            .collect()
    }

    pub async fn list_peer_audit_archive_acks(&self) -> Result<Vec<PeerAuditArchiveAck>> {
        self.store
            .prefix_scan_cf(cf::META, b"audit_archive:peer_ack:")
            .await?
            .into_iter()
            .map(|(_, value)| serde_json::from_slice(&value).map_err(Into::into))
            .collect()
    }

    pub async fn get_audit_archive_checkpoint(
        &self,
        source_cluster_id: &str,
    ) -> Result<Option<AuditArchiveCheckpoint>> {
        let key = format!("audit_archive:checkpoint:{source_cluster_id}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|value| serde_json::from_slice(&value).map_err(Into::into))
            .transpose()
    }

    pub async fn get_peer_audit_archive_ack(
        &self,
        source_cluster_id: &str,
        peer_cluster_id: &str,
    ) -> Result<Option<PeerAuditArchiveAck>> {
        let key = format!("audit_archive:peer_ack:{source_cluster_id}:{peer_cluster_id}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|value| serde_json::from_slice(&value).map_err(Into::into))
            .transpose()
    }

    pub async fn save_audit_archive_checkpoint(
        &self,
        checkpoint: &AuditArchiveCheckpoint,
    ) -> Result<()> {
        let key = format!("audit_archive:checkpoint:{}", checkpoint.source_cluster_id);
        if let Some(previous) = self
            .get_audit_archive_checkpoint(&checkpoint.source_cluster_id)
            .await?
            && (checkpoint.through_log_index < previous.through_log_index
                || (checkpoint.through_log_index == previous.through_log_index
                    && (checkpoint.sha256 != previous.sha256
                        || checkpoint.manifest_id != previous.manifest_id)))
        {
            return Err(crate::error::DatspoolError::Configuration(
                "audit archive checkpoint cannot move backwards or rebind an existing watermark"
                    .into(),
            ));
        }
        let checkpoint_bytes = serde_json::to_vec(checkpoint)?;
        let anchor_update = self
            .build_audit_archive_watermark_anchor_update(&key, checkpoint.through_log_index)
            .await?;
        let proof_update = self
            .build_audit_archive_proof_anchor_update(&key, &checkpoint_bytes)
            .await?;
        let mut batch = crate::storage::WriteBatch::new();
        batch.put_cf(cf::META, key.into_bytes(), checkpoint_bytes);
        batch.put_cf(cf::META, anchor_update.0.into_bytes(), anchor_update.1);
        batch.put_cf(cf::META, proof_update.0.into_bytes(), proof_update.1);
        self.store.write_batch(batch).await?;
        Ok(())
    }

    pub async fn save_peer_audit_archive_ack(&self, ack: &PeerAuditArchiveAck) -> Result<()> {
        let key = format!(
            "audit_archive:peer_ack:{}:{}",
            ack.source_cluster_id, ack.peer_cluster_id
        );
        if let Some(previous) = self
            .get_peer_audit_archive_ack(&ack.source_cluster_id, &ack.peer_cluster_id)
            .await?
            && (ack.through_log_index < previous.through_log_index
                || (ack.through_log_index == previous.through_log_index
                    && (ack.sha256 != previous.sha256 || ack.manifest_id != previous.manifest_id)))
        {
            return Err(crate::error::DatspoolError::Configuration("peer archive acknowledgement cannot move backwards or rebind an existing watermark".into()));
        }
        let ack_bytes = serde_json::to_vec(ack)?;
        let anchor_update = self
            .build_audit_archive_watermark_anchor_update(&key, ack.through_log_index)
            .await?;
        let proof_update = self
            .build_audit_archive_proof_anchor_update(&key, &ack_bytes)
            .await?;
        let mut batch = crate::storage::WriteBatch::new();
        batch.put_cf(cf::META, key.into_bytes(), ack_bytes);
        batch.put_cf(cf::META, anchor_update.0.into_bytes(), anchor_update.1);
        batch.put_cf(cf::META, proof_update.0.into_bytes(), proof_update.1);
        self.store.write_batch(batch).await?;
        Ok(())
    }

    /// Atomically delete archived audit payloads while retaining the request-id tombstone and prune audit event.
    pub async fn prune_audit_events_through_with_audit(
        &self,
        through_log_index: u64,
        request_id: &str,
        payload: &str,
        event: AuditEvent,
    ) -> Result<u64> {
        let entries = self.store.prefix_scan_cf(cf::META, b"audit:").await?;
        let mut batch = crate::storage::WriteBatch::new();
        let mut removed = 0u64;
        for (key, value) in entries {
            let existing: AuditEvent = serde_json::from_slice(&value)?;
            if existing.log_index <= through_log_index {
                batch.delete_cf(cf::META, key);
                removed += 1;
            }
        }
        batch.put_cf(
            cf::META,
            format!("control_request:{request_id}"),
            payload.as_bytes().to_vec(),
        );
        batch.put_cf(
            cf::META,
            format!("audit:{:020}", event.log_index),
            serde_json::to_vec(&event)?,
        );
        self.store.write_batch(batch).await?;
        Ok(removed)
    }

    /// Compute bounded-cardinality operational metrics from the replicated metadata.
    pub async fn operational_metrics(&self) -> Result<OperationalMetrics> {
        let now = chrono::Utc::now();
        let tasks = self.list_tasks().await?;
        let mut metrics = OperationalMetrics {
            tasks_total: tasks.len() as u64,
            ..Default::default()
        };
        let mut active_by_node = std::collections::HashMap::<String, u64>::new();
        let mut active_memory_by_node = std::collections::HashMap::<String, u64>::new();
        for task in tasks {
            match task.state {
                crate::types::TaskState::Pending => metrics.tasks_pending += 1,
                crate::types::TaskState::Running { .. } | crate::types::TaskState::Pausing => {
                    metrics.tasks_running += 1
                }
                crate::types::TaskState::Paused => metrics.tasks_paused += 1,
                crate::types::TaskState::Canceling => metrics.tasks_cancelling += 1,
                crate::types::TaskState::Cancelled { .. } => metrics.tasks_cancelled += 1,
                crate::types::TaskState::Completed { .. } => metrics.tasks_completed += 1,
                crate::types::TaskState::Failed { .. } => metrics.tasks_failed += 1,
            }
            for shard in self.list_task_shards(&task.task_id).await? {
                metrics.retries_total = metrics.retries_total.saturating_add(shard.retry_count);
                if let ShardState::Running { node_id, .. } = &shard.state
                    && shard
                        .lease_expires_at
                        .as_ref()
                        .is_some_and(|expiry| expiry > &now)
                {
                    *active_by_node.entry(node_id.to_string()).or_default() += 1;
                    let reserved_memory = task
                        .metadata
                        .get("requires.memory_mb")
                        .and_then(|value| value.parse::<u64>().ok())
                        .unwrap_or_default();
                    let active_memory = active_memory_by_node
                        .entry(node_id.to_string())
                        .or_default();
                    *active_memory = active_memory.saturating_add(reserved_memory);
                }
                match shard.state {
                    ShardState::Pending => {
                        metrics.shards_pending += 1;
                        let age = now
                            .timestamp_millis()
                            .saturating_sub(
                                chrono::DateTime::<chrono::Utc>::from(shard.created_at)
                                    .timestamp_millis(),
                            )
                            .max(0) as u64
                            / 1000;
                        metrics.oldest_pending_seconds = metrics.oldest_pending_seconds.max(age);
                    }
                    ShardState::Running { .. } => metrics.shards_running += 1,
                    ShardState::Completed { .. } => metrics.shards_completed += 1,
                    ShardState::Failed { .. } => metrics.shards_failed += 1,
                }
            }
        }
        for node in self.list_nodes().await? {
            let capacity_shards = node
                .tags
                .get("capacity.max_concurrent")
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or_default();
            let memory_capacity_mb = node
                .tags
                .get("capacity.memory_mb")
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or_default();
            metrics.node_load.push(NodeLoadMetric {
                node_id: node.node_id.to_string(),
                active_shards: active_by_node
                    .remove(node.node_id.as_str())
                    .unwrap_or_default(),
                reserved_memory_mb: active_memory_by_node
                    .remove(node.node_id.as_str())
                    .unwrap_or_default(),
                capacity_shards,
                memory_capacity_mb,
            });
            match node.status {
                crate::types::NodeStatus::Healthy => metrics.nodes_healthy += 1,
                crate::types::NodeStatus::Degraded => metrics.nodes_degraded += 1,
                crate::types::NodeStatus::Paused => metrics.nodes_paused += 1,
                crate::types::NodeStatus::Offline => metrics.nodes_offline += 1,
            }
        }
        Ok(metrics)
    }

    pub async fn get_federated_cluster(
        &self,
        cluster_id: &str,
    ) -> Result<Option<crate::federation::FederatedCluster>> {
        let key = format!("federated_cluster:{cluster_id}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|v| serde_json::from_slice(&v).map_err(Into::into))
            .transpose()
    }

    pub async fn list_federated_clusters(
        &self,
    ) -> Result<Vec<crate::federation::FederatedCluster>> {
        self.store
            .prefix_scan_cf(cf::META, b"federated_cluster:")
            .await?
            .into_iter()
            .map(|(_, v)| serde_json::from_slice(&v).map_err(Into::into))
            .collect()
    }

    pub async fn get_federated_trust_rotation(
        &self,
        rotation_id: &str,
    ) -> Result<Option<crate::federation::FederatedTrustRotation>> {
        let key = format!("federated_trust_rotation:{rotation_id}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|value| serde_json::from_slice(&value).map_err(Into::into))
            .transpose()
    }

    pub async fn list_federated_trust_rotations(
        &self,
    ) -> Result<Vec<crate::federation::FederatedTrustRotation>> {
        self.store
            .prefix_scan_cf(cf::META, b"federated_trust_rotation:")
            .await?
            .into_iter()
            .map(|(_, value)| serde_json::from_slice(&value).map_err(Into::into))
            .collect()
    }

    pub async fn get_federated_migration(
        &self,
        migration_id: &str,
    ) -> Result<Option<crate::federation::FederatedMigration>> {
        let key = format!("federated_migration:{migration_id}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|v| serde_json::from_slice(&v).map_err(Into::into))
            .transpose()
    }

    pub async fn list_federated_migrations(
        &self,
    ) -> Result<Vec<crate::federation::FederatedMigration>> {
        self.store
            .prefix_scan_cf(cf::META, b"federated_migration:")
            .await?
            .into_iter()
            .map(|(_, v)| serde_json::from_slice(&v).map_err(Into::into))
            .collect()
    }

    pub async fn get_federated_remote_operation(
        &self,
        migration_id: &str,
        generation: u64,
    ) -> Result<Option<crate::federation::FederatedRemoteOperation>> {
        let key = format!("federated_remote_op:{migration_id}:{generation:020}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|value| serde_json::from_slice(&value).map_err(Into::into))
            .transpose()
    }

    pub async fn save_federated_control(
        &self,
        request_id: &str,
        payload: &str,
        key: String,
        value: Vec<u8>,
        audit: Option<AuditEvent>,
    ) -> Result<()> {
        let mut records = vec![(key, value)];
        let event_key = audit
            .as_ref()
            .map(|event| format!("audit:{:020}", event.log_index));
        let mut batch = crate::storage::WriteBatch::new();
        batch.put_cf(
            cf::META,
            format!("control_request:{request_id}"),
            payload.as_bytes().to_vec(),
        );
        for (record_key, record_value) in records.drain(..) {
            batch.put_cf(cf::META, record_key, record_value);
        }
        if let (Some(event), Some(key)) = (audit, event_key) {
            batch.put_cf(cf::META, key, serde_json::to_vec(&event)?);
        }
        self.store.write_batch(batch).await?;
        Ok(())
    }

    /// Atomically persist an audit-only Raft command and its idempotency key.
    pub async fn save_audit_event(
        &self,
        request_id: &str,
        payload: &str,
        event: AuditEvent,
    ) -> Result<()> {
        let mut batch = crate::storage::WriteBatch::new();
        batch.put_cf(
            cf::META,
            format!("control_request:{request_id}"),
            payload.as_bytes().to_vec(),
        );
        batch.put_cf(
            cf::META,
            format!("audit:{:020}", event.log_index),
            serde_json::to_vec(&event)?,
        );
        self.store.write_batch(batch).await?;
        Ok(())
    }

    /// Read the committed payload associated with a control-plane idempotency key.
    pub async fn get_control_request(&self, request_id: &str) -> Result<Option<String>> {
        let key = format!("control_request:{request_id}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|value| {
                String::from_utf8(value.to_vec())
                    .map_err(|error| crate::error::DatspoolError::Serialization(error.to_string()))
            })
            .transpose()
    }

    /// Atomically commit a control request, its state mutations, and optional audit event.
    /// This prevents a replay from observing an idempotency key without its audit record.
    pub async fn save_control_batch(
        &self,
        request_id: &str,
        payload: &str,
        records: Vec<(String, Vec<u8>)>,
        audit: Option<AuditEvent>,
    ) -> Result<()> {
        let mut batch = crate::storage::WriteBatch::new();
        batch.put_cf(
            cf::META,
            format!("control_request:{request_id}"),
            payload.as_bytes().to_vec(),
        );
        for (key, value) in records {
            batch.put_cf(cf::META, key, value);
        }
        if let Some(event) = audit {
            batch.put_cf(
                cf::META,
                format!("audit:{:020}", event.log_index),
                serde_json::to_vec(&event)?,
            );
        }
        self.store.write_batch(batch).await?;
        Ok(())
    }

    /// Read one durably accepted federated batch from a TargetReceiver inbox.
    pub async fn get_federated_inbox_batch(
        &self,
        target_task_id: &str,
        batch_id: &str,
    ) -> Result<Option<serde_json::Value>> {
        let key = format!("federated_inbox:{target_task_id}:{batch_id}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|value| serde_json::from_slice(&value).map_err(Into::into))
            .transpose()
    }

    /// Check whether the authenticated source has durably declared end-of-stream.
    pub async fn is_federated_source_complete(&self, target_task_id: &str) -> Result<bool> {
        let key = format!("federated_source_complete:{target_task_id}");
        Ok(self.store.get_cf(cf::META, key.as_bytes()).await?.is_some())
    }

    /// Count immutable records accepted into an inbox, including delivered batches.
    pub async fn federated_inbox_record_count(&self, target_task_id: &str) -> Result<u64> {
        let prefix = format!("federated_inbox:{target_task_id}:");
        let mut count = 0_u64;
        for (_, value) in self
            .store
            .prefix_scan_cf(cf::META, prefix.as_bytes())
            .await?
        {
            let payload: serde_json::Value = serde_json::from_slice(&value)?;
            let batch_count = payload
                .get("source_count")
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| {
                    crate::error::DatspoolError::Serialization(
                        "Federated inbox source_count is missing".into(),
                    )
                })?;
            count = count.saturating_add(batch_count);
        }
        Ok(count)
    }

    /// Read the committed delivery state for one inbox batch.
    pub async fn get_federated_inbox_delivery(
        &self,
        target_task_id: &str,
        batch_id: &str,
    ) -> Result<Option<serde_json::Value>> {
        let key = format!("federated_inbox_delivery:{target_task_id}:{batch_id}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|value| serde_json::from_slice(&value).map_err(Into::into))
            .transpose()
    }

    /// List pending durable inbox payloads in deterministic key order.
    pub async fn list_federated_inbox_batches(
        &self,
        target_task_id: &str,
        limit: usize,
    ) -> Result<Vec<(String, serde_json::Value)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let prefix = format!("federated_inbox:{target_task_id}:");
        let mut batches = Vec::new();
        for (key, value) in self
            .store
            .prefix_scan_cf(cf::META, prefix.as_bytes())
            .await?
        {
            let key = String::from_utf8(key.to_vec())
                .map_err(|error| crate::error::DatspoolError::Serialization(error.to_string()))?;
            let batch_id = key.strip_prefix(&prefix).unwrap_or_default().to_string();
            if self
                .get_federated_inbox_delivery(target_task_id, &batch_id)
                .await?
                .is_some()
            {
                continue;
            }
            let payload = serde_json::from_slice(&value)?;
            batches.push((batch_id, payload));
            if batches.len() >= limit {
                break;
            }
        }
        Ok(batches)
    }

    /// Save task metadata
    pub async fn save_task(&self, task: &TaskMeta) -> Result<()> {
        let key = format!("task:{}", task.task_id);
        let value = serde_json::to_vec(task)?;
        self.store.put_cf(cf::META, key.as_bytes(), &value).await?;
        Ok(())
    }

    /// Get task metadata by ID
    pub async fn get_task(&self, task_id: &TaskId) -> Result<Option<TaskMeta>> {
        let key = format!("task:{}", task_id);
        if let Some(value) = self.store.get_cf(cf::META, key.as_bytes()).await? {
            let task: TaskMeta = serde_json::from_slice(&value)?;
            Ok(Some(task))
        } else {
            Ok(None)
        }
    }

    /// List all tasks
    pub async fn list_tasks(&self) -> Result<Vec<TaskMeta>> {
        let prefix = b"task:";
        let pairs = self.store.prefix_scan_cf(cf::META, prefix).await?;

        let mut tasks = Vec::new();
        for (_key, value) in pairs {
            let task: TaskMeta = serde_json::from_slice(&value)?;
            tasks.push(task);
        }

        Ok(tasks)
    }

    /// Rebuild every persisted task aggregate from the committed shard records.
    pub async fn rebuild_task_aggregates(&self) -> Result<usize> {
        let mut rebuilt = Vec::new();
        for mut task in self.list_tasks().await? {
            let shards = self.list_task_shards(&task.task_id).await?;
            let at = shards
                .iter()
                .map(|shard| shard.updated_at)
                .max()
                .map(chrono::DateTime::<chrono::Utc>::from)
                .unwrap_or_else(|| chrono::DateTime::<chrono::Utc>::from(task.updated_at));
            task.refresh_from_shards(&shards, at);
            rebuilt.push(task);
        }
        if rebuilt.is_empty() {
            return Ok(0);
        }
        let mut batch = crate::storage::WriteBatch::new();
        for task in &rebuilt {
            batch.put_cf(
                cf::META,
                format!("task:{}", task.task_id),
                serde_json::to_vec(task)?,
            );
        }
        self.store.write_batch(batch).await?;
        Ok(rebuilt.len())
    }

    /// Read a task and the exact shard set used to compute its live aggregate.
    /// Returning both from one shard scan keeps the API aggregate and shard rows aligned.
    pub async fn get_task_with_aggregate_and_shards(
        &self,
        task_id: &TaskId,
    ) -> Result<Option<(TaskMeta, Vec<ShardMeta>)>> {
        let Some(mut task) = self.get_task(task_id).await? else {
            return Ok(None);
        };
        let shards = self.list_task_shards(task_id).await?;
        task.refresh_from_shards(&shards, chrono::Utc::now());
        Ok(Some((task, shards)))
    }

    /// Read a task together with a freshly computed aggregate, without trusting a cached view.
    pub async fn get_task_with_aggregate(&self, task_id: &TaskId) -> Result<Option<TaskMeta>> {
        Ok(self
            .get_task_with_aggregate_and_shards(task_id)
            .await?
            .map(|(task, _)| task))
    }

    /// Delete task metadata
    pub async fn delete_task(&self, task_id: &TaskId) -> Result<()> {
        let key = format!("task:{}", task_id);
        self.store.delete_cf(cf::META, key.as_bytes()).await?;
        Ok(())
    }

    /// Atomically persist a shard mutation, task aggregate, and optional lifecycle audit event.
    pub(crate) async fn save_shard_and_task_with_audit(
        &self,
        shard: &ShardMeta,
        task: &TaskMeta,
        audit: Option<AuditEvent>,
        batch_manifest: Option<(Vec<u8>, Vec<u8>)>,
    ) -> Result<()> {
        let shard_key = format!("shard:{}", shard.shard_id);
        let task_shard_key = format!("task_shard:{}:{}", shard.task_id, shard.shard_id);
        let task_key = format!("task:{}", task.task_id);
        let mut batch = crate::storage::WriteBatch::new();
        batch.put_cf(cf::META, shard_key, serde_json::to_vec(shard)?);
        batch.put_cf(cf::META, task_shard_key, bytes::Bytes::new());
        batch.put_cf(cf::META, task_key, serde_json::to_vec(task)?);
        if let Some(event) = audit {
            batch.put_cf(
                cf::META,
                format!("audit:{:020}", event.log_index),
                serde_json::to_vec(&event)?,
            );
        }
        if let Some((key, value)) = batch_manifest {
            batch.put_cf(cf::META, key, value);
        }
        self.store.write_batch(batch).await?;
        Ok(())
    }

    /// Atomically persist a node transition, affected shards, and rebuilt task aggregates.
    pub(crate) async fn save_node_shards_tasks(
        &self,
        node: &crate::types::NodeMeta,
        shards: &[ShardMeta],
        tasks: &[TaskMeta],
    ) -> Result<()> {
        let mut batch = crate::storage::WriteBatch::new();
        batch.put_cf(
            cf::META,
            format!("node:{}", node.node_id),
            serde_json::to_vec(node)?,
        );
        for shard in shards {
            batch.put_cf(
                cf::META,
                format!("shard:{}", shard.shard_id),
                serde_json::to_vec(shard)?,
            );
            batch.put_cf(
                cf::META,
                format!("task_shard:{}:{}", shard.task_id, shard.shard_id),
                bytes::Bytes::new(),
            );
        }
        for task in tasks {
            batch.put_cf(
                cf::META,
                format!("task:{}", task.task_id),
                serde_json::to_vec(task)?,
            );
        }
        self.store.write_batch(batch).await?;
        Ok(())
    }

    /// Save shard metadata
    pub async fn save_shard(&self, shard: &ShardMeta) -> Result<()> {
        let key = format!("shard:{}", shard.shard_id);
        let value = serde_json::to_vec(shard)?;
        let task_index_key = format!("task_shard:{}:{}", shard.task_id, shard.shard_id);
        let mut batch = crate::storage::WriteBatch::new();
        batch.put_cf(cf::META, key, value);
        batch.put_cf(cf::META, task_index_key, bytes::Bytes::new());
        self.store.write_batch(batch).await?;
        Ok(())
    }

    /// Get shard metadata by ID
    pub async fn get_shard(&self, shard_id: &ShardId) -> Result<Option<ShardMeta>> {
        let key = format!("shard:{}", shard_id);
        if let Some(value) = self.store.get_cf(cf::META, key.as_bytes()).await? {
            let shard: ShardMeta = serde_json::from_slice(&value)?;
            Ok(Some(shard))
        } else {
            Ok(None)
        }
    }

    /// List all shards for a task
    pub async fn list_task_shards(&self, task_id: &TaskId) -> Result<Vec<ShardMeta>> {
        let prefix = format!("task_shard:{}:", task_id);
        let pairs = self
            .store
            .prefix_scan_cf(cf::META, prefix.as_bytes())
            .await?;

        let mut shards = Vec::new();
        for (key, _value) in pairs {
            // Extract shard_id from "task_shard:TASK_ID:SHARD_ID"
            let key_str = String::from_utf8_lossy(&key);
            if let Some(shard_id_str) = key_str.split(':').nth(2) {
                let shard_key = format!("shard:{}", shard_id_str);
                if let Some(value) = self.store.get_cf(cf::META, shard_key.as_bytes()).await? {
                    let shard: ShardMeta = serde_json::from_slice(&value)?;
                    shards.push(shard);
                }
            }
        }

        Ok(shards)
    }

    /// List shards by state
    pub async fn list_shards_by_state(
        &self,
        task_id: &TaskId,
        state_matcher: impl Fn(&ShardState) -> bool,
    ) -> Result<Vec<ShardMeta>> {
        let all_shards = self.list_task_shards(task_id).await?;
        Ok(all_shards
            .into_iter()
            .filter(|s| state_matcher(&s.state))
            .collect())
    }

    /// Atomically persist a replicated batch payload and its recovery manifest.
    pub(crate) async fn save_cache_batch_with_manifest(
        &self,
        shard_id: &str,
        batch_id: &str,
        entry: &crate::pipeline::cache::CacheEntry,
        manifest: &crate::pipeline::cache::BatchManifest,
    ) -> Result<()> {
        let mut batch = crate::storage::WriteBatch::new();
        batch.put_cf(
            crate::storage::cf::CACHE,
            crate::pipeline::cache::LocalBatchCache::<S>::key_for_shard(shard_id, batch_id),
            bytes::Bytes::from(serde_json::to_vec(entry)?),
        );
        batch.put_cf(
            cf::META,
            crate::pipeline::cache::BatchManifest::key(shard_id, batch_id),
            bytes::Bytes::from(serde_json::to_vec(manifest)?),
        );
        self.store.write_batch(batch).await?;
        Ok(())
    }

    pub(crate) async fn cache_batch_count(&self, shard_id: &str) -> Result<usize> {
        let prefix = crate::pipeline::cache::LocalBatchCache::<S>::prefix_for_shard(shard_id);
        Ok(self
            .store
            .prefix_scan_cf(crate::storage::cf::CACHE, &prefix)
            .await?
            .len())
    }

    /// Return the oldest unacknowledged replicated batch key for FIFO enforcement.
    pub(crate) async fn first_cache_batch_key(&self, shard_id: &str) -> Result<Option<Vec<u8>>> {
        let prefix = crate::pipeline::cache::LocalBatchCache::<S>::prefix_for_shard(shard_id);
        Ok(self
            .store
            .prefix_scan_cf(crate::storage::cf::CACHE, &prefix)
            .await?
            .into_iter()
            .next()
            .map(|(key, _)| key.to_vec()))
    }

    /// Highest acknowledged Raft batch ID for a shard. Batch IDs are fixed-width
    /// hexadecimal fencing-generation/sequence pairs, so lexical order is numeric.
    pub(crate) async fn cache_ack_watermark(&self, shard_id: &str) -> Result<Option<String>> {
        let key = format!("shard_cache_ack:{shard_id}");
        self.store
            .get_cf(cf::META, key.as_bytes())
            .await?
            .map(|value| {
                String::from_utf8(value.to_vec())
                    .map_err(|e| crate::error::DatspoolError::Serialization(e.to_string()))
            })
            .transpose()
    }

    /// Atomically remove a replicated batch and advance its per-shard ack watermark.
    pub(crate) async fn ack_cache_batch(
        &self,
        shard_id: &str,
        batch_id: &str,
        key: &[u8],
        manifest: &crate::pipeline::cache::BatchManifest,
    ) -> Result<()> {
        let watermark_key = format!("shard_cache_ack:{shard_id}");
        let mut batch = crate::storage::WriteBatch::new();
        batch.delete_cf(crate::storage::cf::CACHE, key.to_vec());
        batch.put_cf(
            cf::META,
            watermark_key,
            bytes::Bytes::copy_from_slice(batch_id.as_bytes()),
        );
        batch.put_cf(
            cf::META,
            crate::pipeline::cache::BatchManifest::key(shard_id, batch_id),
            bytes::Bytes::from(serde_json::to_vec(manifest)?),
        );
        self.store.write_batch(batch).await?;
        Ok(())
    }

    /// Clear pre-Raft application state on a brand-new non-bootstrap member before
    /// it joins the cluster. The bootstrap member is the sole source of truth.
    pub(crate) async fn clear_unreplicated_state(&self) -> Result<usize> {
        let mut batch = crate::storage::WriteBatch::new();
        let mut removed = 0;
        for column_family in [cf::META, cf::OFFSET, cf::CACHE, cf::DEAD_LETTER] {
            for (key, _) in self.store.prefix_scan_cf(column_family, b"").await? {
                batch.delete_cf(column_family, key);
                removed += 1;
            }
        }
        if removed > 0 {
            self.store.write_batch(batch).await?;
            self.store.flush_durable().await?;
        }
        Ok(removed)
    }

    /// Whether the bootstrap member has imported legacy state and opened the
    /// replicated scheduler for workers on every cluster member.
    pub(crate) async fn bootstrap_complete(&self) -> Result<bool> {
        Ok(self
            .store
            .get_cf(cf::META, b"system:bootstrap_complete")
            .await?
            .is_some())
    }

    pub(crate) async fn mark_bootstrap_complete(&self) -> Result<()> {
        self.store
            .put_cf(cf::META, b"system:bootstrap_complete", b"1")
            .await?;
        Ok(())
    }

    /// Remove the old node-local queue after its entries have been imported
    /// into the replicated Raft cache.
    pub(crate) async fn clear_legacy_cache(&self) -> Result<usize> {
        let mut batch = crate::storage::WriteBatch::new();
        let entries = self
            .store
            .prefix_scan_cf(crate::storage::cf::CACHE, b"migration-batch/")
            .await?;
        let count = entries.len();
        for (key, _) in entries {
            batch.delete_cf(crate::storage::cf::CACHE, key);
        }
        if count > 0 {
            self.store.write_batch(batch).await?;
            self.store.flush_durable().await?;
        }
        Ok(count)
    }

    /// Read the state-machine applied marker stored atomically with application data.
    pub(crate) async fn raft_applied_state(&self) -> Result<Option<Vec<u8>>> {
        Ok(self
            .store
            .get_cf(cf::META, b"system:raft_applied_state")
            .await?
            .map(|value| value.to_vec()))
    }

    /// Persist the applied marker in the same RocksDB as replicated application data.
    pub(crate) async fn set_raft_applied_state(&self, value: &[u8]) -> Result<()> {
        self.store
            .put_cf(cf::META, b"system:raft_applied_state", value)
            .await?;
        Ok(())
    }

    /// Export all shard/task state and durable migration queues for a Raft snapshot.
    pub async fn export_snapshot(&self) -> Result<TaskStoreSnapshot> {
        let mut metadata: Vec<(Vec<u8>, Vec<u8>)> = self
            .store
            .prefix_scan_cf(crate::storage::cf::META, b"")
            .await?
            .into_iter()
            .filter(|(key, _)| {
                key.as_ref() != b"system:retirement_restore_anchor"
                    && key.as_ref() != b"system:audit_archive_restore_anchor"
                    && key.as_ref() != b"system:audit_archive_restore_proofs"
            })
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        let mut retirement_state = Vec::<(String, Vec<String>)>::new();
        for (key, value) in &metadata {
            if key.starts_with(b"federated_cluster:") {
                let cluster: crate::federation::FederatedCluster = serde_json::from_slice(value)?;
                retirement_state.push((
                    cluster.cluster_id,
                    cluster.retired_trust_bundle_fingerprints,
                ));
            }
        }
        retirement_state.sort_by(|a, b| a.0.cmp(&b.0));
        let canonical = serde_json::to_vec(&retirement_state)?;
        let digest = sha2::Sha256::digest(canonical);
        let mut retention_state: Vec<(Vec<u8>, Vec<u8>)> = metadata
            .iter()
            .filter(|(key, _)| key.starts_with(b"audit_archive:"))
            .cloned()
            .collect();
        retention_state.sort_by(|a, b| a.0.cmp(&b.0));
        let retention_digest = sha2::Sha256::digest(serde_json::to_vec(&retention_state)?);
        let retention_enabled = retention_state
            .iter()
            .any(|(key, _)| key.starts_with(b"audit_archive:policy:"));
        let mut auditor_trust_state: Vec<(Vec<u8>, Vec<u8>)> = metadata
            .iter()
            .filter(|(key, _)| {
                key.starts_with(b"auditor_trust_key:")
                    || key.as_slice() == b"auditor_trust_policy:v1"
            })
            .cloned()
            .collect();
        auditor_trust_state.sort_by(|a, b| a.0.cmp(&b.0));
        let auditor_trust_sha256 = sha2::Sha256::digest(serde_json::to_vec(&auditor_trust_state)?);
        let auditor_trust_sha256 = auditor_trust_sha256
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let auditor_trust_raft_index =
            auditor_trust_state
                .iter()
                .try_fold(0u64, |highest, (key, value)| -> Result<u64> {
                    if key.starts_with(b"auditor_trust_key:") {
                        let record: crate::archive_attestation::AuditorTrustKey =
                            serde_json::from_slice(value)?;
                        Ok(highest.max(record.raft_log_index))
                    } else {
                        let policy: crate::archive_attestation::AuditorTrustPolicy =
                            serde_json::from_slice(value)?;
                        Ok(highest.max(policy.raft_log_index))
                    }
                })?;
        let manifest = SnapshotRetirementManifest {
            version: 1,
            sha256: digest.iter().map(|byte| format!("{byte:02x}")).collect(),
            cluster_count: retirement_state.len(),
            audit_retention_sha256: retention_digest
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
            audit_retention_enabled: retention_enabled,
            auditor_trust_sha256,
            auditor_trust_raft_index,
            last_raft_log_index: applied_raft_log_index(&metadata)?,
        };
        metadata.retain(|(key, _)| key.as_slice() != b"system:retirement_manifest");
        metadata.push((
            b"system:retirement_manifest".to_vec(),
            serde_json::to_vec(&manifest)?,
        ));
        let offsets = self
            .store
            .prefix_scan_cf(crate::storage::cf::OFFSET, b"")
            .await?
            .into_iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        let cache = self
            .store
            .prefix_scan_cf(crate::storage::cf::CACHE, b"")
            .await?
            .into_iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        let dead_letters = self
            .store
            .prefix_scan_cf(crate::storage::cf::DEAD_LETTER, b"")
            .await?
            .into_iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        Ok(TaskStoreSnapshot {
            metadata,
            offsets,
            cache,
            dead_letters,
        })
    }

    /// Atomically replace replicated application data from an installed Raft snapshot.
    pub async fn replace_snapshot(&self, snapshot: TaskStoreSnapshot) -> Result<()> {
        let external_anchor_path =
            std::env::var_os("DATASPOOL_RETIREMENT_ANCHOR_FILE").map(std::path::PathBuf::from);
        let disaster_recovery = std::env::var("DATASPOOL_DISASTER_RECOVERY")
            .is_ok_and(|value| value.eq_ignore_ascii_case("true") || value == "1");
        let expected_anchor_sha256 = std::env::var("DATASPOOL_RETIREMENT_ANCHOR_SHA256").ok();
        self.replace_snapshot_inner(
            snapshot,
            external_anchor_path,
            expected_anchor_sha256,
            disaster_recovery,
        )
        .await
    }

    /// Explicit full-cluster DR restore path. The independently exported anchor
    /// is supplied by the recovery orchestrator rather than inherited from env.
    pub async fn replace_snapshot_with_external_anchor(
        &self,
        snapshot: TaskStoreSnapshot,
        anchor_path: &std::path::Path,
        expected_sha256: &str,
    ) -> Result<()> {
        self.replace_snapshot_inner(
            snapshot,
            Some(anchor_path.to_path_buf()),
            Some(expected_sha256.to_string()),
            true,
        )
        .await
    }

    async fn replace_snapshot_inner(
        &self,
        snapshot: TaskStoreSnapshot,
        external_anchor_path: Option<std::path::PathBuf>,
        expected_anchor_sha256: Option<String>,
        disaster_recovery: bool,
    ) -> Result<()> {
        let restore_started = std::time::Instant::now();
        // A portable snapshot proves its own integrity, but that alone cannot detect
        // restoration of an older, internally-consistent backup. Keep a monotonic
        // retirement anchor in local metadata and deliberately exclude it from snapshots.
        if disaster_recovery && (external_anchor_path.is_none() || expected_anchor_sha256.is_none())
        {
            return Err(crate::error::DatspoolError::Configuration("DATASPOOL_DISASTER_RECOVERY requires DATASPOOL_RETIREMENT_ANCHOR_FILE and DATASPOOL_RETIREMENT_ANCHOR_SHA256; refusing restore without an independently authenticated retirement anchor".into()));
        }
        if external_anchor_path.is_some() && expected_anchor_sha256.is_none() {
            return Err(crate::error::DatspoolError::Configuration("DATASPOOL_RETIREMENT_ANCHOR_SHA256 is required whenever an external retirement anchor file is supplied".into()));
        }
        let mut local_retirement_anchor: std::collections::BTreeMap<String, Vec<String>> =
            if let Some(bytes) = self
                .store
                .get_cf(
                    crate::storage::cf::META,
                    b"system:retirement_restore_anchor",
                )
                .await?
            {
                serde_json::from_slice(&bytes)?
            } else {
                let existing = self
                    .store
                    .prefix_scan_cf(crate::storage::cf::META, b"federated_cluster:")
                    .await?;
                let mut anchor = std::collections::BTreeMap::new();
                for (_, value) in existing {
                    let cluster: crate::federation::FederatedCluster =
                        serde_json::from_slice(&value)?;
                    if !cluster.retired_trust_bundle_fingerprints.is_empty() {
                        anchor.insert(
                            cluster.cluster_id,
                            cluster.retired_trust_bundle_fingerprints,
                        );
                    }
                }
                anchor
            };
        for fingerprints in local_retirement_anchor.values_mut() {
            fingerprints
                .iter_mut()
                .for_each(|value| *value = value.to_ascii_lowercase());
            fingerprints.sort();
            fingerprints.dedup();
        }
        let mut local_archive_watermarks: std::collections::BTreeMap<String, u64> = self
            .store
            .get_cf(
                crate::storage::cf::META,
                b"system:audit_archive_restore_anchor",
            )
            .await?
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()?
            .unwrap_or_default();
        let mut local_archive_proofs: std::collections::BTreeMap<String, String> = self
            .store
            .get_cf(
                crate::storage::cf::META,
                b"system:audit_archive_restore_proofs",
            )
            .await?
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()?
            .unwrap_or_default();

        let mut retirement_state = Vec::<(String, Vec<String>)>::new();
        let mut manifest_bytes = None;
        for (key, value) in &snapshot.metadata {
            if key.as_slice() == b"system:retirement_manifest" {
                manifest_bytes = Some(value.clone());
            } else if key.starts_with(b"federated_cluster:") {
                let cluster: crate::federation::FederatedCluster = serde_json::from_slice(value)?;
                retirement_state.push((
                    cluster.cluster_id,
                    cluster.retired_trust_bundle_fingerprints,
                ));
            }
        }
        retirement_state.sort_by(|a, b| a.0.cmp(&b.0));
        let incoming_retirement: std::collections::BTreeMap<String, Vec<String>> = retirement_state
            .iter()
            .map(|(cluster_id, fingerprints)| {
                let mut normalized: Vec<String> = fingerprints
                    .iter()
                    .map(|value| value.to_ascii_lowercase())
                    .collect();
                normalized.sort();
                normalized.dedup();
                (cluster_id.clone(), normalized)
            })
            .collect();
        for (cluster_id, required_fingerprints) in &local_retirement_anchor {
            let incoming = incoming_retirement.get(cluster_id);
            if required_fingerprints
                .iter()
                .any(|fingerprint| !incoming.is_some_and(|values| values.contains(fingerprint)))
            {
                return Err(crate::error::DatspoolError::Configuration(format!(
                    "snapshot rollback would remove a previously retired CA fingerprint for cluster {cluster_id}; refusing restore"
                )));
            }
        }
        let mut incoming_auditor_trust_proofs = std::collections::BTreeMap::<String, String>::new();
        let mut incoming_auditor_trust_index = 0u64;
        let mut incoming_auditor_policy_proof = None;
        for (key, value) in &snapshot.metadata {
            if key.starts_with(b"auditor_trust_key:") {
                let record: crate::archive_attestation::AuditorTrustKey =
                    serde_json::from_slice(value)?;
                let key_text = String::from_utf8_lossy(key).into_owned();
                if key_text != format!("auditor_trust_key:{}", record.key_id)
                    || record.raft_log_index == 0
                {
                    return Err(crate::error::DatspoolError::Configuration("snapshot auditor trust key identity or Raft index is invalid; refusing restore".into()));
                }
                incoming_auditor_trust_index =
                    incoming_auditor_trust_index.max(record.raft_log_index);
                let digest = sha2::Sha256::digest(value);
                incoming_auditor_trust_proofs.insert(
                    key_text,
                    digest.iter().map(|byte| format!("{byte:02x}")).collect(),
                );
            } else if key.as_slice() == b"auditor_trust_policy:v1" {
                let policy: crate::archive_attestation::AuditorTrustPolicy =
                    serde_json::from_slice(value)?;
                if policy.raft_log_index == 0 {
                    return Err(crate::error::DatspoolError::Configuration("snapshot auditor trust policy has no committed Raft index; refusing restore".into()));
                }
                incoming_auditor_trust_index =
                    incoming_auditor_trust_index.max(policy.raft_log_index);
                let digest = sha2::Sha256::digest(value);
                incoming_auditor_policy_proof = Some(
                    digest
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect::<String>(),
                );
            }
        }
        let mut incoming_archive_watermarks = std::collections::BTreeMap::<String, u64>::new();
        let mut incoming_archive_proofs = std::collections::BTreeMap::<String, String>::new();
        for (key, value) in &snapshot.metadata {
            if key.starts_with(b"audit_archive:checkpoint:") {
                let checkpoint: AuditArchiveCheckpoint = serde_json::from_slice(value)?;
                let key = String::from_utf8_lossy(key).into_owned();
                incoming_archive_watermarks.insert(key.clone(), checkpoint.through_log_index);
                let digest = sha2::Sha256::digest(value);
                incoming_archive_proofs.insert(
                    key,
                    digest.iter().map(|byte| format!("{byte:02x}")).collect(),
                );
            } else if key.starts_with(b"audit_archive:peer_ack:") {
                let ack: PeerAuditArchiveAck = serde_json::from_slice(value)?;
                let key = String::from_utf8_lossy(key).into_owned();
                incoming_archive_watermarks.insert(key.clone(), ack.through_log_index);
                let digest = sha2::Sha256::digest(value);
                incoming_archive_proofs.insert(
                    key,
                    digest.iter().map(|byte| format!("{byte:02x}")).collect(),
                );
            } else if key.starts_with(b"audit_archive:policy:") {
                let _: AuditRetentionPolicy = serde_json::from_slice(value)?;
                let key = String::from_utf8_lossy(key).into_owned();
                let digest = sha2::Sha256::digest(value);
                incoming_archive_proofs.insert(
                    key,
                    digest.iter().map(|byte| format!("{byte:02x}")).collect(),
                );
            }
        }
        for (key, proof) in local_archive_proofs
            .iter()
            .filter(|(key, _)| key.starts_with("audit_archive:policy:"))
        {
            if incoming_archive_proofs.get(key) != Some(proof) {
                return Err(crate::error::DatspoolError::Configuration(format!(
                    "snapshot is missing or changed a committed audit retention policy {key}; refusing restore"
                )));
            }
        }
        for (key, required_watermark) in &local_archive_watermarks {
            let incoming_watermark = incoming_archive_watermarks.get(key);
            if incoming_watermark.is_none_or(|watermark| watermark < required_watermark) {
                return Err(crate::error::DatspoolError::Configuration(format!(
                    "snapshot rollback would move audit archive watermark backwards for {key}; refusing restore"
                )));
            }
            if incoming_watermark == Some(required_watermark)
                && local_archive_proofs
                    .get(key)
                    .is_some_and(|proof| incoming_archive_proofs.get(key) != Some(proof))
            {
                return Err(crate::error::DatspoolError::Configuration(format!(
                    "snapshot archive checkpoint/ACK proof changed at the same watermark for {key}; refusing restore"
                )));
            }
        }
        if !retirement_state.is_empty() {
            let bytes = manifest_bytes.as_ref().ok_or_else(|| {
                crate::error::DatspoolError::Configuration(
                    "snapshot is missing the CA retirement integrity manifest; refusing restore"
                        .into(),
                )
            })?;
            let manifest: SnapshotRetirementManifest = serde_json::from_slice(bytes)?;
            let canonical = serde_json::to_vec(&retirement_state)?;
            let digest = sha2::Sha256::digest(canonical);
            let expected = digest
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            if manifest.version != 1
                || manifest.cluster_count != retirement_state.len()
                || manifest.sha256 != expected
            {
                return Err(crate::error::DatspoolError::Configuration(
                    "snapshot CA retirement manifest mismatch; refusing restore".into(),
                ));
            }
        }
        if let Some(bytes) = &manifest_bytes {
            let manifest: SnapshotRetirementManifest = serde_json::from_slice(bytes)?;
            let mut retention_state: Vec<(Vec<u8>, Vec<u8>)> = snapshot
                .metadata
                .iter()
                .filter(|(key, _)| key.starts_with(b"audit_archive:"))
                .cloned()
                .collect();
            retention_state.sort_by(|a, b| a.0.cmp(&b.0));
            let digest = sha2::Sha256::digest(serde_json::to_vec(&retention_state)?);
            let actual = digest
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let enabled = retention_state
                .iter()
                .any(|(key, _)| key.starts_with(b"audit_archive:policy:"));
            let mut trust_state: Vec<(Vec<u8>, Vec<u8>)> = snapshot
                .metadata
                .iter()
                .filter(|(key, _)| {
                    key.starts_with(b"auditor_trust_key:")
                        || key.as_slice() == b"auditor_trust_policy:v1"
                })
                .cloned()
                .collect();
            trust_state.sort_by(|a, b| a.0.cmp(&b.0));
            let trust_digest = sha2::Sha256::digest(serde_json::to_vec(&trust_state)?);
            let trust_digest = trust_digest
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            if manifest.audit_retention_sha256 != actual
                || manifest.audit_retention_enabled != enabled
                || (!manifest.auditor_trust_sha256.is_empty()
                    && manifest.auditor_trust_sha256 != trust_digest)
                || manifest.auditor_trust_raft_index != incoming_auditor_trust_index
                || manifest.last_raft_log_index != applied_raft_log_index(&snapshot.metadata)?
            {
                return Err(crate::error::DatspoolError::Configuration(
                    "snapshot audit-retention manifest mismatch; refusing restore".into(),
                ));
            }
        }
        let metadata_value = |wanted: &[u8]| {
            snapshot
                .metadata
                .iter()
                .find(|(key, _)| key.as_slice() == wanted)
                .map(|(_, value)| value.as_slice())
        };
        let policies: Vec<AuditRetentionPolicy> = snapshot
            .metadata
            .iter()
            .filter(|(key, _)| key.starts_with(b"audit_archive:policy:"))
            .map(|(_, value)| serde_json::from_slice(value))
            .collect::<std::result::Result<_, _>>()?;
        for policy in policies {
            let policy_key = format!(
                "audit_archive:policy:{}:{}",
                policy.local_cluster_id, policy.peer_cluster_id
            );
            if metadata_value(policy_key.as_bytes()).is_none() {
                return Err(crate::error::DatspoolError::Configuration(
                    "backup audit-retention policy key does not match its record".into(),
                ));
            }
            let checkpoint_bytes = metadata_value(
                format!("audit_archive:checkpoint:{}", policy.local_cluster_id).as_bytes(),
            )
            .ok_or_else(|| {
                crate::error::DatspoolError::Configuration(
                    "backup is missing the active audit archive checkpoint; refusing restore"
                        .into(),
                )
            })?;
            let ack_bytes = metadata_value(format!("audit_archive:peer_ack:{}:{}", policy.local_cluster_id, policy.peer_cluster_id).as_bytes()).ok_or_else(|| crate::error::DatspoolError::Configuration("backup is missing the bilateral peer archive acknowledgement; refusing restore".into()))?;
            let verification_bytes = metadata_value(
                format!(
                    "audit_archive:verification:{}:{}",
                    policy.local_cluster_id, policy.peer_cluster_id
                )
                .as_bytes(),
            );
            let checkpoint: AuditArchiveCheckpoint = serde_json::from_slice(checkpoint_bytes)?;
            let ack: PeerAuditArchiveAck = serde_json::from_slice(ack_bytes)?;
            // Older snapshots may predate periodic object-level verification.
            // They can be restored into quarantine; the CA gate remains closed
            // until the scheduled verifier commits a fresh matching report.
            if let Some(bytes) = verification_bytes {
                let _: AuditArchiveVerification = serde_json::from_slice(bytes)?;
            }
            let latest_required = snapshot
                .metadata
                .iter()
                .filter(|(key, _)| key.starts_with(b"audit:"))
                .filter_map(|(_, value)| serde_json::from_slice::<AuditEvent>(value).ok())
                .filter(|event| !event.action.starts_with("audit."))
                .map(|event| event.log_index)
                .max();
            if latest_required.is_some_and(|index| checkpoint.through_log_index < index) {
                return Err(crate::error::DatspoolError::Configuration("backup contains business audit events newer than its bilateral archive watermark; refusing restore".into()));
            }
            if checkpoint.source_cluster_id != policy.local_cluster_id
                || ack.source_cluster_id != policy.local_cluster_id
                || ack.peer_cluster_id != policy.peer_cluster_id
                || ack.actor != format!("federation-peer:{}", policy.peer_cluster_id)
                || checkpoint.through_log_index != ack.through_log_index
                || checkpoint.sha256 != ack.sha256
                || checkpoint.manifest_id != ack.manifest_id
                || ack.peer_raft_log_index == 0
            {
                return Err(crate::error::DatspoolError::Configuration(
                    "backup bilateral audit archive proofs do not match; refusing restore".into(),
                ));
            }
        }
        if let Some(path) = external_anchor_path {
            let bytes = tokio::fs::read(&path).await.map_err(|error| {
                crate::error::DatspoolError::Configuration(format!(
                    "cannot read external CA retirement anchor {}: {error}",
                    path.to_string_lossy()
                ))
            })?;
            let expected_outer_sha = expected_anchor_sha256.as_deref().unwrap_or_default();
            if expected_outer_sha.len() != 64
                || !expected_outer_sha
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit())
            {
                return Err(crate::error::DatspoolError::Configuration(
                    "DATASPOOL_RETIREMENT_ANCHOR_SHA256 must be a 64-character hexadecimal SHA-256"
                        .into(),
                ));
            }
            let actual_outer_sha = sha2::Sha256::digest(&bytes);
            let actual_outer_sha = actual_outer_sha
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            if !actual_outer_sha.eq_ignore_ascii_case(expected_outer_sha) {
                return Err(crate::error::DatspoolError::Configuration("external retirement anchor file SHA-256 does not match the independently recorded recovery inventory digest".into()));
            }
            let anchor: RetirementRestoreAnchor = serde_json::from_slice(&bytes)?;
            let retention_enabled = snapshot
                .metadata
                .iter()
                .any(|(key, _)| key.starts_with(b"audit_archive:policy:"));
            let canonical = if anchor.version == 4 {
                serde_json::to_vec(&(
                    anchor.clusters.clone(),
                    anchor.audit_archive_watermarks.clone(),
                    anchor.audit_archive_proofs.clone(),
                    anchor.auditor_trust_proofs.clone(),
                    anchor.auditor_trust_raft_index,
                    anchor.last_raft_log_index,
                    anchor.auditor_policy_proof.clone(),
                ))?
            } else if anchor.version == 3 {
                serde_json::to_vec(&(
                    anchor.clusters.clone(),
                    anchor.audit_archive_watermarks.clone(),
                    anchor.audit_archive_proofs.clone(),
                ))?
            } else if anchor.version == 2 && !retention_enabled {
                serde_json::to_vec(&(
                    anchor.clusters.clone(),
                    anchor.audit_archive_watermarks.clone(),
                ))?
            } else if anchor.version == 1 && !retention_enabled {
                serde_json::to_vec(&anchor.clusters)?
            } else {
                return Err(crate::error::DatspoolError::Configuration("external retirement anchor lacks version-3 checkpoint/ACK proof digests required for audit-retention disaster recovery".into()));
            };
            let digest = sha2::Sha256::digest(canonical);
            let expected = digest
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            if anchor.sha256 != expected {
                return Err(crate::error::DatspoolError::Configuration(
                    "external retirement anchor checksum mismatch; refusing restore".into(),
                ));
            }
            if (!incoming_auditor_trust_proofs.is_empty()
                || incoming_auditor_policy_proof.is_some())
                && anchor.version < 4
            {
                return Err(crate::error::DatspoolError::Configuration("external recovery anchor predates Auditor Trust Store protection; refusing restore".into()));
            }
            if anchor.version >= 4 {
                if applied_raft_log_index(&snapshot.metadata)? != anchor.last_raft_log_index {
                    return Err(crate::error::DatspoolError::Configuration("snapshot Raft applied index differs from the independent recovery anchor; refusing restore".into()));
                }
                if incoming_auditor_trust_index != anchor.auditor_trust_raft_index {
                    return Err(crate::error::DatspoolError::Configuration("snapshot Auditor Trust Store Raft index differs from the independent recovery anchor; refusing restore".into()));
                }
                if incoming_auditor_trust_proofs != anchor.auditor_trust_proofs {
                    return Err(crate::error::DatspoolError::Configuration("snapshot auditor trust-key records or revocation tombstones differ from the independent recovery anchor; refusing restore".into()));
                }
                if incoming_auditor_policy_proof != anchor.auditor_policy_proof {
                    return Err(crate::error::DatspoolError::Configuration("snapshot rollback would remove or change externally anchored auditor trust policy (including attestation_required); refusing restore".into()));
                }
            }
            if anchor.version >= 3
                && (anchor
                    .audit_archive_watermarks
                    .keys()
                    .any(|key| !anchor.audit_archive_proofs.contains_key(key))
                    || anchor.audit_archive_proofs.keys().any(|key| {
                        !anchor.audit_archive_watermarks.contains_key(key)
                            && !key.starts_with("audit_archive:policy:")
                    }))
            {
                return Err(crate::error::DatspoolError::Configuration(
                    "external retirement anchor watermark/proof maps are incomplete; refusing restore".into(),
                ));
            }
            if anchor.version >= 3 {
                for (_, value) in snapshot
                    .metadata
                    .iter()
                    .filter(|(key, _)| key.starts_with(b"audit_archive:policy:"))
                {
                    let policy: AuditRetentionPolicy = serde_json::from_slice(value)?;
                    for key in [
                        format!("audit_archive:checkpoint:{}", policy.local_cluster_id),
                        format!(
                            "audit_archive:peer_ack:{}:{}",
                            policy.local_cluster_id, policy.peer_cluster_id
                        ),
                    ] {
                        if !anchor.audit_archive_watermarks.contains_key(&key)
                            || !anchor.audit_archive_proofs.contains_key(&key)
                        {
                            return Err(crate::error::DatspoolError::Configuration(format!(
                                "external retirement anchor is missing bilateral audit archive watermark/proof {key}; refusing restore"
                            )));
                        }
                    }
                    let policy_key = format!(
                        "audit_archive:policy:{}:{}",
                        policy.local_cluster_id, policy.peer_cluster_id
                    );
                    if !anchor.audit_archive_proofs.contains_key(&policy_key) {
                        return Err(crate::error::DatspoolError::Configuration(format!(
                            "external retirement anchor is missing audit retention policy proof {policy_key}; refusing restore"
                        )));
                    }
                }
            }
            for (cluster_id, fingerprints) in anchor.clusters.clone() {
                let entry = local_retirement_anchor.entry(cluster_id).or_default();
                entry.extend(fingerprints);
                entry
                    .iter_mut()
                    .for_each(|value| *value = value.to_ascii_lowercase());
                entry.sort();
                entry.dedup();
            }
            for (cluster_id, required_fingerprints) in &local_retirement_anchor {
                let incoming = incoming_retirement.get(cluster_id);
                if required_fingerprints
                    .iter()
                    .any(|fingerprint| !incoming.is_some_and(|values| values.contains(fingerprint)))
                {
                    return Err(crate::error::DatspoolError::Configuration(format!(
                        "snapshot rollback would remove a previously retired CA fingerprint required by the external retirement anchor for cluster {cluster_id}; refusing restore"
                    )));
                }
            }
            for (key, proof) in anchor
                .audit_archive_proofs
                .iter()
                .filter(|(key, _)| key.starts_with("audit_archive:policy:"))
            {
                if local_archive_proofs
                    .get(key)
                    .is_some_and(|local_proof| local_proof != proof)
                {
                    return Err(crate::error::DatspoolError::Configuration(format!(
                        "external and local audit retention policy proofs disagree for {key}; refusing restore"
                    )));
                }
                local_archive_proofs.insert(key.clone(), proof.clone());
            }
            for (key, watermark) in &anchor.audit_archive_watermarks {
                let local_watermark = local_archive_watermarks.get(key).copied().unwrap_or(0);
                if *watermark > local_watermark {
                    local_archive_watermarks.insert(key.clone(), *watermark);
                    if let Some(proof) = anchor.audit_archive_proofs.get(key) {
                        local_archive_proofs.insert(key.clone(), proof.clone());
                    }
                } else if *watermark == local_watermark {
                    if let (Some(local_proof), Some(external_proof)) = (
                        local_archive_proofs.get(key),
                        anchor.audit_archive_proofs.get(key),
                    ) {
                        if local_proof != external_proof {
                            return Err(crate::error::DatspoolError::Configuration(format!(
                                "external and local audit archive proof anchors disagree for {key}; refusing restore"
                            )));
                        }
                    } else if let Some(external_proof) = anchor.audit_archive_proofs.get(key) {
                        local_archive_proofs.insert(key.clone(), external_proof.clone());
                    }
                }
            }
            for (key, required_watermark) in &local_archive_watermarks {
                let incoming_watermark = incoming_archive_watermarks.get(key);
                if incoming_watermark.is_none_or(|watermark| watermark < required_watermark) {
                    return Err(crate::error::DatspoolError::Configuration(format!(
                        "snapshot rollback would move an audit archive watermark backwards for {key}; refusing restore"
                    )));
                }
                if incoming_watermark == Some(required_watermark)
                    && local_archive_proofs
                        .get(key)
                        .is_some_and(|proof| incoming_archive_proofs.get(key) != Some(proof))
                {
                    return Err(crate::error::DatspoolError::Configuration(format!(
                        "snapshot archive checkpoint/ACK proof changed at the same watermark for {key}; refusing restore"
                    )));
                }
            }
            for (key, proof) in local_archive_proofs
                .iter()
                .filter(|(key, _)| key.starts_with("audit_archive:policy:"))
            {
                if incoming_archive_proofs.get(key) != Some(proof) {
                    return Err(crate::error::DatspoolError::Configuration(format!(
                        "snapshot is missing or changed externally anchored audit retention policy {key}; refusing restore"
                    )));
                }
            }
        }
        for (key, proof) in incoming_archive_proofs
            .iter()
            .filter(|(key, _)| key.starts_with("audit_archive:policy:"))
        {
            local_archive_proofs.insert(key.clone(), proof.clone());
        }
        for (key, watermark) in incoming_archive_watermarks {
            let previous = local_archive_watermarks.get(&key).copied().unwrap_or(0);
            if (watermark > previous || !local_archive_proofs.contains_key(&key))
                && let Some(proof) = incoming_archive_proofs.get(&key)
            {
                local_archive_proofs.insert(key.clone(), proof.clone());
            }
            local_archive_watermarks
                .entry(key)
                .and_modify(|current| *current = (*current).max(watermark))
                .or_insert(watermark);
        }
        let mut batch = crate::storage::WriteBatch::new();
        for column_family in [
            crate::storage::cf::META,
            crate::storage::cf::OFFSET,
            crate::storage::cf::CACHE,
            crate::storage::cf::DEAD_LETTER,
        ] {
            for (key, _) in self.store.prefix_scan_cf(column_family, b"").await? {
                batch.delete_cf(column_family, key);
            }
        }
        for (key, value) in snapshot.metadata {
            batch.put_cf(crate::storage::cf::META, key, value);
        }
        for (key, value) in snapshot.offsets {
            batch.put_cf(crate::storage::cf::OFFSET, key, value);
        }
        for (key, value) in snapshot.cache {
            batch.put_cf(crate::storage::cf::CACHE, key, value);
        }
        for (key, value) in snapshot.dead_letters {
            batch.put_cf(crate::storage::cf::DEAD_LETTER, key, value);
        }
        for (cluster_id, fingerprints) in incoming_retirement {
            let entry = local_retirement_anchor.entry(cluster_id).or_default();
            entry.extend(fingerprints);
            entry
                .iter_mut()
                .for_each(|value| *value = value.to_ascii_lowercase());
            entry.sort();
            entry.dedup();
        }
        if !local_retirement_anchor.is_empty() {
            batch.put_cf(
                crate::storage::cf::META,
                b"system:retirement_restore_anchor".to_vec(),
                serde_json::to_vec(&local_retirement_anchor)?,
            );
        }
        if !local_archive_watermarks.is_empty() {
            batch.put_cf(
                crate::storage::cf::META,
                b"system:audit_archive_restore_anchor".to_vec(),
                serde_json::to_vec(&local_archive_watermarks)?,
            );
        }
        if !local_archive_proofs.is_empty() {
            batch.put_cf(
                crate::storage::cf::META,
                b"system:audit_archive_restore_proofs".to_vec(),
                serde_json::to_vec(&local_archive_proofs)?,
            );
        }
        if disaster_recovery {
            // A previous restore's unlock timestamp must never survive a new
            // disaster-recovery install; fresh bilateral proof is required again.
            batch.delete_cf(
                crate::storage::cf::META,
                b"system:dr_lifecycle_unlocked_at_ms".to_vec(),
            );
            let completed_at_ms = chrono::Utc::now().timestamp_millis();
            let duration_ms = restore_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            batch.put_cf(
                crate::storage::cf::META,
                b"system:dr_restore_completed_at_ms".to_vec(),
                serde_json::to_vec(&completed_at_ms)?,
            );
            batch.put_cf(
                crate::storage::cf::META,
                b"system:dr_restore_duration_ms".to_vec(),
                serde_json::to_vec(&duration_ms)?,
            );
        }
        self.store.write_batch(batch).await?;
        self.store.flush_durable().await?;
        Ok(())
    }

    /// Delete shard metadata
    pub async fn delete_shard(&self, shard: &ShardMeta) -> Result<()> {
        let key = format!("shard:{}", shard.shard_id);
        self.store.delete_cf(cf::META, key.as_bytes()).await?;

        // Also delete task index
        let task_index_key = format!("task_shard:{}:{}", shard.task_id, shard.shard_id);
        self.store
            .delete_cf(cf::META, task_index_key.as_bytes())
            .await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::RocksDbStore;
    use crate::types::{NodeId, TaskState};
    use tempfile::TempDir;

    async fn create_test_store() -> (TaskStore<RocksDbStore>, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let db = RocksDbStore::open(temp_dir.path()).unwrap();
        (TaskStore::new(db), temp_dir)
    }

    #[tokio::test]
    async fn external_recovery_anchor_prevents_auditor_trust_and_policy_rollback() {
        use crate::archive_attestation::{
            AuditorTrustKey, AuditorTrustKeyState, AuditorTrustPolicy,
        };
        use base64::Engine;

        let (store, _source_dir) = create_test_store().await;
        let stale_snapshot = store.export_snapshot().await.unwrap();
        let key = AuditorTrustKey {
            key_id: "auditor-root-2026".into(),
            registered_by: "bootstrap-operator".into(),
            approved_by: Some("security-approver".into()),
            activation_not_before_ms: 0,
            public_key_base64: base64::engine::general_purpose::STANDARD.encode([9u8; 32]),
            state: AuditorTrustKeyState::Revoked,
            created_at_ms: 100,
            updated_at_ms: 200,
            raft_log_index: 71,
            actor: "security-approver".into(),
        };
        store
            .kv_store()
            .put_cf(
                cf::META,
                b"auditor_trust_key:auditor-root-2026",
                &serde_json::to_vec(&key).unwrap(),
            )
            .await
            .unwrap();
        let policy = AuditorTrustPolicy {
            activation_cooldown_ms: 300_000,
            require_distinct_approver: true,
            attestation_required: Some(true),
            updated_at_ms: 201,
            raft_log_index: 72,
            updated_by: "security-admin".into(),
        };
        store
            .kv_store()
            .put_cf(
                cf::META,
                b"auditor_trust_policy:v1",
                &serde_json::to_vec(&policy).unwrap(),
            )
            .await
            .unwrap();

        let anchor = store.export_retirement_restore_anchor().await.unwrap();
        assert_eq!(anchor.version, 4);
        assert_eq!(anchor.auditor_trust_raft_index, 72);
        assert_eq!(anchor.last_raft_log_index, 0);
        assert!(anchor.auditor_policy_proof.is_some());
        assert!(
            anchor
                .auditor_trust_proofs
                .contains_key("auditor_trust_key:auditor-root-2026")
        );
        let restore_dir = TempDir::new().unwrap();
        let anchor_path = restore_dir.path().join("recovery-anchor.json");
        let anchor_bytes = serde_json::to_vec(&anchor).unwrap();
        std::fs::write(&anchor_path, &anchor_bytes).unwrap();
        let outer_digest = sha2::Sha256::digest(&anchor_bytes);
        let outer_sha = outer_digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();

        let restored_db = RocksDbStore::open(restore_dir.path().join("restored-db")).unwrap();
        let restored = TaskStore::new(restored_db);
        let error = restored
            .replace_snapshot_with_external_anchor(stale_snapshot, &anchor_path, &outer_sha)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Auditor Trust Store Raft index differs")
                || error
                    .to_string()
                    .contains("externally anchored auditor trust state")
        );

        let mut revoked_key_snapshot = store.export_snapshot().await.unwrap();
        let key_position = revoked_key_snapshot
            .metadata
            .iter()
            .position(|(key, _)| key.as_slice() == b"auditor_trust_key:auditor-root-2026")
            .unwrap();
        let mut restored_key: AuditorTrustKey =
            serde_json::from_slice(&revoked_key_snapshot.metadata[key_position].1).unwrap();
        restored_key.state = AuditorTrustKeyState::Active;
        revoked_key_snapshot.metadata[key_position].1 = serde_json::to_vec(&restored_key).unwrap();
        refresh_auditor_trust_snapshot_manifest(&mut revoked_key_snapshot);
        let revoked_restore =
            TaskStore::new(RocksDbStore::open(restore_dir.path().join("revoked-db")).unwrap());
        let error = revoked_restore
            .replace_snapshot_with_external_anchor(revoked_key_snapshot, &anchor_path, &outer_sha)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("trust-key records or revocation tombstones")
        );

        let mut disabled_policy_snapshot = store.export_snapshot().await.unwrap();
        let policy_position = disabled_policy_snapshot
            .metadata
            .iter()
            .position(|(key, _)| key.as_slice() == b"auditor_trust_policy:v1")
            .unwrap();
        let mut restored_policy: AuditorTrustPolicy =
            serde_json::from_slice(&disabled_policy_snapshot.metadata[policy_position].1).unwrap();
        restored_policy.attestation_required = Some(false);
        disabled_policy_snapshot.metadata[policy_position].1 =
            serde_json::to_vec(&restored_policy).unwrap();
        refresh_auditor_trust_snapshot_manifest(&mut disabled_policy_snapshot);
        let policy_restore =
            TaskStore::new(RocksDbStore::open(restore_dir.path().join("policy-db")).unwrap());
        let error = policy_restore
            .replace_snapshot_with_external_anchor(
                disabled_policy_snapshot,
                &anchor_path,
                &outer_sha,
            )
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("externally anchored auditor trust policy")
        );
    }

    fn refresh_auditor_trust_snapshot_manifest(snapshot: &mut TaskStoreSnapshot) {
        let mut trust_state: Vec<_> = snapshot
            .metadata
            .iter()
            .filter(|(key, _)| {
                key.starts_with(b"auditor_trust_key:")
                    || key.as_slice() == b"auditor_trust_policy:v1"
            })
            .cloned()
            .collect();
        trust_state.sort_by(|a, b| a.0.cmp(&b.0));
        let digest = sha2::Sha256::digest(serde_json::to_vec(&trust_state).unwrap());
        let digest = digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let manifest_index = snapshot
            .metadata
            .iter()
            .position(|(key, _)| key.as_slice() == b"system:retirement_manifest")
            .unwrap();
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&snapshot.metadata[manifest_index].1).unwrap();
        manifest["auditor_trust_sha256"] = serde_json::Value::String(digest);
        manifest["auditor_trust_raft_index"] = serde_json::Value::from(72u64);
        snapshot.metadata[manifest_index].1 = serde_json::to_vec(&manifest).unwrap();
    }

    #[tokio::test]
    async fn audit_stream_metrics_source_survives_store_reopen() {
        let (store, temp_dir) = create_test_store().await;
        let event = AuditEvent {
            log_index: 42,
            actor: "operator".into(),
            request_id: "rotation-request-42".into(),
            action: "federation.trust_rotation.recover".into(),
            resource_id: "federated_trust_rotation:rotation-42".into(),
            from_state: "recovery_required".into(),
            to_state: "overlap".into(),
            occurred_at_ms: 1_700_000_000_000,
            outcome: "committed".into(),
            details: Some("recovered".into()),
        };
        store
            .save_audit_event("audit-key-42", "audit-payload-42", event.clone())
            .await
            .unwrap();
        assert_eq!(
            store.list_all_audit_events().await.unwrap(),
            vec![event.clone()]
        );
        for index in [41_u64, 43_u64] {
            let mut older_or_newer = event.clone();
            older_or_newer.log_index = index;
            older_or_newer.request_id = format!("rotation-request-{index}");
            store
                .save_audit_event(
                    &format!("audit-key-{index}"),
                    &format!("payload-{index}"),
                    older_or_newer,
                )
                .await
                .unwrap();
        }
        let newest = store.list_audit_events_before(None, 2).await.unwrap();
        assert_eq!(
            newest
                .iter()
                .map(|event| event.log_index)
                .collect::<Vec<_>>(),
            vec![43, 42]
        );
        let older = store.list_audit_events_before(Some(42), 2).await.unwrap();
        assert_eq!(
            older
                .iter()
                .map(|event| event.log_index)
                .collect::<Vec<_>>(),
            vec![41]
        );
        let scoped = store
            .list_audit_events_for_resource_before(&event.resource_id, Some(43), 2)
            .await
            .unwrap();
        assert_eq!(
            scoped
                .iter()
                .map(|event| event.log_index)
                .collect::<Vec<_>>(),
            vec![42, 41]
        );
        drop(store);

        let reopened = TaskStore::new(RocksDbStore::open(temp_dir.path()).unwrap());
        let restored = reopened.list_all_audit_events().await.unwrap();
        assert_eq!(
            restored
                .iter()
                .map(|event| event.log_index)
                .collect::<Vec<_>>(),
            vec![41, 42, 43]
        );
    }

    #[tokio::test]
    async fn test_save_and_get_task() {
        let (store, _temp) = create_test_store().await;

        let task = TaskMeta::new("test-task".to_string(), "{}".to_string(), "{}".to_string());
        let task_id = task.task_id;

        store.save_task(&task).await.unwrap();

        let retrieved = store.get_task(&task_id).await.unwrap();
        assert!(retrieved.is_some());
        let retrieved_task = retrieved.unwrap();
        assert_eq!(retrieved_task.name, "test-task");
        assert_eq!(retrieved_task.task_id, task_id);
    }

    #[tokio::test]
    async fn test_list_tasks() {
        let (store, _temp) = create_test_store().await;

        let mut task1 = TaskMeta::new("task1".to_string(), "{}".to_string(), "{}".to_string());
        task1.start(5);

        let task2 = TaskMeta::new("task2".to_string(), "{}".to_string(), "{}".to_string());

        store.save_task(&task1).await.unwrap();
        store.save_task(&task2).await.unwrap();

        let all_tasks = store.list_tasks().await.unwrap();
        assert_eq!(all_tasks.len(), 2);
    }

    #[tokio::test]
    async fn test_save_and_get_shard() {
        let (store, _temp) = create_test_store().await;

        let task_id = TaskId::new();
        let shard = ShardMeta::new(task_id, 0, "{}".to_string());
        let shard_id = shard.shard_id;

        store.save_shard(&shard).await.unwrap();

        let retrieved = store.get_shard(&shard_id).await.unwrap();
        assert!(retrieved.is_some());
        let retrieved_shard = retrieved.unwrap();
        assert_eq!(retrieved_shard.shard_id, shard_id);
        assert_eq!(retrieved_shard.task_id, task_id);
    }

    #[tokio::test]
    async fn test_list_task_shards() {
        let (store, _temp) = create_test_store().await;

        let task_id = TaskId::new();

        // Create multiple shards for the same task
        for i in 0..5 {
            let shard = ShardMeta::new(task_id, i, "{}".to_string());
            store.save_shard(&shard).await.unwrap();
        }

        let shards = store.list_task_shards(&task_id).await.unwrap();
        assert_eq!(shards.len(), 5);
    }

    #[tokio::test]
    async fn test_list_shards_by_state() {
        let (store, _temp) = create_test_store().await;

        let task_id = TaskId::new();

        // Create shards with different states
        let mut shard1 = ShardMeta::new(task_id, 0, "{}".to_string());
        shard1.start(NodeId::new("node-1"));

        let shard2 = ShardMeta::new(task_id, 1, "{}".to_string());

        let mut shard3 = ShardMeta::new(task_id, 2, "{}".to_string());
        shard3.complete(1000);

        store.save_shard(&shard1).await.unwrap();
        store.save_shard(&shard2).await.unwrap();
        store.save_shard(&shard3).await.unwrap();

        let running_shards = store
            .list_shards_by_state(&task_id, |s| matches!(s, ShardState::Running { .. }))
            .await
            .unwrap();
        assert_eq!(running_shards.len(), 1);

        let pending_shards = store
            .list_shards_by_state(&task_id, |s| matches!(s, ShardState::Pending))
            .await
            .unwrap();
        assert_eq!(pending_shards.len(), 1);

        let completed_shards = store
            .list_shards_by_state(&task_id, |s| matches!(s, ShardState::Completed { .. }))
            .await
            .unwrap();
        assert_eq!(completed_shards.len(), 1);
    }

    #[tokio::test]
    async fn snapshot_restore_rebuilds_task_aggregate_from_committed_shards() {
        let (source, _source_temp) = create_test_store().await;
        let task = TaskMeta::new("aggregate-restore".into(), "{}".into(), "{}".into());
        let task_id = task.task_id;
        source.save_task(&task).await.unwrap();

        let mut shard = ShardMeta::new(task_id, 0, "{}".into());
        shard.last_owner_node_id = Some(crate::types::NodeId::new("worker-recovered"));
        shard.records_processed = 17;
        shard.bytes_processed = 4096;
        shard.offset = crate::pipeline::OffsetValue::DocumentCount(17);
        shard.complete_at(17, chrono::Utc::now());
        let shard_id = shard.shard_id;
        source.save_shard(&shard).await.unwrap();

        // Simulate an older/incomplete cached aggregate in a snapshot. Shard
        // records remain authoritative and the restored member must rebuild it.
        let snapshot = source.export_snapshot().await.unwrap();
        let (restored, _restored_temp) = create_test_store().await;
        restored.replace_snapshot(snapshot).await.unwrap();
        assert_eq!(restored.rebuild_task_aggregates().await.unwrap(), 1);

        let task = restored
            .get_task_with_aggregate(&task_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(task.aggregate.total_shards, 1);
        assert_eq!(task.aggregate.completed_shards, 1);
        assert_eq!(task.aggregate.docs_processed, 17);
        assert_eq!(task.aggregate.bytes_processed, 4096);
        assert_eq!(task.aggregate.checkpoints[0].shard_id, shard_id);
        assert_eq!(task.aggregate.nodes["worker-recovered"].completed_shards, 1);
        assert!(matches!(
            task.state,
            crate::types::TaskState::Completed { .. }
        ));
    }

    #[tokio::test]
    async fn raft_applied_marker_is_included_in_snapshots() {
        let (store, _temp) = create_test_store().await;
        let marker = serde_json::to_vec(&serde_json::json!({"last_applied": 42})).unwrap();
        store.set_raft_applied_state(&marker).await.unwrap();
        store.mark_bootstrap_complete().await.unwrap();
        store.kv_store().flush_durable().await.unwrap();

        let snapshot = store.export_snapshot().await.unwrap();
        assert!(
            snapshot
                .metadata
                .iter()
                .any(|(key, value)| { key == b"system:raft_applied_state" && value == &marker })
        );

        let (restored, _restored_temp) = create_test_store().await;
        restored.replace_snapshot(snapshot).await.unwrap();
        assert_eq!(restored.raft_applied_state().await.unwrap(), Some(marker));
        assert!(restored.bootstrap_complete().await.unwrap());
    }

    #[tokio::test]
    async fn sla_alerts_report_deadline_duration_and_retry_breaches() {
        let (store, _temp) = create_test_store().await;
        let mut task = TaskMeta::new("sla-task".into(), "{}".into(), "{}".into());
        task.start(1);
        task.started_at = Some(chrono::Utc::now() - chrono::Duration::seconds(2));
        task.metadata.insert(
            "sla.deadline_at".into(),
            (chrono::Utc::now() - chrono::Duration::minutes(1)).to_rfc3339(),
        );
        task.metadata
            .insert("sla.max_duration_seconds".into(), "1".into());
        task.metadata.insert("sla.max_retries".into(), "0".into());
        let task_id = task.task_id;
        store.save_task(&task).await.unwrap();
        let mut shard = ShardMeta::new(task_id, 0, "{}".into());
        shard.retry_count = 1;
        store.save_shard(&shard).await.unwrap();

        let alerts = store.sla_alerts().await.unwrap();
        assert_eq!(alerts.len(), 1);
        assert!(alerts[0].breached);
        assert!(alerts[0].reasons.contains(&"deadline_exceeded".to_string()));
        assert!(alerts[0].reasons.contains(&"duration_exceeded".to_string()));
        assert!(
            alerts[0]
                .reasons
                .contains(&"retry_budget_exceeded".to_string())
        );
    }

    #[tokio::test]
    async fn test_task_state_persistence() {
        let (store, _temp) = create_test_store().await;

        let mut task = TaskMeta::new("test".to_string(), "{}".to_string(), "{}".to_string());
        let task_id = task.task_id;

        task.start(10);
        store.save_task(&task).await.unwrap();

        let loaded = store.get_task(&task_id).await.unwrap().unwrap();
        assert!(matches!(loaded.state, TaskState::Running { .. }));
        assert_eq!(loaded.shard_count, 10);
    }
}
