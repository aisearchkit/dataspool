// SPDX-License-Identifier: AGPL-3.0-or-later
//! Secure dead-letter queue management API and operator UI.

use std::sync::Arc;

use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{delete, get, post, put},
};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use subtle::ConstantTimeEq;

use crate::{
    FederatedTrustRotationCoordinator, FederatedTrustRotationDiagnostics,
    FederatedTrustRotationRecoveryAction,
    drivers::factory::{SinkConfig, SourceConfig, create_sink},
    federation::{
        FederatedCluster, FederatedClusterStatus, FederatedMigration, FederatedTrustRotationPhase,
        MigrationState, MigrationTimeoutPolicy,
    },
    pipeline::{DeadLetterEntry, DeadLetterQueue},
    raft::{Command, RaftNode},
    storage::KvStore,
    task::TaskStore,
    types::{ShardId, TaskId},
};

const UI: &str = include_str!("../../web/dlq.html");
const TRUST_ROTATION_UI: &str = include_str!("../../web/trust-rotations.html");
const MIGRATION_UI: &str = include_str!("../../web/migrations.html");
const CONSOLE_UI: &str = include_str!("../../web/console.html");
const CLUSTERS_UI: &str = include_str!("../../web/clusters.html");
const WORKERS_UI: &str = include_str!("../../web/workers.html");
const VALIDATION_UI: &str = include_str!("../../web/validation.html");
const AUDIT_UI: &str = include_str!("../../web/audit.html");
const SETTINGS_UI: &str = include_str!("../../web/settings.html");
const MAX_PAGE_SIZE: usize = 200;
const MAX_REPLAY_IDS: usize = 100;

#[derive(Clone)]
struct OperatorCredential {
    token: Arc<[u8]>,
    actor: Arc<str>,
    role: Arc<str>,
}

#[derive(Clone)]
struct ApiState<S: KvStore + Clone> {
    tasks: Arc<TaskStore<S>>,
    operator_credentials: Arc<Vec<OperatorCredential>>,
    operation_lock: Arc<tokio::sync::Mutex<()>>,
    raft: Option<Arc<RaftNode>>,
    trust_rotation_coordinator: Option<Arc<FederatedTrustRotationCoordinator>>,
}

/// DLQ REST API. The UI shell is public; every data endpoint requires a bearer token.
pub struct DlqApi<S: KvStore + Clone> {
    state: ApiState<S>,
}

impl<S: KvStore + Clone + 'static> DlqApi<S> {
    /// Construct the API with a single administrator credential.
    /// The authenticated principal is `admin`; caller-supplied actor headers are ignored.
    pub fn new(tasks: Arc<TaskStore<S>>, admin_token: impl Into<String>) -> crate::Result<Self> {
        Self::new_with_operators(tasks, vec![("admin".into(), admin_token.into())])
    }

    /// Backward-compatible constructor: every credential receives the `admin` role.
    /// Use `new_with_operator_roles` for least-privilege production credentials.
    pub fn new_with_operators(
        tasks: Arc<TaskStore<S>>,
        credentials: Vec<(String, String)>,
    ) -> crate::Result<Self> {
        Self::new_with_operator_roles(
            tasks,
            credentials
                .into_iter()
                .map(|(actor, token)| (actor, "admin".to_string(), token))
                .collect(),
        )
    }

    /// Configure least-privilege credentials as (actor, role, token).
    /// Roles: auditor (read-only), operator (routine changes), approver (safety approvals), admin (all).
    pub fn new_with_operator_roles(
        tasks: Arc<TaskStore<S>>,
        credentials: Vec<(String, String, String)>,
    ) -> crate::Result<Self> {
        if credentials.is_empty() || credentials.len() > 128 {
            return Err(crate::DatspoolError::Configuration(
                "DLQ operator credential count must be between 1 and 128".into(),
            ));
        }
        let mut actors = std::collections::HashSet::new();
        let mut tokens = std::collections::HashSet::new();
        let mut operator_credentials = Vec::with_capacity(credentials.len());
        for (actor, role, token) in credentials {
            let valid_actor = !actor.is_empty()
                && actor.len() <= 128
                && actor
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"._@-".contains(&byte));
            if !valid_actor || !actors.insert(actor.clone()) {
                return Err(crate::DatspoolError::Configuration(
                    "DLQ operator identities must be unique, 1-128 ASCII letters, digits, '.', '_', '@' or '-'".into(),
                ));
            }
            if !matches!(role.as_str(), "admin" | "operator" | "approver" | "auditor") {
                return Err(crate::DatspoolError::Configuration(
                    "DLQ operator role must be admin, operator, approver, or auditor".into(),
                ));
            }
            if !(32..=4096).contains(&token.len())
                || !token.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
                || !tokens.insert(token.clone())
            {
                return Err(crate::DatspoolError::Configuration(
                    "DLQ operator tokens must be unique, 32-4096 bytes, and contain visible ASCII only".into(),
                ));
            }
            operator_credentials.push(OperatorCredential {
                token: Arc::from(token.into_bytes()),
                actor: Arc::from(actor),
                role: Arc::from(role),
            });
        }
        Ok(Self {
            state: ApiState {
                tasks,
                operator_credentials: Arc::new(operator_credentials),
                operation_lock: Arc::new(tokio::sync::Mutex::new(())),
                raft: None,
                trust_rotation_coordinator: None,
            },
        })
    }

    pub fn with_raft(mut self, raft: Arc<RaftNode>) -> Self {
        self.state.raft = Some(raft);
        self
    }

    pub fn with_trust_rotation_coordinator(
        mut self,
        coordinator: Arc<FederatedTrustRotationCoordinator>,
    ) -> Self {
        self.state.trust_rotation_coordinator = Some(coordinator);
        self
    }

    pub fn router(self) -> Router {
        let api = Router::new()
            .route(
                "/api/v1/tasks/{task_id}/shards/{shard_id}/dlq",
                get(list_entries),
            )
            .route(
                "/api/v1/tasks/{task_id}/shards/{shard_id}/dlq/replay",
                post(replay_entries),
            )
            .route(
                "/api/v1/tasks/{task_id}/shards/{shard_id}/dlq/{entry_id}",
                delete(delete_entry),
            )
            .route("/metrics", get(metrics))
            .route("/api/v1/tasks", get(list_operator_tasks))
            .route(
                "/api/v1/tasks/{task_id}/shards",
                get(list_operator_task_shards),
            )
            .route("/api/v1/audit", get(list_audit_events_legacy))
            .route(
                "/api/v1/federation/auditor-trust-keys",
                get(list_auditor_trust_keys).post(register_auditor_trust_key),
            )
            .route(
                "/api/v1/federation/auditor-trust-policy",
                put(update_auditor_trust_policy),
            )
            .route(
                "/api/v1/federation/auditor-trust-keys/{key_id}/activate",
                post(activate_auditor_trust_key),
            )
            .route(
                "/api/v1/federation/auditor-trust-keys/{key_id}/revoke",
                post(revoke_auditor_trust_key),
            )
            .route("/api/v1/audit/page", get(list_audit_events_page))
            .route(
                "/api/v1/audit/retention/{source_cluster_id}",
                get(get_audit_retention_state),
            )
            .route(
                "/api/v1/audit/retention/verifications",
                get(list_audit_archive_verifications),
            )
            .route(
                "/api/v1/audit/retention/checkpoint",
                post(record_audit_archive_checkpoint),
            )
            .route(
                "/api/v1/audit/retention/peer-ack",
                post(attest_peer_audit_archive),
            )
            .route("/api/v1/audit/retention/prune", post(prune_audit_events))
            .route(
                "/api/v1/audit/retention/enable",
                post(enable_audit_retention),
            )
            .route(
                "/api/v1/federation/retirement-anchor",
                get(export_retirement_anchor),
            )
            .route("/api/v1/session", get(current_session))
            .route("/api/v1/overview", get(overview))
            .route("/api/v1/alerts/sla", get(list_sla_alerts))
            .route(
                "/api/v1/federation/clusters",
                get(list_federated_clusters).post(register_federated_cluster),
            )
            .route(
                "/api/v1/federation/clusters/{cluster_id}/heartbeat",
                post(heartbeat_federated_cluster),
            )
            .route(
                "/api/v1/federation/clusters/{cluster_id}/trust-bundle/stage",
                post(stage_federated_trust_bundle),
            )
            .route(
                "/api/v1/federation/clusters/{cluster_id}/trust-bundle/activate",
                post(activate_federated_trust_bundle),
            )
            .route(
                "/api/v1/federation/clusters/{cluster_id}/trust-bundle/retire",
                post(retire_federated_trust_bundle),
            )
            .route(
                "/api/v1/federation/trust-rotations",
                get(list_federated_trust_rotations).post(create_federated_trust_rotation),
            )
            .route(
                "/api/v1/federation/trust-rotations/operator-view",
                get(list_trust_rotation_operator_summaries),
            )
            .route(
                "/api/v1/federation/trust-rotations/{rotation_id}",
                get(get_federated_trust_rotation),
            )
            .route(
                "/api/v1/federation/trust-rotations/{rotation_id}/deployment-ready",
                post(mark_trust_rotation_deployment_ready),
            )
            .route(
                "/api/v1/federation/trust-rotations/{rotation_id}/authorize-activation",
                post(authorize_trust_rotation_activation),
            )
            .route(
                "/api/v1/federation/trust-rotations/{rotation_id}/activate",
                post(activate_trust_rotation),
            )
            .route(
                "/api/v1/federation/trust-rotations/{rotation_id}/retire",
                post(retire_trust_rotation),
            )
            .route(
                "/api/v1/federation/trust-rotations/{rotation_id}/rollback",
                post(rollback_trust_rotation),
            )
            .route(
                "/api/v1/federation/trust-rotations/{rotation_id}/diagnostics",
                get(diagnose_trust_rotation),
            )
            .route(
                "/api/v1/federation/trust-rotations/{rotation_id}/audit",
                get(list_trust_rotation_audit_legacy),
            )
            .route(
                "/api/v1/federation/trust-rotations/{rotation_id}/audit/page",
                get(list_trust_rotation_audit),
            )
            .route(
                "/api/v1/federation/trust-rotations/{rotation_id}/audit/archive",
                get(list_trust_rotation_audit),
            )
            .route(
                "/api/v1/federation/trust-rotations/{rotation_id}/recover",
                post(recover_trust_rotation),
            )
            .route(
                "/api/v1/federation/trust-rotations/{rotation_id}/manual-handoff",
                post(record_trust_rotation_manual_handoff),
            )
            .route(
                "/api/v1/federation/migrations",
                get(list_federated_migrations).post(create_federated_migration),
            )
            .route(
                "/api/v1/federation/migrations/{migration_id}",
                get(get_federated_migration),
            )
            .route(
                "/api/v1/federation/migrations/{migration_id}/transition",
                post(transition_federated_migration),
            )
            .route(
                "/api/v1/federation/migrations/{migration_id}/preflight",
                post(preflight_stored_federated_migration),
            )
            .route(
                "/api/v1/federation/migrations/{migration_id}/verify",
                post(verify_federated_migration),
            )
            .route(
                "/api/v1/federation/migrations/preflight",
                post(preflight_federated_migration),
            )
            .route_layer(middleware::from_fn_with_state(
                self.state.clone(),
                authorize::<S>,
            ))
            .with_state(self.state);
        Router::new()
            .route("/admin", get(console_ui))
            .route("/admin/clusters", get(clusters_ui))
            .route("/admin/workers", get(workers_ui))
            .route("/admin/validation", get(validation_ui))
            .route("/admin/audit", get(audit_ui))
            .route("/admin/settings", get(settings_ui))
            .route("/admin/", get(console_ui))
            .route("/admin/dlq", get(ui))
            .route("/admin/trust-rotations", get(trust_rotation_ui))
            .route("/admin/migrations", get(migration_ui))
            .merge(api)
    }
}

#[derive(Debug, Deserialize)]
struct UpdateAuditorTrustPolicyRequest {
    activation_cooldown_ms: u64,
    require_distinct_approver: bool,
    attestation_required: Option<bool>,
    request_id: String,
}

async fn update_auditor_trust_policy<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<UpdateAuditorTrustPolicyRequest>,
) -> Response {
    if request_role(&headers) != "admin" {
        return (
            StatusCode::FORBIDDEN,
            Json(ApiError::new(
                "admin role required to change auditor trust policy",
            )),
        )
            .into_response();
    }
    let Some(raft) = state.raft.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::new(
                "Raft is required for auditor trust policy writes",
            )),
        )
            .into_response();
    };
    match raft
        .propose(Command::SetAuditorTrustPolicy {
            activation_cooldown_ms: body.activation_cooldown_ms,
            require_distinct_approver: body.require_distinct_approver,
            attestation_required: body.attestation_required,
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: body.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => (StatusCode::OK, Json(response)).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::new(error.to_string())),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
struct RegisterAuditorTrustKeyRequest {
    key_id: String,
    public_key_base64: String,
    request_id: String,
}

async fn list_auditor_trust_keys<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    headers: axum::http::HeaderMap,
) -> Response {
    let Some(raft) = state.raft.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::new(
                "Raft is required for auditor trust store reads",
            )),
        )
            .into_response();
    };
    if let Err(error) = raft.ensure_quorum().await {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::new(error.to_string())),
        )
            .into_response();
    }
    match state
        .tasks
        .kv_store()
        .prefix_scan_cf(crate::storage::cf::META, b"auditor_trust_key:")
        .await
    {
        Ok(rows) => {
            let policy = match state
                .tasks
                .kv_store()
                .get_cf(crate::storage::cf::META, b"auditor_trust_policy:v1")
                .await
            {
                Ok(Some(bytes)) => match serde_json::from_slice::<
                    crate::archive_attestation::AuditorTrustPolicy,
                >(&bytes)
                {
                    Ok(policy) => policy,
                    Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
                },
                Ok(None) => crate::archive_attestation::AuditorTrustPolicy::default(),
                Err(error) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(ApiError::new(error.to_string())),
                    )
                        .into_response();
                }
            };
            let mut keys = Vec::with_capacity(rows.len());
            for (_, bytes) in rows {
                match serde_json::from_slice::<crate::archive_attestation::AuditorTrustKey>(&bytes)
                {
                    Ok(key) => keys.push(key),
                    Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
                }
            }
            (StatusCode::OK, Json(serde_json::json!({"keys": keys, "policy": policy, "actor": request_actor(&headers), "raft_log_index": raft.last_applied_log_index()}))).into_response()
        }
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::new(error.to_string())),
        )
            .into_response(),
    }
}

async fn register_auditor_trust_key<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<RegisterAuditorTrustKeyRequest>,
) -> Response {
    if request_role(&headers) != "admin" {
        return (
            StatusCode::FORBIDDEN,
            Json(ApiError::new(
                "admin role required for auditor trust ceremony",
            )),
        )
            .into_response();
    }
    let Some(raft) = state.raft.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::new(
                "Raft is required for auditor trust store writes",
            )),
        )
            .into_response();
    };
    match raft
        .propose(Command::RegisterAuditorTrustKey {
            key_id: body.key_id,
            public_key_base64: body.public_key_base64,
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: body.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => (StatusCode::OK, Json(response)).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::new(error.to_string())),
        )
            .into_response(),
    }
}

async fn activate_auditor_trust_key<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(key_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(body): Json<AuditRequestId>,
) -> Response {
    if !matches!(request_role(&headers).as_str(), "admin" | "approver") {
        return (
            StatusCode::FORBIDDEN,
            Json(ApiError::new(
                "admin role required for auditor trust ceremony",
            )),
        )
            .into_response();
    }
    let Some(raft) = state.raft.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::new(
                "Raft is required for auditor trust store writes",
            )),
        )
            .into_response();
    };
    match raft
        .propose(Command::ActivateAuditorTrustKey {
            key_id,
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: body.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => (StatusCode::OK, Json(response)).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::new(error.to_string())),
        )
            .into_response(),
    }
}

async fn revoke_auditor_trust_key<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(key_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(body): Json<AuditRequestId>,
) -> Response {
    if request_role(&headers) != "admin" {
        return (
            StatusCode::FORBIDDEN,
            Json(ApiError::new(
                "admin role required for auditor trust ceremony",
            )),
        )
            .into_response();
    }
    let Some(raft) = state.raft.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::new(
                "Raft is required for auditor trust store writes",
            )),
        )
            .into_response();
    };
    match raft
        .propose(Command::RevokeAuditorTrustKey {
            key_id,
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: body.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => (StatusCode::OK, Json(response)).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::new(error.to_string())),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
struct AuditRequestId {
    request_id: String,
}

#[derive(Debug, Deserialize)]
struct AuditQuery {
    limit: Option<usize>,
    before_log_index: Option<u64>,
}

#[derive(Debug, Serialize)]
struct AuthenticatedSession {
    actor: String,
    role: String,
}
#[derive(Debug, Serialize)]
struct AuditPage {
    events: Vec<crate::task::AuditEvent>,
    next_before_log_index: Option<u64>,
    sha256: String,
}
#[derive(Debug, Deserialize)]
struct AuditArchiveCheckpointRequest {
    source_cluster_id: String,
    through_log_index: u64,
    sha256: String,
    manifest_id: String,
    request_id: String,
}
#[derive(Debug, Deserialize)]
struct PeerAuditArchiveAttestationRequest {
    source_cluster_id: String,
    through_log_index: u64,
    sha256: String,
    manifest_id: String,
    request_id: String,
}
#[derive(Debug, Deserialize)]
struct PruneAuditEventsRequest {
    source_cluster_id: String,
    peer_cluster_id: String,
    through_log_index: u64,
    request_id: String,
}
#[derive(Debug, Deserialize)]
struct EnableAuditRetentionRequest {
    local_cluster_id: String,
    peer_cluster_id: String,
    request_id: String,
}

fn archive_approver(headers: &axum::http::HeaderMap) -> bool {
    matches!(request_role(headers).as_str(), "approver" | "admin")
}

fn audit_page(events: Vec<crate::task::AuditEvent>, limit: usize) -> AuditPage {
    let next_before_log_index = if events.len() == limit {
        events.last().map(|event| event.log_index)
    } else {
        None
    };
    let encoded = serde_json::to_vec(&events).expect("AuditEvent JSON serialization is infallible");
    let digest = sha2::Sha256::digest(encoded);
    AuditPage {
        events,
        next_before_log_index,
        sha256: digest.iter().map(|byte| format!("{byte:02x}")).collect(),
    }
}

async fn console_ui() -> Html<&'static str> {
    Html(CONSOLE_UI)
}

async fn clusters_ui() -> Html<&'static str> {
    Html(CLUSTERS_UI)
}

async fn workers_ui() -> Html<&'static str> {
    Html(WORKERS_UI)
}

async fn validation_ui() -> Html<&'static str> {
    Html(VALIDATION_UI)
}

async fn audit_ui() -> Html<&'static str> {
    Html(AUDIT_UI)
}

async fn settings_ui() -> Html<&'static str> {
    Html(SETTINGS_UI)
}

async fn list_operator_tasks<S: KvStore + Clone>(State(state): State<ApiState<S>>) -> Response {
    match state.tasks.list_tasks().await {
        Ok(tasks) => {
            let tasks: Vec<_> = tasks.into_iter().map(|task| serde_json::json!({
                "task_id": task.task_id,
                "name": task.name,
                "state": task.state,
                "shard_count": task.shard_count,
                "completed_shards": task.aggregate.completed_shards,
                "failed_shards": task.aggregate.failed_shards,
                "docs_processed": task.aggregate.docs_processed,
                "bytes_processed": task.aggregate.bytes_processed,
                "updated_at_ms": task.updated_at.duration_since(std::time::UNIX_EPOCH).ok().map(|duration| duration.as_millis() as u64),
            })).collect();
            let total = tasks.len();
            Json(serde_json::json!({"tasks": tasks, "total": total})).into_response()
        }
        Err(error) => internal_error(error),
    }
}

async fn list_operator_task_shards<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(task_text): Path<String>,
) -> Response {
    let task_id = match task_text.parse::<TaskId>() {
        Ok(value) => value,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiError::new("invalid task_id")),
            )
                .into_response();
        }
    };
    match state.tasks.list_task_shards(&task_id).await {
        Ok(shards) => {
            let shards: Vec<_> = shards.into_iter().map(|shard| serde_json::json!({
                "shard_id": shard.shard_id,
                "task_id": shard.task_id,
                "shard_index": shard.shard_index,
                "state": shard.state,
                "fencing_token": shard.fencing_token,
                "lease_id": shard.lease_id,
                "lease_expires_at": shard.lease_expires_at,
                "records_processed": shard.records_processed,
                "bytes_processed": shard.bytes_processed,
                "retry_count": shard.retry_count,
                "checkpoint_digest": format!("{:x}", sha2::Sha256::digest(serde_json::to_vec(&shard.offset).unwrap_or_default())),
                "updated_at_ms": shard.updated_at.duration_since(std::time::UNIX_EPOCH).ok().map(|duration| duration.as_millis() as u64),
            })).collect();
            let total = shards.len();
            Json(serde_json::json!({"shards": shards, "total": total})).into_response()
        }
        Err(error) => internal_error(error),
    }
}

async fn current_session(headers: axum::http::HeaderMap) -> Json<AuthenticatedSession> {
    Json(AuthenticatedSession {
        actor: request_actor(&headers),
        role: request_role(&headers),
    })
}

async fn export_retirement_anchor<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
) -> Response {
    match state.tasks.export_retirement_restore_anchor().await {
        Ok(anchor) => Json(anchor).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn get_audit_retention_state<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(source_cluster_id): Path<String>,
    Query(query): Query<std::collections::HashMap<String, String>>,
) -> Response {
    let checkpoint = match state
        .tasks
        .get_audit_archive_checkpoint(&source_cluster_id)
        .await
    {
        Ok(value) => value,
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    };
    let peer_ack = if let Some(peer) = query.get("peer_cluster_id") {
        match state
            .tasks
            .get_peer_audit_archive_ack(&source_cluster_id, peer)
            .await
        {
            Ok(value) => value,
            Err(error) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
            }
        }
    } else {
        None
    };
    let all_checkpoints = match state.tasks.list_audit_archive_checkpoints().await {
        Ok(values) => values,
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    };
    let policies = match state.tasks.list_audit_retention_policies().await {
        Ok(values) => values
            .into_iter()
            .filter(|policy| {
                policy.local_cluster_id == source_cluster_id
                    && query
                        .get("peer_cluster_id")
                        .is_none_or(|peer| policy.peer_cluster_id == *peer)
            })
            .collect::<Vec<_>>(),
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    };
    let peer_checkpoints = all_checkpoints
        .into_iter()
        .filter(|checkpoint| {
            policies
                .iter()
                .any(|policy| policy.peer_cluster_id == checkpoint.source_cluster_id)
        })
        .collect::<Vec<_>>();
    let all_peer_acks = match state.tasks.list_peer_audit_archive_acks().await {
        Ok(values) => values,
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    };
    let peer_acks = all_peer_acks
        .into_iter()
        .filter(|ack| {
            ack.source_cluster_id == source_cluster_id
                && query
                    .get("peer_cluster_id")
                    .is_none_or(|peer| ack.peer_cluster_id == *peer)
        })
        .collect::<Vec<_>>();
    let verifications = match state.tasks.list_audit_archive_verifications().await {
        Ok(reports) => reports
            .into_iter()
            .filter(|report| {
                report.source_cluster_id == source_cluster_id
                    && query
                        .get("peer_cluster_id")
                        .is_none_or(|peer| report.peer_cluster_id == *peer)
            })
            .collect::<Vec<_>>(),
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    };
    let legacy_policy = policies.first().cloned();
    Json(serde_json::json!({
        "checkpoint": checkpoint,
        "peer_checkpoints": peer_checkpoints,
        "peer_ack": peer_ack,
        "peer_acks": peer_acks,
        "policy": legacy_policy,
        "policies": policies,
        "verifications": verifications,
        "pruning_requires_exact_watermark_digest_and_manifest_match": true
    }))
    .into_response()
}

async fn list_audit_archive_verifications<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
) -> Response {
    match state.tasks.list_audit_archive_verifications().await {
        Ok(reports) => Json(serde_json::json!({"verifications": reports})).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn record_audit_archive_checkpoint<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    headers: axum::http::HeaderMap,
    Json(request): Json<AuditArchiveCheckpointRequest>,
) -> Response {
    if !archive_approver(&headers) {
        return (StatusCode::FORBIDDEN, "approver or admin role required").into_response();
    }
    let local_cluster_id = match std::env::var("DATASPOOL_FEDERATION_CLUSTER_ID") {
        Ok(value) => value,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "DATASPOOL_FEDERATION_CLUSTER_ID is required for archive retention",
            )
                .into_response();
        }
    };
    let is_local_stream = request.source_cluster_id == local_cluster_id;
    let is_registered_peer_stream = match state
        .tasks
        .get_federated_cluster(&request.source_cluster_id)
        .await
    {
        Ok(peer) => peer.is_some() && !is_local_stream,
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    };
    if !is_local_stream && !is_registered_peer_stream {
        return (
            StatusCode::FORBIDDEN,
            "archive source must be this cluster or a registered federation peer",
        )
            .into_response();
    }
    let Some(raft) = state.raft else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match raft
        .propose(Command::RecordAuditArchiveCheckpoint {
            source_cluster_id: request.source_cluster_id,
            through_log_index: request.through_log_index,
            sha256: request.sha256,
            manifest_id: request.manifest_id,
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: request.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => Json(response).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    }
}

async fn attest_peer_audit_archive<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    headers: axum::http::HeaderMap,
    Json(request): Json<PeerAuditArchiveAttestationRequest>,
) -> Response {
    if !archive_approver(&headers) {
        return (StatusCode::FORBIDDEN, "approver or admin role required").into_response();
    }
    let Some(coordinator) = state.trust_rotation_coordinator else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match coordinator
        .acknowledge_peer_audit_archive(
            &request.source_cluster_id,
            request.through_log_index,
            &request.sha256,
            &request.manifest_id,
            &request.request_id,
        )
        .await
    {
        Ok(response) => Json(response).into_response(),
        Err(error) => (StatusCode::CONFLICT, error.to_string()).into_response(),
    }
}

async fn enable_audit_retention<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    headers: axum::http::HeaderMap,
    Json(request): Json<EnableAuditRetentionRequest>,
) -> Response {
    if !archive_approver(&headers) {
        return (StatusCode::FORBIDDEN, "approver or admin role required").into_response();
    }
    match std::env::var("DATASPOOL_FEDERATION_CLUSTER_ID") {
        Ok(local) if local == request.local_cluster_id => {}
        _ => {
            return (
                StatusCode::FORBIDDEN,
                "local_cluster_id must match configured DATASPOOL_FEDERATION_CLUSTER_ID",
            )
                .into_response();
        }
    }
    let Some(raft) = state.raft else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match raft
        .propose(Command::EnableBilateralAuditRetention {
            local_cluster_id: request.local_cluster_id,
            peer_cluster_id: request.peer_cluster_id,
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: request.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => Json(response).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    }
}

async fn prune_audit_events<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    headers: axum::http::HeaderMap,
    Json(request): Json<PruneAuditEventsRequest>,
) -> Response {
    if !archive_approver(&headers) {
        return (StatusCode::FORBIDDEN, "approver or admin role required").into_response();
    }
    match std::env::var("DATASPOOL_FEDERATION_CLUSTER_ID") {
        Ok(local) if local == request.source_cluster_id => {}
        _ => {
            return (
                StatusCode::FORBIDDEN,
                "prune source_cluster_id must match configured DATASPOOL_FEDERATION_CLUSTER_ID",
            )
                .into_response();
        }
    }
    let Some(raft) = state.raft else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match raft
        .propose(Command::PruneAuditEvents {
            source_cluster_id: request.source_cluster_id,
            peer_cluster_id: request.peer_cluster_id,
            through_log_index: request.through_log_index,
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: request.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => Json(response).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    }
}

async fn list_audit_events_page<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Query(query): Query<AuditQuery>,
) -> Response {
    let limit = query.limit.unwrap_or(100).clamp(1, 200);
    match state
        .tasks
        .list_audit_events_before(query.before_log_index, limit)
        .await
    {
        Ok(events) => Json(audit_page(events, limit)).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn list_audit_events_legacy<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Query(query): Query<AuditQuery>,
) -> Response {
    match state
        .tasks
        .list_audit_events(query.limit.unwrap_or(100))
        .await
    {
        Ok(events) => Json(events).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

#[derive(Debug, Deserialize)]
struct RegisterFederatedClusterRequest {
    cluster_id: String,
    endpoint: String,
    identity_fingerprint: String,
    version: String,
    #[serde(default)]
    capabilities: std::collections::BTreeSet<String>,
    request_id: String,
}

#[derive(Debug, Deserialize)]
struct CreateFederatedTrustRotationRequest {
    rotation_id: String,
    peer_cluster_id: String,
    local_ca_bundle_pem: String,
    peer_ca_bundle_pem: String,
    local_leaf_fingerprint: String,
    peer_leaf_fingerprint: String,
    overlap_ms: i64,
    request_id: String,
}

#[derive(Debug, Deserialize)]
struct TrustRotationActionRequest {
    request_id: String,
}

#[derive(Debug, Deserialize)]
struct TrustRotationRollbackRequest {
    request_id: String,
    reason: String,
}

#[derive(Debug, Deserialize)]
struct TrustRotationRecoveryRequest {
    request_id: String,
    expected_action: FederatedTrustRotationRecoveryAction,
}

#[derive(Debug, Deserialize)]
struct TrustRotationManualHandoffRequest {
    request_id: String,
    reason: String,
}

#[derive(Debug, Serialize)]
struct TrustRotationManualHandoffResponse {
    accepted: bool,
    diagnostics: FederatedTrustRotationDiagnostics,
}

#[derive(Debug, Deserialize, Default)]
struct TrustRotationListQuery {
    phase: Option<String>,
    peer_cluster_id: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

#[derive(Debug, Serialize)]
struct TrustRotationRecoveryResponse {
    expected_action: FederatedTrustRotationRecoveryAction,
    before: FederatedTrustRotationDiagnostics,
    after: FederatedTrustRotationDiagnostics,
}

/// Sanitized operator projection. CA bundle PEM is deliberately never serialized to the UI.
#[derive(Debug, Serialize)]
struct TrustRotationOperatorSummary {
    rotation_id: String,
    peer_cluster_id: String,
    phase: FederatedTrustRotationPhase,
    local_ca_bundle_fingerprint: String,
    peer_ca_bundle_fingerprint: String,
    local_leaf_fingerprint: String,
    peer_leaf_fingerprint: String,
    overlap_ms: i64,
    activation_barrier_committed: bool,
    local_activation_expires_at_ms: Option<i64>,
    peer_activation_expires_at_ms: Option<i64>,
    local_staged: bool,
    peer_staged: bool,
    local_deployment_ready: bool,
    peer_deployment_ready: bool,
    local_retired: bool,
    peer_retired: bool,
    revision: u64,
    created_at_ms: i64,
    updated_at_ms: i64,
}

async fn create_federated_trust_rotation<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    headers: axum::http::HeaderMap,
    Json(request): Json<CreateFederatedTrustRotationRequest>,
) -> Response {
    let Some(coordinator) = state.trust_rotation_coordinator else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match coordinator
        .start_rotation(
            &request.rotation_id,
            &request.peer_cluster_id,
            request.local_ca_bundle_pem,
            request.peer_ca_bundle_pem,
            &request.local_leaf_fingerprint,
            &request.peer_leaf_fingerprint,
            request.overlap_ms,
            &request.request_id,
            &request_actor(&headers),
        )
        .await
    {
        Ok(rotation) => Json(rotation).into_response(),
        Err(error) => {
            audit_rotation_operation_failure(
                &coordinator,
                &request.rotation_id,
                &request.request_id,
                &request_actor(&headers),
                "create",
                "failed",
                &error.to_string(),
            )
            .await;
            (StatusCode::CONFLICT, error.to_string()).into_response()
        }
    }
}

async fn list_federated_trust_rotations<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Query(query): Query<TrustRotationListQuery>,
) -> Response {
    const VALID_PHASES: &[&str] = &[
        "staging",
        "awaiting_deployment",
        "activation_barrier",
        "activating",
        "recovery_required",
        "overlap",
        "retiring",
        "completed",
        "rolling_back",
        "rolled_back",
    ];
    if query
        .phase
        .as_deref()
        .is_some_and(|phase| !VALID_PHASES.contains(&phase))
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError::new("invalid trust-rotation phase filter")),
        )
            .into_response();
    }
    match state.tasks.list_federated_trust_rotations().await {
        Ok(mut rotations) => {
            if let Some(phase) = query.phase.as_deref() {
                rotations.retain(|rotation| {
                    serde_json::to_value(rotation.phase)
                        .ok()
                        .and_then(|value| value.as_str().map(str::to_owned))
                        .as_deref()
                        == Some(phase)
                });
            }
            if let Some(peer_cluster_id) = query.peer_cluster_id.as_deref() {
                rotations.retain(|rotation| rotation.peer_cluster_id == peer_cluster_id);
            }
            rotations.sort_by_key(|rotation| std::cmp::Reverse(rotation.updated_at_ms));
            let offset = query.offset.unwrap_or(0);
            let limit = query.limit.unwrap_or(100).clamp(1, 500);
            Json(
                rotations
                    .into_iter()
                    .skip(offset)
                    .take(limit)
                    .collect::<Vec<_>>(),
            )
            .into_response()
        }
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn list_trust_rotation_operator_summaries<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Query(query): Query<TrustRotationListQuery>,
) -> Response {
    const VALID_PHASES: &[&str] = &[
        "staging",
        "awaiting_deployment",
        "activation_barrier",
        "activating",
        "recovery_required",
        "overlap",
        "retiring",
        "completed",
        "rolling_back",
        "rolled_back",
    ];
    if query
        .phase
        .as_deref()
        .is_some_and(|phase| !VALID_PHASES.contains(&phase))
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError::new("invalid trust-rotation phase filter")),
        )
            .into_response();
    }
    match state.tasks.list_federated_trust_rotations().await {
        Ok(mut rotations) => {
            if let Some(phase) = query.phase.as_deref() {
                rotations.retain(|rotation| {
                    serde_json::to_value(rotation.phase)
                        .ok()
                        .and_then(|value| value.as_str().map(str::to_owned))
                        .as_deref()
                        == Some(phase)
                });
            }
            if let Some(peer_cluster_id) = query.peer_cluster_id.as_deref() {
                rotations.retain(|rotation| rotation.peer_cluster_id == peer_cluster_id);
            }
            rotations.sort_by_key(|rotation| std::cmp::Reverse(rotation.updated_at_ms));
            let offset = query.offset.unwrap_or(0);
            let limit = query.limit.unwrap_or(25).clamp(1, 100);
            let summaries = rotations
                .into_iter()
                .skip(offset)
                .take(limit)
                .map(|rotation| TrustRotationOperatorSummary {
                    rotation_id: rotation.rotation_id,
                    peer_cluster_id: rotation.peer_cluster_id,
                    phase: rotation.phase,
                    local_ca_bundle_fingerprint: rotation.local_ca_bundle_fingerprint,
                    peer_ca_bundle_fingerprint: rotation.peer_ca_bundle_fingerprint,
                    local_leaf_fingerprint: rotation.local_leaf_fingerprint,
                    peer_leaf_fingerprint: rotation.peer_leaf_fingerprint,
                    overlap_ms: rotation.overlap_ms,
                    activation_barrier_committed: rotation.activation_barrier_committed,
                    local_activation_expires_at_ms: rotation.local_activation_expires_at_ms,
                    peer_activation_expires_at_ms: rotation.peer_activation_expires_at_ms,
                    local_staged: rotation.local_staged,
                    peer_staged: rotation.peer_staged,
                    local_deployment_ready: rotation.local_deployment_ready,
                    peer_deployment_ready: rotation.peer_deployment_ready,
                    local_retired: rotation.local_retired,
                    peer_retired: rotation.peer_retired,
                    revision: rotation.revision,
                    created_at_ms: rotation.created_at_ms,
                    updated_at_ms: rotation.updated_at_ms,
                })
                .collect::<Vec<_>>();
            Json(summaries).into_response()
        }
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn get_federated_trust_rotation<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(rotation_id): Path<String>,
) -> Response {
    match state.tasks.get_federated_trust_rotation(&rotation_id).await {
        Ok(Some(rotation)) => Json(rotation).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn mark_trust_rotation_deployment_ready<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(rotation_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<TrustRotationActionRequest>,
) -> Response {
    let Some(coordinator) = state.trust_rotation_coordinator else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match coordinator
        .mark_local_deployment_ready(&rotation_id, &request.request_id, &request_actor(&headers))
        .await
    {
        Ok(rotation) => Json(rotation).into_response(),
        Err(error) => {
            audit_rotation_operation_failure(
                &coordinator,
                &rotation_id,
                &request.request_id,
                &request_actor(&headers),
                "deployment_ready",
                "failed",
                &error.to_string(),
            )
            .await;
            (StatusCode::CONFLICT, error.to_string()).into_response()
        }
    }
}

async fn authorize_trust_rotation_activation<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(rotation_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<TrustRotationActionRequest>,
) -> Response {
    let Some(coordinator) = state.trust_rotation_coordinator else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match coordinator
        .authorize_activation(&rotation_id, &request.request_id, &request_actor(&headers))
        .await
    {
        Ok(rotation) => Json(rotation).into_response(),
        Err(error) => {
            audit_rotation_operation_failure(
                &coordinator,
                &rotation_id,
                &request.request_id,
                &request_actor(&headers),
                "authorize_activation",
                "failed",
                &error.to_string(),
            )
            .await;
            (StatusCode::CONFLICT, error.to_string()).into_response()
        }
    }
}

async fn activate_trust_rotation<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(rotation_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<TrustRotationActionRequest>,
) -> Response {
    let Some(coordinator) = state.trust_rotation_coordinator else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match coordinator
        .activate_both(&rotation_id, &request.request_id, &request_actor(&headers))
        .await
    {
        Ok(rotation) => Json(rotation).into_response(),
        Err(error) => {
            audit_rotation_operation_failure(
                &coordinator,
                &rotation_id,
                &request.request_id,
                &request_actor(&headers),
                "activate",
                "failed",
                &error.to_string(),
            )
            .await;
            (StatusCode::CONFLICT, error.to_string()).into_response()
        }
    }
}

async fn retire_trust_rotation<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(rotation_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<TrustRotationActionRequest>,
) -> Response {
    let Some(coordinator) = state.trust_rotation_coordinator else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match coordinator
        .retire_both(&rotation_id, &request.request_id, &request_actor(&headers))
        .await
    {
        Ok(rotation) => Json(rotation).into_response(),
        Err(error) => {
            audit_rotation_operation_failure(
                &coordinator,
                &rotation_id,
                &request.request_id,
                &request_actor(&headers),
                "retire",
                "failed",
                &error.to_string(),
            )
            .await;
            (StatusCode::CONFLICT, error.to_string()).into_response()
        }
    }
}

async fn rollback_trust_rotation<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(rotation_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<TrustRotationRollbackRequest>,
) -> Response {
    let Some(coordinator) = state.trust_rotation_coordinator else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match coordinator
        .rollback_before_activation(
            &rotation_id,
            &request.reason,
            &request.request_id,
            &request_actor(&headers),
        )
        .await
    {
        Ok(rotation) => Json(rotation).into_response(),
        Err(error) => {
            audit_rotation_operation_failure(
                &coordinator,
                &rotation_id,
                &request.request_id,
                &request_actor(&headers),
                "rollback",
                "failed",
                &error.to_string(),
            )
            .await;
            (StatusCode::CONFLICT, error.to_string()).into_response()
        }
    }
}

async fn diagnose_trust_rotation<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(rotation_id): Path<String>,
) -> Response {
    let Some(coordinator) = state.trust_rotation_coordinator else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match coordinator.inspect_bilateral(&rotation_id).await {
        Ok(diagnostics) => Json(diagnostics).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    }
}

async fn record_trust_rotation_manual_handoff<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(rotation_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<TrustRotationManualHandoffRequest>,
) -> Response {
    let Some(coordinator) = state.trust_rotation_coordinator else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    if request.request_id.trim().is_empty()
        || request.request_id.len() > 64
        || request.reason.trim().is_empty()
        || request.reason.len() > 470
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError::new(
                "request_id must contain 1-64 bytes and reason 1-470 bytes",
            )),
        )
            .into_response();
    }
    let actor = request_actor(&headers);
    let details = format!("reason={}", request.reason.trim());
    let resource_id = format!("federated_trust_rotation:{rotation_id}");
    let prior_events = match state
        .tasks
        .list_audit_events_for_resource(&resource_id, 1000)
        .await
    {
        Ok(events) => events,
        Err(error) => return internal_error(error),
    };
    if let Some(prior) = prior_events.iter().find(|event| {
        event.request_id == request.request_id
            && event.action == "federation.trust_rotation.manual_handoff"
    }) {
        if prior.actor != actor
            || !prior
                .details
                .as_deref()
                .is_some_and(|value| value.ends_with(&format!("; {details}")))
        {
            return (
                StatusCode::CONFLICT,
                Json(ApiError::new(
                    "request_id was already used by a different operator or handoff reason",
                )),
            )
                .into_response();
        }
        if prior.outcome == "accepted" {
            return match coordinator.inspect_bilateral(&rotation_id).await {
                Ok(diagnostics) => Json(TrustRotationManualHandoffResponse {
                    accepted: true,
                    diagnostics,
                })
                .into_response(),
                Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
            };
        }
        return (
            StatusCode::CONFLICT,
            Json(ApiError::new(format!(
                "the original manual handoff request is already recorded as {}",
                prior.outcome
            ))),
        )
            .into_response();
    }
    match coordinator
        .record_manual_handoff(
            &rotation_id,
            &request.request_id,
            &actor,
            &request_role(&headers),
            &request.reason,
        )
        .await
    {
        Ok(diagnostics) => Json(TrustRotationManualHandoffResponse {
            accepted: true,
            diagnostics,
        })
        .into_response(),
        Err(error) => {
            let status = if matches!(error, crate::DatspoolError::Raft(_))
                || error.to_string().contains("local Raft quorum")
            {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::CONFLICT
            };
            (status, Json(ApiError::new(error.to_string()))).into_response()
        }
    }
}

async fn list_trust_rotation_audit_legacy<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(rotation_id): Path<String>,
    Query(query): Query<AuditQuery>,
) -> Response {
    let resource_id = format!("federated_trust_rotation:{rotation_id}");
    match state
        .tasks
        .list_audit_events_for_resource(&resource_id, query.limit.unwrap_or(100))
        .await
    {
        Ok(events) => Json(events).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn list_trust_rotation_audit<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(rotation_id): Path<String>,
    Query(query): Query<AuditQuery>,
) -> Response {
    let resource_id = format!("federated_trust_rotation:{rotation_id}");
    let limit = query.limit.unwrap_or(100).clamp(1, 200);
    match state
        .tasks
        .list_audit_events_for_resource_before(&resource_id, query.before_log_index, limit)
        .await
    {
        Ok(events) => Json(audit_page(events, limit)).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn recover_trust_rotation<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(rotation_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<TrustRotationRecoveryRequest>,
) -> Response {
    let Some(coordinator) = state.trust_rotation_coordinator else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let actor = request_actor(&headers);
    let role = request_role(&headers);
    if !role_can_recover(&role, &request.expected_action) {
        let audit_persisted = audit_rotation_operation_failure(
            &coordinator,
            &rotation_id,
            &request.request_id,
            &actor,
            "recover",
            "rejected",
            &format!(
                "role={role} is not authorized for {:?}",
                request.expected_action
            ),
        )
        .await;
        if !audit_persisted {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(ApiError::new(
                    "role authorization failed and its rejection audit could not be committed",
                )),
            )
                .into_response();
        }
        return (StatusCode::FORBIDDEN, Json(ApiError::new("this recovery action requires the approver role or is outside the approver role's scope"))).into_response();
    }
    let resource_id = format!("federated_trust_rotation:{rotation_id}");
    let prior_events = match state
        .tasks
        .list_audit_events_for_resource(&resource_id, 1000)
        .await
    {
        Ok(events) => events,
        Err(error) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(ApiError::new(format!(
                    "cannot verify recovery request idempotency: {error}"
                ))),
            )
                .into_response();
        }
    };
    if let Some(prior) = prior_events.iter().find(|event| {
        event.request_id == request.request_id
            && event.action == "federation.trust_rotation.recover"
    }) {
        let expected_details = format!("expected_action={:?}", request.expected_action);
        if prior.actor != actor || prior.details.as_deref() != Some(expected_details.as_str()) {
            return (
                StatusCode::CONFLICT,
                Json(ApiError::new(
                    "request_id was already used by a different operator or recovery action",
                )),
            )
                .into_response();
        }
        if prior.outcome == "committed" {
            if let Err(error) = coordinator
                .record_bilateral_operation_outcome(
                    &rotation_id,
                    &request.request_id,
                    &actor,
                    "recover",
                    "committed",
                    &expected_details,
                )
                .await
            {
                tracing::error!(rotation_id, %error, request_id = %request.request_id, "failed to reconcile bilateral committed recovery audit replay");
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(ApiError::new("recovery is committed locally but its peer audit record is not yet confirmed; inspect both Raft audit streams before retrying")),
                )
                    .into_response();
            }
            return match coordinator.inspect_bilateral(&rotation_id).await {
                Ok(current) => Json(TrustRotationRecoveryResponse {
                    expected_action: request.expected_action.clone(),
                    before: current.clone(),
                    after: current,
                })
                .into_response(),
                Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
            };
        }
        return (
            StatusCode::CONFLICT,
            Json(ApiError::new(format!(
                "the original recovery request is already recorded as {}",
                prior.outcome
            ))),
        )
            .into_response();
    }
    let before = match coordinator.inspect_bilateral(&rotation_id).await {
        Ok(diagnostics) => diagnostics,
        Err(error) => {
            let audit_persisted = audit_rotation_operation_failure(
                &coordinator,
                &rotation_id,
                &request.request_id,
                &actor,
                "recover_diagnostics",
                "failed",
                &error.to_string(),
            )
            .await;
            if !audit_persisted {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(ApiError::new("diagnostics failed and the failure audit could not be committed; inspect the Raft audit stream before retrying")),
                ).into_response();
            }
            return (StatusCode::BAD_GATEWAY, error.to_string()).into_response();
        }
    };
    if before.recommended_action != request.expected_action
        || !before.automated_recovery_safe
        || !before.safety_violations.is_empty()
    {
        let audit_persisted = audit_rotation_operation_failure(
            &coordinator,
            &rotation_id,
            &request.request_id,
            &actor,
            "recover",
            "rejected",
            "expected action is stale or bilateral diagnostics report unsafe recovery",
        )
        .await;
        if !audit_persisted {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(ApiError::new("recovery was blocked but its rejection audit could not be committed; inspect the Raft audit stream")),
            ).into_response();
        }
        return (
            StatusCode::CONFLICT,
            Json(ApiError::new(
                "recovery action is stale or unsafe; refresh bilateral diagnostics before retrying",
            )),
        )
            .into_response();
    }
    match coordinator
        .recover_rotation(
            &rotation_id,
            &request.expected_action,
            &request.request_id,
            &actor,
        )
        .await
    {
        Ok(_) => {
            if let Err(error) = coordinator
                .record_bilateral_operation_outcome(
                    &rotation_id,
                    &request.request_id,
                    &actor,
                    "recover",
                    "committed",
                    &format!("expected_action={:?}", request.expected_action),
                )
                .await
            {
                tracing::error!(rotation_id, %error, request_id = %request.request_id, "recovery may have committed but its operator outcome audit did not");
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(ApiError::new("recovery may have committed but its operator outcome audit could not be committed; inspect bilateral state and the Raft audit stream before retrying")),
                ).into_response();
            }
            match coordinator.inspect_bilateral(&rotation_id).await {
                Ok(after) => Json(TrustRotationRecoveryResponse {
                    expected_action: request.expected_action,
                    before,
                    after,
                })
                .into_response(),
                Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
            }
        }
        Err(error) => {
            let audit_persisted = audit_rotation_operation_failure(
                &coordinator,
                &rotation_id,
                &request.request_id,
                &actor,
                "recover",
                "failed",
                &error.to_string(),
            )
            .await;
            if !audit_persisted {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(ApiError::new("recovery failed and its outcome audit could not be committed; inspect bilateral state and the Raft audit stream before retrying")),
                ).into_response();
            }
            (StatusCode::CONFLICT, error.to_string()).into_response()
        }
    }
}

pub(crate) fn validate_federated_credential_config(
    value: &serde_json::Value,
) -> Option<&'static str> {
    match value {
        serde_json::Value::Object(object) => {
            for (key, value) in object {
                let normalized_key = key
                    .bytes()
                    .filter(|byte| *byte != b'_' && *byte != b'-')
                    .map(|byte| byte.to_ascii_lowercase() as char)
                    .collect::<String>();
                let contains_inline_secret = matches!(
                    normalized_key.as_str(),
                    "password"
                        | "apikey"
                        | "xapikey"
                        | "authorization"
                        | "proxyauthorization"
                        | "accesstoken"
                        | "refreshtoken"
                        | "authtoken"
                        | "clientsecret"
                        | "bearertoken"
                );
                if contains_inline_secret
                    && !value.is_null()
                    && value.as_str().is_none_or(|secret| !secret.is_empty())
                {
                    return Some(
                        "inline password/api_key is forbidden; configure credential_ref on the executing Dataspool workers",
                    );
                }
                if normalized_key == "urls" {
                    let Some(urls) = value.as_array() else {
                        return Some("urls must be an array of credential-free HTTP(S) endpoints");
                    };
                    for endpoint in urls {
                        let Some(endpoint) = endpoint.as_str() else {
                            return Some("each Elasticsearch URL must be a string");
                        };
                        let Ok(parsed) = url::Url::parse(endpoint) else {
                            return Some("Elasticsearch endpoint URL is invalid");
                        };
                        if !matches!(parsed.scheme(), "http" | "https")
                            || parsed.host_str().is_none()
                            || !parsed.username().is_empty()
                            || parsed.password().is_some()
                            || parsed.query().is_some()
                            || parsed.fragment().is_some()
                        {
                            return Some(
                                "Elasticsearch URLs must not embed credentials, query parameters or fragments",
                            );
                        }
                    }
                }
                if normalized_key == "credentialref" {
                    let Some(reference) = value.as_str() else {
                        return Some("credential_ref must be a string identifier");
                    };
                    if reference.is_empty()
                        || reference.len() > 64
                        || !reference.bytes().all(|byte| {
                            byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'
                        })
                    {
                        return Some(
                            "credential_ref must contain 1-64 uppercase letters, digits or underscores",
                        );
                    }
                }
                if let Some(reason) = validate_federated_credential_config(value) {
                    return Some(reason);
                }
            }
            None
        }
        serde_json::Value::Array(items) => {
            items.iter().find_map(validate_federated_credential_config)
        }
        _ => None,
    }
}

#[derive(Debug, Deserialize)]
struct CreateFederatedMigrationRequest {
    migration_id: String,
    source_cluster: String,
    target_cluster: String,
    task_id: String,
    #[serde(default)]
    required_capabilities: std::collections::BTreeSet<String>,
    request_id: String,
    #[serde(default)]
    task_name: Option<String>,
    #[serde(default)]
    source_config: Option<String>,
    #[serde(default)]
    sink_config: Option<String>,
    #[serde(default)]
    transform_config: Option<String>,
    #[serde(default)]
    sharding_strategy: Option<String>,
    #[serde(default)]
    priority: Option<i32>,
    #[serde(default)]
    tags: std::collections::HashMap<String, String>,
    #[serde(default)]
    deadline_at_ms: Option<i64>,
    #[serde(default)]
    execution_budget_ms: Option<u64>,
    #[serde(default)]
    retry_budget: Option<u32>,
    #[serde(default)]
    timeout_policy: Option<MigrationTimeoutPolicy>,
}

#[derive(Debug, Deserialize)]
struct MigrationPreflightRequest {
    source_config: String,
    sink_config: String,
}

#[derive(Debug, Deserialize, Default)]
struct VerifyFederatedMigrationRequest {
    page_size: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct TransitionFederatedMigrationRequest {
    next_state: MigrationState,
    expected_generation: u64,
    request_id: String,
    error: Option<String>,
}

async fn audit_rotation_operation_failure(
    coordinator: &FederatedTrustRotationCoordinator,
    rotation_id: &str,
    request_id: &str,
    actor: &str,
    action: &str,
    outcome: &str,
    details: &str,
) -> bool {
    match coordinator
        .record_operation_outcome(rotation_id, request_id, actor, action, outcome, details)
        .await
    {
        Ok(()) => true,
        Err(audit_error) => {
            tracing::error!(rotation_id, request_id, action, %audit_error, "failed to persist trust rotation operation audit");
            false
        }
    }
}

fn role_can_recover(role: &str, action: &FederatedTrustRotationRecoveryAction) -> bool {
    if role == "admin" {
        return true;
    }
    match action {
        FederatedTrustRotationRecoveryAction::RetireBoth => role == "approver",
        _ => role == "operator",
    }
}

fn request_role(headers: &axum::http::HeaderMap) -> String {
    headers
        .get("x-dataspool-role")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("unknown")
        .to_string()
}

fn request_actor(headers: &axum::http::HeaderMap) -> String {
    headers
        .get("x-dataspool-actor")
        .and_then(|v| v.to_str().ok())
        .filter(|v| !v.trim().is_empty() && v.len() <= 128)
        .unwrap_or("anonymous")
        .to_string()
}

async fn register_federated_cluster<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    headers: axum::http::HeaderMap,
    Json(request): Json<RegisterFederatedClusterRequest>,
) -> Response {
    let Some(raft) = state.raft else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let now = chrono::Utc::now().timestamp_millis();
    let cluster = FederatedCluster {
        cluster_id: request.cluster_id,
        endpoint: request.endpoint,
        identity_fingerprint: request.identity_fingerprint,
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
        version: request.version,
        capabilities: request.capabilities,
        status: FederatedClusterStatus::Healthy,
        last_seen_at_ms: now,
        updated_at_ms: now,
    };
    match raft
        .propose(Command::UpsertFederatedCluster {
            cluster,
            request_id: request.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => Json(response).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    }
}

#[derive(Debug, Deserialize)]
struct StageFederatedTrustBundleRequest {
    #[serde(default)]
    current_fingerprint: String,
    bundle_pem: String,
    request_id: String,
}

#[derive(Debug, Deserialize)]
struct ActivateFederatedTrustBundleRequest {
    bundle_fingerprint: String,
    overlap_ms: i64,
    request_id: String,
}

#[derive(Debug, Deserialize)]
struct RetireFederatedTrustBundleRequest {
    request_id: String,
}

async fn stage_federated_trust_bundle<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(cluster_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<StageFederatedTrustBundleRequest>,
) -> Response {
    let Some(raft) = state.raft else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let fingerprint = match crate::federation::validate_trust_bundle(&request.bundle_pem) {
        Ok(value) => value,
        Err(error) => return (StatusCode::BAD_REQUEST, error).into_response(),
    };
    match raft
        .propose(Command::StageFederatedTrustBundle {
            cluster_id,
            current_fingerprint: request.current_fingerprint,
            bundle_pem: request.bundle_pem,
            bundle_fingerprint: fingerprint,
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: request.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => Json(response).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    }
}

async fn activate_federated_trust_bundle<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(cluster_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<ActivateFederatedTrustBundleRequest>,
) -> Response {
    let Some(raft) = state.raft else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match raft
        .propose(Command::ActivateFederatedTrustBundle {
            cluster_id,
            bundle_fingerprint: request.bundle_fingerprint,
            at_ms: chrono::Utc::now().timestamp_millis(),
            overlap_ms: request.overlap_ms,
            request_id: request.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => Json(response).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    }
}

async fn retire_federated_trust_bundle<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(cluster_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<RetireFederatedTrustBundleRequest>,
) -> Response {
    let Some(raft) = state.raft else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match raft
        .propose(Command::RetireFederatedTrustBundle {
            cluster_id,
            at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: request.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => Json(response).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    }
}

#[derive(Debug, Deserialize)]
struct FederatedHeartbeatRequest {
    identity_fingerprint: String,
    status: FederatedClusterStatus,
    request_id: String,
}

async fn heartbeat_federated_cluster<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(cluster_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<FederatedHeartbeatRequest>,
) -> Response {
    let Some(raft) = state.raft else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match raft
        .propose(Command::HeartbeatFederatedCluster {
            cluster_id,
            identity_fingerprint: request.identity_fingerprint,
            status: request.status,
            last_seen_at_ms: chrono::Utc::now().timestamp_millis(),
            request_id: request.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => Json(response).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    }
}

async fn create_federated_migration<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    headers: axum::http::HeaderMap,
    Json(request): Json<CreateFederatedMigrationRequest>,
) -> Response {
    let Some(raft) = state.raft else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let now = chrono::Utc::now().timestamp_millis();
    // Federated plans are replicated through Raft and across the peer RPC.
    // Reject inline credential material before constructing the Raft command.
    for (label, raw) in [
        ("source_config", request.source_config.as_deref()),
        ("sink_config", request.sink_config.as_deref()),
    ] {
        if let Some(raw) = raw {
            if let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) {
                if let Some(reason) = validate_federated_credential_config(&value) {
                    return (StatusCode::BAD_REQUEST, format!("{label}: {reason}")).into_response();
                }
            }
        }
    }
    let source_config = match request.source_config.as_deref() {
        Some(value)
            if !value.trim().is_empty()
                && serde_json::from_str::<serde_json::Value>(value)
                    .is_ok_and(|parsed| parsed.is_object()) =>
        {
            value.to_string()
        }
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                "source_config must be a valid JSON object".to_string(),
            )
                .into_response();
        }
    };
    let sink_config = match request.sink_config.as_deref() {
        Some(value)
            if !value.trim().is_empty()
                && serde_json::from_str::<serde_json::Value>(value)
                    .is_ok_and(|parsed| parsed.is_object()) =>
        {
            value.to_string()
        }
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                "sink_config must be a valid JSON object".to_string(),
            )
                .into_response();
        }
    };
    let priority = request.priority.unwrap_or(1);
    if !(0..=3).contains(&priority) {
        return (
            StatusCode::BAD_REQUEST,
            "priority must be between 0 and 3".to_string(),
        )
            .into_response();
    }
    let task_name = request
        .task_name
        .clone()
        .unwrap_or_else(|| request.migration_id.clone());
    if task_name.trim().is_empty() || task_name.len() > 256 {
        return (
            StatusCode::BAD_REQUEST,
            "task_name must contain 1-256 characters".to_string(),
        )
            .into_response();
    }
    let migration = FederatedMigration {
        task_name,
        migration_id: request.migration_id,
        source_cluster: request.source_cluster,
        target_cluster: request.target_cluster,
        task_id: request.task_id,
        required_capabilities: request.required_capabilities,
        state: MigrationState::Planned,
        generation: 0,
        created_at_ms: now,
        updated_at_ms: now,
        last_error: None,
        source_config,
        sink_config,
        transform_config: request.transform_config,
        sharding_strategy: request.sharding_strategy,
        priority,
        tags: request.tags,
        source_task_id: None,
        remote_task_id: None,
        remote_task_state: None,
        remote_checkpoint: None,
        last_reconciled_at_ms: None,
        deadline_at_ms: request.deadline_at_ms,
        execution_budget_ms: request.execution_budget_ms,
        retry_budget: request.retry_budget,
        timeout_policy: request.timeout_policy.unwrap_or_default(),
    };
    match raft
        .propose(Command::CreateFederatedMigration {
            migration: Box::new(migration),
            request_id: request.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => Json(response).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    }
}

async fn transition_federated_migration<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(migration_id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<TransitionFederatedMigrationRequest>,
) -> Response {
    let Some(raft) = state.raft else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match raft
        .propose(Command::TransitionFederatedMigration {
            migration_id,
            next_state: request.next_state,
            expected_generation: request.expected_generation,
            at_ms: chrono::Utc::now().timestamp_millis(),
            error: request.error,
            request_id: request.request_id,
            actor: request_actor(&headers),
        })
        .await
    {
        Ok(response) if response.success => Json(response).into_response(),
        Ok(response) => (StatusCode::CONFLICT, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    }
}

async fn overview<S: KvStore + Clone>(State(state): State<ApiState<S>>) -> Response {
    if let Some(raft) = state.raft.as_ref()
        && let Err(error) = raft.ensure_linearizable().await
    {
        return (StatusCode::SERVICE_UNAVAILABLE, error.to_string()).into_response();
    }
    let metrics = match state.tasks.operational_metrics().await {
        Ok(value) => value,
        Err(error) => return internal_error(error),
    };
    let clusters = match state.tasks.list_federated_clusters().await {
        Ok(value) => value,
        Err(error) => return internal_error(error),
    };
    let migrations = match state.tasks.list_federated_migrations().await {
        Ok(value) => value,
        Err(error) => return internal_error(error),
    };
    let alerts = match state.tasks.sla_alerts().await {
        Ok(value) => value,
        Err(error) => return internal_error(error),
    };
    let nodes = match state.tasks.list_nodes().await {
        Ok(value) => value,
        Err(error) => return internal_error(error),
    };
    let tasks = match state.tasks.list_tasks().await {
        Ok(value) => value,
        Err(error) => return internal_error(error),
    };
    let docs_processed_total: u64 = tasks.iter().map(|task| task.aggregate.docs_processed).sum();
    let bytes_processed_total: u64 = tasks
        .iter()
        .map(|task| task.aggregate.bytes_processed)
        .sum();
    let throughput_docs_per_sec: f64 = tasks
        .iter()
        .map(|task| task.aggregate.throughput_docs_per_sec)
        .sum();
    let task_progress: Vec<_> = tasks.into_iter().map(|task| serde_json::json!({
        "task_id": task.task_id,
        "name": task.name,
        "state": task.state,
        "shard_count": task.shard_count,
        "completed_shards": task.aggregate.completed_shards,
        "failed_shards": task.aggregate.failed_shards,
        "docs_processed": task.aggregate.docs_processed,
        "bytes_processed": task.aggregate.bytes_processed,
        "throughput_docs_per_sec": task.aggregate.throughput_docs_per_sec,
        "updated_at": task.updated_at.duration_since(std::time::UNIX_EPOCH).ok().map(|duration| duration.as_millis() as u64),
    })).collect();
    let clusters: Vec<_> = clusters
        .into_iter()
        .map(federated_cluster_operator_projection)
        .collect();
    let migrations: Vec<_> = migrations
        .into_iter()
        .map(federated_migration_operator_projection)
        .collect();
    let nodes: Vec<_> = nodes
        .into_iter()
        .map(|node| {
            serde_json::json!({
                "node_id": node.node_id,
                "address": node.address,
                "status": node.status,
                "last_heartbeat_ms": node.last_heartbeat_ms,
            })
        })
        .collect();
    Json(serde_json::json!({
        "collected_at_ms": chrono::Utc::now().timestamp_millis(),
        "metrics": metrics,
        "summary": {
            "docs_processed_total": docs_processed_total,
            "bytes_processed_total": bytes_processed_total,
            "throughput_docs_per_sec": throughput_docs_per_sec,
        },
        "tasks": task_progress,
        "clusters": clusters,
        "migrations": migrations,
        "alerts": alerts,
        "nodes": nodes,
    }))
    .into_response()
}

async fn preflight_federated_migration(Json(request): Json<MigrationPreflightRequest>) -> Response {
    for (label, raw) in [
        ("source_config", request.source_config.as_str()),
        ("sink_config", request.sink_config.as_str()),
    ] {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiError::new(format!("{label} is not valid JSON"))),
            )
                .into_response();
        };
        if let Some(reason) = validate_federated_credential_config(&value) {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiError::new(format!("{label}: {reason}"))),
            )
                .into_response();
        }
    }
    let source: crate::drivers::document::DocumentConfig =
        match serde_json::from_str::<SourceConfig>(&request.source_config) {
            Ok(SourceConfig::Document { config }) => config,
            Ok(_) => return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(ApiError::new(
                    "preflight currently supports Elasticsearch-compatible document sources only",
                )),
            )
                .into_response(),
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiError::new(
                        "source_config is not a valid document source configuration",
                    )),
                )
                    .into_response();
            }
        };
    let target: crate::drivers::document::DocumentConfig =
        match serde_json::from_str::<SinkConfig>(&request.sink_config) {
            Ok(SinkConfig::Document { config }) => config,
            Ok(_) => {
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(ApiError::new(
                        "preflight currently supports Elasticsearch-compatible document sinks only",
                    )),
                )
                    .into_response();
            }
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiError::new(
                        "sink_config is not a valid document sink configuration",
                    )),
                )
                    .into_response();
            }
        };
    let report = crate::drivers::document::preflight_migration(&source, &target).await;
    Json(report).into_response()
}

async fn preflight_stored_federated_migration<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(migration_id): Path<String>,
) -> Response {
    let migration = match state.tasks.get_federated_migration(&migration_id).await {
        Ok(Some(value)) => value,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(error) => return internal_error(error),
    };
    let source: SourceConfig = match serde_json::from_str(&migration.source_config) {
        Ok(value @ SourceConfig::Document { .. }) => value,
        _ => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(ApiError::new(
                    "stored migration source is not an Elasticsearch document source",
                )),
            )
                .into_response();
        }
    };
    let target: SinkConfig = match serde_json::from_str(&migration.sink_config) {
        Ok(value @ SinkConfig::Document { .. }) => value,
        _ => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(ApiError::new(
                    "stored migration target is not an Elasticsearch document sink",
                )),
            )
                .into_response();
        }
    };
    let (SourceConfig::Document { config: source }, SinkConfig::Document { config: target }) =
        (source, target)
    else {
        unreachable!("document config variants were checked above")
    };
    Json(crate::drivers::document::preflight_migration(&source, &target).await).into_response()
}

async fn verify_federated_migration<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(migration_id): Path<String>,
    Json(request): Json<VerifyFederatedMigrationRequest>,
) -> Response {
    if let Some(raft) = state.raft.as_ref()
        && let Err(error) = raft.ensure_linearizable().await
    {
        return (StatusCode::SERVICE_UNAVAILABLE, error.to_string()).into_response();
    }
    let migration = match state.tasks.get_federated_migration(&migration_id).await {
        Ok(Some(value)) => value,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(error) => return internal_error(error),
    };
    if migration.state != MigrationState::Completed {
        return (
            StatusCode::CONFLICT,
            Json(ApiError::new(
                "migration must be completed before data verification",
            )),
        )
            .into_response();
    }
    let source: SourceConfig = match serde_json::from_str(&migration.source_config) {
        Ok(value @ SourceConfig::Document { .. }) => value,
        Ok(_) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(ApiError::new(
                    "migration source is not an Elasticsearch-compatible document source",
                )),
            )
                .into_response();
        }
        Err(error) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(ApiError::new(format!(
                    "stored source configuration is invalid: {error}"
                ))),
            )
                .into_response();
        }
    };
    let target: SinkConfig = match serde_json::from_str(&migration.sink_config) {
        Ok(value @ SinkConfig::Document { .. }) => value,
        Ok(_) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(ApiError::new(
                    "migration target is not an Elasticsearch-compatible document sink",
                )),
            )
                .into_response();
        }
        Err(error) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(ApiError::new(format!(
                    "stored target configuration is invalid: {error}"
                ))),
            )
                .into_response();
        }
    };
    let (SourceConfig::Document { config: source }, SinkConfig::Document { config: target }) =
        (source, target)
    else {
        unreachable!("document configs were checked above")
    };
    let page_size = request.page_size.unwrap_or(1000).clamp(1, 10_000);
    match tokio::time::timeout(
        std::time::Duration::from_secs(30 * 60),
        crate::drivers::document::verify_source_target(&source, &target, page_size),
    )
    .await
    {
        Ok(Ok(report)) => {
            let is_consistent = report.is_consistent();
            Json(serde_json::json!({
                "source": report.source,
                "target": report.target,
                "count_matches": report.count_matches,
                "id_set_matches": report.id_set_matches,
                "content_matches": report.content_matches,
                "is_consistent": is_consistent,
            }))
            .into_response()
        }
        Ok(Err(error)) => (
            StatusCode::BAD_GATEWAY,
            Json(ApiError::new(format!(
                "migration verification failed: {error}"
            ))),
        )
            .into_response(),
        Err(_) => (
            StatusCode::GATEWAY_TIMEOUT,
            Json(ApiError::new(
                "migration verification exceeded the 30-minute execution limit",
            )),
        )
            .into_response(),
    }
}

fn federated_cluster_operator_projection(cluster: FederatedCluster) -> serde_json::Value {
    serde_json::json!({
        "cluster_id": cluster.cluster_id,
        "endpoint": cluster.endpoint,
        "identity_fingerprint_prefix": cluster.identity_fingerprint.chars().take(12).collect::<String>(),
        "version": cluster.version,
        "capabilities": cluster.capabilities,
        "status": cluster.status,
        "last_seen_at_ms": cluster.last_seen_at_ms,
        "updated_at_ms": cluster.updated_at_ms,
    })
}

fn federated_migration_operator_projection(migration: FederatedMigration) -> serde_json::Value {
    // Source/sink configuration can contain credentials; never expose it in operator list/detail APIs.
    let source_type = serde_json::from_str::<serde_json::Value>(&migration.source_config)
        .ok()
        .and_then(|value| {
            value
                .get("type")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "unknown".into());
    let sink_type = serde_json::from_str::<serde_json::Value>(&migration.sink_config)
        .ok()
        .and_then(|value| {
            value
                .get("type")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "unknown".into());
    let verification_supported = source_type == "document" && sink_type == "document";
    serde_json::json!({
        "migration_id": migration.migration_id,
        "task_name": migration.task_name,
        "source_cluster": migration.source_cluster,
        "target_cluster": migration.target_cluster,
        "task_id": migration.task_id,
        "required_capabilities": migration.required_capabilities,
        "source_type": source_type,
        "sink_type": sink_type,
        "verification_supported": verification_supported,
        "state": migration.state,
        "generation": migration.generation,
        "created_at_ms": migration.created_at_ms,
        "updated_at_ms": migration.updated_at_ms,
        "last_error": migration.last_error,
        "priority": migration.priority,
        "source_task_id": migration.source_task_id,
        "remote_task_id": migration.remote_task_id,
        "remote_task_state": migration.remote_task_state,
        "remote_checkpoint": migration.remote_checkpoint,
        "last_reconciled_at_ms": migration.last_reconciled_at_ms,
        "deadline_at_ms": migration.deadline_at_ms,
        "retry_budget": migration.retry_budget,
    })
}

async fn list_federated_clusters<S: KvStore + Clone>(State(state): State<ApiState<S>>) -> Response {
    if let Some(raft) = state.raft.as_ref()
        && let Err(error) = raft.ensure_linearizable().await
    {
        return (StatusCode::SERVICE_UNAVAILABLE, error.to_string()).into_response();
    }
    match state.tasks.list_federated_clusters().await {
        Ok(clusters) => {
            let total = clusters.len();
            let clusters: Vec<_> = clusters
                .into_iter()
                .map(federated_cluster_operator_projection)
                .collect();
            Json(serde_json::json!({"clusters": clusters, "total": total})).into_response()
        }
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn list_federated_migrations<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
) -> Response {
    if let Some(raft) = state.raft.as_ref()
        && let Err(error) = raft.ensure_linearizable().await
    {
        return (StatusCode::SERVICE_UNAVAILABLE, error.to_string()).into_response();
    }
    match state.tasks.list_federated_migrations().await {
        Ok(migrations) => {
            let total = migrations.len();
            let migrations: Vec<_> = migrations
                .into_iter()
                .map(federated_migration_operator_projection)
                .collect();
            Json(serde_json::json!({"migrations": migrations, "total": total})).into_response()
        }
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn get_federated_migration<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path(migration_id): Path<String>,
) -> Response {
    if let Some(raft) = state.raft.as_ref()
        && let Err(error) = raft.ensure_linearizable().await
    {
        return (StatusCode::SERVICE_UNAVAILABLE, error.to_string()).into_response();
    }
    match state.tasks.get_federated_migration(&migration_id).await {
        Ok(Some(migration)) => {
            Json(federated_migration_operator_projection(migration)).into_response()
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn list_sla_alerts<S: KvStore + Clone>(State(state): State<ApiState<S>>) -> Response {
    match state.tasks.sla_alerts().await {
        Ok(alerts) => {
            Json(serde_json::json!({"alerts": alerts, "total": alerts.len()})).into_response()
        }
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

fn trust_rotation_metric_phase(action: &str) -> Option<&'static str> {
    let action = action
        .strip_prefix("federation.trust_rotation.")
        .unwrap_or(action);
    match action {
        "create" | "local_staged" | "peer_staged" => Some("staging"),
        // Older releases emitted a generic action without enough detail to
        // reliably attribute same-phase transitions to a specific operation.
        "advance" => Some("lifecycle"),
        "deployment_ready" | "local_deployment_ready" | "peer_deployment_ready" => {
            Some("deployment")
        }
        "authorize_activation"
        | "activation_authorized"
        | "activate"
        | "local_activated"
        | "peer_activated" => Some("activation"),
        "retire" | "local_retired" | "peer_retired" => Some("retirement"),
        "rollback" | "rollback_started" | "rollback_confirmed" | "local_rolled_back"
        | "peer_rolled_back" => Some("rollback"),
        "recover" | "recover_diagnostics" | "recover_response_diagnostics" | "reconcile" => {
            Some("recovery")
        }
        _ => None,
    }
}

#[derive(Default)]
struct TrustRotationAuditMetricSummary {
    recovery_attempts: std::collections::BTreeSet<(String, String)>,
    recovery_failures: std::collections::BTreeSet<(String, String)>,
    phase_attempts:
        std::collections::BTreeMap<(&'static str, String), std::collections::BTreeSet<String>>,
    phase_failures:
        std::collections::BTreeMap<(&'static str, String), std::collections::BTreeSet<String>>,
}

impl TrustRotationAuditMetricSummary {
    fn observe(&mut self, rotation_id: &str, event: &crate::task::AuditEvent) {
        let Some(phase) = trust_rotation_metric_phase(&event.action) else {
            return;
        };
        let key = (phase, rotation_id.to_string());
        self.phase_attempts
            .entry(key.clone())
            .or_default()
            .insert(event.request_id.clone());
        if phase == "recovery" {
            self.recovery_attempts
                .insert((rotation_id.to_string(), event.request_id.clone()));
        }
        if matches!(event.outcome.as_str(), "failed" | "rejected") {
            self.phase_failures
                .entry(key)
                .or_default()
                .insert(event.request_id.clone());
            if phase == "recovery" {
                self.recovery_failures
                    .insert((rotation_id.to_string(), event.request_id.clone()));
            }
        }
    }
}

fn prometheus_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

async fn metrics<S: KvStore + Clone>(State(state): State<ApiState<S>>) -> Response {
    let metrics = match state.tasks.operational_metrics().await {
        Ok(metrics) => metrics,
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    };
    let sla_alerts = match state.tasks.sla_alerts().await {
        Ok(alerts) => alerts,
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    };
    let sla_at_risk = sla_alerts.iter().filter(|alert| !alert.breached).count();
    let sla_breached = sla_alerts.iter().filter(|alert| alert.breached).count();
    let rotations = match state.tasks.list_federated_trust_rotations().await {
        Ok(rotations) => rotations,
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let mut rotation_counts = std::collections::BTreeMap::<&'static str, usize>::new();
    let mut stalled_rotations = 0usize;
    let mut recovery_required_rotations = 0usize;
    let mut rotations_with_errors = 0usize;
    let mut audit_summary = TrustRotationAuditMetricSummary::default();
    let mut terminal_duration_sum_seconds = 0.0f64;
    let mut terminal_duration_count = 0u64;
    let audit_events = match state.tasks.list_all_audit_events().await {
        Ok(events) => events,
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    };
    for event in &audit_events {
        let Some(rotation_id) = event.resource_id.strip_prefix("federated_trust_rotation:") else {
            continue;
        };
        // Include failed create attempts even when no rotation state record was committed.
        audit_summary.observe(rotation_id, event);
    }
    let mut body = format!(
        "# HELP dataspool_sla_tasks_at_risk Tasks approaching configured SLA limits\n# TYPE dataspool_sla_tasks_at_risk gauge\ndataspool_sla_tasks_at_risk {}\n# HELP dataspool_sla_tasks_breached Tasks breaching configured SLA limits\n# TYPE dataspool_sla_tasks_breached gauge\ndataspool_sla_tasks_breached {}\n# HELP dataspool_tasks_total Number of known tasks\n# TYPE dataspool_tasks_total gauge\ndataspool_tasks_total {}\n# HELP dataspool_tasks Number of tasks by lifecycle state\n# TYPE dataspool_tasks gauge\ndataspool_tasks{{state=\"pending\"}} {}\ndataspool_tasks{{state=\"running\"}} {}\ndataspool_tasks{{state=\"paused\"}} {}\ndataspool_tasks{{state=\"cancelling\"}} {}\ndataspool_tasks{{state=\"cancelled\"}} {}\ndataspool_tasks{{state=\"completed\"}} {}\ndataspool_tasks{{state=\"failed\"}} {}\n# HELP dataspool_shards Number of shards by state\n# TYPE dataspool_shards gauge\ndataspool_shards{{state=\"pending\"}} {}\ndataspool_shards{{state=\"running\"}} {}\ndataspool_shards{{state=\"completed\"}} {}\ndataspool_shards{{state=\"failed\"}} {}\n# HELP dataspool_nodes Number of nodes by state\n# TYPE dataspool_nodes gauge\ndataspool_nodes{{state=\"healthy\"}} {}\ndataspool_nodes{{state=\"degraded\"}} {}\ndataspool_nodes{{state=\"paused\"}} {}\ndataspool_nodes{{state=\"offline\"}} {}\n# HELP dataspool_retries_total Total failed shard attempts beyond the first attempt\n# TYPE dataspool_retries_total counter\ndataspool_retries_total {}\n# HELP dataspool_oldest_pending_seconds Age of the oldest pending shard\n# TYPE dataspool_oldest_pending_seconds gauge\ndataspool_oldest_pending_seconds {}\n",
        sla_at_risk,
        sla_breached,
        metrics.tasks_total,
        metrics.tasks_pending,
        metrics.tasks_running,
        metrics.tasks_paused,
        metrics.tasks_cancelling,
        metrics.tasks_cancelled,
        metrics.tasks_completed,
        metrics.tasks_failed,
        metrics.shards_pending,
        metrics.shards_running,
        metrics.shards_completed,
        metrics.shards_failed,
        metrics.nodes_healthy,
        metrics.nodes_degraded,
        metrics.nodes_paused,
        metrics.nodes_offline,
        metrics.retries_total,
        metrics.oldest_pending_seconds,
    );
    body.push_str(&format!("# HELP dataspool_scheduler_delay_seconds Age of the oldest pending shard waiting for scheduling\n# TYPE dataspool_scheduler_delay_seconds gauge\ndataspool_scheduler_delay_seconds {}\n# HELP dataspool_node_active_shards Number of active shard leases per node\n# TYPE dataspool_node_active_shards gauge\n# HELP dataspool_node_capacity_shards Configured concurrent shard capacity per node\n# TYPE dataspool_node_capacity_shards gauge\n# HELP dataspool_node_memory_capacity_mb Configured memory capacity per node in MiB\n# TYPE dataspool_node_memory_capacity_mb gauge\n# HELP dataspool_node_reserved_memory_mb Memory reserved by active shard leases per node in MiB\n# TYPE dataspool_node_reserved_memory_mb gauge\n", metrics.oldest_pending_seconds));
    body.push_str("# HELP dataspool_federation_trust_rotations Number of federated trust rotations by lifecycle phase\n# TYPE dataspool_federation_trust_rotations gauge\n# HELP dataspool_federation_trust_rotation_stalled Locally persisted recoverable rotations beyond their phase-specific stall threshold\n# TYPE dataspool_federation_trust_rotation_stalled gauge\n# HELP dataspool_federation_trust_rotation_recovery_required Rotations requiring forward recovery\n# TYPE dataspool_federation_trust_rotation_recovery_required gauge\n# HELP dataspool_federation_trust_rotation_errors Rotations with a persisted last error\n# TYPE dataspool_federation_trust_rotation_errors gauge\n# HELP dataspool_federation_trust_rotation_bilateral_diagnostics_available Whether both sides returned quorum-confirmed diagnostic state\n# TYPE dataspool_federation_trust_rotation_bilateral_diagnostics_available gauge\n# HELP dataspool_federation_trust_rotation_peer_reachable Whether the authenticated peer gRPC diagnostic endpoint is reachable\n# TYPE dataspool_federation_trust_rotation_peer_reachable gauge\n# HELP dataspool_federation_trust_rotation_bilateral_state_aligned Whether the durable bilateral rotation records and trust state are aligned\n# TYPE dataspool_federation_trust_rotation_bilateral_state_aligned gauge\n# HELP dataspool_federation_trust_rotation_local_quorum_available Whether the local Raft group can complete a quorum-confirmed read\n# TYPE dataspool_federation_trust_rotation_local_quorum_available gauge\n# HELP dataspool_federation_trust_rotation_peer_quorum_available Whether the peer Raft group can complete a quorum-confirmed read\n# TYPE dataspool_federation_trust_rotation_peer_quorum_available gauge\n# HELP dataspool_federation_trust_rotation_manual_intervention_required Whether prolonged unavailability or a safety conflict requires operator handoff\n# TYPE dataspool_federation_trust_rotation_manual_intervention_required gauge\n");
    let mut bilateral_status =
        std::collections::BTreeMap::<String, Option<FederatedTrustRotationDiagnostics>>::new();
    if let Some(coordinator) = state.trust_rotation_coordinator.as_ref() {
        let semaphore = Arc::new(tokio::sync::Semaphore::new(8));
        let mut checks = tokio::task::JoinSet::new();
        for rotation in &rotations {
            if matches!(
                rotation.phase,
                FederatedTrustRotationPhase::Completed | FederatedTrustRotationPhase::RolledBack
            ) {
                continue;
            }
            let coordinator = Arc::clone(coordinator);
            let semaphore = Arc::clone(&semaphore);
            let rotation_id = rotation.rotation_id.clone();
            checks.spawn(async move {
                let permit = semaphore.acquire_owned().await.ok()?;
                let result = tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    coordinator.inspect_bilateral_state(&rotation_id),
                )
                .await;
                drop(permit);
                let diagnostics = match result {
                    Ok(Ok(diagnostics)) => Some(diagnostics),
                    Ok(Err(error)) => {
                        tracing::debug!(rotation_id = %rotation_id, %error, "bilateral trust-rotation metrics probe failed");
                        None
                    }
                    Err(_) => {
                        tracing::debug!(rotation_id = %rotation_id, "bilateral trust-rotation metrics probe timed out");
                        None
                    }
                };
                Some((rotation_id, diagnostics))
            });
        }
        while let Some(result) = checks.join_next().await {
            if let Ok(Some((rotation_id, diagnostics))) = result {
                bilateral_status.insert(rotation_id, diagnostics);
            }
        }
    } else {
        for rotation in &rotations {
            if !matches!(
                rotation.phase,
                FederatedTrustRotationPhase::Completed | FederatedTrustRotationPhase::RolledBack
            ) {
                bilateral_status.insert(rotation.rotation_id.clone(), None);
            }
        }
    }
    for rotation in &rotations {
        if matches!(
            rotation.phase,
            FederatedTrustRotationPhase::Completed | FederatedTrustRotationPhase::RolledBack
        ) {
            let duration = rotation
                .updated_at_ms
                .saturating_sub(rotation.created_at_ms)
                .max(0) as f64
                / 1000.0;
            terminal_duration_sum_seconds += duration;
            terminal_duration_count = terminal_duration_count.saturating_add(1);
        }
        let phase = match rotation.phase {
            FederatedTrustRotationPhase::Staging => "staging",
            FederatedTrustRotationPhase::AwaitingDeployment => "awaiting_deployment",
            FederatedTrustRotationPhase::ActivationBarrier => "activation_barrier",
            FederatedTrustRotationPhase::Activating => "activating",
            FederatedTrustRotationPhase::RecoveryRequired => "recovery_required",
            FederatedTrustRotationPhase::Overlap => "overlap",
            FederatedTrustRotationPhase::Retiring => "retiring",
            FederatedTrustRotationPhase::Completed => "completed",
            FederatedTrustRotationPhase::RollingBack => "rolling_back",
            FederatedTrustRotationPhase::RolledBack => "rolled_back",
        };
        *rotation_counts.entry(phase).or_default() += 1;
        if rotation.phase == FederatedTrustRotationPhase::RecoveryRequired {
            recovery_required_rotations += 1;
        }
        if rotation.last_error.is_some() {
            rotations_with_errors += 1;
        }
        let stall_threshold_ms = match rotation.phase {
            FederatedTrustRotationPhase::Staging => Some(60_000),
            FederatedTrustRotationPhase::ActivationBarrier
                if rotation.activation_barrier_committed =>
            {
                Some(15_000)
            }
            FederatedTrustRotationPhase::Activating
            | FederatedTrustRotationPhase::RecoveryRequired => Some(15_000),
            FederatedTrustRotationPhase::RollingBack => Some(30_000),
            FederatedTrustRotationPhase::Retiring
                if rotation
                    .local_activation_expires_at_ms
                    .zip(rotation.peer_activation_expires_at_ms)
                    .is_some_and(|(local, peer)| now_ms >= local.max(peer)) =>
            {
                Some(60_000)
            }
            _ => None,
        };
        if stall_threshold_ms
            .is_some_and(|threshold| now_ms.saturating_sub(rotation.updated_at_ms) >= threshold)
        {
            stalled_rotations += 1;
        }
    }
    for phase in [
        "staging",
        "awaiting_deployment",
        "activation_barrier",
        "activating",
        "recovery_required",
        "overlap",
        "retiring",
        "completed",
        "rolling_back",
        "rolled_back",
    ] {
        body.push_str(&format!(
            "dataspool_federation_trust_rotations{{phase=\"{phase}\"}} {}\n",
            rotation_counts.get(phase).copied().unwrap_or_default()
        ));
    }
    body.push_str(&format!(
        "dataspool_federation_trust_rotation_stalled {stalled_rotations}\ndataspool_federation_trust_rotation_recovery_required {recovery_required_rotations}\ndataspool_federation_trust_rotation_errors {rotations_with_errors}\n"
    ));
    body.push_str(&format!(
        "# HELP dataspool_federation_trust_rotation_recovery_attempts_total Number of distinct persisted recovery requests\n# TYPE dataspool_federation_trust_rotation_recovery_attempts_total counter\ndataspool_federation_trust_rotation_recovery_attempts_total {}\n# HELP dataspool_federation_trust_rotation_recovery_failures_total Number of distinct recovery requests that failed or were rejected\n# TYPE dataspool_federation_trust_rotation_recovery_failures_total counter\ndataspool_federation_trust_rotation_recovery_failures_total {}\n# HELP dataspool_federation_trust_rotation_terminal_duration_seconds_sum Sum of terminal rotation durations (completed or rolled back)\n# TYPE dataspool_federation_trust_rotation_terminal_duration_seconds_sum gauge\ndataspool_federation_trust_rotation_terminal_duration_seconds_sum {:.3}\n# HELP dataspool_federation_trust_rotation_terminal_duration_seconds_count Number of terminal rotations with a persisted duration\n# TYPE dataspool_federation_trust_rotation_terminal_duration_seconds_count gauge\ndataspool_federation_trust_rotation_terminal_duration_seconds_count {}\n",
        audit_summary.recovery_attempts.len(), audit_summary.recovery_failures.len(), terminal_duration_sum_seconds, terminal_duration_count
    ));
    body.push_str("# HELP dataspool_federation_trust_rotation_recovery_attempts Number of distinct recovery requests per rotation\n# TYPE dataspool_federation_trust_rotation_recovery_attempts gauge\n# HELP dataspool_federation_trust_rotation_recovery_failures Number of failed or rejected recovery requests per rotation\n# TYPE dataspool_federation_trust_rotation_recovery_failures gauge\n# HELP dataspool_federation_trust_rotation_phase_operations_total Distinct audited request IDs observed for a phase across rotations\n# TYPE dataspool_federation_trust_rotation_phase_operations_total counter\n# HELP dataspool_federation_trust_rotation_phase_failures_total Distinct phase request IDs that failed or were rejected across rotations\n# TYPE dataspool_federation_trust_rotation_phase_failures_total counter\n# HELP dataspool_federation_trust_rotation_phase_failure_ratio Fraction of distinct phase requests that failed or were rejected across rotations\n# TYPE dataspool_federation_trust_rotation_phase_failure_ratio gauge\n# HELP dataspool_federation_trust_rotation_phase_operations_by_rotation_total Distinct audited request IDs for a phase per rotation\n# TYPE dataspool_federation_trust_rotation_phase_operations_by_rotation_total counter\n# HELP dataspool_federation_trust_rotation_phase_failures_by_rotation_total Distinct failed or rejected request IDs for a phase per rotation\n# TYPE dataspool_federation_trust_rotation_phase_failures_by_rotation_total counter\n# HELP dataspool_federation_trust_rotation_phase_failure_ratio_by_rotation Failure ratio for a phase within one rotation\n# TYPE dataspool_federation_trust_rotation_phase_failure_ratio_by_rotation gauge\n");
    let mut recovery_counts_by_rotation =
        std::collections::BTreeMap::<String, (usize, usize)>::new();
    for (rotation_id, _request_id) in &audit_summary.recovery_attempts {
        recovery_counts_by_rotation
            .entry(rotation_id.clone())
            .or_default()
            .0 += 1;
    }
    for (rotation_id, _request_id) in &audit_summary.recovery_failures {
        recovery_counts_by_rotation
            .entry(rotation_id.clone())
            .or_default()
            .1 += 1;
    }
    for (rotation_id, (attempts, failures)) in recovery_counts_by_rotation {
        let label = prometheus_label(&rotation_id);
        body.push_str(&format!("dataspool_federation_trust_rotation_recovery_attempts{{rotation_id=\"{label}\"}} {attempts}\ndataspool_federation_trust_rotation_recovery_failures{{rotation_id=\"{label}\"}} {failures}\n"));
    }
    let mut aggregate_phase_counts =
        std::collections::BTreeMap::<&'static str, (usize, usize)>::new();
    for ((phase_name, rotation_id), attempts) in &audit_summary.phase_attempts {
        let failures = audit_summary
            .phase_failures
            .get(&(*phase_name, rotation_id.clone()))
            .map_or(0, |ids| ids.len());
        let counts = aggregate_phase_counts.entry(phase_name).or_default();
        counts.0 = counts.0.saturating_add(attempts.len());
        counts.1 = counts.1.saturating_add(failures);
    }
    for (phase_name, (attempts, failures)) in aggregate_phase_counts {
        let ratio = if attempts == 0 {
            0.0
        } else {
            failures as f64 / attempts as f64
        };
        body.push_str(&format!("dataspool_federation_trust_rotation_phase_operations_total{{phase=\"{phase_name}\"}} {attempts}\ndataspool_federation_trust_rotation_phase_failures_total{{phase=\"{phase_name}\"}} {failures}\ndataspool_federation_trust_rotation_phase_failure_ratio{{phase=\"{phase_name}\"}} {ratio:.6}\n"));
    }
    for ((phase_name, rotation_id), attempts) in &audit_summary.phase_attempts {
        let failures = audit_summary
            .phase_failures
            .get(&(*phase_name, rotation_id.clone()))
            .map_or(0, |ids| ids.len());
        let label = prometheus_label(rotation_id);
        let ratio = if attempts.is_empty() {
            0.0
        } else {
            failures as f64 / attempts.len() as f64
        };
        body.push_str(&format!("dataspool_federation_trust_rotation_phase_operations_by_rotation_total{{rotation_id=\"{label}\",phase=\"{phase_name}\"}} {}\ndataspool_federation_trust_rotation_phase_failures_by_rotation_total{{rotation_id=\"{label}\",phase=\"{phase_name}\"}} {failures}\ndataspool_federation_trust_rotation_phase_failure_ratio_by_rotation{{rotation_id=\"{label}\",phase=\"{phase_name}\"}} {ratio:.6}\n", attempts.len()));
    }
    body.push_str("# HELP dataspool_federation_trust_rotation_overlap_remaining_seconds Remaining CA overlap duration per rotation\n# TYPE dataspool_federation_trust_rotation_overlap_remaining_seconds gauge\n# HELP dataspool_federation_trust_rotation_age_seconds Age of a trust rotation since creation\n# TYPE dataspool_federation_trust_rotation_age_seconds gauge\n# HELP dataspool_federation_trust_rotation_phase_age_seconds Time spent in the current trust rotation phase\n# TYPE dataspool_federation_trust_rotation_phase_age_seconds gauge\n# HELP dataspool_federation_trust_rotation_last_error Whether the rotation has a persisted last error\n# TYPE dataspool_federation_trust_rotation_last_error gauge\n# HELP dataspool_federation_trust_rotation_duration_seconds Total duration for terminal rotations\n# TYPE dataspool_federation_trust_rotation_duration_seconds gauge\n");
    for rotation in &rotations {
        let label = prometheus_label(&rotation.rotation_id);
        let phase = match rotation.phase {
            FederatedTrustRotationPhase::Staging => "staging",
            FederatedTrustRotationPhase::AwaitingDeployment => "awaiting_deployment",
            FederatedTrustRotationPhase::ActivationBarrier => "activation_barrier",
            FederatedTrustRotationPhase::Activating => "activating",
            FederatedTrustRotationPhase::RecoveryRequired => "recovery_required",
            FederatedTrustRotationPhase::Overlap => "overlap",
            FederatedTrustRotationPhase::Retiring => "retiring",
            FederatedTrustRotationPhase::Completed => "completed",
            FederatedTrustRotationPhase::RollingBack => "rolling_back",
            FederatedTrustRotationPhase::RolledBack => "rolled_back",
        };
        let age = now_ms.saturating_sub(rotation.created_at_ms).max(0) as f64 / 1000.0;
        let phase_age = now_ms.saturating_sub(rotation.updated_at_ms).max(0) as f64 / 1000.0;
        let last_error = i32::from(rotation.last_error.is_some());
        body.push_str(&format!(
            "dataspool_federation_trust_rotation_age_seconds{{rotation_id=\"{label}\",phase=\"{phase}\"}} {age:.3}\ndataspool_federation_trust_rotation_phase_age_seconds{{rotation_id=\"{label}\",phase=\"{phase}\"}} {phase_age:.3}\ndataspool_federation_trust_rotation_last_error{{rotation_id=\"{label}\"}} {last_error}\n"
        ));
        if !matches!(
            rotation.phase,
            FederatedTrustRotationPhase::Completed | FederatedTrustRotationPhase::RolledBack
        ) {
            let diagnostic = bilateral_status
                .get(&rotation.rotation_id)
                .and_then(Option::as_ref);
            let peer_reachable = diagnostic.map(|value| {
                i32::from(value.peer_reachability != crate::federation::trust_rotation::FederatedTrustRotationReachability::Unavailable)
            });
            let bilateral_available = i32::from(diagnostic.is_some_and(|value| {
                value.local_quorum == crate::federation::trust_rotation::FederatedTrustRotationReachability::Available
                    && value.peer_reachability == crate::federation::trust_rotation::FederatedTrustRotationReachability::Available
                    && value.peer_quorum == crate::federation::trust_rotation::FederatedTrustRotationReachability::Available
            }));
            let local_quorum_available = diagnostic.map(|value| {
                i32::from(value.local_quorum == crate::federation::trust_rotation::FederatedTrustRotationReachability::Available)
            });
            let peer_quorum_available = diagnostic.map(|value| {
                i32::from(value.peer_quorum == crate::federation::trust_rotation::FederatedTrustRotationReachability::Available)
            });
            let bilateral_aligned = diagnostic.map(|value| i32::from(value.state_aligned));
            let manual_intervention_required = diagnostic.map(|value| {
                i32::from(value.progress_status == crate::federation::trust_rotation::FederatedTrustRotationProgressStatus::ManualInterventionRequired)
            });
            body.push_str(&format!(
                "dataspool_federation_trust_rotation_bilateral_diagnostics_available{{rotation_id=\"{label}\"}} {bilateral_available}\n"
            ));
            if let Some(aligned) = bilateral_aligned {
                body.push_str(&format!(
                    "dataspool_federation_trust_rotation_bilateral_state_aligned{{rotation_id=\"{label}\"}} {aligned}\n"
                ));
            }
            if let Some(available) = peer_reachable {
                body.push_str(&format!(
                    "dataspool_federation_trust_rotation_peer_reachable{{rotation_id=\"{label}\"}} {available}\n"
                ));
            }
            if let Some(available) = local_quorum_available {
                body.push_str(&format!(
                    "dataspool_federation_trust_rotation_local_quorum_available{{rotation_id=\"{label}\"}} {available}\n"
                ));
            }
            if let Some(available) = peer_quorum_available {
                body.push_str(&format!(
                    "dataspool_federation_trust_rotation_peer_quorum_available{{rotation_id=\"{label}\"}} {available}\n"
                ));
            }
            if let Some(required) = manual_intervention_required {
                body.push_str(&format!(
                    "dataspool_federation_trust_rotation_manual_intervention_required{{rotation_id=\"{label}\"}} {required}\n"
                ));
            }
        }
        if matches!(
            rotation.phase,
            FederatedTrustRotationPhase::Completed | FederatedTrustRotationPhase::RolledBack
        ) {
            let duration = rotation
                .updated_at_ms
                .saturating_sub(rotation.created_at_ms)
                .max(0) as f64
                / 1000.0;
            body.push_str(&format!("dataspool_federation_trust_rotation_duration_seconds{{rotation_id=\"{label}\",terminal_state=\"{phase}\"}} {duration:.3}\n"));
        }
        if matches!(
            rotation.phase,
            FederatedTrustRotationPhase::Overlap | FederatedTrustRotationPhase::Retiring
        ) && let Some(deadline) = rotation
            .local_activation_expires_at_ms
            .zip(rotation.peer_activation_expires_at_ms)
            .map(|(local, peer)| local.max(peer))
        {
            let remaining = deadline.saturating_sub(now_ms).max(0) as f64 / 1000.0;
            body.push_str(&format!("dataspool_federation_trust_rotation_overlap_remaining_seconds{{rotation_id=\"{label}\",phase=\"{phase}\"}} {remaining:.3}\n"));
        }
    }
    let archive_reports = match state.tasks.list_audit_archive_verifications().await {
        Ok(reports) => reports,
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    };
    body.push_str("# HELP dataspool_audit_archive_verification_status Latest WORM archive verification status by source and peer (1=verified)\n# TYPE dataspool_audit_archive_verification_status gauge\n# HELP dataspool_audit_archive_verification_age_seconds Age of the latest WORM verification result\n# TYPE dataspool_audit_archive_verification_age_seconds gauge\n# HELP dataspool_audit_archive_verification_duration_seconds Duration of the latest WORM object verification\n# TYPE dataspool_audit_archive_verification_duration_seconds gauge\n# HELP dataspool_audit_archive_objects_checked Number of objects checked in the latest verification\n# TYPE dataspool_audit_archive_objects_checked gauge\n# HELP dataspool_audit_archive_bytes_checked Bytes read during the latest verification\n# TYPE dataspool_audit_archive_bytes_checked gauge\n# HELP dataspool_audit_archive_missing_objects Missing objects found in the latest verification\n# TYPE dataspool_audit_archive_missing_objects gauge\n# HELP dataspool_audit_archive_tampered_objects Altered or non-compliance-locked objects found in the latest verification\n# TYPE dataspool_audit_archive_tampered_objects gauge\n# HELP dataspool_audit_archive_verification_failures Number of peer archive verifications currently failing\n# TYPE dataspool_audit_archive_verification_failures gauge\n# HELP dataspool_audit_archive_verification_stale Number of peer verifications older than 24 hours\n# TYPE dataspool_audit_archive_verification_stale gauge\n# HELP dataspool_audit_archive_capacity_bytes Total archived bytes covered by the latest successful verification per peer\n# TYPE dataspool_audit_archive_capacity_bytes gauge\n# HELP dataspool_audit_archive_independent_attestation_valid Whether the latest archive report has a valid independent Ed25519 attestation\n# TYPE dataspool_audit_archive_independent_attestation_valid gauge\n# HELP dataspool_audit_attestation_required Whether independent archive attestation is enforced by this process\n# TYPE dataspool_audit_attestation_required gauge\n");
    let mut archive_failures = 0u64;
    let mut archive_stale = 0u64;
    let mut archive_verified_bytes = 0u64;
    let mut valid_attestation_reports = std::collections::BTreeSet::new();
    for report in &archive_reports {
        if crate::archive_attestation::valid_or_not_required_with_raft_store(
            report,
            state.tasks.kv_store(),
        )
        .await
        {
            valid_attestation_reports.insert((
                report.source_cluster_id.clone(),
                report.peer_cluster_id.clone(),
                report.through_log_index,
            ));
        }
        let source = prometheus_label(&report.source_cluster_id);
        let peer = prometheus_label(&report.peer_cluster_id);
        let verified = i32::from(
            report.status == "verified"
                && valid_attestation_reports.contains(&(
                    report.source_cluster_id.clone(),
                    report.peer_cluster_id.clone(),
                    report.through_log_index,
                ))
                && report.objects_checked > 0
                && report.immutable_objects == report.objects_checked
                && report.missing_objects == 0
                && report.tampered_objects == 0
                && !report.watermark_regressed
                && report.error.is_none(),
        );
        let age = now_ms.saturating_sub(report.verified_at_ms).max(0) as f64 / 1000.0;
        let attestation_valid = i32::from(
            report.independent_attestation.is_some()
                && crate::archive_attestation::verify_with_raft_trust_store(
                    report,
                    state.tasks.kv_store(),
                )
                .await
                .is_ok(),
        );
        if verified == 0 {
            archive_failures = archive_failures.saturating_add(1);
        }
        if age > 86_400.0 {
            archive_stale = archive_stale.saturating_add(1);
        }
        if verified == 1 && age <= 86_400.0 {
            archive_verified_bytes = archive_verified_bytes.saturating_add(report.bytes_checked);
        }
        body.push_str(&format!("dataspool_audit_archive_verification_status{{source_cluster_id=\"{source}\",peer_cluster_id=\"{peer}\"}} {verified}\ndataspool_audit_archive_verification_age_seconds{{source_cluster_id=\"{source}\",peer_cluster_id=\"{peer}\"}} {age:.3}\ndataspool_audit_archive_verification_duration_seconds{{source_cluster_id=\"{source}\",peer_cluster_id=\"{peer}\"}} {:.3}\ndataspool_audit_archive_objects_checked{{source_cluster_id=\"{source}\",peer_cluster_id=\"{peer}\"}} {}\ndataspool_audit_archive_bytes_checked{{source_cluster_id=\"{source}\",peer_cluster_id=\"{peer}\"}} {}\ndataspool_audit_archive_missing_objects{{source_cluster_id=\"{source}\",peer_cluster_id=\"{peer}\"}} {}\ndataspool_audit_archive_tampered_objects{{source_cluster_id=\"{source}\",peer_cluster_id=\"{peer}\"}} {}\ndataspool_audit_archive_independent_attestation_valid{{source_cluster_id=\"{source}\",peer_cluster_id=\"{peer}\"}} {}\n", report.duration_ms as f64 / 1000.0, report.objects_checked, report.bytes_checked, report.missing_objects, report.tampered_objects, attestation_valid));
    }
    let attestation_required = i32::from(
        crate::archive_attestation::required_with_raft_store(state.tasks.kv_store())
            .await
            .unwrap_or(true),
    );
    body.push_str(&format!("dataspool_audit_archive_verification_failures {archive_failures}\ndataspool_audit_archive_capacity_bytes {archive_verified_bytes}\ndataspool_audit_attestation_required {attestation_required}\n"));
    let retention_policies = match state.tasks.list_audit_retention_policies().await {
        Ok(policies) => policies,
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    };
    let mut missing_verifications = 0u64;
    let mut eligible_watermark = std::collections::BTreeMap::<String, u64>::new();
    let mut peer_watermarks = std::collections::BTreeMap::<String, Vec<u64>>::new();
    body.push_str("# HELP dataspool_audit_archive_peer_ack_fresh Whether the current checkpoint has a fresh authenticated peer acknowledgement\n# TYPE dataspool_audit_archive_peer_ack_fresh gauge\n");
    for policy in &retention_policies {
        let local_checkpoint = state
            .tasks
            .get_audit_archive_checkpoint(&policy.local_cluster_id)
            .await
            .ok()
            .flatten();
        let remote_checkpoint = state
            .tasks
            .get_audit_archive_checkpoint(&policy.peer_cluster_id)
            .await
            .ok()
            .flatten();
        let ack = state
            .tasks
            .get_peer_audit_archive_ack(&policy.local_cluster_id, &policy.peer_cluster_id)
            .await
            .ok()
            .flatten();
        let local_report = archive_reports.iter().find(|report| {
            report.source_cluster_id == policy.local_cluster_id
                && report.peer_cluster_id == policy.peer_cluster_id
        });
        let remote_report = archive_reports.iter().find(|report| {
            report.source_cluster_id == policy.peer_cluster_id
                && report.peer_cluster_id == policy.local_cluster_id
        });
        let fresh = |report: Option<&crate::task::AuditArchiveVerification>,
                     checkpoint: &Option<crate::task::AuditArchiveCheckpoint>| {
            matches!((report, checkpoint), (Some(report), Some(checkpoint))
                if report.status == "verified"
                    && valid_attestation_reports.contains(&(report.source_cluster_id.clone(), report.peer_cluster_id.clone(), report.through_log_index))
                    && report.verified_at_ms >= now_ms.saturating_sub(86_400_000)
                    && report.through_log_index == checkpoint.through_log_index
                    && report.sha256 == checkpoint.sha256
                    && report.manifest_id == checkpoint.manifest_id
                    && crate::audit_compliance::is_pinned_https_manifest_id(&checkpoint.manifest_id)
                    && report.immutable_objects > 0
                    && report.immutable_objects == report.objects_checked
                    && report.missing_objects == 0 && report.tampered_objects == 0)
        };
        let local_ready = fresh(local_report, &local_checkpoint);
        let remote_ready = fresh(remote_report, &remote_checkpoint);
        let ack_ready = matches!((&local_checkpoint, &ack), (Some(checkpoint), Some(ack))
            if ack.through_log_index == checkpoint.through_log_index
                && ack.sha256 == checkpoint.sha256 && ack.manifest_id == checkpoint.manifest_id
                && ack.acknowledged_at_ms >= now_ms.saturating_sub(86_400_000)
                && ack.actor == format!("federation-peer:{}", policy.peer_cluster_id));
        let source = prometheus_label(&policy.local_cluster_id);
        let peer = prometheus_label(&policy.peer_cluster_id);
        body.push_str(&format!("dataspool_audit_archive_peer_ack_fresh{{source_cluster_id=\"{source}\",peer_cluster_id=\"{peer}\"}} {}\n", i32::from(ack_ready)));
        if !local_ready {
            missing_verifications = missing_verifications.saturating_add(1);
            if local_report.is_none() {
                body.push_str(&format!("dataspool_audit_archive_verification_status{{source_cluster_id=\"{source}\",peer_cluster_id=\"{peer}\"}} 0\ndataspool_audit_archive_verification_age_seconds{{source_cluster_id=\"{source}\",peer_cluster_id=\"{peer}\"}} 1e12\n"));
            }
        }
        if !remote_ready {
            missing_verifications = missing_verifications.saturating_add(1);
            if remote_report.is_none() {
                let remote_source = prometheus_label(&policy.peer_cluster_id);
                let local_peer = prometheus_label(&policy.local_cluster_id);
                body.push_str(&format!("dataspool_audit_archive_verification_status{{source_cluster_id=\"{remote_source}\",peer_cluster_id=\"{local_peer}\"}} 0\ndataspool_audit_archive_verification_age_seconds{{source_cluster_id=\"{remote_source}\",peer_cluster_id=\"{local_peer}\"}} 1e12\n"));
            }
        }
        if !ack_ready {
            missing_verifications = missing_verifications.saturating_add(1);
        }
        if local_ready
            && remote_ready
            && ack_ready
            && let Some(checkpoint) = local_checkpoint
        {
            peer_watermarks
                .entry(policy.local_cluster_id.clone())
                .or_default()
                .push(checkpoint.through_log_index);
        }
    }
    for (source, watermarks) in peer_watermarks {
        let policy_count = retention_policies
            .iter()
            .filter(|policy| policy.local_cluster_id == source)
            .count();
        if watermarks.len() == policy_count && policy_count > 0 {
            eligible_watermark.insert(source, *watermarks.iter().min().unwrap());
        }
    }
    body.push_str(&format!("# HELP dataspool_audit_archive_verification_missing Number of missing, stale or unacknowledged bilateral archive proofs\n# TYPE dataspool_audit_archive_verification_missing gauge\ndataspool_audit_archive_verification_missing {missing_verifications}\n"));
    let local_cluster_id = std::env::var("DATASPOOL_FEDERATION_CLUSTER_ID")
        .ok()
        .or_else(|| {
            retention_policies
                .first()
                .map(|policy| policy.local_cluster_id.clone())
        })
        .unwrap_or_default();
    let (unarchived_age, prune_delay) = if retention_policies.is_empty() {
        (0.0, 0.0)
    } else {
        match state.tasks.list_all_audit_events().await {
            Ok(events) => {
                let mut unarchived = 0.0f64;
                let mut pending_prune = 0.0f64;
                for event in events
                    .iter()
                    .filter(|event| !event.action.starts_with("audit."))
                {
                    let age = now_ms.saturating_sub(event.occurred_at_ms).max(0) as f64 / 1000.0;
                    if eligible_watermark
                        .get(&local_cluster_id)
                        .is_none_or(|watermark| event.log_index > *watermark)
                    {
                        unarchived = unarchived.max(age);
                    } else {
                        pending_prune = pending_prune.max(age);
                    }
                }
                (unarchived, pending_prune)
            }
            Err(_) => (0.0, 0.0),
        }
    };
    body.push_str(&format!("# HELP dataspool_audit_archive_unarchived_oldest_seconds Age of the oldest business audit event not covered by all peer archive verifications\n# TYPE dataspool_audit_archive_unarchived_oldest_seconds gauge\ndataspool_audit_archive_unarchived_oldest_seconds {unarchived_age:.3}\n# HELP dataspool_audit_archive_prune_delay_seconds Age of the oldest already-archived audit event still awaiting Raft pruning\n# TYPE dataspool_audit_archive_prune_delay_seconds gauge\ndataspool_audit_archive_prune_delay_seconds {prune_delay:.3}\n"));
    if let Some(dr) = match state.tasks.get_disaster_recovery_metrics().await {
        Ok(value) => value,
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
        }
    } {
        let restore_duration = dr.restore_duration_ms as f64 / 1000.0;
        let unlock_duration = dr
            .lifecycle_unlocked_at_ms
            .map(|at| at.saturating_sub(dr.restore_completed_at_ms).max(0) as f64 / 1000.0)
            .unwrap_or(0.0);
        let unlocked = i32::from(dr.lifecycle_unlocked_at_ms.is_some());
        let pending_unlock_age = if unlocked == 0 {
            now_ms.saturating_sub(dr.restore_completed_at_ms).max(0) as f64 / 1000.0
        } else {
            0.0
        };
        body.push_str("# HELP dataspool_dr_recovery_restore_duration_seconds Duration of the last external-anchor snapshot restore\n# TYPE dataspool_dr_recovery_restore_duration_seconds gauge\n# HELP dataspool_dr_recovery_unlock_duration_seconds Time from DR restore completion until the first permitted CA lifecycle write\n# TYPE dataspool_dr_recovery_unlock_duration_seconds gauge\n# HELP dataspool_dr_recovery_pending_unlock Whether a restored cluster is still waiting for fresh bilateral archive verification before CA lifecycle unlock\n# TYPE dataspool_dr_recovery_pending_unlock gauge\n# HELP dataspool_dr_recovery_pending_unlock_age_seconds Age of the current DR recovery wait for external archive verification and CA lifecycle unlock\n# TYPE dataspool_dr_recovery_pending_unlock_age_seconds gauge\n");
        body.push_str(&format!("dataspool_dr_recovery_restore_duration_seconds {restore_duration:.3}\ndataspool_dr_recovery_unlock_duration_seconds {unlock_duration:.3}\ndataspool_dr_recovery_pending_unlock {}\ndataspool_dr_recovery_pending_unlock_age_seconds {pending_unlock_age:.3}\n", 1 - unlocked));
    }
    for node in &metrics.node_load {
        let label = node
            .node_id
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('\n', "\\n");
        body.push_str(&format!("dataspool_node_active_shards{{node_id=\"{label}\"}} {}\ndataspool_node_capacity_shards{{node_id=\"{label}\"}} {}\ndataspool_node_memory_capacity_mb{{node_id=\"{label}\"}} {}\ndataspool_node_reserved_memory_mb{{node_id=\"{label}\"}} {}\n", node.active_shards, node.capacity_shards, node.memory_capacity_mb, node.reserved_memory_mb));
    }
    let mut response = body.into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        "text/plain; version=0.0.4; charset=utf-8"
            .parse()
            .expect("static content type"),
    );
    response
}

async fn ui() -> Html<&'static str> {
    Html(UI)
}

async fn trust_rotation_ui() -> Html<&'static str> {
    Html(TRUST_ROTATION_UI)
}

async fn migration_ui() -> Html<&'static str> {
    Html(MIGRATION_UI)
}

async fn authorize<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    mut request: axum::http::Request<Body>,
    next: Next,
) -> Response {
    let supplied = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("")
        .as_bytes();
    let mut authenticated_principal = None;
    // Compare against every configured credential; never accept the caller's actor header.
    for credential in state.operator_credentials.iter() {
        let expected = credential.token.as_ref();
        let matches = supplied.len() == expected.len() && bool::from(supplied.ct_eq(expected));
        if matches {
            authenticated_principal = Some((credential.actor.clone(), credential.role.clone()));
        }
    }
    let Some((actor, role)) = authenticated_principal else {
        let mut response = (
            StatusCode::UNAUTHORIZED,
            Json(ApiError::new("unauthorized")),
        )
            .into_response();
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            "no-store".parse().expect("static header"),
        );
        return response;
    };
    let method = request.method().clone();
    let path = request.uri().path();
    let is_manual_handoff = path.ends_with("/manual-handoff");
    let is_safety_approval = path.ends_with("/authorize-activation")
        || path.ends_with("/retire")
        || path.ends_with("/revoke")
        || path.ends_with("/activate");
    let permitted = role.as_ref() == "admin"
        || (method == axum::http::Method::GET
            && matches!(role.as_ref(), "auditor" | "operator" | "approver"))
        || (is_manual_handoff || is_safety_approval || path.ends_with("/recover"))
            && role.as_ref() == "approver"
        || !is_manual_handoff
            && !is_safety_approval
            && !path.ends_with("/recover")
            && method != axum::http::Method::GET
            && role.as_ref() == "operator"
        || path.ends_with("/recover") && role.as_ref() == "operator";
    if !permitted {
        return (
            StatusCode::FORBIDDEN,
            Json(ApiError::new(
                "operator role is not authorized for this action",
            )),
        )
            .into_response();
    }
    let actor_header = match axum::http::HeaderValue::from_str(&actor) {
        Ok(value) => value,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    request
        .headers_mut()
        .insert("x-dataspool-actor", actor_header);
    let role_header = match axum::http::HeaderValue::from_str(&role) {
        Ok(value) => value,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    request
        .headers_mut()
        .insert("x-dataspool-role", role_header);
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        "no-store".parse().expect("static header"),
    );
    response
}

#[derive(Debug, Serialize)]
struct ApiError {
    error: String,
}
impl ApiError {
    fn new(error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    pub offset: usize,
}
fn default_limit() -> usize {
    50
}

#[derive(Debug, Serialize)]
pub struct DlqListResponse {
    task_id: String,
    shard_id: String,
    total: usize,
    entries: Vec<DeadLetterEntry>,
}

#[allow(clippy::result_large_err)]
async fn resolve_queue<S: KvStore + Clone>(
    state: &ApiState<S>,
    task_text: &str,
    shard_text: &str,
) -> Result<(TaskId, ShardId, DeadLetterQueue<S>, crate::task::TaskMeta), Response> {
    let task_id = task_text.parse::<TaskId>().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::new("invalid task_id")),
        )
            .into_response()
    })?;
    let shard_id = shard_text.parse::<ShardId>().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::new("invalid shard_id")),
        )
            .into_response()
    })?;
    let shard = state
        .tasks
        .get_shard(&shard_id)
        .await
        .map_err(internal_error)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ApiError::new("shard not found")),
            )
                .into_response()
        })?;
    if shard.task_id != task_id {
        return Err((
            StatusCode::NOT_FOUND,
            Json(ApiError::new("shard does not belong to task")),
        )
            .into_response());
    }
    let task = state
        .tasks
        .get_task(&task_id)
        .await
        .map_err(internal_error)?
        .ok_or_else(|| {
            (StatusCode::NOT_FOUND, Json(ApiError::new("task not found"))).into_response()
        })?;
    let queue = DeadLetterQueue::new(
        Arc::new(state.tasks.kv_store().clone()),
        &shard_id.to_string(),
    );
    Ok((task_id, shard_id, queue, task))
}

fn internal_error(error: impl std::fmt::Display) -> Response {
    tracing::error!(error = %error, "DLQ admin request failed");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(ApiError::new("internal server error")),
    )
        .into_response()
}

async fn list_entries<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path((task_text, shard_text)): Path<(String, String)>,
    Query(query): Query<ListQuery>,
) -> Response {
    let (_, _, queue, _) = match resolve_queue(&state, &task_text, &shard_text).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let limit = query.limit.clamp(1, MAX_PAGE_SIZE);
    let total = match queue.len().await {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    let entries = match queue.list_page(query.offset, limit).await {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    Json(DlqListResponse {
        task_id: task_text,
        shard_id: shard_text,
        total,
        entries,
    })
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct ReplayRequest {
    /// Explicit IDs only. Empty lists are rejected to prevent accidental replay-all.
    ids: Vec<String>,
}
#[derive(Debug, Serialize)]
pub struct ReplayResponse {
    selected: usize,
    replayed: usize,
    remaining: usize,
}

async fn replay_entries<S: KvStore + Clone + 'static>(
    State(state): State<ApiState<S>>,
    Path((task_text, shard_text)): Path<(String, String)>,
    Json(request): Json<ReplayRequest>,
) -> Response {
    if request.ids.is_empty() || request.ids.len() > MAX_REPLAY_IDS {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError::new(format!(
                "ids must contain 1..={MAX_REPLAY_IDS} entries"
            ))),
        )
            .into_response();
    }
    if request
        .ids
        .iter()
        .collect::<std::collections::HashSet<_>>()
        .len()
        != request.ids.len()
        || request
            .ids
            .iter()
            .any(|id| id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError::new("invalid DLQ entry id")),
        )
            .into_response();
    }
    let _operation = state.operation_lock.lock().await;
    let (_, _, queue, task) = match resolve_queue(&state, &task_text, &shard_text).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    for id in &request.ids {
        match queue.get(id).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(ApiError::new(format!("DLQ entry {id} not found"))),
                )
                    .into_response();
            }
            Err(error) => return internal_error(error),
        }
    }
    let sink_config: SinkConfig = match serde_json::from_str(&task.sink_config) {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    let mut sink = match create_sink(&sink_config) {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    if let Err(e) = sink.connect().await {
        return internal_error(e);
    }
    let selected = request.ids.len();
    let replayed = queue.replay(sink.as_mut(), &request.ids).await;
    let close_result = sink.close().await;
    let replayed = match replayed {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    if let Err(e) = close_result {
        return internal_error(e);
    }
    let remaining = match queue.len().await {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    tracing::warn!(task_id = %task_text, shard_id = %shard_text, selected, replayed, remaining, "DLQ entries replayed by administrator");
    Json(ReplayResponse {
        selected,
        replayed,
        remaining,
    })
    .into_response()
}

async fn delete_entry<S: KvStore + Clone>(
    State(state): State<ApiState<S>>,
    Path((task_text, shard_text, entry_id)): Path<(String, String, String)>,
) -> Response {
    if entry_id.len() != 64 || !entry_id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError::new("invalid DLQ entry id")),
        )
            .into_response();
    }
    let _operation = state.operation_lock.lock().await;
    let (_, _, queue, _) = match resolve_queue(&state, &task_text, &shard_text).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let exists = match queue.get(&entry_id).await {
        Ok(entry) => entry.is_some(),
        Err(e) => return internal_error(e),
    };
    if !exists {
        return (
            StatusCode::NOT_FOUND,
            Json(ApiError::new("DLQ entry not found")),
        )
            .into_response();
    }
    match queue.remove(&entry_id).await {
        Ok(()) => {
            tracing::warn!(task_id = %task_text, shard_id = %shard_text, entry_id = %entry_id, "DLQ entry permanently discarded by administrator");
            StatusCode::NO_CONTENT.into_response()
        }
        Err(e) => internal_error(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{storage::RocksDbStore, task::TaskStore};
    use tempfile::tempdir;

    #[test]
    fn federated_configs_reject_inline_secrets_and_accept_local_references() {
        let inline = serde_json::json!({
            "type": "document",
            "password": "must-not-enter-raft",
            "username": "elastic"
        });
        assert!(validate_federated_credential_config(&inline).is_some());

        let api_key = serde_json::json!({"nested": {"api_key": "secret"}});
        assert!(validate_federated_credential_config(&api_key).is_some());

        for inline_field in [
            serde_json::json!({"Password": "secret"}),
            serde_json::json!({"API-Key": "secret"}),
            serde_json::json!({"Authorization": "Bearer secret"}),
            serde_json::json!({"client_secret": "secret"}),
            serde_json::json!({"X-API-Key": "secret"}),
            serde_json::json!({"URLS": ["https://alice:secret@example.test:9200"]}),
        ] {
            assert!(validate_federated_credential_config(&inline_field).is_some());
        }

        let reference = serde_json::json!({
            "type": "document",
            "username": "elastic",
            "credential_ref": "ES_SOURCE_PASSWORD"
        });
        assert!(validate_federated_credential_config(&reference).is_none());

        let invalid_reference = serde_json::json!({"credential_ref": "../../secret"});
        assert!(validate_federated_credential_config(&invalid_reference).is_some());

        let url_credentials =
            serde_json::json!({"urls": ["https://elastic:secret@example.test:9200"]});
        assert!(validate_federated_credential_config(&url_credentials).is_some());
    }

    #[test]
    fn operator_summary_exposes_fingerprints_but_never_certificate_pem() {
        let summary = TrustRotationOperatorSummary {
            rotation_id: "rotation-safe-view".into(),
            peer_cluster_id: "peer-a".into(),
            phase: FederatedTrustRotationPhase::Overlap,
            local_ca_bundle_fingerprint: "sha256:local-ca".into(),
            peer_ca_bundle_fingerprint: "sha256:peer-ca".into(),
            local_leaf_fingerprint: "sha256:local-leaf".into(),
            peer_leaf_fingerprint: "sha256:peer-leaf".into(),
            overlap_ms: 3_600_000,
            activation_barrier_committed: true,
            local_activation_expires_at_ms: Some(1_800_000_000_000),
            peer_activation_expires_at_ms: Some(1_800_000_000_000),
            local_staged: true,
            peer_staged: true,
            local_deployment_ready: true,
            peer_deployment_ready: true,
            local_retired: false,
            peer_retired: false,
            revision: 7,
            created_at_ms: 1_799_000_000_000,
            updated_at_ms: 1_799_500_000_000,
        };
        let serialized = serde_json::to_string(&summary).unwrap();
        assert!(serialized.contains("sha256:local-ca"));
        assert!(serialized.contains("activation_barrier_committed"));
        assert!(!serialized.contains("_pem"));
        assert!(!serialized.contains("BEGIN CERTIFICATE"));
    }

    #[test]
    fn trust_rotation_audit_metrics_deduplicate_request_replays() {
        let mut summary = TrustRotationAuditMetricSummary::default();
        let event = |request_id: &str, action: &str, outcome: &str| crate::task::AuditEvent {
            log_index: 1,
            actor: "operator".into(),
            request_id: request_id.into(),
            action: action.into(),
            resource_id: "federated_trust_rotation:rotation-1".into(),
            from_state: "staging".into(),
            to_state: "staging".into(),
            occurred_at_ms: 1_700_000_000_000,
            outcome: outcome.into(),
            details: None,
        };
        let failed = event("recover-1", "federation.trust_rotation.recover", "failed");
        summary.observe("rotation-1", &failed);
        summary.observe("rotation-1", &failed);
        let recovered = event(
            "recover-1",
            "federation.trust_rotation.recover",
            "committed",
        );
        summary.observe("rotation-1", &recovered);
        let stage = event(
            "stage-1",
            "federation.trust_rotation.local_staged",
            "committed",
        );
        summary.observe("rotation-1", &stage);

        assert_eq!(summary.recovery_attempts.len(), 1);
        assert_eq!(summary.recovery_failures.len(), 1);
        assert_eq!(
            summary
                .phase_attempts
                .get(&("recovery", "rotation-1".into()))
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            summary
                .phase_failures
                .get(&("recovery", "rotation-1".into()))
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            summary
                .phase_attempts
                .get(&("staging", "rotation-1".into()))
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            trust_rotation_metric_phase("federation.trust_rotation.peer_retired"),
            Some("retirement")
        );
        assert_eq!(
            trust_rotation_metric_phase("federation.trust_rotation.reconcile"),
            Some("recovery")
        );
        assert_eq!(
            trust_rotation_metric_phase("federation.trust_rotation.unknown"),
            None
        );
        assert_eq!(
            trust_rotation_metric_phase("federation.trust_rotation.advance"),
            Some("lifecycle")
        );
    }

    #[tokio::test]
    async fn ui_is_public_but_dlq_api_requires_bearer_token() {
        use axum::{body::Body, http::Request};
        use tower::ServiceExt;

        let dir = tempdir().unwrap();
        let store = RocksDbStore::open(dir.path()).unwrap();
        let tasks = Arc::new(TaskStore::new(store));
        let app = DlqApi::new(tasks.clone(), "a-secure-test-token-with-at-least-32-bytes")
            .unwrap()
            .router();

        let ui = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/dlq")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ui.status(), StatusCode::OK);

        let console = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(console.status(), StatusCode::OK);
        let console_body = axum::body::to_bytes(console.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&console_body).contains("Dataspool overview"));

        let clusters_ui = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/clusters")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(clusters_ui.status(), StatusCode::OK);
        let clusters_body = axum::body::to_bytes(clusters_ui.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&clusters_body).contains("Cluster registry"));

        let workers_ui = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/workers")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(workers_ui.status(), StatusCode::OK);
        let workers_body = axum::body::to_bytes(workers_ui.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&workers_body).contains("Worker nodes"));

        let validation_ui = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/validation")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(validation_ui.status(), StatusCode::OK);
        let validation_body = axum::body::to_bytes(validation_ui.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&validation_body).contains("Migration validation"));

        let audit_ui = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/audit")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(audit_ui.status(), StatusCode::OK);
        let audit_body = axum::body::to_bytes(audit_ui.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&audit_body).contains("Audit log"));

        let settings_ui = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/settings")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(settings_ui.status(), StatusCode::OK);
        let settings_body = axum::body::to_bytes(settings_ui.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&settings_body).contains("Session & permissions"));

        let trust_ui = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/trust-rotations")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(trust_ui.status(), StatusCode::OK);

        let migration_ui = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/migrations")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(migration_ui.status(), StatusCode::OK);
        let migration_ui_body = axum::body::to_bytes(migration_ui.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&migration_ui_body).contains("Migration<br>operations."));
        let admin_policy_update_requires_raft = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/v1/federation/auditor-trust-policy")
                    .header(
                        "authorization",
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"activation_cooldown_ms":300000,"require_distinct_approver":true,"request_id":"non-admin-policy"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            admin_policy_update_requires_raft.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "the legacy single credential is admin and reaches the Raft-required handler"
        );
        let trust_ui_body = axum::body::to_bytes(trust_ui.into_body(), usize::MAX)
            .await
            .unwrap();
        let trust_ui_html = String::from_utf8(trust_ui_body.to_vec()).unwrap();
        assert!(trust_ui_html.contains("Operator confirmation"));
        assert!(trust_ui_html.contains("ActivationBarrier is committed"));

        let overview_unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/overview")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(overview_unauthorized.status(), StatusCode::UNAUTHORIZED);

        let tasks_unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/tasks")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tasks_unauthorized.status(), StatusCode::UNAUTHORIZED);

        let tasks_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/tasks")
                    .header(
                        header::AUTHORIZATION,
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tasks_response.status(), StatusCode::OK);
        let tasks_body = axum::body::to_bytes(tasks_response.into_body(), usize::MAX)
            .await
            .unwrap();
        let tasks_json: serde_json::Value = serde_json::from_slice(&tasks_body).unwrap();
        assert_eq!(tasks_json["total"], 0);
        assert!(tasks_json["tasks"].as_array().unwrap().is_empty());

        let invalid_shards = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/tasks/not-a-uuid/shards")
                    .header(
                        header::AUTHORIZATION,
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(invalid_shards.status(), StatusCode::BAD_REQUEST);

        let verify_unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/federation/migrations/not-found/verify")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(verify_unauthorized.status(), StatusCode::UNAUTHORIZED);

        let overview_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/overview")
                    .header(
                        "authorization",
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(overview_response.status(), StatusCode::OK);
        let overview_body = axum::body::to_bytes(overview_response.into_body(), usize::MAX)
            .await
            .unwrap();
        let overview_json: serde_json::Value = serde_json::from_slice(&overview_body).unwrap();
        assert!(overview_json.get("metrics").is_some());
        assert!(overview_json.get("summary").is_some());
        assert!(overview_json.get("clusters").is_some());
        assert!(overview_json.get("migrations").is_some());
        assert!(overview_json.get("nodes").is_some());
        assert!(!String::from_utf8_lossy(&overview_body).contains("source_config"));
        assert!(!String::from_utf8_lossy(&overview_body).contains("trust_bundle_pem"));

        let session_unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/session")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(session_unauthorized.status(), StatusCode::UNAUTHORIZED);
        let session = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/session")
                    .header(
                        "authorization",
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .header("x-dataspool-actor", "spoofed-operator")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(session.status(), StatusCode::OK);
        let session_body = axum::body::to_bytes(session.into_body(), usize::MAX)
            .await
            .unwrap();
        let session_json: serde_json::Value = serde_json::from_slice(&session_body).unwrap();
        assert_eq!(session_json["actor"], "admin");

        let operator_app = DlqApi::new_with_operators(
            tasks.clone(),
            vec![(
                "oncall-platform".into(),
                "operator-token-with-at-least-32-bytes-123".into(),
            )],
        )
        .unwrap()
        .router();
        let operator_session = operator_app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/session")
                    .header(
                        "authorization",
                        "Bearer operator-token-with-at-least-32-bytes-123",
                    )
                    .header("x-dataspool-actor", "attacker")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(operator_session.status(), StatusCode::OK);
        let operator_session_body = axum::body::to_bytes(operator_session.into_body(), usize::MAX)
            .await
            .unwrap();
        let operator_session_json: serde_json::Value =
            serde_json::from_slice(&operator_session_body).unwrap();
        assert_eq!(operator_session_json["actor"], "oncall-platform");
        assert_eq!(
            operator_session_json["role"], "admin",
            "legacy constructor retains backward-compatible admin role"
        );

        let role_app = DlqApi::new_with_operator_roles(
            tasks.clone(),
            vec![
                (
                    "auditor".into(),
                    "auditor".into(),
                    "auditor-role-token-with-at-least-32-bytes".into(),
                ),
                (
                    "operator".into(),
                    "operator".into(),
                    "operator-role-token-with-at-least-32-bytes".into(),
                ),
                (
                    "approver".into(),
                    "approver".into(),
                    "approver-role-token-with-at-least-32-bytes".into(),
                ),
            ],
        )
        .unwrap()
        .router();
        let operator_cannot_change_auditor_policy = role_app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/v1/federation/auditor-trust-policy")
                    .header(
                        "authorization",
                        "Bearer operator-role-token-with-at-least-32-bytes",
                    )
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"activation_cooldown_ms":300000,"require_distinct_approver":true,"request_id":"operator-policy"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            operator_cannot_change_auditor_policy.status(),
            StatusCode::FORBIDDEN
        );

        let operator_cannot_handoff = role_app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/federation/trust-rotations/rotation-1/manual-handoff")
                    .header(
                        "authorization",
                        "Bearer operator-role-token-with-at-least-32-bytes",
                    )
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"request_id":"role-handoff-1","reason":"peer quorum unavailable"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(operator_cannot_handoff.status(), StatusCode::FORBIDDEN);
        let auditor_cannot_mutate = role_app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/federation/trust-rotations/rotation-1/recover")
                    .header(
                        "authorization",
                        "Bearer auditor-role-token-with-at-least-32-bytes",
                    )
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"request_id":"audit-recover-1","expected_action":"forward_recovery"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(auditor_cannot_mutate.status(), StatusCode::FORBIDDEN);
        let approver_can_reach_handoff_handler = role_app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/federation/trust-rotations/rotation-1/manual-handoff")
                    .header(
                        "authorization",
                        "Bearer approver-role-token-with-at-least-32-bytes",
                    )
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"request_id":"role-handoff-2","reason":"peer quorum unavailable"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            approver_can_reach_handoff_handler.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "approver passed authorization; coordinator is intentionally absent in this fixture"
        );

        let operator_view_path =
            "/api/v1/federation/trust-rotations/operator-view?limit=20&offset=0";
        let operator_view_unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(operator_view_path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            operator_view_unauthorized.status(),
            StatusCode::UNAUTHORIZED
        );
        let operator_view = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(operator_view_path)
                    .header(
                        "authorization",
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(operator_view.status(), StatusCode::OK);
        let operator_view_body = axum::body::to_bytes(operator_view.into_body(), usize::MAX)
            .await
            .unwrap();
        let operator_view_json = String::from_utf8(operator_view_body.to_vec()).unwrap();
        assert_eq!(operator_view_json, "[]");
        assert!(!operator_view_json.contains("_pem"));

        let unauthorized = app.clone().oneshot(Request::builder().uri("/api/v1/tasks/00000000-0000-0000-0000-000000000001/shards/00000000-0000-0000-0000-000000000002/dlq").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

        let authorized = app.clone().oneshot(Request::builder().uri("/api/v1/tasks/00000000-0000-0000-0000-000000000001/shards/00000000-0000-0000-0000-000000000002/dlq")
            .header("authorization", "Bearer a-secure-test-token-with-at-least-32-bytes").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(authorized.status(), StatusCode::NOT_FOUND);

        let diagnostics_path = "/api/v1/federation/trust-rotations/rotation-1/diagnostics";
        let diagnostics_unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(diagnostics_path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(diagnostics_unauthorized.status(), StatusCode::UNAUTHORIZED);
        let diagnostics_unavailable = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(diagnostics_path)
                    .header(
                        "authorization",
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            diagnostics_unavailable.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let manual_handoff_path = "/api/v1/federation/trust-rotations/rotation-1/manual-handoff";
        let manual_handoff_unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(manual_handoff_path)
                    .method("POST")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"request_id":"handoff-1","reason":"peer unavailable"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            manual_handoff_unauthorized.status(),
            StatusCode::UNAUTHORIZED
        );
        let manual_handoff_unavailable = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(manual_handoff_path)
                    .method("POST")
                    .header(
                        "authorization",
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"request_id":"handoff-1","reason":"peer unavailable"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            manual_handoff_unavailable.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let rotation_status_list = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/federation/trust-rotations?phase=overlap&peer_cluster_id=target&limit=25&offset=0")
                    .header(
                        "authorization",
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rotation_status_list.status(), StatusCode::OK);

        let rotation_audit = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/federation/trust-rotations/rotation-1/audit/page?limit=10")
                    .header(
                        "authorization",
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rotation_audit.status(), StatusCode::OK);
        let rotation_audit_body = axum::body::to_bytes(rotation_audit.into_body(), usize::MAX)
            .await
            .unwrap();
        let rotation_audit_page: serde_json::Value =
            serde_json::from_slice(&rotation_audit_body).unwrap();
        assert!(rotation_audit_page["events"].is_array());
        assert!(
            rotation_audit_page["sha256"]
                .as_str()
                .is_some_and(|digest| digest.len() == 64)
        );
        assert!(rotation_audit_page["next_before_log_index"].is_null());
        let legacy_rotation_audit = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/federation/trust-rotations/rotation-1/audit?limit=10")
                    .header(
                        "authorization",
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(legacy_rotation_audit.status(), StatusCode::OK);
        let legacy_audit_body = axum::body::to_bytes(legacy_rotation_audit.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(
            serde_json::from_slice::<serde_json::Value>(&legacy_audit_body)
                .unwrap()
                .is_array(),
            "the pre-existing audit route remains a JSON array for compatibility"
        );

        let recovery_unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/federation/trust-rotations/rotation-1/recover")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"request_id":"manual-recovery-1","expected_action":"forward_recovery"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(recovery_unauthorized.status(), StatusCode::UNAUTHORIZED);
        let recovery_unavailable = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/federation/trust-rotations/rotation-1/recover")
                    .header(
                        "authorization",
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"request_id":"manual-recovery-1","expected_action":"forward_recovery"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            recovery_unavailable.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );

        let metrics = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .header(
                        "authorization",
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(metrics.status(), StatusCode::OK);
        assert!(
            metrics
                .headers()
                .get(header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap()
                .contains("text/plain")
        );
        let metrics_body = axum::body::to_bytes(metrics.into_body(), 64 * 1024)
            .await
            .unwrap();
        assert!(
            String::from_utf8_lossy(&metrics_body).contains("dataspool_scheduler_delay_seconds")
        );
        assert!(
            String::from_utf8_lossy(&metrics_body).contains("dataspool_federation_trust_rotations")
        );
        let metrics_text = String::from_utf8_lossy(&metrics_body);
        for metric in [
            "dataspool_federation_trust_rotation_recovery_attempts_total",
            "dataspool_federation_trust_rotation_terminal_duration_seconds_sum",
            "dataspool_federation_trust_rotation_phase_failure_ratio",
            "dataspool_federation_trust_rotation_phase_operations_by_rotation_total",
            "dataspool_federation_trust_rotation_recovery_attempts",
            "dataspool_federation_trust_rotation_overlap_remaining_seconds",
            "dataspool_federation_trust_rotation_bilateral_diagnostics_available",
            "dataspool_federation_trust_rotation_peer_reachable",
            "dataspool_federation_trust_rotation_bilateral_state_aligned",
            "dataspool_federation_trust_rotation_local_quorum_available",
            "dataspool_federation_trust_rotation_peer_quorum_available",
            "dataspool_federation_trust_rotation_manual_intervention_required",
        ] {
            assert!(metrics_text.contains(metric), "missing metric {metric}");
        }

        let audit = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/audit?limit=5")
                    .header(
                        "authorization",
                        "Bearer a-secure-test-token-with-at-least-32-bytes",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(audit.status(), StatusCode::OK);
        let audit_body = axum::body::to_bytes(audit.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(
            serde_json::from_slice::<serde_json::Value>(&audit_body)
                .unwrap()
                .is_array()
        );
    }

    #[test]
    fn recovery_roles_separate_retirement_approval_from_routine_recovery() {
        assert!(role_can_recover(
            "operator",
            &FederatedTrustRotationRecoveryAction::ForwardRecovery
        ));
        assert!(!role_can_recover(
            "operator",
            &FederatedTrustRotationRecoveryAction::RetireBoth
        ));
        assert!(role_can_recover(
            "approver",
            &FederatedTrustRotationRecoveryAction::RetireBoth
        ));
        assert!(!role_can_recover(
            "approver",
            &FederatedTrustRotationRecoveryAction::ForwardRecovery
        ));
        assert!(role_can_recover(
            "admin",
            &FederatedTrustRotationRecoveryAction::RetireBoth
        ));
        assert!(!role_can_recover(
            "auditor",
            &FederatedTrustRotationRecoveryAction::ForwardRecovery
        ));
    }

    #[test]
    fn rejects_invalid_operator_credentials() {
        let dir = tempdir().unwrap();
        let store = RocksDbStore::open(dir.path()).unwrap();
        let tasks = Arc::new(TaskStore::new(store));
        assert!(DlqApi::new_with_operators(tasks.clone(), vec![]).is_err());
        assert!(
            DlqApi::new_with_operators(
                tasks.clone(),
                vec![(
                    "bad actor".into(),
                    "operator-token-with-at-least-32-bytes-123".into()
                )],
            )
            .is_err()
        );
        assert!(
            DlqApi::new_with_operators(
                tasks,
                vec![
                    (
                        "oncall".into(),
                        "operator-token-with-at-least-32-bytes-123".into()
                    ),
                    (
                        "backup".into(),
                        "operator-token-with-at-least-32-bytes-123".into()
                    ),
                ],
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn federated_migration_api_runs_create_observe_control_and_retry_flow() {
        use axum::http::Request;
        use openraft::BasicNode;
        use std::{collections::BTreeMap, time::Duration};
        use tokio::net::TcpListener;
        use tower::ServiceExt;

        let dir = tempdir().unwrap();
        let store = RocksDbStore::open(dir.path()).unwrap();
        let tasks = Arc::new(TaskStore::new(store.clone()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let raft_addr = listener.local_addr().unwrap().to_string();
        let raft_token = "migration-api-raft-token-0123456789".to_string();
        let raft = Arc::new(
            RaftNode::new(
                991,
                dir.path().join("raft"),
                TaskStore::new(store),
                crate::raft::raft_config(Duration::from_millis(150), Duration::from_millis(600)),
                raft_token.clone(),
            )
            .await
            .unwrap(),
        );
        let raft_router = crate::raft::raft_router(raft.handle(), raft_token);
        let raft_server = tokio::spawn(async move {
            let _ = axum::serve(listener, raft_router).await;
        });
        raft.initialize(BTreeMap::from([(991, BasicNode::new(raft_addr))]))
            .await
            .unwrap();
        raft.wait_for_leader(Duration::from_secs(10)).await.unwrap();
        raft.ensure_linearizable().await.unwrap();

        for (cluster_id, request_id) in
            [("source", "register-source"), ("target", "register-target")]
        {
            let cluster: FederatedCluster = serde_json::from_value(serde_json::json!({
                "cluster_id": cluster_id,
                "endpoint": format!("https://{cluster_id}.example.test:9443"),
                "identity_fingerprint": if cluster_id == "source" { "a".repeat(64) } else { "b".repeat(64) },
                "version": "3.0.0",
                "capabilities": ["elasticsearch_source", "elasticsearch_sink"],
                "status": "healthy",
                "last_seen_at_ms": 1_800_000_000_000_i64,
                "updated_at_ms": 1_800_000_000_000_i64
            }))
            .unwrap();
            let response = raft
                .propose(Command::UpsertFederatedCluster {
                    cluster,
                    request_id: request_id.into(),
                    actor: "test-admin".into(),
                })
                .await
                .unwrap();
            assert!(response.success, "{}", response.message);
        }

        let token = "federation-api-test-token-with-32-bytes";
        let app = DlqApi::new(tasks, token)
            .unwrap()
            .with_raft(raft.clone())
            .router();
        let send_json = |app: axum::Router,
                         method: &'static str,
                         uri: &'static str,
                         body: serde_json::Value| async move {
            app.oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap()
        };

        let created = send_json(
            app.clone(),
            "POST",
            "/api/v1/federation/migrations",
            serde_json::json!({
                "migration_id": "migration-api-lifecycle",
                "source_cluster": "source",
                "target_cluster": "target",
                "task_id": "task-api-lifecycle",
                "request_id": "create-api-lifecycle",
                "source_config": "{}",
                "sink_config": "{}",
                "retry_budget": 2
            }),
        )
        .await;
        assert_eq!(created.status(), StatusCode::OK);
        let created_body = axum::body::to_bytes(created.into_body(), usize::MAX)
            .await
            .unwrap();
        let created_json: serde_json::Value = serde_json::from_slice(&created_body).unwrap();
        assert_eq!(created_json["success"], true);
        let progress = raft
            .propose(Command::UpdateFederatedMigrationProgress {
                migration_id: "migration-api-lifecycle".into(),
                expected_generation: 0,
                source_task_id: Some("source-producer-task-api".into()),
                remote_task_id: Some("target-receiver-task-api".into()),
                remote_task_state: Some("running".into()),
                remote_checkpoint: Some(serde_json::json!({"total_shards": 1, "shards": []})),
                at_ms: chrono::Utc::now().timestamp_millis(),
                request_id: "api-lifecycle-progress".into(),
                actor: "test-reconciler".into(),
            })
            .await
            .unwrap();
        assert!(progress.success, "{}", progress.message);

        let verify_before_completion = send_json(
            app.clone(),
            "POST",
            "/api/v1/federation/migrations/migration-api-lifecycle/verify",
            serde_json::json!({}),
        )
        .await;
        assert_eq!(verify_before_completion.status(), StatusCode::CONFLICT);

        let list = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/federation/migrations")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(list.status(), StatusCode::OK);
        let list_body = axum::body::to_bytes(list.into_body(), usize::MAX)
            .await
            .unwrap();
        let list_json: serde_json::Value = serde_json::from_slice(&list_body).unwrap();
        assert_eq!(list_json["total"], 1);
        assert_eq!(list_json["migrations"][0]["state"], "planned");
        assert_eq!(
            list_json["migrations"][0]["source_task_id"],
            "source-producer-task-api"
        );
        assert_eq!(
            list_json["migrations"][0]["remote_task_id"],
            "target-receiver-task-api"
        );
        assert!(list_json["migrations"][0].get("source_config").is_none());
        assert!(list_json["migrations"][0].get("sink_config").is_none());

        let transition = |state: &'static str, generation: u64, request_id: &'static str| {
            serde_json::json!({
                "next_state": state,
                "expected_generation": generation,
                "request_id": request_id,
                "error": null
            })
        };
        for (state, generation, request_id) in [
            ("preparing", 0, "api-prepare"),
            ("paused", 0, "api-pause"),
            ("preparing", 0, "api-resume"),
            ("failed", 0, "api-fail"),
            ("preparing", 0, "api-retry"),
        ] {
            let response = send_json(
                app.clone(),
                "POST",
                "/api/v1/federation/migrations/migration-api-lifecycle/transition",
                transition(state, generation, request_id),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK, "transition to {state}");
        }

        let stale = send_json(
            app.clone(),
            "POST",
            "/api/v1/federation/migrations/migration-api-lifecycle/transition",
            transition("paused", 0, "api-stale-generation"),
        )
        .await;
        assert_eq!(stale.status(), StatusCode::CONFLICT);

        let detail = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/federation/migrations/migration-api-lifecycle")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(detail.status(), StatusCode::OK);
        let detail_body = axum::body::to_bytes(detail.into_body(), usize::MAX)
            .await
            .unwrap();
        let detail_json: serde_json::Value = serde_json::from_slice(&detail_body).unwrap();
        assert_eq!(detail_json["state"], "preparing");
        assert_eq!(detail_json["generation"], 1);
        assert!(detail_json.get("source_config").is_none());
        assert!(detail_json.get("sink_config").is_none());

        raft.shutdown().await.unwrap();
        raft_server.abort();
    }

    #[tokio::test]
    async fn federated_migration_api_enforces_auth_and_http_contracts() {
        use axum::http::Request;
        use tower::ServiceExt;

        let dir = tempdir().unwrap();
        let store = RocksDbStore::open(dir.path()).unwrap();
        let tasks = Arc::new(TaskStore::new(store));
        let token = "federation-api-test-token-with-32-bytes";
        let app = DlqApi::new(tasks, token).unwrap().router();

        let unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/federation/migrations")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

        let verify_unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/federation/migrations/missing-migration/verify")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(verify_unauthorized.status(), StatusCode::UNAUTHORIZED);

        let list = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/federation/migrations")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(list.status(), StatusCode::OK);
        let list_body = axum::body::to_bytes(list.into_body(), usize::MAX)
            .await
            .unwrap();
        let list_json: serde_json::Value = serde_json::from_slice(&list_body).unwrap();
        assert_eq!(list_json["total"], 0);
        assert_eq!(list_json["migrations"].as_array().unwrap().len(), 0);

        let missing = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/federation/migrations/missing-migration")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);

        let invalid_create = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/federation/migrations")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "migration_id": "migration-api-test",
                            "source_cluster": "source",
                            "target_cluster": "target",
                            "task_id": "task-api-test",
                            "request_id": "request-api-test",
                            "source_config": "not-json",
                            "sink_config": "{}"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(invalid_create.status(), StatusCode::SERVICE_UNAVAILABLE);

        let unavailable_transition = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/federation/migrations/missing-migration/transition")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "next_state": "cancelled",
                            "expected_generation": 0,
                            "request_id": "request-transition-test",
                            "error": null
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            unavailable_transition.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[test]
    fn rejects_short_admin_tokens() {
        let dir = tempdir().unwrap();
        let store = RocksDbStore::open(dir.path()).unwrap();
        let tasks = Arc::new(TaskStore::new(store));
        assert!(DlqApi::new(tasks, "too-short").is_err());
    }
}
