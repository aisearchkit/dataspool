// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2026 Dataspool Contributors

//! Periodic verification of external immutable audit archives.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::{
    FederatedTrustRotationCoordinator, RaftNode,
    raft::Command,
    storage::KvStore,
    task::{AuditArchiveManifest, AuditArchiveVerification, TaskStore},
};

const MAX_MANIFEST_BYTES: usize = 4 * 1024 * 1024;
const MAX_OBJECT_BYTES: u64 = 256 * 1024 * 1024;
const MAX_OBJECT_COUNT: usize = 10_000;
const OBJECT_VERIFY_CONCURRENCY: usize = 8;

async fn read_limited(
    mut response: reqwest::Response,
    limit: usize,
) -> anyhow::Result<bytes::Bytes> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        anyhow::bail!("archive response exceeds configured size limit");
    }
    let mut body = bytes::BytesMut::new();
    while let Some(chunk) = response.chunk().await? {
        if body.len().saturating_add(chunk.len()) > limit {
            anyhow::bail!("archive response exceeds configured size limit");
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body.freeze())
}

pub(crate) fn is_pinned_https_manifest_id(value: &str) -> bool {
    let Ok(url) = url::Url::parse(value) else {
        return false;
    };
    url.scheme() == "https"
        && url.username().is_empty()
        && url.password().is_none()
        && require_pinned_s3_version(&url, "archive manifest").is_ok()
}

fn require_pinned_s3_version(url: &url::Url, object_name: &str) -> anyhow::Result<()> {
    let versions: Vec<_> = url
        .query_pairs()
        .filter(|(key, _)| key == "versionId")
        .map(|(_, value)| value.into_owned())
        .collect();
    if versions.len() != 1
        || versions[0].trim().is_empty()
        || versions[0] == "null"
        || versions[0].len() > 1024
    {
        anyhow::bail!("{object_name} URL must pin exactly one non-null S3 versionId");
    }
    Ok(())
}

async fn hash_limited(
    mut response: reqwest::Response,
    limit: usize,
) -> anyhow::Result<(String, u64)> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        anyhow::bail!("archive object exceeds its declared size limit");
    }
    let mut digest = Sha256::new();
    let mut bytes = 0u64;
    while let Some(chunk) = response.chunk().await? {
        bytes = bytes.saturating_add(chunk.len() as u64);
        if bytes > limit as u64 {
            anyhow::bail!("archive object exceeds its declared size limit");
        }
        digest.update(&chunk);
    }
    let sha256 = digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok((sha256, bytes))
}

#[derive(Default)]
struct ObjectVerification {
    checked: u64,
    bytes: u64,
    missing: u64,
    tampered: u64,
    immutable: u64,
}

async fn verify_archive_object(
    client: reqwest::Client,
    manifest_url: url::Url,
    object: crate::task::AuditArchiveObject,
    bearer_token: Option<String>,
) -> anyhow::Result<ObjectVerification> {
    let mut result = ObjectVerification::default();
    if object.url.len() > 2048
        || object.sha256.len() != 64
        || !object.sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        anyhow::bail!("archive object URL or SHA-256 metadata is invalid");
    }
    if object.size_bytes > MAX_OBJECT_BYTES {
        anyhow::bail!("archive object exceeds 256 MiB verification limit");
    }
    if !object.immutable {
        result.tampered = 1;
        return Ok(result);
    }
    let object_url = url::Url::parse(&object.url)?;
    let allowed_scheme = object_url.scheme() == "https"
        || (object_url.scheme() == "http"
            && matches!(
                object_url.host_str(),
                Some("127.0.0.1" | "localhost" | "::1")
            ));
    if !allowed_scheme {
        anyhow::bail!("archive object URL must use HTTPS");
    }
    require_pinned_s3_version(&object_url, "archive object")?;
    if !object_url.username().is_empty() || object_url.password().is_some() {
        anyhow::bail!("credentials must not be embedded in object URLs");
    }
    if object_url.origin() != manifest_url.origin() {
        anyhow::bail!("archive object URL must share the trusted manifest origin");
    }
    let mut request = client.get(object_url);
    if let Some(token) = bearer_token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        result.missing = 1;
        return Ok(result);
    }
    if !response.status().is_success() {
        anyhow::bail!("archive object request returned HTTP {}", response.status());
    }
    let lock_valid = has_active_object_lock(response.headers());
    if response
        .content_length()
        .is_some_and(|size| size != object.size_bytes)
    {
        result.checked = 1;
        result.tampered = 1;
        return Ok(result);
    }
    let (actual_sha256, actual_size) = hash_limited(response, object.size_bytes as usize).await?;
    result.checked = 1;
    result.bytes = actual_size;
    if actual_size == object.size_bytes
        && actual_sha256.eq_ignore_ascii_case(&object.sha256)
        && lock_valid
    {
        result.immutable = 1;
    } else {
        result.tampered = 1;
    }
    Ok(result)
}

fn has_active_object_lock(headers: &reqwest::header::HeaderMap) -> bool {
    let mode = headers
        .get("x-amz-object-lock-mode")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    let retain_until = headers
        .get("x-amz-object-lock-retain-until-date")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok());
    let min_retention_secs = std::env::var("DATASPOOL_AUDIT_ARCHIVE_MIN_RETENTION_SECS")
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|value| *value >= 0)
        .unwrap_or(30 * 24 * 60 * 60);
    mode == "COMPLIANCE"
        && retain_until.is_some_and(|date| {
            date.timestamp()
                >= chrono::Utc::now()
                    .timestamp()
                    .saturating_add(min_retention_secs)
        })
}

pub async fn verify_manifest(
    manifest_url: &str,
    expected_source: &str,
    expected_watermark: u64,
    expected_sha256: &str,
    previous_watermark: u64,
    bearer_token: Option<&str>,
) -> crate::Result<AuditArchiveVerification> {
    let started = Instant::now();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let mut report = AuditArchiveVerification {
        source_cluster_id: expected_source.to_string(),
        peer_cluster_id: String::new(),
        through_log_index: expected_watermark,
        manifest_id: manifest_url.to_string(),
        sha256: expected_sha256.to_string(),
        verified_at_ms: now_ms,
        duration_ms: 0,
        status: "failed".into(),
        objects_checked: 0,
        bytes_checked: 0,
        missing_objects: 0,
        tampered_objects: 0,
        immutable_objects: 0,
        watermark_regressed: expected_watermark < previous_watermark,
        error: None,
        request_id: uuid::Uuid::new_v4().to_string(),
        raft_log_index: 0,
        independent_attestation: None,
    };
    let result = async {
        if report.watermark_regressed {
            anyhow::bail!("archive watermark regressed from {previous_watermark} to {expected_watermark}");
        }
        if manifest_url.len() > 2048 || expected_source.trim().is_empty() || expected_source.len() > 128 {
            anyhow::bail!("archive manifest URL or source cluster identity exceeds its size limit");
        }
        let manifest_url = url::Url::parse(manifest_url)?;
        let allowed_scheme = |url: &url::Url| url.scheme() == "https"
            || (url.scheme() == "http" && matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "::1")));
        if !allowed_scheme(&manifest_url) { anyhow::bail!("archive manifest URL must use HTTPS (HTTP is allowed only for loopback drills)"); }
        require_pinned_s3_version(&manifest_url, "archive manifest")?;
        if !manifest_url.username().is_empty() || manifest_url.password().is_some() { anyhow::bail!("credentials must not be embedded in archive URLs"); }
        let client = reqwest::Client::builder().timeout(Duration::from_secs(20))
            .redirect(reqwest::redirect::Policy::none()).build()?;
        let mut request = client.get(manifest_url.clone());
        if let Some(token) = bearer_token { request = request.bearer_auth(token); }
        let response = request.send().await?;
        if !response.status().is_success() { anyhow::bail!("manifest request returned HTTP {}", response.status()); }
        if !has_active_object_lock(response.headers()) { anyhow::bail!("archive manifest is not protected by an active S3 Object Lock COMPLIANCE retention period"); }
        let bytes = read_limited(response, MAX_MANIFEST_BYTES).await?;
        let manifest: AuditArchiveManifest = serde_json::from_slice(&bytes)?;
        if manifest.version != 1 || manifest.source_cluster_id != expected_source
            || manifest.through_log_index != expected_watermark
            || !manifest.sha256.eq_ignore_ascii_case(expected_sha256) {
            anyhow::bail!("archive manifest identity, watermark, version, or cumulative digest differs from Raft checkpoint");
        }
        if manifest.objects.is_empty() { anyhow::bail!("archive manifest contains no immutable objects"); }
        if manifest.objects.len() > MAX_OBJECT_COUNT { anyhow::bail!("archive manifest exceeds 10,000 object limit"); }
        let mut objects = manifest.objects.into_iter();
        let mut pending = tokio::task::JoinSet::new();
        loop {
            while pending.len() < OBJECT_VERIFY_CONCURRENCY {
                let Some(object) = objects.next() else { break; };
                pending.spawn(verify_archive_object(
                    client.clone(), manifest_url.clone(), object, bearer_token.map(str::to_owned),
                ));
            }
            let Some(result) = pending.join_next().await else { break; };
            let result = result.map_err(|error| anyhow::anyhow!("archive object verification task failed: {error}"))??;
            report.objects_checked = report.objects_checked.saturating_add(result.checked);
            report.bytes_checked = report.bytes_checked.saturating_add(result.bytes);
            report.missing_objects = report.missing_objects.saturating_add(result.missing);
            report.tampered_objects = report.tampered_objects.saturating_add(result.tampered);
            report.immutable_objects = report.immutable_objects.saturating_add(result.immutable);
        }
        if report.missing_objects > 0 || report.tampered_objects > 0 || report.immutable_objects != report.objects_checked {
            anyhow::bail!("archive verification found {} missing and {} altered, mutable, or unprotected objects", report.missing_objects, report.tampered_objects);
        }
        Ok::<(), anyhow::Error>(())
    }.await;
    report.duration_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
    report.verified_at_ms = chrono::Utc::now().timestamp_millis();
    match result {
        Ok(()) => report.status = "verified".into(),
        Err(error) => report.error = Some(error.to_string().chars().take(1024).collect()),
    }
    Ok(report)
}

pub async fn run_until_cancelled<S: KvStore + Clone + 'static>(
    tasks: Arc<TaskStore<S>>,
    raft: Arc<RaftNode>,
    local_cluster_id: String,
    coordinator: Arc<FederatedTrustRotationCoordinator>,
    interval: Duration,
    bearer_token: Option<String>,
    shutdown: CancellationToken,
) {
    if let Err(error) =
        crate::archive_attestation::validate_configuration_with_raft_store(tasks.kv_store()).await
    {
        warn!(%error, "independent archive attestation configuration is invalid; archive verification remains fail-closed");
    }
    let attestation_endpoint = std::env::var("DATASPOOL_AUDIT_ATTESTOR_URL").ok();
    let attestation_token = std::env::var("DATASPOOL_AUDIT_ATTESTOR_BEARER_TOKEN").ok();
    let interval = interval.max(Duration::from_secs(60));
    // Poll leadership independently from the verification interval so a newly
    // elected leader does not wait up to an hour for the next archive cycle.
    let mut ticker = tokio::time::interval(Duration::from_secs(5));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_run: Option<Instant> = None;
    loop {
        tokio::select! { _ = shutdown.cancelled() => break, _ = ticker.tick() => {} }
        if !raft.is_current_leader().await || raft.ensure_quorum().await.is_err() {
            continue;
        }
        if last_run.is_some_and(|last| last.elapsed() < interval) {
            continue;
        }
        let policies = match tasks.list_audit_retention_policies().await {
            Ok(value) => value,
            Err(error) => {
                last_run = Some(Instant::now());
                warn!(%error, "cannot enumerate audit archive verification policies");
                continue;
            }
        };
        for policy in policies
            .into_iter()
            .filter(|p| p.local_cluster_id == local_cluster_id)
        {
            // Verify this cluster's own WORM stream for this peer relationship.
            if let Ok(Some(checkpoint)) =
                tasks.get_audit_archive_checkpoint(&local_cluster_id).await
            {
                let previous = tasks
                    .get_audit_archive_verification(&local_cluster_id, &policy.peer_cluster_id)
                    .await
                    .ok()
                    .flatten();
                let verification = tokio::select! {
                    _ = shutdown.cancelled() => return,
                    result = verify_manifest(
                        &checkpoint.manifest_id,
                        &local_cluster_id,
                        checkpoint.through_log_index,
                        &checkpoint.sha256,
                        previous.as_ref().map_or(0, |r| r.through_log_index),
                        bearer_token.as_deref(),
                    ) => result,
                };
                if let Ok(mut report) = verification {
                    report.peer_cluster_id = policy.peer_cluster_id.clone();
                    let attestation_required =
                        crate::archive_attestation::required_with_raft_store(tasks.kv_store())
                            .await
                            .unwrap_or(true);
                    if attestation_required && report.status == "verified" {
                        let attested = match attestation_endpoint.as_deref() {
                            Some(endpoint) => {
                                crate::archive_attestation::request_attestation(
                                    &mut report,
                                    endpoint,
                                    attestation_token.as_deref(),
                                )
                                .await
                            }
                            None => Err(anyhow::anyhow!(
                                "DATASPOOL_AUDIT_ATTESTOR_URL is not configured"
                            )),
                        };
                        if let Err(error) = attested {
                            report.status = "failed".into();
                            report.error = Some(
                                format!("independent archive attestation unavailable: {error}")
                                    .chars()
                                    .take(1024)
                                    .collect(),
                            );
                        }
                    }
                    let request_id = format!("archive-verify:{}", uuid::Uuid::new_v4());
                    let committed = tokio::select! {
                        _ = shutdown.cancelled() => return,
                        result = raft.propose(Command::RecordAuditArchiveVerification {
                            report: Box::new(report.clone()),
                            request_id,
                            actor: "system:audit-archive-verifier".into(),
                        }) => result,
                    };
                    match committed {
                        Ok(response) if response.success => {
                            let committed_report = tasks
                                .get_audit_archive_verification(
                                    &report.source_cluster_id,
                                    &report.peer_cluster_id,
                                )
                                .await
                                .ok()
                                .flatten();
                            let committed_status = committed_report
                                .as_ref()
                                .map_or("unknown", |value| value.status.as_str());
                            info!(source = %report.source_cluster_id, peer = %report.peer_cluster_id, status = %committed_status, objects = report.objects_checked, bytes = report.bytes_checked, duration_ms = report.duration_ms, "local WORM archive verification result committed")
                        }
                        Ok(response) => {
                            warn!(message = %response.message, "local archive verification result was not committed")
                        }
                        Err(error) => {
                            warn!(%error, "failed to commit local archive verification result")
                        }
                    }
                }
            }
            // Verify the remote peer's stream as stored locally, then automatically
            // attest it over pinned mTLS. This advances each peer watermark only
            // after the receiver independently reads and validates the WORM objects.
            if let Ok(Some(checkpoint)) = tasks
                .get_audit_archive_checkpoint(&policy.peer_cluster_id)
                .await
            {
                let previous = tasks
                    .get_audit_archive_verification(&policy.peer_cluster_id, &local_cluster_id)
                    .await
                    .ok()
                    .flatten();
                let verification = tokio::select! {
                    _ = shutdown.cancelled() => return,
                    result = verify_manifest(
                        &checkpoint.manifest_id,
                        &policy.peer_cluster_id,
                        checkpoint.through_log_index,
                        &checkpoint.sha256,
                        previous.as_ref().map_or(0, |r| r.through_log_index),
                        bearer_token.as_deref(),
                    ) => result,
                };
                if let Ok(mut report) = verification {
                    report.peer_cluster_id = local_cluster_id.clone();
                    let attestation_required =
                        crate::archive_attestation::required_with_raft_store(tasks.kv_store())
                            .await
                            .unwrap_or(true);
                    if attestation_required && report.status == "verified" {
                        let attested = match attestation_endpoint.as_deref() {
                            Some(endpoint) => {
                                crate::archive_attestation::request_attestation(
                                    &mut report,
                                    endpoint,
                                    attestation_token.as_deref(),
                                )
                                .await
                            }
                            None => Err(anyhow::anyhow!(
                                "DATASPOOL_AUDIT_ATTESTOR_URL is not configured"
                            )),
                        };
                        if let Err(error) = attested {
                            report.status = "failed".into();
                            report.error = Some(
                                format!("independent archive attestation unavailable: {error}")
                                    .chars()
                                    .take(1024)
                                    .collect(),
                            );
                        }
                    }
                    let request_id = format!("archive-verify:{}", uuid::Uuid::new_v4());
                    let committed = tokio::select! {
                        _ = shutdown.cancelled() => return,
                        result = raft.propose(Command::RecordAuditArchiveVerification {
                            report: Box::new(report.clone()),
                            request_id,
                            actor: "system:audit-archive-verifier".into(),
                        }) => result,
                    };
                    let committed_report = if matches!(committed, Ok(ref response) if response.success)
                    {
                        tasks
                            .get_audit_archive_verification(
                                &report.source_cluster_id,
                                &report.peer_cluster_id,
                            )
                            .await
                            .ok()
                            .flatten()
                    } else {
                        None
                    };
                    if committed_report
                        .as_ref()
                        .is_some_and(|value| value.status == "verified")
                    {
                        let ack_request = format!("archive-auto-ack:{}", uuid::Uuid::new_v4());
                        let acknowledgement = tokio::select! {
                            _ = shutdown.cancelled() => return,
                            result = coordinator.acknowledge_peer_audit_archive(
                                &policy.peer_cluster_id,
                                checkpoint.through_log_index,
                                &checkpoint.sha256,
                                &checkpoint.manifest_id,
                                &ack_request,
                            ) => result,
                        };
                        match acknowledgement {
                            Ok(_) => {
                                info!(source = %policy.peer_cluster_id, peer = %local_cluster_id, watermark = checkpoint.through_log_index, "automatically acknowledged peer archive after WORM verification")
                            }
                            Err(error) => {
                                warn!(%error, source = %policy.peer_cluster_id, peer = %local_cluster_id, "automatic peer archive acknowledgement is waiting for a durable peer checkpoint or quorum")
                            }
                        }
                    } else if let Err(error) = committed {
                        warn!(%error, source = %policy.peer_cluster_id, "failed to commit remote archive verification result");
                    }
                }
            }
        }
        last_run = Some(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    async fn respond(listener: TcpListener, responses: Vec<(String, String)>) {
        for (status, body) in responses {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 8192];
            let _ = stream.read(&mut request).await.unwrap();
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nx-amz-object-lock-mode: COMPLIANCE\r\nx-amz-object-lock-retain-until-date: 2099-01-01T00:00:00Z\r\nConnection: close\r\nContent-Type: application/json\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn rejects_watermark_regression_before_network_access() {
        let report = verify_manifest(
            "https://archive.example/manifest.json",
            "cluster-a",
            9,
            &"a".repeat(64),
            10,
            None,
        )
        .await
        .unwrap();
        assert_eq!(report.status, "failed");
        assert!(report.watermark_regressed);
        assert!(report.error.unwrap().contains("watermark regressed"));
    }

    #[tokio::test]
    async fn verifies_manifest_identity_and_rejects_empty_object_sets() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let manifest = serde_json::json!({"version":1,"source_cluster_id":"cluster-a","through_log_index":42,"sha256":"{}","objects":[]}).to_string().replace("{}", &"b".repeat(64));
        tokio::spawn(respond(listener, vec![("200 OK".into(), manifest)]));
        let report = verify_manifest(
            &format!("http://{address}/manifest.json?versionId=manifest-v1"),
            "cluster-a",
            42,
            &"b".repeat(64),
            0,
            None,
        )
        .await
        .unwrap();
        assert_eq!(report.status, "failed");
        assert!(report.error.unwrap().contains("no immutable objects"));
    }

    #[tokio::test]
    async fn verifies_object_digest_size_and_active_object_lock() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let object = b"immutable audit segment";
        let digest = Sha256::digest(object);
        let object_sha = digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let archive_sha = "c".repeat(64);
        let manifest = serde_json::json!({
            "version": 1, "source_cluster_id": "cluster-a", "through_log_index": 42,
            "sha256": archive_sha, "objects": [{
                "url": format!("http://{address}/object/1?versionId=object-v1"), "sha256": object_sha,
                "size_bytes": object.len(), "immutable": true
            }]
        })
        .to_string();
        tokio::spawn(respond(
            listener,
            vec![
                ("200 OK".into(), manifest),
                (
                    "200 OK".into(),
                    String::from_utf8_lossy(object).into_owned(),
                ),
            ],
        ));
        let report = verify_manifest(
            &format!("http://{address}/manifest.json?versionId=manifest-v1"),
            "cluster-a",
            42,
            &archive_sha,
            0,
            None,
        )
        .await
        .unwrap();
        assert_eq!(report.status, "verified", "{:?}", report.error);
        assert_eq!(report.objects_checked, 1);
        assert_eq!(report.immutable_objects, 1);
        assert_eq!(report.bytes_checked, object.len() as u64);
    }

    #[tokio::test]
    async fn rejects_manifest_without_compliance_object_lock() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 8192];
            let _ = stream.read(&mut request).await.unwrap();
            let body = serde_json::json!({"version":1,"source_cluster_id":"cluster-a","through_log_index":45,"sha256":"{}","objects":[{"url":"http://127.0.0.1/object?versionId=object-v1","sha256":"{}","size_bytes":1,"immutable":true}]}).to_string().replace("{}", &"f".repeat(64));
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });
        let report = verify_manifest(
            &format!("http://{address}/manifest.json?versionId=manifest-v1"),
            "cluster-a",
            45,
            &"f".repeat(64),
            0,
            None,
        )
        .await
        .unwrap();
        assert_eq!(report.status, "failed");
        assert!(report.error.unwrap().contains("Object Lock COMPLIANCE"));
    }

    #[tokio::test]
    async fn detects_tampered_object_content() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let expected = b"original";
        let digest = Sha256::digest(expected);
        let object_sha = digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let archive_sha = "d".repeat(64);
        let manifest = serde_json::json!({
            "version": 1, "source_cluster_id": "cluster-a", "through_log_index": 43,
            "sha256": archive_sha, "objects": [{
                "url": format!("http://{address}/object/2?versionId=object-v2"), "sha256": object_sha,
                "size_bytes": expected.len(), "immutable": true
            }]
        })
        .to_string();
        tokio::spawn(respond(
            listener,
            vec![
                ("200 OK".into(), manifest),
                ("200 OK".into(), "tampered".into()),
            ],
        ));
        let report = verify_manifest(
            &format!("http://{address}/manifest.json?versionId=manifest-v1"),
            "cluster-a",
            43,
            &archive_sha,
            0,
            None,
        )
        .await
        .unwrap();
        assert_eq!(report.status, "failed");
        assert_eq!(report.tampered_objects, 1);
    }

    #[tokio::test]
    async fn detects_missing_archive_object() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let archive_sha = "e".repeat(64);
        let manifest = serde_json::json!({
            "version": 1, "source_cluster_id": "cluster-a", "through_log_index": 44,
            "sha256": archive_sha, "objects": [{
                "url": format!("http://{address}/object/missing?versionId=missing-v1"), "sha256": "a".repeat(64),
                "size_bytes": 17, "immutable": true
            }]
        })
        .to_string();
        tokio::spawn(respond(
            listener,
            vec![
                ("200 OK".into(), manifest),
                ("404 Not Found".into(), String::new()),
            ],
        ));
        let report = verify_manifest(
            &format!("http://{address}/manifest.json?versionId=manifest-v1"),
            "cluster-a",
            44,
            &archive_sha,
            0,
            None,
        )
        .await
        .unwrap();
        assert_eq!(report.status, "failed");
        assert_eq!(report.missing_objects, 1);
    }

    #[tokio::test]
    async fn rejects_unpinned_manifest_versions_before_network_access() {
        let report = verify_manifest(
            "https://archive.example/manifest.json",
            "cluster-a",
            1,
            &"a".repeat(64),
            0,
            None,
        )
        .await
        .unwrap();
        assert_eq!(report.status, "failed");
        assert!(report.error.unwrap().contains("versionId"));
    }

    #[tokio::test]
    async fn rejects_non_tls_remote_manifest_urls() {
        let report = verify_manifest(
            "http://archive.example/manifest.json",
            "cluster-a",
            1,
            &"a".repeat(64),
            0,
            None,
        )
        .await
        .unwrap();
        assert_eq!(report.status, "failed");
        assert!(report.error.unwrap().contains("HTTPS"));
    }
}
