// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2026 Dataspool Contributors

//! Detached signatures from an independently operated archive auditor.
//!
//! The auditor must use credentials from a separate cloud account/role and must
//! inspect the provider control plane (not merely echo object response headers).

use base64::Engine;
use ring::signature::{ED25519, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use sha2::Digest;

use crate::storage::{KvStore, cf};
use crate::task::AuditArchiveVerification;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExternalWormStorageProof {
    pub provider: String,
    pub cloud_account: String,
    pub region: String,
    pub bucket: String,
    pub objects_checked: u64,
    pub compliance_locked_objects: u64,
    pub versioned_objects: u64,
    pub earliest_retain_until_ms: i64,
    pub control_plane_verified: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IndependentArchiveAttestation {
    pub version: u32,
    pub key_id: String,
    pub signature: String,
    pub auditor_identity: String,
    pub storage_proofs: Vec<ExternalWormStorageProof>,
    pub attested_at_ms: i64,
}

#[derive(Serialize)]
struct SignedClaims<'a> {
    domain: &'static str,
    version: u32,
    source_cluster_id: &'a str,
    peer_cluster_id: &'a str,
    through_log_index: u64,
    manifest_id: &'a str,
    sha256: &'a str,
    verified_at_ms: i64,
    objects_checked: u64,
    bytes_checked: u64,
    immutable_objects: u64,
    missing_objects: u64,
    tampered_objects: u64,
    watermark_regressed: bool,
    auditor_identity: &'a str,
    storage_proofs: &'a [ExternalWormStorageProof],
    attested_at_ms: i64,
}

pub fn required() -> bool {
    std::env::var("DATASPOOL_AUDIT_ATTESTATION_REQUIRED")
        .map(|value| matches!(value.as_str(), "1" | "true" | "TRUE" | "yes"))
        .unwrap_or(false)
}

fn signed_claims<'a>(
    report: &'a AuditArchiveVerification,
    attestation: &'a IndependentArchiveAttestation,
) -> SignedClaims<'a> {
    SignedClaims {
        domain: "dataspool-independent-worm-attestation-v1",
        version: attestation.version,
        source_cluster_id: &report.source_cluster_id,
        peer_cluster_id: &report.peer_cluster_id,
        through_log_index: report.through_log_index,
        manifest_id: &report.manifest_id,
        sha256: &report.sha256,
        verified_at_ms: report.verified_at_ms,
        objects_checked: report.objects_checked,
        bytes_checked: report.bytes_checked,
        immutable_objects: report.immutable_objects,
        missing_objects: report.missing_objects,
        tampered_objects: report.tampered_objects,
        watermark_regressed: report.watermark_regressed,
        auditor_identity: &attestation.auditor_identity,
        storage_proofs: &attestation.storage_proofs,
        attested_at_ms: attestation.attested_at_ms,
    }
}

/// Raft-replicated lifecycle state for an auditor signing key.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuditorTrustKey {
    pub key_id: String,
    #[serde(default)]
    pub registered_by: String,
    #[serde(default)]
    pub approved_by: Option<String>,
    #[serde(default)]
    pub activation_not_before_ms: i64,
    pub public_key_base64: String,
    pub state: AuditorTrustKeyState,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub raft_log_index: u64,
    pub actor: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuditorTrustPolicy {
    pub activation_cooldown_ms: u64,
    pub require_distinct_approver: bool,
    #[serde(default)]
    pub attestation_required: Option<bool>,
    pub updated_at_ms: i64,
    pub raft_log_index: u64,
    pub updated_by: String,
}

impl Default for AuditorTrustPolicy {
    fn default() -> Self {
        Self {
            activation_cooldown_ms: 5 * 60 * 1000,
            require_distinct_approver: true,
            attestation_required: None,
            updated_at_ms: 0,
            raft_log_index: 0,
            updated_by: "system:default".into(),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AuditorTrustKeyState {
    Pending,
    Active,
    Revoked,
}

impl AuditorTrustKey {
    pub fn validate(key_id: &str, public_key_base64: &str, actor: &str) -> anyhow::Result<()> {
        if key_id.trim().is_empty()
            || key_id.len() > 128
            || !key_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
        {
            anyhow::bail!("auditor trust key ID is invalid");
        }
        if actor.trim().is_empty() || actor.len() > 256 {
            anyhow::bail!("auditor trust key actor is invalid");
        }
        if public_key_base64.len() > 64 {
            anyhow::bail!("auditor public key encoding exceeds the maximum length");
        }
        let key = base64::engine::general_purpose::STANDARD.decode(public_key_base64)?;
        if key.len() != 32 {
            anyhow::bail!("auditor trust key must be a raw Ed25519 public key");
        }
        Ok(())
    }
}

/// Verify an attestation against the Raft-replicated trust store in the metadata CF.
/// The caller must first establish a quorum-confirmed linearizable read when serving an API read.
pub async fn verify_with_raft_trust_store<S: KvStore>(
    report: &AuditArchiveVerification,
    store: &S,
) -> anyhow::Result<()> {
    let runtime_account = std::env::var("DATASPOOL_RUNTIME_CLOUD_ACCOUNT_ID")
        .map_err(|_| anyhow::anyhow!("DATASPOOL_RUNTIME_CLOUD_ACCOUNT_ID is required"))?;
    verify_with_raft_trust_store_and_runtime_account(report, store, &runtime_account).await
}

async fn verify_with_raft_trust_store_and_runtime_account<S: KvStore>(
    report: &AuditArchiveVerification,
    store: &S,
    runtime_account: &str,
) -> anyhow::Result<()> {
    let rows = store
        .prefix_scan_cf(cf::META, b"auditor_trust_key:")
        .await?;
    let mut trusted = std::collections::BTreeMap::new();
    let mut revoked = std::collections::BTreeSet::new();
    let attestation = report
        .independent_attestation
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("independent archive attestation is missing"))?;
    for (storage_key, bytes) in rows {
        let key: AuditorTrustKey = serde_json::from_slice(&bytes)?;
        if key.raft_log_index == 0
            || storage_key.as_ref() != format!("auditor_trust_key:{}", key.key_id).as_bytes()
        {
            anyhow::bail!(
                "Raft auditor trust record has an invalid identity or missing commit index"
            );
        }
        match key.state {
            AuditorTrustKeyState::Active if key.key_id == attestation.key_id => {
                AuditorTrustKey::validate(&key.key_id, &key.public_key_base64, &key.actor)?;
                if key.raft_log_index >= report.raft_log_index
                    || attestation.attested_at_ms < key.updated_at_ms
                {
                    anyhow::bail!(
                        "auditor key was not active when the archive attestation was issued"
                    );
                }
                trusted.insert(key.key_id, key.public_key_base64);
            }
            AuditorTrustKeyState::Revoked if key.key_id == attestation.key_id => {
                revoked.insert(key.key_id);
            }
            _ => {}
        }
    }
    verify_with_trust_store_and_revocations(report, &trusted, runtime_account, &revoked)
}

/// Resolve enforcement from the replicated policy. The environment variable is
/// consulted only before a cluster policy has ever been committed, to preserve
/// bootstrap compatibility during rolling upgrades.
pub async fn required_with_raft_store<S: KvStore>(store: &S) -> anyhow::Result<bool> {
    let policy = store
        .get_cf(cf::META, b"auditor_trust_policy:v1")
        .await?
        .map(|bytes| serde_json::from_slice::<AuditorTrustPolicy>(&bytes))
        .transpose()?;
    Ok(policy
        .and_then(|policy| policy.attestation_required)
        .unwrap_or_else(required))
}

pub async fn valid_or_not_required_with_raft_store<S: KvStore>(
    report: &AuditArchiveVerification,
    store: &S,
) -> bool {
    match required_with_raft_store(store).await {
        Ok(false) => true,
        Ok(true) => verify_with_raft_trust_store(report, store).await.is_ok(),
        Err(_) => false,
    }
}

/// Canonical JSON payload signed by the independent KMS-backed auditor.
pub fn signing_payload(
    report: &AuditArchiveVerification,
    attestation: &IndependentArchiveAttestation,
) -> anyhow::Result<Vec<u8>> {
    Ok(serde_json::to_vec(&signed_claims(report, attestation))?)
}

fn validate_attestation_envelope(report: &AuditArchiveVerification) -> anyhow::Result<()> {
    let attestation = report
        .independent_attestation
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("independent archive attestation is missing"))?;
    if attestation.version != 1
        || attestation.key_id.trim().is_empty()
        || attestation.key_id.len() > 128
        || attestation.auditor_identity.trim().is_empty()
        || attestation.auditor_identity.len() > 256
        || attestation.storage_proofs.len() < 2
        || attestation.storage_proofs.len() > 16
        || attestation.attested_at_ms < report.verified_at_ms
        || attestation.attested_at_ms > report.verified_at_ms.saturating_add(5 * 60 * 1000)
    {
        anyhow::bail!("independent archive attestation identity or timestamp is invalid");
    }
    Ok(())
}

pub fn verify(report: &AuditArchiveVerification) -> anyhow::Result<()> {
    validate_attestation_envelope(report)?;
    if std::env::var("DATASPOOL_RUNTIME_CLOUD_ACCOUNT_ID").is_err() {
        anyhow::bail!(
            "DATASPOOL_RUNTIME_CLOUD_ACCOUNT_ID is required when independent archive attestation is enabled"
        );
    }
    let trusted: std::collections::BTreeMap<String, String> =
        std::env::var("DATASPOOL_AUDIT_ATTESTATION_TRUSTED_KEYS")
            .map_err(|_| anyhow::anyhow!("DATASPOOL_AUDIT_ATTESTATION_TRUSTED_KEYS is required"))
            .and_then(|value| serde_json::from_str(&value).map_err(Into::into))?;
    let runtime_account = std::env::var("DATASPOOL_RUNTIME_CLOUD_ACCOUNT_ID")
        .map_err(|_| anyhow::anyhow!("DATASPOOL_RUNTIME_CLOUD_ACCOUNT_ID is required"))?;
    let revoked = revoked_key_ids(
        std::env::var("DATASPOOL_AUDIT_ATTESTATION_REVOKED_KEYS")
            .ok()
            .as_deref(),
    )?;
    verify_with_trust_store_and_revocations(report, &trusted, &runtime_account, &revoked)
}

fn revoked_key_ids(raw: Option<&str>) -> anyhow::Result<std::collections::BTreeSet<String>> {
    let mut revoked = std::collections::BTreeSet::new();
    let Some(raw) = raw else {
        return Ok(revoked);
    };
    if raw.len() > 16 * 1024 {
        anyhow::bail!("independent archive attestation revoked-key list exceeds 16 KiB");
    }
    for key_id in raw
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        if key_id.len() > 128
            || !key_id.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':')
            })
        {
            anyhow::bail!("independent archive attestation revoked-key ID is invalid");
        }
        if !revoked.insert(key_id.to_string()) {
            anyhow::bail!("independent archive attestation revoked-key list contains duplicates");
        }
    }
    Ok(revoked)
}

#[cfg(test)]
fn verify_with_trust_store(
    report: &AuditArchiveVerification,
    trusted: &std::collections::BTreeMap<String, String>,
    runtime_account: &str,
) -> anyhow::Result<()> {
    verify_with_trust_store_and_revocations(report, trusted, runtime_account, &Default::default())
}

fn verify_with_trust_store_and_revocations(
    report: &AuditArchiveVerification,
    trusted: &std::collections::BTreeMap<String, String>,
    runtime_account: &str,
    revoked: &std::collections::BTreeSet<String>,
) -> anyhow::Result<()> {
    validate_attestation_envelope(report)?;
    let attestation = report.independent_attestation.as_ref().unwrap();
    if runtime_account.trim().is_empty() {
        anyhow::bail!("Dataspool runtime cloud account identity is empty");
    }
    let minimum_retention_secs = std::env::var("DATASPOOL_AUDIT_ARCHIVE_MIN_RETENTION_SECS")
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|value| *value >= 0)
        .unwrap_or(30 * 24 * 60 * 60);
    // Use the signed verification timestamp, not wall-clock time, so every Raft
    // replica makes the same decision when replaying this committed report.
    let proof_time_ms = report.verified_at_ms;
    let mut accounts = std::collections::BTreeSet::new();
    let mut providers = std::collections::BTreeSet::new();
    for proof in &attestation.storage_proofs {
        if proof.provider.trim().is_empty()
            || proof.provider.len() > 64
            || proof.cloud_account.trim().is_empty()
            || proof.cloud_account.len() > 128
            || proof.region.trim().is_empty()
            || proof.region.len() > 64
            || proof.bucket.trim().is_empty()
            || proof.bucket.len() > 255
            || proof.objects_checked != report.objects_checked
            || proof.compliance_locked_objects != report.objects_checked
            || proof.versioned_objects != report.objects_checked
            || !proof.control_plane_verified
            || proof.earliest_retain_until_ms
                < proof_time_ms.saturating_add(minimum_retention_secs.saturating_mul(1000))
        {
            anyhow::bail!(
                "external WORM storage proof is incomplete, mutable, or below the required Compliance retention horizon"
            );
        }
        if proof.cloud_account == runtime_account {
            anyhow::bail!(
                "external WORM storage proof must use an account distinct from the Dataspool runtime account"
            );
        }
        accounts.insert(proof.cloud_account.as_str());
        providers.insert(proof.provider.as_str());
    }
    if accounts.len() < 2 && providers.len() < 2 {
        anyhow::bail!(
            "independent WORM proof must cover at least two cloud accounts or two cloud providers"
        );
    }
    if revoked.contains(&attestation.key_id) {
        anyhow::bail!("independent archive attestation signing key ID has been revoked");
    }
    let public_key = trusted
        .get(&attestation.key_id)
        .ok_or_else(|| anyhow::anyhow!("independent archive attestation key ID is not trusted"))?;
    let public_key = base64::engine::general_purpose::STANDARD.decode(public_key)?;
    let signature = base64::engine::general_purpose::STANDARD.decode(&attestation.signature)?;
    let payload = signing_payload(report, attestation)?;
    UnparsedPublicKey::new(&ED25519, public_key)
        .verify(&payload, &signature)
        .map_err(|_| anyhow::anyhow!("independent archive attestation signature is invalid"))
}

/// Ask a separately operated auditor to inspect provider-side retention state and
/// sign the exact verification claims. The auditor endpoint must use HTTPS.
pub fn valid_or_not_required(report: &AuditArchiveVerification) -> bool {
    !required() || verify(report).is_ok()
}

pub async fn validate_configuration_with_raft_store<S: KvStore>(store: &S) -> anyhow::Result<()> {
    if !required_with_raft_store(store).await? {
        return Ok(());
    }
    validate_required_configuration()
}

fn validate_required_configuration() -> anyhow::Result<()> {
    let endpoint = std::env::var("DATASPOOL_AUDIT_ATTESTOR_URL")
        .map_err(|_| anyhow::anyhow!("DATASPOOL_AUDIT_ATTESTOR_URL is required"))?;
    let url = url::Url::parse(&endpoint)?;
    if url.scheme() != "https" || !url.username().is_empty() || url.password().is_some() {
        anyhow::bail!("DATASPOOL_AUDIT_ATTESTOR_URL must be credential-free HTTPS");
    }
    if std::env::var("DATASPOOL_RUNTIME_CLOUD_ACCOUNT_ID")
        .map_or(true, |value| value.trim().is_empty())
    {
        anyhow::bail!(
            "DATASPOOL_RUNTIME_CLOUD_ACCOUNT_ID is required when independent archive attestation is enabled"
        );
    }
    Ok(())
}

pub fn validate_configuration() -> anyhow::Result<()> {
    if !required() {
        return Ok(());
    }
    // Trust keys and revocations are read exclusively from the Raft metadata CF.
    // The legacy env maps are intentionally not required or validated here.
    validate_required_configuration()
}

pub async fn request_attestation(
    report: &mut AuditArchiveVerification,
    endpoint: &str,
    bearer_token: Option<&str>,
) -> anyhow::Result<()> {
    let url = url::Url::parse(endpoint)?;
    if url.scheme() != "https" || !url.username().is_empty() || url.password().is_some() {
        anyhow::bail!("independent archive attestor endpoint must be credential-free HTTPS");
    }
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut request = client.post(url).json(report);
    if let Some(token) = bearer_token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await?.error_for_status()?;
    if response
        .content_length()
        .is_some_and(|length| length > 64 * 1024)
    {
        anyhow::bail!("independent archive attestation response exceeds 64 KiB");
    }
    let response = response.bytes().await?;
    if response.len() > 64 * 1024 {
        anyhow::bail!("independent archive attestation response exceeds 64 KiB");
    }
    let attestation: IndependentArchiveAttestation = serde_json::from_slice(&response)?;
    report.independent_attestation = Some(attestation);
    validate_attestation_envelope(report)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberRejoinAttestation {
    pub version: u32,
    pub key_id: String,
    pub node_id: u64,
    pub cluster_id: String,
    pub member_identity: String,
    pub certificate_sha256: String,
    pub issued_at_ms: i64,
    pub expires_at_ms: i64,
    pub signature: String,
}

#[derive(Serialize)]
struct MemberClaims<'a> {
    domain: &'static str,
    version: u32,
    node_id: u64,
    cluster_id: &'a str,
    member_identity: &'a str,
    certificate_sha256: &'a str,
    issued_at_ms: i64,
    expires_at_ms: i64,
}

/// Validate the independently signed identity assertion required before a
/// recovered, empty Raft member is allowed to receive replicated state.
pub fn verify_member_rejoin_attestation(node_id: u64) -> anyhow::Result<()> {
    let required = std::env::var("DATASPOOL_DR_MEMBER_REAUTH_REQUIRED")
        .map(|value| matches!(value.as_str(), "1" | "true" | "TRUE" | "yes"))
        .unwrap_or(false);
    if !required {
        return Ok(());
    }
    let path = std::env::var("DATASPOOL_DR_MEMBER_ATTESTATION_FILE")
        .map_err(|_| anyhow::anyhow!("DATASPOOL_DR_MEMBER_ATTESTATION_FILE is required"))?;
    let bytes = std::fs::read(path)?;
    if bytes.len() > 64 * 1024 {
        anyhow::bail!("member rejoin attestation exceeds 64 KiB");
    }
    let proof: MemberRejoinAttestation = serde_json::from_slice(&bytes)?;
    let certificate_path = std::env::var("DATASPOOL_DR_MEMBER_CERTIFICATE_FILE")
        .map_err(|_| anyhow::anyhow!("DATASPOOL_DR_MEMBER_CERTIFICATE_FILE is required"))?;
    let certificate = std::fs::read(certificate_path)?;
    let parsed_certificates =
        rustls_pemfile::certs(&mut std::io::BufReader::new(certificate.as_slice()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
    if parsed_certificates.is_empty() {
        anyhow::bail!("member rejoin certificate file contains no PEM certificates");
    }
    let cluster_id = std::env::var("DATASPOOL_RAFT_CLUSTER_ID")
        .map_err(|_| anyhow::anyhow!("DATASPOOL_RAFT_CLUSTER_ID is required"))?;
    let now = chrono::Utc::now().timestamp_millis();
    let trusted: std::collections::BTreeMap<String, String> = serde_json::from_str(
        &std::env::var("DATASPOOL_MEMBER_ATTESTATION_TRUSTED_KEYS").map_err(|_| {
            anyhow::anyhow!("DATASPOOL_MEMBER_ATTESTATION_TRUSTED_KEYS is required")
        })?,
    )?;
    verify_member_proof(&proof, node_id, &cluster_id, &certificate, &trusted, now)
}

fn verify_member_proof(
    proof: &MemberRejoinAttestation,
    node_id: u64,
    cluster_id: &str,
    certificate: &[u8],
    trusted: &std::collections::BTreeMap<String, String>,
    now: i64,
) -> anyhow::Result<()> {
    if proof.version != 1
        || proof.key_id.trim().is_empty()
        || proof.node_id != node_id
        || proof.cluster_id != cluster_id
        || proof.member_identity.trim().is_empty()
        || proof.member_identity.len() > 256
        || proof.certificate_sha256.len() != 64
        || !proof
            .certificate_sha256
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
        || proof.issued_at_ms > now.saturating_add(5 * 60 * 1000)
        || proof.expires_at_ms <= now
        || proof.expires_at_ms <= proof.issued_at_ms
        || proof.expires_at_ms.saturating_sub(proof.issued_at_ms) > 15 * 60 * 1000
    {
        anyhow::bail!(
            "member rejoin identity assertion is expired, mismatched, or outside the 15-minute validity window"
        );
    }
    let certificate_digest = sha2::Sha256::digest(certificate);
    let certificate_digest = certificate_digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    if !certificate_digest.eq_ignore_ascii_case(&proof.certificate_sha256) {
        anyhow::bail!(
            "member rejoin attestation does not match the local TLS certificate fingerprint"
        );
    }
    let key = trusted
        .get(&proof.key_id)
        .ok_or_else(|| anyhow::anyhow!("member rejoin attestation signing key is not trusted"))?;
    let key = base64::engine::general_purpose::STANDARD.decode(key)?;
    let signature = base64::engine::general_purpose::STANDARD.decode(&proof.signature)?;
    let claims = MemberClaims {
        domain: "dataspool-member-rejoin-v1",
        version: proof.version,
        node_id: proof.node_id,
        cluster_id: &proof.cluster_id,
        member_identity: &proof.member_identity,
        certificate_sha256: &proof.certificate_sha256,
        issued_at_ms: proof.issued_at_ms,
        expires_at_ms: proof.expires_at_ms,
    };
    UnparsedPublicKey::new(&ED25519, key)
        .verify(&serde_json::to_vec(&claims)?, &signature)
        .map_err(|_| anyhow::anyhow!("member rejoin identity signature is invalid"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::signature::{Ed25519KeyPair, KeyPair};

    fn signed_report() -> (
        AuditArchiveVerification,
        std::collections::BTreeMap<String, String>,
    ) {
        let seed = [0x42u8; 32];
        let key = Ed25519KeyPair::from_seed_unchecked(&seed).unwrap();
        let mut report = AuditArchiveVerification {
            source_cluster_id: "source".into(),
            peer_cluster_id: "peer".into(),
            through_log_index: 42,
            manifest_id: "https://archive.example/manifest.json?versionId=v42".into(),
            sha256: "a".repeat(64),
            verified_at_ms: chrono::Utc::now().timestamp_millis(),
            duration_ms: 10,
            status: "verified".into(),
            objects_checked: 2,
            bytes_checked: 2048,
            missing_objects: 0,
            tampered_objects: 0,
            immutable_objects: 2,
            watermark_regressed: false,
            error: None,
            request_id: "test".into(),
            raft_log_index: 9,
            independent_attestation: None,
        };
        let mut attestation = IndependentArchiveAttestation {
            version: 1,
            key_id: "auditor-2026".into(),
            signature: String::new(),
            auditor_identity: "arn:example:role/archive-auditor".into(),
            storage_proofs: vec![
                ExternalWormStorageProof {
                    provider: "aws".into(),
                    cloud_account: "archive-account-999".into(),
                    region: "us-east-1".into(),
                    bucket: "audit-primary".into(),
                    objects_checked: 2,
                    compliance_locked_objects: 2,
                    versioned_objects: 2,
                    earliest_retain_until_ms: chrono::Utc::now().timestamp_millis()
                        + 40 * 24 * 60 * 60 * 1000,
                    control_plane_verified: true,
                },
                ExternalWormStorageProof {
                    provider: "gcp".into(),
                    cloud_account: "archive-account-888".into(),
                    region: "us-central1".into(),
                    bucket: "audit-secondary".into(),
                    objects_checked: 2,
                    compliance_locked_objects: 2,
                    versioned_objects: 2,
                    earliest_retain_until_ms: chrono::Utc::now().timestamp_millis()
                        + 40 * 24 * 60 * 60 * 1000,
                    control_plane_verified: true,
                },
            ],
            attested_at_ms: report.verified_at_ms + 1000,
        };
        let payload = serde_json::to_vec(&signed_claims(&report, &attestation)).unwrap();
        attestation.signature =
            base64::engine::general_purpose::STANDARD.encode(key.sign(&payload).as_ref());
        report.independent_attestation = Some(attestation);
        let trusted = [(
            "auditor-2026".to_string(),
            base64::engine::general_purpose::STANDARD.encode(key.public_key().as_ref()),
        )]
        .into_iter()
        .collect();
        (report, trusted)
    }

    #[tokio::test]
    async fn raft_verifier_ignores_unrelated_active_keys_newer_than_report() {
        let (report, trusted) = signed_report();
        let directory = tempfile::tempdir().unwrap();
        let store = crate::storage::RocksDbStore::open(directory.path()).unwrap();
        let matching_public_key = trusted.get("auditor-2026").unwrap();
        let matching = AuditorTrustKey {
            key_id: "auditor-2026".into(),
            registered_by: "registrar".into(),
            approved_by: Some("approver".into()),
            activation_not_before_ms: report.verified_at_ms,
            public_key_base64: matching_public_key.clone(),
            state: AuditorTrustKeyState::Active,
            created_at_ms: report.verified_at_ms.saturating_sub(10_000),
            updated_at_ms: report.verified_at_ms,
            raft_log_index: 2,
            actor: "approver".into(),
        };
        let unrelated = AuditorTrustKey {
            key_id: "newer-unrelated-key".into(),
            registered_by: "registrar".into(),
            approved_by: Some("approver".into()),
            activation_not_before_ms: report.verified_at_ms + 10_000,
            public_key_base64: base64::engine::general_purpose::STANDARD.encode([0x55u8; 32]),
            state: AuditorTrustKeyState::Active,
            created_at_ms: report.verified_at_ms + 10_000,
            updated_at_ms: report.verified_at_ms + 10_000,
            raft_log_index: 10,
            actor: "approver".into(),
        };
        for record in [matching, unrelated] {
            store
                .put_cf(
                    cf::META,
                    format!("auditor_trust_key:{}", record.key_id).as_bytes(),
                    &serde_json::to_vec(&record).unwrap(),
                )
                .await
                .unwrap();
        }
        assert!(
            verify_with_raft_trust_store_and_runtime_account(
                &report,
                &store,
                "dataspool-account-001",
            )
            .await
            .is_ok(),
            "a newer unrelated active key must not invalidate the report's signing key"
        );
    }

    #[test]
    fn independent_attestation_verifies_exact_claims_and_separate_account() {
        let (report, trusted) = signed_report();
        assert!(verify_with_trust_store(&report, &trusted, "dataspool-account-001").is_ok());
        assert!(verify_with_trust_store(&report, &trusted, "archive-account-999").is_err());
        let mut changed = report;
        changed.through_log_index += 1;
        assert!(verify_with_trust_store(&changed, &trusted, "dataspool-account-001").is_err());
    }

    #[test]
    fn revoked_auditor_key_and_tampered_signature_fail_closed() {
        let (report, trusted) = signed_report();
        let mut revoked = trusted.clone();
        revoked.remove("auditor-2026");
        assert!(verify_with_trust_store(&report, &revoked, "dataspool-account-001").is_err());
        let mut tampered = report;
        tampered.independent_attestation.as_mut().unwrap().signature =
            base64::engine::general_purpose::STANDARD.encode([0u8; 64]);
        assert!(verify_with_trust_store(&tampered, &trusted, "dataspool-account-001").is_err());
    }

    #[test]
    fn revoked_attestation_key_is_rejected_even_if_public_key_remains_trusted() {
        let (report, trusted) = signed_report();
        let revoked = super::revoked_key_ids(Some("old-key, auditor-2026")).unwrap();
        assert!(
            super::verify_with_trust_store_and_revocations(
                &report,
                &trusted,
                "dataspool-account-001",
                &revoked,
            )
            .is_err()
        );
        assert!(
            super::verify_with_trust_store_and_revocations(
                &report,
                &trusted,
                "dataspool-account-001",
                &Default::default(),
            )
            .is_ok()
        );
    }

    #[test]
    fn revoked_key_configuration_rejects_duplicates_and_invalid_ids() {
        assert!(super::revoked_key_ids(Some("key-a,key-b")).is_ok());
        assert!(super::revoked_key_ids(Some("key-a,key-a")).is_err());
        assert!(super::revoked_key_ids(Some("key-a,invalid key")).is_err());
        assert!(super::revoked_key_ids(Some(&"x".repeat(16 * 1024 + 1))).is_err());
    }

    #[test]
    fn member_rejoin_attestation_binds_node_cluster_and_tls_certificate() {
        let seed = [0x24u8; 32];
        let key = Ed25519KeyPair::from_seed_unchecked(&seed).unwrap();
        let certificate = b"test member certificate bytes";
        let digest = sha2::Sha256::digest(certificate);
        let certificate_sha256 = digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let now = chrono::Utc::now().timestamp_millis();
        let mut proof = MemberRejoinAttestation {
            version: 1,
            key_id: "recovery-identity".into(),
            node_id: 7,
            cluster_id: "federation-a".into(),
            member_identity: "spiffe://dataspool/federation-a/node-7".into(),
            certificate_sha256,
            issued_at_ms: now - 1000,
            expires_at_ms: now + 5 * 60 * 1000,
            signature: String::new(),
        };
        let claims = MemberClaims {
            domain: "dataspool-member-rejoin-v1",
            version: proof.version,
            node_id: proof.node_id,
            cluster_id: &proof.cluster_id,
            member_identity: &proof.member_identity,
            certificate_sha256: &proof.certificate_sha256,
            issued_at_ms: proof.issued_at_ms,
            expires_at_ms: proof.expires_at_ms,
        };
        proof.signature = base64::engine::general_purpose::STANDARD
            .encode(key.sign(&serde_json::to_vec(&claims).unwrap()).as_ref());
        let trusted = [(
            "recovery-identity".to_string(),
            base64::engine::general_purpose::STANDARD.encode(key.public_key().as_ref()),
        )]
        .into_iter()
        .collect();
        assert!(verify_member_proof(&proof, 7, "federation-a", certificate, &trusted, now).is_ok());
        assert!(
            verify_member_proof(&proof, 8, "federation-a", certificate, &trusted, now).is_err()
        );
        assert!(
            verify_member_proof(&proof, 7, "federation-b", certificate, &trusted, now).is_err()
        );
        assert!(
            verify_member_proof(
                &proof,
                7,
                "federation-a",
                b"different certificate",
                &trusted,
                now
            )
            .is_err()
        );
        assert!(
            verify_member_proof(
                &proof,
                7,
                "federation-a",
                certificate,
                &trusted,
                proof.expires_at_ms
            )
            .is_err()
        );
    }
}
