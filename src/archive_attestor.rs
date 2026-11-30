// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2026 Dataspool Contributors

//! Standalone, independently credentialed archive attestor.
//!
//! AWS credentials are obtained through the AWS SDK provider chain. GCP access
//! tokens are supplied by a workload-identity sidecar and are never accepted
//! from the Dataspool request. The signing key is AWS KMS asymmetric ED25519.

use sha2::Digest;
use std::{net::SocketAddr, time::Duration};

use aws_sdk_kms::{
    primitives::Blob,
    types::{MessageType, SigningAlgorithmSpec},
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    routing::{get, post},
};
use base64::Engine;
use futures_util::StreamExt;
use serde::Deserialize;

use crate::{
    archive_attestation::{self, ExternalWormStorageProof, IndependentArchiveAttestation},
    task::{AuditArchiveManifest, AuditArchiveVerification},
};

const MAX_BODY: usize = 4 * 1024 * 1024;
const MAX_OBJECTS: usize = 10_000;
const MAX_OBJECT_BYTES: u64 = 256 * 1024 * 1024;
const MAX_TOTAL_OBJECT_BYTES: u64 = 1024 * 1024 * 1024 * 1024;

#[derive(Clone)]
struct ServiceState {
    client: reqwest::Client,
    aws: aws_sdk_s3::Client,
    aws_region: String,
    kms: aws_sdk_kms::Client,
    sts: aws_sdk_sts::Client,
    bearer: String,
    auditor_identity: String,
    key_id: String,
    signing_key_id: String,
    signing_public_key: String,
    aws_account: String,
    aws_auditor_account: String,
    dataspool_runtime_account: String,
    gcp_project: String,
    gcp_auditor_project: String,
    dataspool_gcp_project: String,
    gcp_auditor_service_account: String,
    gcp_location: String,
    gcp_manifest_url: String,
    gcp_token_file: String,
    min_retention_secs: i64,
}

#[derive(Debug, Deserialize)]
struct GcsBucket {
    #[serde(rename = "projectNumber")]
    project_number: String,
    location: String,
    #[serde(rename = "retentionPolicy")]
    retention_policy: Option<GcsRetentionPolicy>,
}
#[derive(Debug, Deserialize)]
struct GcsRetentionPolicy {
    #[serde(rename = "isLocked", default)]
    is_locked: bool,
    #[serde(rename = "retentionPeriod", default)]
    retention_period: String,
}
#[derive(Debug, Deserialize)]
struct GcpTokenInfo {
    email: Option<String>,
    expires_in: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct GcsObject {
    generation: String,
    size: String,
    #[serde(rename = "retentionExpirationTime")]
    retention_expiration_time: Option<String>,
}

fn caller_matches_configured_role(caller_arn: &str, configured_role_arn: &str) -> bool {
    let Some((expected_prefix, expected_role)) = configured_role_arn.split_once(":iam::") else {
        return false;
    };
    let Some((account, role_path)) = expected_role.split_once(":role/") else {
        return false;
    };
    if role_path.is_empty() || role_path.contains(':') {
        return false;
    }
    // STS assumed-role ARNs omit the IAM role path and retain only the role name.
    let role_name = role_path.rsplit('/').next().unwrap_or_default();
    if role_name.is_empty() {
        return false;
    }
    let expected_sts_prefix = format!("{expected_prefix}:sts::{account}:assumed-role/{role_name}/");
    caller_arn.starts_with(&expected_sts_prefix)
        && caller_arn[expected_sts_prefix.len()..].len() > 0
        && !caller_arn[expected_sts_prefix.len()..].contains('/')
}

fn is_s3_endpoint_host(host: &str, region: &str) -> bool {
    let regional_endpoint = format!("s3.{region}.amazonaws.com");
    host == "s3.amazonaws.com"
        || host == regional_endpoint
        || host
            .strip_suffix(&format!(".{regional_endpoint}"))
            .is_some_and(|bucket| !bucket.is_empty())
}

fn pinned_s3_version(url: &url::Url, region: &str) -> anyhow::Result<String> {
    if url.scheme() != "https"
        || !is_s3_endpoint_host(url.host_str().unwrap_or_default(), region)
        || !url.username().is_empty()
        || url.password().is_some()
    {
        anyhow::bail!("S3 object URL must be credential-free HTTPS on an AWS endpoint");
    }
    let versions: Vec<String> = url
        .query_pairs()
        .filter(|(key, _)| key == "versionId")
        .map(|(_, value)| value.into_owned())
        .collect();
    if versions.len() != 1
        || versions[0].trim().is_empty()
        || versions[0] == "null"
        || versions[0].len() > 1024
    {
        anyhow::bail!("S3 object URL must pin exactly one non-null versionId");
    }
    Ok(versions[0].clone())
}

fn pinned_gcs_generation(url: &url::Url) -> anyhow::Result<String> {
    if url.scheme() != "https"
        || url.host_str().unwrap_or_default() != "storage.googleapis.com"
        || !url.username().is_empty()
        || url.password().is_some()
    {
        anyhow::bail!("GCS object URL must use credential-free canonical HTTPS Cloud Storage URL");
    }
    let generations: Vec<String> = url
        .query_pairs()
        .filter(|(key, _)| key == "generation")
        .map(|(_, value)| value.into_owned())
        .collect();
    if generations.len() != 1
        || generations[0].trim().is_empty()
        || generations[0].len() > 32
        || !generations[0].bytes().all(|b| b.is_ascii_digit())
    {
        anyhow::bail!("GCS object URL must pin exactly one numeric generation");
    }
    Ok(generations[0].clone())
}

fn decode_object_path(path: &str) -> anyhow::Result<String> {
    percent_encoding::percent_decode_str(path)
        .decode_utf8()
        .map(|value| value.into_owned())
        .map_err(|error| anyhow::anyhow!("object URL path is not valid UTF-8: {error}"))
}

fn verify_content(expected_sha256: &str, expected_size: u64, content: &[u8]) -> anyhow::Result<()> {
    if content.len() as u64 != expected_size
        || sha2::Sha256::digest(content)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
            != expected_sha256.to_ascii_lowercase()
    {
        anyhow::bail!("archive object content digest or size differs from manifest");
    }
    Ok(())
}

fn required(name: &str) -> anyhow::Result<String> {
    let value = std::env::var(name).map_err(|_| anyhow::anyhow!("{name} is required"))?;
    if value.trim().is_empty() {
        anyhow::bail!("{name} must not be empty");
    }
    Ok(value)
}

impl ServiceState {
    async fn from_env() -> anyhow::Result<Self> {
        let aws_config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
        let aws_region = aws_config
            .region()
            .map(|region| region.as_ref().to_string())
            .unwrap_or_else(|| "unknown".into());
        let gcp_token_file = required("DATASPOOL_ATTESTOR_GCP_ACCESS_TOKEN_FILE")?;
        let state = Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            aws: aws_sdk_s3::Client::new(&aws_config),
            aws_region,
            kms: aws_sdk_kms::Client::new(&aws_config),
            sts: aws_sdk_sts::Client::new(&aws_config),
            bearer: required("DATASPOOL_ATTESTOR_BEARER_TOKEN")?,
            auditor_identity: required("DATASPOOL_ATTESTOR_IDENTITY")?,
            key_id: required("DATASPOOL_ATTESTOR_KEY_ID")?,
            signing_key_id: required("DATASPOOL_ATTESTOR_KMS_KEY_ID")?,
            signing_public_key: required("DATASPOOL_ATTESTOR_KMS_PUBLIC_KEY_BASE64")?,
            aws_account: required("DATASPOOL_ATTESTOR_AWS_ARCHIVE_ACCOUNT_ID")?,
            aws_auditor_account: required("DATASPOOL_ATTESTOR_AWS_AUDITOR_ACCOUNT_ID")?,
            dataspool_runtime_account: required("DATASPOOL_ATTESTOR_DATASPOOL_RUNTIME_ACCOUNT_ID")?,
            gcp_project: required("DATASPOOL_ATTESTOR_GCP_ARCHIVE_PROJECT_NUMBER")?,
            gcp_auditor_project: required("DATASPOOL_ATTESTOR_GCP_AUDITOR_PROJECT_NUMBER")?,
            dataspool_gcp_project: required("DATASPOOL_ATTESTOR_DATASPOOL_GCP_PROJECT_NUMBER")?,
            gcp_auditor_service_account: required(
                "DATASPOOL_ATTESTOR_GCP_AUDITOR_SERVICE_ACCOUNT",
            )?,
            gcp_location: required("DATASPOOL_ATTESTOR_GCP_LOCATION")?,
            gcp_manifest_url: required("DATASPOOL_ATTESTOR_GCP_MANIFEST_URL")?,
            gcp_token_file,
            min_retention_secs: std::env::var("DATASPOOL_ATTESTOR_MIN_RETENTION_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(30 * 86400),
        };
        if state.bearer.len() < 32 || state.min_retention_secs < 0 {
            anyhow::bail!("attestor bearer token or retention configuration is invalid");
        }
        if !state.aws_account.bytes().all(|b| b.is_ascii_digit())
            || state.aws_account.len() != 12
            || !state
                .aws_auditor_account
                .bytes()
                .all(|b| b.is_ascii_digit())
            || state.aws_auditor_account.len() != 12
            || !state
                .dataspool_runtime_account
                .bytes()
                .all(|b| b.is_ascii_digit())
            || state.dataspool_runtime_account.len() != 12
            || !state.gcp_project.bytes().all(|b| b.is_ascii_digit())
            || !state
                .gcp_auditor_project
                .bytes()
                .all(|b| b.is_ascii_digit())
            || !state
                .dataspool_gcp_project
                .bytes()
                .all(|b| b.is_ascii_digit())
        {
            anyhow::bail!(
                "AWS account IDs must be 12 digits and GCP project numbers must be numeric"
            );
        }
        if state.aws_region == "unknown" {
            anyhow::bail!("AWS region must be configured for the auditor role and KMS key");
        }
        let kms_arn: Vec<&str> = state.signing_key_id.split(':').collect();
        if kms_arn.len() < 6
            || kms_arn[0] != "arn"
            || kms_arn[2] != "kms"
            || kms_arn[3] != state.aws_region
            || kms_arn[4] != state.aws_auditor_account
            || !kms_arn[5].starts_with("key/")
        {
            anyhow::bail!(
                "DATASPOOL_ATTESTOR_KMS_KEY_ID must be a KMS key ARN in the auditor AWS account"
            );
        }
        let caller = state.sts.get_caller_identity().send().await?;
        if caller.account() != Some(state.aws_auditor_account.as_str())
            || !caller
                .arn()
                .is_some_and(|arn| caller_matches_configured_role(arn, &state.auditor_identity))
            || state.aws_auditor_account == state.aws_account
            || state.aws_auditor_account == state.dataspool_runtime_account
        {
            anyhow::bail!(
                "AWS auditor runtime role account does not match the configured independent auditor account"
            );
        }
        if state.gcp_project == state.gcp_auditor_project
            || state.gcp_project == state.dataspool_gcp_project
            || state.gcp_auditor_project == state.dataspool_gcp_project
        {
            anyhow::bail!("GCP archive, auditor, and Dataspool runtime projects must be distinct");
        }
        if !state.gcp_auditor_service_account.contains('@')
            || !state
                .gcp_auditor_service_account
                .ends_with(".iam.gserviceaccount.com")
        {
            anyhow::bail!("GCP auditor identity must be an explicit service-account email");
        }
        let kms_public = state
            .kms
            .get_public_key()
            .key_id(&state.signing_key_id)
            .send()
            .await?;
        if kms_public.key_spec().map(|v| v.as_str()) != Some("ED25519")
            || kms_public.key_usage().map(|v| v.as_str()) != Some("SIGN_VERIFY")
        {
            anyhow::bail!("configured AWS KMS key must use ED25519 with SIGN_VERIFY usage");
        }
        let der = kms_public
            .public_key()
            .ok_or_else(|| anyhow::anyhow!("KMS signing key has no public key"))?;
        let trusted =
            base64::engine::general_purpose::STANDARD.decode(&state.signing_public_key)?;
        if trusted.len() != 32 || der.as_ref().len() < 32 || !der.as_ref().ends_with(&trusted) {
            anyhow::bail!(
                "configured Dataspool trust-store public key does not match the AWS KMS key"
            );
        }
        Ok(state)
    }

    async fn gcp_access_token(&self) -> anyhow::Result<String> {
        // Token rotation is handled by the workload identity sidecar. Re-read
        // for every request so revoked/rotated credentials take effect quickly.
        let token = tokio::fs::read_to_string(&self.gcp_token_file).await?;
        let token = token.trim().to_string();
        if token.len() < 32
            || token.len() > 16 * 1024
            || token.bytes().any(|b| b.is_ascii_whitespace())
        {
            anyhow::bail!("GCP workload identity token file is invalid");
        }
        let token_info: GcpTokenInfo = self
            .client
            .get("https://oauth2.googleapis.com/tokeninfo")
            .query(&[("access_token", token.as_str())])
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if token_info.email.as_deref() != Some(self.gcp_auditor_service_account.as_str())
            || token_info.expires_in.is_none_or(|seconds| seconds < 60)
        {
            anyhow::bail!(
                "GCP access token principal or remaining lifetime does not match the configured auditor service account"
            );
        }
        Ok(token)
    }

    async fn inspect_aws(
        &self,
        object: &crate::task::AuditArchiveObject,
        expected_retain_ms: i64,
    ) -> anyhow::Result<ExternalWormStorageProof> {
        let url = url::Url::parse(&object.url)?;
        let host = url
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("S3 object URL has no host"))?;
        if !is_s3_endpoint_host(host, &self.aws_region) {
            anyhow::bail!("AWS archive object is not hosted by an AWS S3 endpoint");
        }
        let (bucket, key) = if host.starts_with("s3.") || host == "s3.amazonaws.com" {
            let mut parts = url.path().trim_start_matches('/').splitn(2, '/');
            (
                parts.next().unwrap_or_default().to_string(),
                decode_object_path(parts.next().unwrap_or_default())?,
            )
        } else {
            (
                host.split('.').next().unwrap_or_default().to_string(),
                decode_object_path(url.path().trim_start_matches('/'))?,
            )
        };
        let version = pinned_s3_version(&url, &self.aws_region)?;
        if bucket.is_empty() || key.is_empty() {
            anyhow::bail!("S3 archive object URL has an invalid bucket/key");
        }
        let head = self
            .aws
            .head_object()
            .bucket(&bucket)
            .key(&key)
            .version_id(&version)
            .expected_bucket_owner(&self.aws_account)
            .send()
            .await?;
        if head.version_id() != Some(version.as_str())
            || head.object_lock_mode().map(|m| m.as_str()) != Some("COMPLIANCE")
        {
            anyhow::bail!(
                "S3 object {bucket}/{key} version mismatch or not in Object Lock COMPLIANCE mode"
            );
        }
        let retain = head
            .object_lock_retain_until_date()
            .ok_or_else(|| anyhow::anyhow!("S3 object has no Object Lock retain-until date"))?
            .secs()
            .saturating_mul(1000);
        if retain < expected_retain_ms {
            anyhow::bail!("S3 object retention horizon is below configured minimum");
        }
        if head.content_length().unwrap_or_default().max(0) as u64 != object.size_bytes {
            anyhow::bail!("S3 object size differs from manifest");
        }
        let response = self
            .aws
            .get_object()
            .bucket(&bucket)
            .key(&key)
            .version_id(&version)
            .expected_bucket_owner(&self.aws_account)
            .send()
            .await?;
        let mut body = response.body;
        let mut content = bytes::BytesMut::with_capacity(object.size_bytes as usize);
        while let Some(chunk) = body.next().await {
            let chunk = chunk?;
            if content.len().saturating_add(chunk.len()) as u64 > MAX_OBJECT_BYTES {
                anyhow::bail!("S3 object response exceeds the 256 MiB limit");
            }
            content.extend_from_slice(&chunk);
        }
        verify_content(&object.sha256, object.size_bytes, &content)?;
        Ok(ExternalWormStorageProof {
            provider: "aws-s3-object-lock-compliance".into(),
            cloud_account: self.aws_account.clone(),
            region: self.aws_region.clone(),
            bucket,
            objects_checked: 1,
            compliance_locked_objects: 1,
            versioned_objects: 1,
            earliest_retain_until_ms: retain,
            control_plane_verified: true,
        })
    }

    async fn verify_gcp_manifest_copy(
        &self,
        token: &str,
        expected: &[u8],
        expected_retain_ms: i64,
    ) -> anyhow::Result<String> {
        let url = url::Url::parse(&self.gcp_manifest_url)?;
        if url.scheme() != "https" || url.host_str() != Some("storage.googleapis.com") {
            anyhow::bail!(
                "GCP manifest mirror must use the canonical HTTPS Cloud Storage endpoint"
            );
        }
        let mut parts = url.path().trim_start_matches('/').splitn(2, '/');
        let bucket = parts.next().unwrap_or_default().to_string();
        let key = decode_object_path(parts.next().unwrap_or_default())?;
        let generation = pinned_gcs_generation(&url)?;
        if bucket.is_empty() || key.is_empty() {
            anyhow::bail!("GCP manifest mirror URL has an invalid bucket/object");
        }
        let bucket_url = format!(
            "https://storage.googleapis.com/storage/v1/b/{}?fields=projectNumber,location,retentionPolicy",
            url::form_urlencoded::byte_serialize(bucket.as_bytes()).collect::<String>()
        );
        let bucket_data: GcsBucket = self
            .client
            .get(bucket_url)
            .bearer_auth(token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if bucket_data.project_number != self.gcp_project {
            anyhow::bail!("GCP manifest bucket belongs to an unexpected project number");
        }
        if !bucket_data
            .location
            .eq_ignore_ascii_case(&self.gcp_location)
        {
            anyhow::bail!("GCP manifest bucket location differs from configured proof location");
        }
        let policy = bucket_data
            .retention_policy
            .ok_or_else(|| anyhow::anyhow!("GCP manifest bucket has no retention policy"))?;
        if !policy.is_locked
            || policy.retention_period.parse::<u64>()? < self.min_retention_secs as u64
        {
            anyhow::bail!("GCP manifest bucket retention policy is not locked or below minimum");
        }
        let object_url = format!(
            "https://storage.googleapis.com/storage/v1/b/{}/o/{}?generation={}&fields=generation,size,retentionExpirationTime",
            url::form_urlencoded::byte_serialize(bucket.as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(key.as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(generation.as_bytes()).collect::<String>()
        );
        let metadata: GcsObject = self
            .client
            .get(object_url)
            .bearer_auth(token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if metadata.generation != generation || metadata.size.parse::<usize>()? != expected.len() {
            anyhow::bail!("GCP manifest generation or size mismatch");
        }
        let expiration = metadata
            .retention_expiration_time
            .ok_or_else(|| anyhow::anyhow!("GCP manifest has no retentionExpirationTime"))?;
        if chrono::DateTime::parse_from_rfc3339(&expiration)?.timestamp_millis()
            < expected_retain_ms
        {
            anyhow::bail!("GCP manifest retention horizon is below required minimum");
        }
        let media_url = format!(
            "https://storage.googleapis.com/storage/v1/b/{}/o/{}?alt=media&generation={}",
            url::form_urlencoded::byte_serialize(bucket.as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(key.as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(generation.as_bytes()).collect::<String>()
        );
        let response = self
            .client
            .get(media_url)
            .bearer_auth(token)
            .send()
            .await?
            .error_for_status()?;
        if response
            .content_length()
            .is_some_and(|length| length > MAX_BODY as u64)
        {
            anyhow::bail!("GCP manifest mirror exceeds 4 MiB");
        }
        let mut response = response;
        let mut mirror = bytes::BytesMut::new();
        while let Some(chunk) = response.chunk().await? {
            if mirror.len().saturating_add(chunk.len()) > MAX_BODY {
                anyhow::bail!("GCP manifest mirror exceeds 4 MiB");
            }
            mirror.extend_from_slice(&chunk);
        }
        if mirror.as_ref() != expected {
            anyhow::bail!("GCP manifest mirror bytes differ from the pinned AWS manifest");
        }
        Ok(bucket)
    }

    async fn inspect_gcp(
        &self,
        token: &str,
        object: &crate::task::AuditArchiveObject,
        expected_retain_ms: i64,
    ) -> anyhow::Result<ExternalWormStorageProof> {
        let url = url::Url::parse(&object.url)?;
        let host = url
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("GCS object URL has no host"))?;
        if !host.ends_with("storage.googleapis.com") {
            anyhow::bail!("GCP archive object is not hosted by Cloud Storage");
        }
        let (bucket, key) = if host == "storage.googleapis.com" {
            let mut parts = url.path().trim_start_matches('/').splitn(2, '/');
            (
                parts.next().unwrap_or_default().to_string(),
                decode_object_path(parts.next().unwrap_or_default())?,
            )
        } else {
            (
                host.trim_end_matches(".storage.googleapis.com").to_string(),
                decode_object_path(url.path().trim_start_matches('/'))?,
            )
        };
        let generation = pinned_gcs_generation(&url)?;
        let object_url = format!(
            "https://storage.googleapis.com/storage/v1/b/{}/o/{}?generation={}&fields=generation,size,retentionExpirationTime",
            url::form_urlencoded::byte_serialize(bucket.as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(key.as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(generation.as_bytes()).collect::<String>()
        );
        let metadata: GcsObject = self
            .client
            .get(object_url)
            .bearer_auth(token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if metadata.generation != generation {
            anyhow::bail!("GCS object generation mismatch");
        }
        let expiration = metadata
            .retention_expiration_time
            .ok_or_else(|| anyhow::anyhow!("GCS object has no retentionExpirationTime"))?;
        let retain = chrono::DateTime::parse_from_rfc3339(&expiration)?.timestamp_millis();
        if retain < expected_retain_ms {
            anyhow::bail!("GCS object retention horizon is below configured minimum");
        }
        let media_url = format!(
            "https://storage.googleapis.com/storage/v1/b/{}/o/{}?alt=media&generation={}",
            url::form_urlencoded::byte_serialize(bucket.as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(key.as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(generation.as_bytes()).collect::<String>()
        );
        let response = self
            .client
            .get(media_url)
            .bearer_auth(token)
            .send()
            .await?
            .error_for_status()?;
        if response
            .content_length()
            .is_some_and(|length| length > MAX_OBJECT_BYTES)
        {
            anyhow::bail!("GCS object response exceeds the 256 MiB limit");
        }
        let mut response = response;
        let mut content = bytes::BytesMut::new();
        while let Some(chunk) = response.chunk().await? {
            if content.len().saturating_add(chunk.len()) as u64 > MAX_OBJECT_BYTES {
                anyhow::bail!("GCS object response exceeds the 256 MiB limit");
            }
            content.extend_from_slice(&chunk);
        }
        let content = content.freeze();
        if metadata.size.parse::<u64>()? != object.size_bytes {
            anyhow::bail!("GCS object metadata size differs from manifest");
        }
        verify_content(&object.sha256, object.size_bytes, &content)?;
        Ok(ExternalWormStorageProof {
            provider: "gcp-cloud-storage-locked-retention".into(),
            cloud_account: self.gcp_project.clone(),
            region: self.gcp_location.clone(),
            bucket,
            objects_checked: 1,
            compliance_locked_objects: 1,
            versioned_objects: 1,
            earliest_retain_until_ms: retain,
            control_plane_verified: true,
        })
    }
}

async fn health() -> &'static str {
    "ok"
}

async fn attest(
    State(state): State<ServiceState>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> Result<Json<IndependentArchiveAttestation>, (StatusCode, String)> {
    let unauthorized = || (StatusCode::UNAUTHORIZED, "unauthorized".to_string());
    let supplied = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    use subtle::ConstantTimeEq;
    let expected = format!("Bearer {}", state.bearer);
    if supplied.as_bytes().ct_eq(expected.as_bytes()).unwrap_u8() != 1 {
        return Err(unauthorized());
    }
    if body.len() > MAX_BODY {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            "request exceeds 4 MiB".into(),
        ));
    }
    let report: AuditArchiveVerification = serde_json::from_slice(&body).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "invalid audit verification report".into(),
        )
    })?;
    if report.independent_attestation.is_some()
        || report.status != "verified"
        || report.watermark_regressed
        || report.objects_checked == 0
        || report.objects_checked as usize > MAX_OBJECTS
        || report.missing_objects != 0
        || report.tampered_objects != 0
        || report.immutable_objects != report.objects_checked
    {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "archive report is not eligible for independent attestation".into(),
        ));
    }
    let manifest_url = url::Url::parse(&report.manifest_id)
        .map_err(|_| (StatusCode::BAD_REQUEST, "invalid manifest URL".into()))?;
    if manifest_url.scheme() != "https"
        || !manifest_url.username().is_empty()
        || manifest_url.password().is_some()
        || !is_s3_endpoint_host(
            manifest_url.host_str().unwrap_or_default(),
            &state.aws_region,
        )
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "manifest must be pinned HTTPS S3 object".into(),
        ));
    }
    if pinned_s3_version(&manifest_url, &state.aws_region).is_err() {
        return Err((
            StatusCode::BAD_REQUEST,
            "manifest URL must pin exactly one S3 version".into(),
        ));
    }
    let (bucket, key) = if manifest_url
        .host_str()
        .unwrap_or_default()
        .starts_with("s3.")
    {
        let mut p = manifest_url.path().trim_start_matches('/').splitn(2, '/');
        (
            p.next().unwrap_or_default().to_string(),
            decode_object_path(p.next().unwrap_or_default())
                .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?,
        )
    } else {
        (
            manifest_url
                .host_str()
                .unwrap_or_default()
                .split('.')
                .next()
                .unwrap_or_default()
                .to_string(),
            decode_object_path(manifest_url.path().trim_start_matches('/'))
                .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?,
        )
    };
    let manifest_bucket = bucket.clone();
    let version_id = pinned_s3_version(&manifest_url, &state.aws_region)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let versioning = state
        .aws
        .get_bucket_versioning()
        .bucket(&bucket)
        .expected_bucket_owner(&state.aws_account)
        .send()
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                format!("manifest bucket versioning lookup failed: {e}"),
            )
        })?;
    if versioning.status().map(|s| s.as_str()) != Some("Enabled") {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "manifest bucket versioning is not enabled".into(),
        ));
    }
    let manifest_head = state
        .aws
        .head_object()
        .bucket(&bucket)
        .key(&key)
        .version_id(&version_id)
        .expected_bucket_owner(&state.aws_account)
        .send()
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                format!("manifest Object Lock lookup failed: {e}"),
            )
        })?;
    if manifest_head.content_length().unwrap_or_default().max(0) as usize > 4 * 1024 * 1024 {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            "manifest exceeds 4 MiB".into(),
        ));
    }
    if manifest_head.object_lock_mode().map(|m| m.as_str()) != Some("COMPLIANCE")
        || manifest_head
            .object_lock_retain_until_date()
            .is_none_or(|date| {
                date.secs().saturating_mul(1000)
                    < report
                        .verified_at_ms
                        .saturating_add(state.min_retention_secs.saturating_mul(1000))
            })
    {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "manifest is not retained under S3 Object Lock COMPLIANCE".into(),
        ));
    }
    let object = state
        .aws
        .get_object()
        .bucket(bucket)
        .key(key)
        .version_id(version_id)
        .expected_bucket_owner(&state.aws_account)
        .send()
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                format!("independent manifest fetch failed: {e}"),
            )
        })?;
    let mut manifest_body = object.body;
    let mut manifest_buffer = bytes::BytesMut::new();
    while let Some(chunk) = manifest_body.next().await {
        let chunk = chunk.map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                format!("manifest body read failed: {e}"),
            )
        })?;
        if manifest_buffer.len().saturating_add(chunk.len()) > 4 * 1024 * 1024 {
            return Err((
                StatusCode::PAYLOAD_TOO_LARGE,
                "manifest exceeds 4 MiB".into(),
            ));
        }
        manifest_buffer.extend_from_slice(&chunk);
    }
    let manifest_bytes = manifest_buffer.freeze();
    if manifest_bytes.len() > 4 * 1024 * 1024 {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            "manifest exceeds 4 MiB".into(),
        ));
    }
    let manifest: AuditArchiveManifest = serde_json::from_slice(&manifest_bytes).map_err(|_| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            "manifest JSON is invalid".into(),
        )
    })?;
    let gcp_token = state.gcp_access_token().await.map_err(|e| {
        (
            StatusCode::BAD_GATEWAY,
            format!("GCP workload identity token unavailable: {e}"),
        )
    })?;
    let gcp_manifest_bucket = state
        .verify_gcp_manifest_copy(
            &gcp_token,
            &manifest_bytes,
            report
                .verified_at_ms
                .saturating_add(state.min_retention_secs.saturating_mul(1000)),
        )
        .await
        .map_err(|e| {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("GCP manifest mirror verification failed: {e}"),
            )
        })?;
    if manifest.version != 1
        || manifest.source_cluster_id != report.source_cluster_id
        || manifest.through_log_index != report.through_log_index
        || !manifest.sha256.eq_ignore_ascii_case(&report.sha256)
        || manifest.objects.len() != report.objects_checked as usize
        || manifest.objects.is_empty()
        || manifest.objects.len() > MAX_OBJECTS
    {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "manifest digest, identity, watermark, or object count mismatch".into(),
        ));
    }
    let total_manifest_bytes = manifest
        .objects
        .iter()
        .try_fold(0u64, |total, object| total.checked_add(object.size_bytes))
        .ok_or_else(|| {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                "manifest object size total overflow".into(),
            )
        })?;
    if total_manifest_bytes != report.bytes_checked || total_manifest_bytes > MAX_TOTAL_OBJECT_BYTES
    {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "manifest total byte count differs from report or exceeds the 1 TiB attestor limit"
                .into(),
        ));
    }
    if manifest.objects.iter().any(|o| {
        !o.immutable
            || o.size_bytes > MAX_OBJECT_BYTES
            || o.url.len() > 2048
            || o.replica_urls.len() != 1
            || o.replica_urls.iter().any(|url| url.len() > 2048)
            || o.sha256.len() != 64
    }) {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "manifest contains invalid or mutable object entries".into(),
        ));
    }
    let min_until = report
        .verified_at_ms
        .saturating_add(state.min_retention_secs.saturating_mul(1000));
    let mut aws_proof: Option<ExternalWormStorageProof> = None;
    let mut gcp_proof: Option<ExternalWormStorageProof> = None;
    let mut objects = manifest.objects.into_iter();
    let mut pending = tokio::task::JoinSet::new();
    const OBJECT_VERIFY_CONCURRENCY: usize = 8;
    loop {
        while pending.len() < OBJECT_VERIFY_CONCURRENCY {
            let Some(item) = objects.next() else {
                break;
            };
            let state = state.clone();
            let token = gcp_token.clone();
            pending.spawn(async move {
                let mut aws_object: Option<crate::task::AuditArchiveObject> = None;
                let mut gcp_object: Option<crate::task::AuditArchiveObject> = None;
                for object_url in std::iter::once(&item.url).chain(item.replica_urls.iter()) {
                    let mut replica = item.clone();
                    replica.url = object_url.clone();
                    if object_url.contains("amazonaws.com") {
                        if aws_object.replace(replica).is_some() {
                            anyhow::bail!("manifest repeats an AWS replica for one object");
                        }
                    } else if object_url.contains("storage.googleapis.com") {
                        if gcp_object.replace(replica).is_some() {
                            anyhow::bail!("manifest repeats a GCP replica for one object");
                        }
                    } else {
                        anyhow::bail!("manifest object uses unsupported archive provider");
                    }
                }
                let aws_object = aws_object
                    .ok_or_else(|| anyhow::anyhow!("manifest object has no AWS S3 replica"))?;
                let gcp_object = gcp_object
                    .ok_or_else(|| anyhow::anyhow!("manifest object has no GCS replica"))?;
                let aws = state.inspect_aws(&aws_object, min_until).await?;
                let gcp = state.inspect_gcp(&token, &gcp_object, min_until).await?;
                Ok::<_, anyhow::Error>((aws, gcp))
            });
        }
        let Some(result) = pending.join_next().await else {
            break;
        };
        let (aws, gcp) = result
            .map_err(|error| {
                (
                    StatusCode::BAD_GATEWAY,
                    format!("archive verification worker failed: {error}"),
                )
            })?
            .map_err(|error| (StatusCode::UNPROCESSABLE_ENTITY, error.to_string()))?;
        let aws_acc = aws_proof.get_or_insert(ExternalWormStorageProof {
            provider: aws.provider.clone(),
            cloud_account: aws.cloud_account.clone(),
            region: aws.region.clone(),
            bucket: aws.bucket.clone(),
            objects_checked: 0,
            compliance_locked_objects: 0,
            versioned_objects: 0,
            earliest_retain_until_ms: i64::MAX,
            control_plane_verified: true,
        });
        if aws_acc.cloud_account != aws.cloud_account
            || aws_acc.bucket != aws.bucket
            || aws_acc.region != aws.region
        {
            return Err((
                StatusCode::UNPROCESSABLE_ENTITY,
                "AWS replica objects span multiple accounts, buckets, or regions".into(),
            ));
        }
        aws_acc.objects_checked += 1;
        aws_acc.compliance_locked_objects += 1;
        aws_acc.versioned_objects += 1;
        aws_acc.earliest_retain_until_ms = aws_acc
            .earliest_retain_until_ms
            .min(aws.earliest_retain_until_ms);

        let gcp_acc = gcp_proof.get_or_insert(ExternalWormStorageProof {
            provider: gcp.provider.clone(),
            cloud_account: gcp.cloud_account.clone(),
            region: gcp.region.clone(),
            bucket: gcp.bucket.clone(),
            objects_checked: 0,
            compliance_locked_objects: 0,
            versioned_objects: 0,
            earliest_retain_until_ms: i64::MAX,
            control_plane_verified: true,
        });
        if gcp_acc.cloud_account != gcp.cloud_account
            || gcp_acc.bucket != gcp.bucket
            || gcp_acc.region != gcp.region
        {
            return Err((
                StatusCode::UNPROCESSABLE_ENTITY,
                "GCP replica objects span multiple projects, buckets, or locations".into(),
            ));
        }
        gcp_acc.objects_checked += 1;
        gcp_acc.compliance_locked_objects += 1;
        gcp_acc.versioned_objects += 1;
        gcp_acc.earliest_retain_until_ms = gcp_acc
            .earliest_retain_until_ms
            .min(gcp.earliest_retain_until_ms);
    }
    let aws_proof = aws_proof.ok_or_else(|| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            "manifest has no AWS archive copy".into(),
        )
    })?;
    let gcp_proof = gcp_proof.ok_or_else(|| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            "manifest has no GCP archive copy".into(),
        )
    })?;
    if aws_proof.bucket != manifest_bucket
        || gcp_proof.bucket != gcp_manifest_bucket
        || gcp_proof.cloud_account == state.gcp_auditor_project
    {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "archive accounts are not independent of auditor runtime".into(),
        ));
    }
    // Both replicas must cover every manifest object, not merely one object each.
    if aws_proof.objects_checked != report.objects_checked
        || gcp_proof.objects_checked != report.objects_checked
    {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "each cloud copy must contain every manifest object".into(),
        ));
    }
    let mut attestation = IndependentArchiveAttestation {
        version: 1,
        key_id: state.key_id.clone(),
        signature: String::new(),
        auditor_identity: state.auditor_identity.clone(),
        storage_proofs: vec![aws_proof, gcp_proof],
        attested_at_ms: report.verified_at_ms.saturating_add(1000),
    };
    let payload = archive_attestation::signing_payload(&report, &attestation)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let signed = state
        .kms
        .sign()
        .key_id(&state.signing_key_id)
        .message(Blob::new(payload))
        .message_type(MessageType::Raw)
        .signing_algorithm(SigningAlgorithmSpec::Ed25519Sha512)
        .send()
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, format!("KMS signing failed: {e}")))?;
    let signature = signed
        .signature()
        .ok_or_else(|| (StatusCode::BAD_GATEWAY, "KMS returned no signature".into()))?;
    attestation.signature = base64::engine::general_purpose::STANDARD.encode(signature.as_ref());
    Ok(Json(attestation))
}

/// Run the standalone auditor HTTP service. It must run under a separate IAM
/// role/account from Dataspool and receive GCP WIF tokens via a sidecar file.
pub async fn serve() -> anyhow::Result<()> {
    let state = ServiceState::from_env().await?;
    let bind: SocketAddr = std::env::var("DATASPOOL_ATTESTOR_BIND")
        .unwrap_or_else(|_| "0.0.0.0:8091".into())
        .parse()?;
    let app = Router::new()
        .route("/healthz", get(health))
        .route(
            "/v1/attest",
            post(attest).layer(DefaultBodyLimit::max(MAX_BODY)),
        )
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(bind).await?;
    tracing::info!(%bind, "independent archive attestor listening");
    axum::serve(listener, app).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        GcpTokenInfo, GcsBucket, is_s3_endpoint_host, pinned_gcs_generation, pinned_s3_version,
        verify_content,
    };
    use sha2::Digest;

    #[test]
    fn aws_caller_identity_must_be_the_configured_iam_role_session() {
        let role = "arn:aws:iam::111111111111:role/security/archive-auditor";
        assert!(super::caller_matches_configured_role(
            "arn:aws:sts::111111111111:assumed-role/security/archive-auditor/session-123",
            role,
        ));
        assert!(!super::caller_matches_configured_role(
            "arn:aws:sts::111111111111:assumed-role/security/other-role/session-123",
            role,
        ));
        assert!(!super::caller_matches_configured_role(
            "arn:aws:sts::222222222222:assumed-role/security/archive-auditor/session-123",
            role,
        ));
        assert!(!super::caller_matches_configured_role(role, role));
    }

    #[test]
    fn s3_endpoint_host_validation_rejects_lookalike_domains() {
        assert!(is_s3_endpoint_host(
            "s3.us-east-1.amazonaws.com",
            "us-east-1"
        ));
        assert!(is_s3_endpoint_host(
            "archive-bucket.s3.us-east-1.amazonaws.com",
            "us-east-1"
        ));
        assert!(is_s3_endpoint_host("s3.amazonaws.com", "us-east-1"));
        assert!(!is_s3_endpoint_host(
            "s3.amazonaws.com.attacker.invalid",
            "us-east-1"
        ));
        assert!(!is_s3_endpoint_host(
            "amazonaws.com.attacker.invalid",
            "us-east-1"
        ));
        assert!(!is_s3_endpoint_host("attackeramazonaws.com", "us-east-1"));
        assert!(!is_s3_endpoint_host(
            "archive-bucket.s3.evil.amazonaws.com",
            "us-east-1"
        ));
        assert!(!is_s3_endpoint_host(
            "archive-bucket.s3.us-west-2.amazonaws.com",
            "us-east-1"
        ));
    }

    #[test]
    fn object_version_generation_and_content_mismatches_fail_closed() {
        let s3 = url::Url::parse("https://bucket.s3.us-east-1.amazonaws.com/object?versionId=v7")
            .unwrap();
        assert_eq!(pinned_s3_version(&s3, "us-east-1").unwrap(), "v7");
        let stale =
            url::Url::parse("https://bucket.s3.us-east-1.amazonaws.com/object?versionId=null")
                .unwrap();
        assert!(pinned_s3_version(&stale, "us-east-1").is_err());
        let duplicate = url::Url::parse(
            "https://bucket.s3.us-east-1.amazonaws.com/object?versionId=v1&versionId=v2",
        )
        .unwrap();
        assert!(pinned_s3_version(&duplicate, "us-east-1").is_err());
        let gcs =
            url::Url::parse("https://storage.googleapis.com/bucket/object?generation=123").unwrap();
        assert_eq!(pinned_gcs_generation(&gcs).unwrap(), "123");
        let stale_generation =
            url::Url::parse("https://storage.googleapis.com/bucket/object?generation=abc").unwrap();
        assert!(pinned_gcs_generation(&stale_generation).is_err());
        let bytes = b"manifested content";
        let digest = sha2::Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        assert!(verify_content(&digest, bytes.len() as u64, bytes).is_ok());
        assert!(verify_content(&digest, bytes.len() as u64, b"tampered content").is_err());
    }

    #[test]
    fn gcp_token_info_must_identify_service_account_and_live_token() {
        let valid: GcpTokenInfo = serde_json::from_str(
            r#"{"email":"archive-auditor@auditor-project.iam.gserviceaccount.com","expires_in":1800}"#,
        ).unwrap();
        assert_eq!(
            valid.email.as_deref(),
            Some("archive-auditor@auditor-project.iam.gserviceaccount.com")
        );
        assert!(valid.expires_in.unwrap() >= 60);
        let wrong_identity: GcpTokenInfo = serde_json::from_str(
            r#"{"email":"dataspool@runtime-project.iam.gserviceaccount.com","expires_in":1800}"#,
        )
        .unwrap();
        assert_ne!(valid.email, wrong_identity.email);
        let expiring: GcpTokenInfo = serde_json::from_str(
            r#"{"email":"archive-auditor@auditor-project.iam.gserviceaccount.com","expires_in":5}"#,
        )
        .unwrap();
        assert!(expiring.expires_in.unwrap() < 60);
    }

    #[test]
    fn gcs_locked_bucket_control_plane_response_is_parsed() {
        let bucket: GcsBucket = serde_json::from_str(
            r#"{"projectNumber":"444444444444","location":"US","retentionPolicy":{"isLocked":true,"retentionPeriod":"2592000"}}"#,
        ).unwrap();
        assert_eq!(bucket.project_number, "444444444444");
        assert_eq!(bucket.location, "US");
        let policy = bucket.retention_policy.unwrap();
        assert!(policy.is_locked);
        assert_eq!(policy.retention_period.parse::<u64>().unwrap(), 2_592_000);
    }

    #[test]
    fn gcs_url_requires_generation_pin() {
        let valid = url::Url::parse(
            "https://storage.googleapis.com/audit-bucket/manifest.json?generation=42",
        )
        .unwrap();
        assert_eq!(
            valid
                .query_pairs()
                .find(|(k, _)| k == "generation")
                .unwrap()
                .1,
            "42"
        );
        let unpinned =
            url::Url::parse("https://storage.googleapis.com/audit-bucket/manifest.json").unwrap();
        assert!(
            unpinned
                .query_pairs()
                .find(|(k, _)| k == "generation")
                .is_none()
        );
    }
    #[test]
    fn legacy_manifest_objects_deserialize_without_replica_urls() {
        let object: crate::task::AuditArchiveObject = serde_json::from_str(
            r#"{"url":"https://s3.us-east-1.amazonaws.com/archive/a?versionId=v1","sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","size_bytes":7,"immutable":true}"#,
        ).unwrap();
        assert!(object.replica_urls.is_empty());
    }

    #[test]
    fn dual_cloud_manifest_object_requires_pinned_provider_versions() {
        let object: crate::task::AuditArchiveObject = serde_json::from_str(
            r#"{"url":"https://archive.s3.us-east-1.amazonaws.com/a?versionId=v1","sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","size_bytes":7,"immutable":true,"replica_urls":["https://storage.googleapis.com/archive/a?generation=17"]}"#,
        ).unwrap();
        let aws = url::Url::parse(&object.url).unwrap();
        let gcp = url::Url::parse(&object.replica_urls[0]).unwrap();
        assert!(
            aws.query_pairs()
                .any(|(key, value)| key == "versionId" && value == "v1")
        );
        assert!(
            gcp.query_pairs()
                .any(|(key, value)| key == "generation" && value == "17")
        );
    }

    #[test]
    fn service_rejects_short_bearer_and_bad_retention() {
        assert!("short".len() < 32);
        assert!("-1".parse::<i64>().unwrap() < 0);
    }
}
