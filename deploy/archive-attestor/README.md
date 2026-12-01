# Independent Archive Attestor

This is a separate process and deployment unit. Do not run it inside the Dataspool process/container, do not mount Dataspool credentials, and do not reuse the Dataspool runtime cloud account. It accepts `POST /v1/attest` with a Dataspool `AuditArchiveVerification` JSON body and returns a detached Ed25519 attestation.

## What is verified

- Fetches the exact S3 manifest version using the auditor AWS role, checks bucket versioning, `expected_bucket_owner`, Object Lock `COMPLIANCE`, and the manifest retention horizon.
- Fetches the pinned GCS manifest generation and requires byte-for-byte equality with the S3 manifest, a locked bucket retention policy, and a sufficient object retention expiration.
- Requires every manifest object to have exactly one AWS S3 replica URL and one GCS replica URL. S3 URLs must pin a non-null `versionId`; GCS URLs must pin a `generation`.
- Queries AWS S3 `HeadObject`/`GetObject` and GCS bucket/object JSON APIs using the auditor's own credentials. It checks S3 versioning, Compliance retention, GCS locked retention, generation, size, and the full SHA-256 content digest for every copy.
- Requires the AWS auditor role account, AWS archive account, GCP auditor project, GCP archive project, and Dataspool runtime account to be distinct where applicable. AWS caller account and exact role ARN are verified with STS; the auditor AWS account and GCP auditor project are checked against the Dataspool runtime account; S3 calls use `expected_bucket_owner`.
- Signs the exact Dataspool claims using AWS KMS asymmetric ED25519 (`ED25519_SHA_512`). Startup compares the configured raw public key with the public key returned by KMS. The KMS private key never enters the process.

Any missing credential, denied API call, absent version/generation, unlocked bucket, non-COMPLIANCE S3 object, missing retention date, byte mismatch, or KMS failure returns a non-success response. Dataspool then cannot accept the attestation; its existing trust-store and Raft lifecycle gates remain authoritative.

## AWS and GCP setup

1. Create a dedicated AWS auditor account/role. Give it only `s3:GetBucketVersioning`, `s3:GetObject`, `s3:GetObjectVersion`, `s3:GetObjectRetention`, `kms:GetPublicKey`, `kms:Sign`, and `sts:GetCallerIdentity` for the exact archive bucket and signing key. The archive bucket must be in a different AWS account and have versioning plus Object Lock enabled. Objects and the manifest must use Compliance mode.
2. Create an asymmetric AWS KMS key with `KeySpec=ED25519`, `KeyUsage=SIGN_VERIFY`, and grant `kms:Sign`/`kms:GetPublicKey` only to the auditor role. Get its public key with `aws kms get-public-key --key-id "$KMS_KEY_ARN" --query PublicKey --output text`; decode the DER SubjectPublicKeyInfo and take its final 32 bytes as the raw Ed25519 public key. Base64-encode those 32 bytes for `DATASPOOL_ATTESTOR_KMS_PUBLIC_KEY_BASE64` (GNU/Linux: `aws kms get-public-key --key-id "$KMS_KEY_ARN" --query PublicKey --output text | base64 -d | tail -c 32 | base64 -w0`); register the resulting raw public key in the Raft-managed trust store using the operator API below.
3. Create a separate GCP archive project/bucket and a separate auditor workload identity/service account. Set `DATASPOOL_ATTESTOR_GCP_AUDITOR_SERVICE_ACCOUNT` to its exact service-account email; every access token is checked with Google tokeninfo for that principal and at least 60 seconds remaining lifetime. Set `DATASPOOL_ATTESTOR_DATASPOOL_GCP_PROJECT_NUMBER` to the Dataspool runtime project number; archive, auditor, and runtime GCP projects must all differ. Set the archive and auditor project-number environment variables to the actual numeric project numbers; the service checks the bucket resource's `projectNumber` and actual `location` against the configured archive project and proof location. Set `DATASPOOL_ATTESTOR_GCP_LOCATION` to the exact GCS bucket location (for example `US`, not an arbitrary nearby region). Request the token with the `https://www.googleapis.com/auth/cloud-platform` and `https://www.googleapis.com/auth/userinfo.email` scopes so Google tokeninfo returns the service-account email. Lock the bucket retention policy (GCS retention lock is irreversible), grant the auditor identity read-only bucket/object metadata and object read access, and provide an access token through a workload-identity sidecar at the configured token file. The token file must be rotated by the sidecar; never bake tokens into the image.
4. Upload the identical manifest bytes to S3 and GCS. Set the GCS mirror URL, including its immutable `generation`, in `DATASPOOL_ATTESTOR_GCP_MANIFEST_URL`. Store the GCS manifest mirror and all GCS object replicas in the same locked bucket. Keep the manifest and all S3 data objects in the same S3 bucket (the auditor checks versioning on the manifest bucket). For each `AuditArchiveObject`, set `url` to its pinned S3 version URL and `replica_urls` to exactly one pinned GCS generation URL. Set `AWS_REGION` to the shared AWS auditor, S3 archive bucket, and KMS key region (the current deployment uses one regional S3 client). The manifest's `sha256` remains the cumulative audit digest expected by the Raft checkpoint.
5. Set the Dataspool attestor URL to the HTTPS reverse-proxy URL for `/v1/attest`, and set the same strong bearer token in Dataspool's `DATASPOOL_AUDIT_ATTESTOR_BEARER_TOKEN`. Keep the auditor's AWS role and GCP workload identity credentials entirely outside Dataspool.

## Deploy

Copy `attestor.env.example` to `attestor.env`, replace every placeholder, and provision `gcp-token/token` through the workload identity sidecar. Then:

```bash
docker compose -f deploy/archive-attestor/compose.yml build
docker compose -f deploy/archive-attestor/compose.yml up -d
curl -fsS https://attestor.example.net/healthz
```

Terminate TLS at a dedicated reverse proxy/load balancer; do not expose port 8091 directly to the public Internet. Restrict `/v1/attest` to Dataspool egress networks and use a secret-manager-managed bearer token. `/healthz` is intentionally unauthenticated and returns no cloud identity data.

## Dataspool configuration

```bash
# Optional bootstrap fallback only; the committed Raft trust policy is authoritative.
DATASPOOL_AUDIT_ATTESTATION_REQUIRED=true
DATASPOOL_AUDIT_ATTESTOR_URL=https://attestor.example.net/v1/attest
DATASPOOL_AUDIT_ATTESTOR_BEARER_TOKEN=<same secret as auditor>
DATASPOOL_RUNTIME_CLOUD_ACCOUNT_ID=<Dataspool runtime account>
DATASPOOL_AUDIT_ARCHIVE_MIN_RETENTION_SECS=2592000
```

Use the Raft-managed trust-key API below. After registering and activating the key, commit the enforcement policy with `PUT /api/v1/federation/auditor-trust-policy`, including `attestation_required: true`. The first committed policy value overrides `DATASPOOL_AUDIT_ATTESTATION_REQUIRED` on every member; enforcement is monotonic and cannot be disabled through the policy API. Rotate keys with an overlap window: register and activate the new key, switch the auditor to the new KMS key, verify new attestations, then revoke the old key. A revoked ID is terminal and must never be reused. The Raft log index, not per-member environment configuration, is the trust-state version.

## Fault-injection / recovery drill

Use dedicated disposable AWS/GCP test accounts and buckets only. For each fault, record the Raft archive watermark and CA lifecycle state before and after; require a non-2xx auditor response, an invalid/missing attestation, unchanged archive ACK/pruning watermark, and a denied CA lifecycle operation:

1. **Revoke AWS archive read permission:** remove the auditor role's `s3:GetObjectVersion` / `s3:GetObjectRetention` grant for the test bucket. The AWS control-plane call must fail and the service must return 422/502.
2. **Delete a mutable copy / challenge immutable retention:** first attempt to delete a retained GCS generation and require the provider to reject the operation. Then point a disposable test manifest at a missing generation and require the auditor to reject it. Separately point a test manifest at a copy in an unlocked bucket; the auditor must reject the bucket before issuing a proof. A correctly locked GCS bucket cannot be used to demonstrate successful deletion of a retained generation, because retention lock is designed to prevent that deletion.
3. **Version/generation mismatch:** change one manifest replica URL to an old S3 `versionId` or GCS `generation`; the service must reject the missing/mismatched version or content digest.
4. **Signature tampering:** alter one signed report claim or one byte of the returned signature; Dataspool `verify()` must reject it.
5. **Auditor key revocation:** commit `POST /api/v1/federation/auditor-trust-keys/{key_id}/revoke`, then replay a previously valid attestation; Peer ACK, archive pruning, and CA lifecycle unlock must remain blocked even though the historical public key remains in the replicated record.

Do not perform IAM revocation, object deletion, or irreversible GCS retention locking in production accounts. This repository's CI runs deterministic signature/trust and build checks; a real AWS/GCP drill is only considered complete after the above sequence is run against provisioned cloud accounts and its evidence is retained. No live cloud credentials are embedded in this repository.

## Raft-managed auditor trust keys

New deployments should manage auditor public keys through the authenticated Dataspool API; the Raft state machine is authoritative. The old `DATASPOOL_AUDIT_ATTESTATION_TRUSTED_KEYS` and `DATASPOOL_AUDIT_ATTESTATION_REVOKED_KEYS` variables are retained only for legacy/offline verification tooling and must not be used as a substitute for the replicated trust store.

1. Register a key (creates `pending`): `POST /api/v1/federation/auditor-trust-keys` with `{"key_id":"archive-auditor-2026","public_key_base64":"<base64-raw-32-byte-ed25519-public-key>","request_id":"register-archive-auditor-2026"}`.
2. Activate after verifying the auditor/KMS identity: `POST /api/v1/federation/auditor-trust-keys/archive-auditor-2026/activate` with a unique `request_id`.
3. Revoke irreversibly: `POST /api/v1/federation/auditor-trust-keys/archive-auditor-2026/revoke` with a unique `request_id`. Revoked IDs are terminal and cannot be reactivated or rebound.
4. Inspect the replicated state with `GET /api/v1/federation/auditor-trust-keys`. Reads require a quorum-confirmed linearizable Raft read; writes require a committed Raft proposal. Use an approver/admin credential for activation and revocation.

Every record carries its committing Raft log index and actor. Trust records live in the replicated metadata column family and are therefore included in the existing Raft snapshot/install-snapshot/new-member catch-up path. A missing Raft trust record is not trusted. Archive verification, bilateral retention/CA lifecycle gates, and the operator archive metrics read this replicated state; a pending or revoked key cannot validate an attestation.
