#!/usr/bin/env bash
set -euo pipefail

: "${DATASPOOL_URL:?DATASPOOL_URL is required}"
: "${DATASPOOL_TOKEN:?DATASPOOL_TOKEN is required}"
: "${S3_BUCKET:?S3_BUCKET is required}"
: "${S3_PREFIX:?S3_PREFIX is required}"

RETENTION_DAYS="${RETENTION_DAYS:-365}"
[[ "$RETENTION_DAYS" =~ ^[0-9]+$ ]] && (( RETENTION_DAYS >= 30 )) || {
  echo "RETENTION_DAYS must be an integer >= 30" >&2
  exit 2
}

command -v curl >/dev/null
command -v jq >/dev/null
command -v aws >/dev/null
command -v sha256sum >/dev/null

workdir="$(mktemp -d)"
trap 'rm -rf "$workdir"' EXIT
anchor="$workdir/retirement-anchor.json"
curl -fsS -H "Authorization: Bearer ${DATASPOOL_TOKEN}" \
  "${DATASPOOL_URL%/}/api/v1/federation/retirement-anchor" > "$anchor"
jq -e '.version == 4 and (.auditor_trust_proofs | type == "object") and (.auditor_trust_raft_index | type == "number") and (.last_raft_log_index | type == "number") and (.auditor_policy_proof == null or (.auditor_policy_proof | test("^[0-9a-f]{64}$"))) and all(.auditor_trust_proofs[]; test("^[0-9a-f]{64}$")) and (.clusters | type == "object") and (.audit_archive_watermarks | type == "object") and (.audit_archive_proofs | type == "object") and all(.audit_archive_proofs[]; test("^[0-9a-f]{64}$")) and all(.audit_archive_watermarks[]; type == "number") and (.sha256 | test("^[0-9a-f]{64}$"))' "$anchor" >/dev/null

digest="$(sha256sum "$anchor" | awk '{print $1}')"
timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
key="${S3_PREFIX%/}/${timestamp}-${digest}.json"
retain_until="$(date -u -d "+${RETENTION_DAYS} days" +%Y-%m-%dT%H:%M:%SZ)"

aws s3api put-object \
  --bucket "$S3_BUCKET" \
  --key "$key" \
  --body "$anchor" \
  --object-lock-mode COMPLIANCE \
  --object-lock-retain-until-date "$retain_until" \
  --metadata "sha256=${digest}" > "$workdir/put.json"
version_id="$(jq -er '.VersionId' "$workdir/put.json")"
[[ "$version_id" != "null" ]] || { echo "anchor bucket must have S3 versioning and Object Lock enabled" >&2; exit 1; }
aws s3api head-object --bucket "$S3_BUCKET" --key "$key" --version-id "$version_id" > "$workdir/head.json"
size="$(wc -c < "$anchor" | tr -d ' ')"
jq -e --arg digest "$digest" --argjson size "$size" \
  '.ObjectLockMode == "COMPLIANCE" and .Metadata.sha256 == $digest and .ContentLength == $size and .ObjectLockRetainUntilDate != null' \
  "$workdir/head.json" >/dev/null
actual_retain_until="$(jq -er '.ObjectLockRetainUntilDate' "$workdir/head.json")"
actual_retain_epoch="$(date -u -d "$actual_retain_until" +%s)"
expected_retain_epoch="$(date -u -d "$retain_until" +%s)"
(( actual_retain_epoch >= expected_retain_epoch )) || {
  echo "stored anchor retention is shorter than requested" >&2
  exit 1
}

jq -n --arg bucket "$S3_BUCKET" --arg key "$key" --arg version_id "$version_id" --arg sha256 "$digest" \
  --arg retain_until "$retain_until" \
  '{bucket:$bucket,key:$key,version_id:$version_id,sha256:$sha256,object_lock_mode:"COMPLIANCE",retain_until:$retain_until}'
