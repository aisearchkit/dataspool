# Federated trust rotation operations

All API endpoints below require a role-scoped Dataspool bearer token and should remain on the loopback interface or behind a trusted TLS-terminating proxy. Prefer `DATASPOOL_ADMIN_OPERATORS` for individually attributable operators; see the Operator recovery UI section. The legacy single-token mode identifies all requests as `admin`.

## Lifecycle safety boundary

The bilateral activation barrier is the irreversible decision point. Once either Raft group commits AuthorizeActivation, rollback is no longer accepted, even if no CA activation expiry has yet been recorded. A concurrent unconfirmed rollback is promoted to RecoveryRequired and must proceed through forward recovery. This avoids a split decision where one cluster rolls back while the other is authorized to activate.

Before the activation barrier, rollback is permitted only after both clusters durably enter RollingBack and persist the peer confirmation. Certificate and trust-bundle cleanup is rejected until that bilateral confirmation exists. A confirmed rollback cannot be changed back into forward recovery.

Activation expiry values are absolute, persisted decisions. Recovery and request replay reuse those values; they never calculate a new overlap deadline.

The process-level federation E2E suite covers the post-Activate retirement boundary with independent Source and Target CA roots. It commits the candidate-CA-signed leaf identity on both sides and reloads the real gRPC listeners while both old and new roots are trusted. The previous leaf identity expires a few seconds before the persisted CA overlap deadline. The test keeps real mTLS RPCs running across that boundary and Source's retirement commit: every previous-identity request must remain rejected while candidate-identity requests continue to succeed. After the CA deadline, Source commits its local retirement, then the elected leaders in both independent Raft groups are terminated at the asymmetric Retiring/Overlap boundary. Both quorums elect replacements and restart the killed members from their original stores. Source then begins recovery and pauses after bilateral diagnostics select `RetireBoth`; while that recovery operation is in flight, the Target leader is terminated, its quorum elects a replacement, and the killed member restarts from its original store. Source resumes and completes the bilateral retirement through the replacement Target leader. A peer that receives a mirrored retirement event after it has already completed both acknowledgements accepts the terminal replay without trying to transition `Completed` back into `Retiring`; a partially retired peer skips duplicate CA deletion while still committing the missing acknowledgement. A second recovery request after completion must resolve to `NoAction` without changing either expiry or the lifecycle revision. The test records the committed recovery outcome on both Raft audit streams and replays the same outcome, asserting one event with the expected actor, request ID and committed log index. A duplicate retirement call after completion must leave both activation expiries and the lifecycle revision unchanged and must not append another audit event. Finally, the listeners reload with only the candidate CA: the current identity still completes mTLS RPCs, both old-CA identities are rejected, and all six replicas report Completed with the original activation expiry and no previous CA material or fingerprint.

## Inspect both clusters

    curl -sS \
      -H "Authorization: Bearer $DATASPOOL_ADMIN_TOKEN" \
      "http://127.0.0.1:8080/api/v1/federation/trust-rotations/$ROTATION_ID/diagnostics"

The response contains sanitized local and peer views, phase/revision differences, cross-cluster CA and leaf fingerprint checks, activation expiry comparisons, rollback confirmation state, safety violations, and a recommended recovery action. It intentionally excludes CA bundle PEM and private-key material.

The recommended_action field is one of:

- continue_staging: resume the already-created staging operation.
- resume_rollback: finish the pre-activation bilateral rollback protocol.
- forward_recovery: finish the irreversible activation path.
- retire_both: retire the previous CA on both clusters after the persisted overlap deadline.
- wait_for_overlap: retain both trust roots until the persisted deadline.
- await_operator: deployment readiness or explicit activation authorization is still required.
- no_action: both sides are terminal.
- manual_intervention_required: a safety invariant is violated; automated recovery is deliberately blocked.

The diagnostics response classifies progress with `progress_status`: `waiting` means a legitimate external/operator prerequisite or an unexpired overlap window; `progressing` means an automated transition is within its phase window; `automatic_recovery` means the durable audit stream shows a reconciler attempt within the last 15 seconds; `stalled` means a recoverable transition exceeded its phase-specific threshold; `manual_intervention_required` means a safety invariant is violated; and `terminal` means both sides are complete or rolled back. The response includes the conservative bilateral `last_progress_at_ms` (the older of the two Raft `updated_at_ms` values), `stalled_for_ms`, `stall_threshold_ms`, the latest audit action/outcome/time, `diagnosis_reason`, and `recovery_guidance`. Failed/rejected audit events explain failures but do not advance the durable progress watermark.

Stall thresholds are 60 seconds for Staging, 15 seconds for ActivationBarrier after the bilateral barrier is committed and for Activating/RecoveryRequired, 30 seconds for RollingBack, and 60 seconds for Retiring after both persisted overlap expiries have elapsed. AwaitingDeployment, an uncommitted ActivationBarrier, and an unexpired Overlap/Retiring window are waits, not stalls. The `stalled` boolean is true only when the current recommended action is automatically recoverable and the applicable threshold has elapsed. `state_aligned` is false when the two durable views differ, including expected partial-commit windows.

## Trigger safe recovery

    curl -sS -X POST \
      -H "Authorization: Bearer $DATASPOOL_ADMIN_TOKEN" \
      -H 'Content-Type: application/json' \
      -d '{"request_id":"operator-recovery-20261128-01","expected_action":"forward_recovery"}' \
      "http://127.0.0.1:8080/api/v1/federation/trust-rotations/$ROTATION_ID/recover"

The endpoint reads the persisted phase and invokes only the corresponding coordinator operation. It does not directly edit Raft state, skip deployment readiness, bypass the activation barrier, shorten the overlap, or force CA retirement. AwaitingDeployment and an uncommitted ActivationBarrier remain waiting states. If diagnostics report manual_intervention_required, this endpoint refuses to proceed.

Every recovery request must include a unique operator-supplied request ID (1-64 bytes). The operator identity and request ID are included in both clusters' Raft audit trails. A successful manual recovery writes the same deterministic outcome event to the local and peer Raft groups; if one side cannot commit, the API returns `503` and the request remains indeterminate until the two audit views are reconciled.

## Rotation audit history

    curl -sS \
      -H "Authorization: Bearer $DATASPOOL_ADMIN_TOKEN" \
      "http://127.0.0.1:8080/api/v1/federation/trust-rotations/$ROTATION_ID/audit?limit=100"

The endpoint returns the newest audit records for the exact federated_trust_rotation:$ROTATION_ID resource. Records include actor, request ID, action, previous/next phase, timestamp, and committed Raft log index. Each record also includes an `outcome` (`committed`, `failed`, or `rejected`) and optional bounded `details`. Successful lifecycle transitions are recorded atomically with their state mutation. Failed or rejected operator API operations are recorded by a separate audit-only Raft command: this preserves the current rotation state while assigning the audit record its actual committed Raft index. The original operator request ID and authenticated actor are retained. If the audit-only Raft proposal itself cannot commit, the recovery API logs the request ID and returns `503` rather than reporting a normal success; it does not fabricate a local record or index. The operator must inspect bilateral state and the Raft audit stream before retrying.

## Prometheus metrics

The authenticated /metrics endpoint exports:

- dataspool_federation_trust_rotations{phase} — rotation count by lifecycle phase.
- dataspool_federation_trust_rotation_stalled — locally persisted recoverable transitions beyond the phase-specific threshold (60s staging, 15s activation/recovery, 30s rollback, 60s post-deadline retirement). This aggregate metric uses the local durable record; the bilateral `/diagnostics` response is authoritative for operator decisions.
- dataspool_federation_trust_rotation_recovery_required — rotations requiring forward recovery.
- dataspool_federation_trust_rotation_errors — rotations with a persisted last error.
- dataspool_federation_trust_rotation_last_error{rotation_id} — per-rotation persisted-error indicator.
- dataspool_federation_trust_rotation_age_seconds{rotation_id,phase} — total time since rotation creation.
- dataspool_federation_trust_rotation_phase_age_seconds{rotation_id,phase} — time spent in the current phase.
- dataspool_federation_trust_rotation_overlap_remaining_seconds{rotation_id,phase} — remaining overlap for each rotation in Overlap or Retiring. The deadline is the later of the two persisted bilateral expiries, so zero means both sides' old-CA overlap windows have elapsed; the metric is omitted if either committed expiry is missing.
- dataspool_federation_trust_rotation_recovery_attempts_total / `...recovery_failures_total` — distinct persisted recovery request IDs and the subset that failed or were rejected. Successful manual recoveries are audited explicitly; background reconciliation successes are audited when they advance the persisted revision, and each failed reconciliation retry is recorded separately.
- dataspool_federation_trust_rotation_duration_seconds{rotation_id,terminal_state} — stable total duration for Completed and RolledBack rotations, calculated from persisted creation and terminal update timestamps. Active rotations continue to use `...age_seconds`.
- dataspool_federation_trust_rotation_terminal_duration_seconds_sum / `..._count` — aggregate duration sum and terminal rotation count, both rebuilt from persisted terminal records.
- dataspool_federation_trust_rotation_phase_operations_total, `...phase_failures_total`, and `...phase_failure_ratio`{phase} — distinct audited request IDs per phase aggregated across rotations. The corresponding `...phase_operations_by_rotation_total`, `...phase_failures_by_rotation_total`, and `...phase_failure_ratio_by_rotation` series carry `{rotation_id,phase}` labels. The failure ratio is `distinct failed/rejected request IDs / distinct observed request IDs` for that operation category. Replayed audit records with the same request ID are counted once; a request that failed and later succeeded still records that a failure occurred.

All history-derived values are recomputed from the replicated audit stream at scrape time. The implementation scans the audit keyspace once per scrape, groups rotation audit events by resource ID (including failed create attempts that never produced a rotation record), and uses request-ID sets to deduplicate replayed outcomes. These metrics survive process restart and do not depend on in-memory counters. Append-only event counts are exported as counters rebuilt from durable data; durations, ratios, and per-rotation snapshots are gauges. Counts include only audit events that successfully committed to Raft; if an audit-only proposal cannot commit, the service records an error log and that event is absent from derived counts. Legacy audit events from releases that only recorded the generic `advance` action are retained in the `lifecycle` phase bucket because their exact operation cannot be reconstructed reliably.

The ActivationBarrier and AwaitingDeployment phases are intentionally reported separately from stalled transitions because they may be waiting for explicit operator action or external certificate deployment.

## Alert rules

Load `deploy/prometheus/federation-trust-rotation-alerts.yml` into the Prometheus rule files and validate it with `promtool check rules` before enabling paging. The rules assume the authenticated Dataspool `/metrics` endpoint is scraped successfully and the scrape interval is no longer than 30 seconds. Alert labels include `service=dataspool` and `component=federation-trust-rotation`; every alert includes a runbook link.

| Alert | Trigger / debounce | Severity | Operator action |
| --- | --- | --- | --- |
| `DataspoolFederationTrustRotationStalled` | Aggregate phase-aware stalled count is nonzero for 1 minute | warning | Identify the rotation, inspect bilateral diagnostics and audit, then use only the recommended constrained recovery action |
| `DataspoolFederationTrustRotationNeedsForwardRecovery` | Persisted `RecoveryRequired` count is nonzero for 30 seconds | critical | Activation is irreversible; restore peer connectivity and complete forward recovery, never roll back |
| `DataspoolFederationTrustRotationRecoveryFailed` | A new durable recovery failure appears in the last 15 minutes, held for 1 minute | warning | Inspect the failed audit event and peer/Raft error before retrying |
| `DataspoolFederationTrustRotationOverlapExpiring` | Later bilateral expiry is between 1 and 6 hours, held for 5 minutes | warning | Verify new certificates and both peers; prepare retirement without shortening overlap |
| `DataspoolFederationTrustRotationOverlapCritical` | Later bilateral expiry is within 1 hour, held for 1 minute | critical | Restore peer reachability and prepare safe retirement; never remove the old CA early |
| `DataspoolFederationTrustRotationRetirementOverdue` | Expiry is zero and phase age exceeds 5 minutes, held for 2 minutes | critical | Inspect both persisted records; use `retire_both` only when bilateral diagnostics recommend it |
| `DataspoolFederationTrustRotationExpiryMissing` | Overlap/Retiring has no bilateral expiry metric for 2 minutes | critical | Treat as unsafe; do not retire either CA and compare both Raft records |
| `DataspoolFederationTrustRotationBilateralMismatch` | Bilateral state alignment is false for 3 minutes while the peer probe succeeds | critical | Inspect phase/revision, fingerprints, expiry and acknowledgements; transient commit windows are debounced |
| `DataspoolFederationTrustRotationBilateralDiagnosticsUnavailable` | Peer diagnostics probe fails for 2 minutes | warning | Check peer gRPC/mTLS, registration and Raft availability; unavailable is not aligned |
| `DataspoolFederationTrustRotationAwaitingOperator` | ActivationBarrier phase age exceeds 15 minutes, held for 5 minutes | warning | Review deployment evidence and explicitly authorize activation or perform safe pre-activation rollback |

Recovery failures use `increase(...recovery_failures_total[15m])`, not a raw `> 0` check: the metric is reconstructed from the append-only Raft audit stream and therefore retains historical failures across restarts. The old `last_error` gauge is intentionally not paged on because a persisted historical error can remain after the underlying condition has recovered.

The bilateral metrics `...bilateral_diagnostics_available` and `...bilateral_state_aligned` are emitted per active rotation. The metrics probe reads both Raft views without scanning audit history, runs with at most eight concurrent peer requests, and applies a two-second timeout per request. Terminal rotations are excluded from peer probes to avoid repeatedly querying immutable historical records. A failed or timed-out probe emits availability `0` and omits the alignment sample; it never reports unavailable state as aligned. If the coordinator is not configured, availability is `0` for each known rotation. The `/diagnostics` endpoint remains the authoritative operator view and includes the audit-derived recovery guidance.

`RetirementOverdue` deliberately waits until the later persisted expiry is zero and the rotation has remained in Overlap/Retiring for at least five minutes, avoiding an alert merely because the overlap window has just elapsed. `ExpiryMissing` is separate because the absence of either persisted expiry must block retirement, not be interpreted as an elapsed deadline. `BilateralMismatch` waits three minutes to absorb ordinary short-lived cross-cluster commit windows; the alert must never trigger an automatic recovery action.

Example validation:

    promtool check rules deploy/prometheus/federation-trust-rotation-alerts.yml
    promtool test rules deploy/prometheus/federation-trust-rotation-alerts.test.yml

The process E2E workflow runs both commands before the six-member CA lifecycle suite. The unit test suite injects metric samples for local quorum loss, peer transport outage, peer quorum loss while transport remains available, and manual intervention, and verifies the corresponding alert labels/annotations.

## Query rotation status

The existing collection and single-rotation endpoints remain the canonical status APIs:

    curl -sS -H "Authorization: Bearer $DATASPOOL_ADMIN_TOKEN" \
      "http://127.0.0.1:8080/api/v1/federation/trust-rotations?phase=overlap&peer_cluster_id=target&limit=50&offset=0"

The collection response remains a JSON array for compatibility. Results are ordered by most recently updated first. Supported phase filters are staging, awaiting_deployment, activation_barrier, activating, recovery_required, overlap, retiring, completed, rolling_back, and rolled_back. The default page size is 100 and the maximum is 500.

    curl -sS -H "Authorization: Bearer $DATASPOOL_ADMIN_TOKEN" \
      "http://127.0.0.1:8080/api/v1/federation/trust-rotations/$ROTATION_ID"

This single-resource endpoint returns the local durable rotation record. Use the existing /diagnostics endpoint when bilateral Raft state, peer certificate fingerprints, expiry drift, and safety violations are required. A peer read failure is returned as a gateway error; the API does not silently downgrade a bilateral query to local-only data.

## Operator recovery UI

Open `http://127.0.0.1:8080/admin/trust-rotations` from the trusted admin network. The page itself is a static shell; all data requests require a bearer token. Configure individual credentials with `DATASPOOL_ADMIN_OPERATORS` as a JSON object mapping immutable operator IDs to unique high-entropy `{ "role": "...", "token": "..." }` entries (each token at least 32 bytes), for example `{"oncall-platform":{"role":"operator","token":"<token-1>"},"security-duty":{"role":"approver","token":"<token-2>"},"audit":{"role":"auditor","token":"<token-3>"}}`. Legacy string entries remain supported and map to `admin`. The UI calls `GET /api/v1/session` after authentication and displays the actor identity and role resolved by the server. The authenticated actor is derived from the matching bearer credential; any caller-supplied `X-Dataspool-Actor` header is overwritten by the authentication middleware and cannot choose the audit identity. The legacy `DATASPOOL_ADMIN_TOKEN` remains supported as a single `admin` principal for compatibility, but it cannot distinguish individual operators. Prefer per-operator credentials in production and rotate/revoke them through deployment secret management.

The registry uses the dedicated `GET /api/v1/federation/trust-rotations/operator-view` projection. It intentionally omits both CA bundle PEM fields and exposes only public fingerprints, lifecycle flags, revisions and expiry metadata. Each visible row loads bilateral diagnostics with bounded client concurrency. Selecting a rotation loads the authoritative bilateral view and up to 100 audit events, including actor, request ID, outcome and committed Raft index.

The UI enables recovery only when `recommended_action` is automatically recoverable, `automated_recovery_safe` is true, and `safety_violations` is empty. An operator must type the exact rotation ID and confirm the operation. The browser submits only `request_id` and the observed `expected_action` to the existing `POST /recover` endpoint. The server independently re-reads bilateral diagnostics and remains the sole authority; stale or unsafe submissions are rejected and audited. A successful lifecycle transition is not reported as a fully successful operator request unless its explicit `committed` outcome event is appended to both Raft audit logs. Both records share the same deterministic audit ID, authenticated operator, request ID, action and outcome, while each cluster assigns its own log index. If either audit append fails, the API returns `503` with an indeterminate-outcome message. Replaying the same request ID and authenticated operator repairs the missing audit copy idempotently; it does not execute the lifecycle transition again.

If either side has committed `ActivationBarrier`, the UI displays an irreversible-boundary warning and never offers rollback. The server-side coordinator remains authoritative even if a browser is stale, modified or bypassed. The UI does not call deployment-ready, authorize-activation, activate, retire or rollback endpoints.

## Live deployment smoke check

After building the deployable binary, run `scripts/smoke_trust_rotation_deployment.sh`. It starts an isolated one-node Raft Dataspool process with a temporary self-signed CA/server certificate, enables the real mTLS gRPC listener and federation coordinator, and verifies the HTTP operator UI, anonymous rejection, per-operator bearer authentication, actor-header spoofing resistance, sanitized registry, and `Cache-Control: no-store`. It then sends a deliberately invalid recovery request and reads back the failure event from the live Raft audit endpoint, checking the authenticated actor, request ID, outcome and nonzero committed log index. It repeats the same failed request ID and verifies that the audit projection contains one idempotently recorded event; a second operator credential is also checked to resolve to a distinct server-side actor. Finally, Headless Chrome opens the live page, enters the operator token, follows the real `/api/v1/session` and sanitized registry requests, and verifies the authenticated actor and rendered empty-list state. This validates the browser-to-server authentication and rendering path rather than only parsing the page JavaScript. The smoke test does not create or mutate a real certificate rotation. The federation process E2E suite additionally starts two three-member Raft groups with distinct Source and Target CA roots, seeds a bilateral ActivationBarrier, performs the constrained recovery through Headless Chrome, kills the Source API/Raft process after both outcome audit commits but before the HTTP response, restarts that member on its persistent Raft/RocksDB directory, and verifies the refreshed browser state plus matching operator outcome records in both independent Raft audit streams. A separate six-process negative test seeds an asymmetric barrier (Source committed, Target uncommitted), invokes the real process coordinator, and verifies on all six replicas that activation is rejected, both activation expiries remain absent, and neither peer CA registry has promoted the staged bundle. The Coordinator Activate-ACK recovery E2E also uses independent Source and Target CA roots for all six Raft gRPC servers and the restarted coordinator process. It verifies each direction with the opposite cluster's client identity, rejects each wrong server root, injects a lost Source Activate ACK and a lost Target Activate ACK, SIGKILLs all six Raft members, restarts them from their original RocksDB/Raft directories, and proves forward recovery plus a second idempotent coordinator replay leave both clusters in Overlap with the original absolute expiry unchanged.

The legacy `DATASPOOL_ADMIN_TOKEN` mode maps all requests to the `admin` principal and therefore cannot provide individual attribution. Production deployments should use distinct `DATASPOOL_ADMIN_OPERATORS` tokens and protect the UI/API with TLS and network access controls. Tokens are deployment secrets; never commit the JSON value to configuration files.

## Confirm a manual recovery

The existing POST /recover endpoint now requires the action observed in the latest diagnostics:

    curl -sS -X POST \
      -H "Authorization: Bearer $DATASPOOL_ADMIN_TOKEN" \
      -H 'Content-Type: application/json' \
      -d '{"request_id":"operator-recovery-20261128-02","expected_action":"forward_recovery"}' \
      "http://127.0.0.1:8080/api/v1/federation/trust-rotations/$ROTATION_ID/recover"

The request is rejected with HTTP 409 if the expected action is stale, automated recovery is not safe, or either cluster reports a safety violation. The coordinator independently re-reads bilateral diagnostics and checks the expected action before acting, so a stale operator view cannot authorize a different recovery path. The response contains both the before and after bilateral diagnostics. The operator identity is resolved from the bearer token by the server authentication middleware; `X-Dataspool-Actor` is overwritten and never trusted as an identity source. `GET /api/v1/session` returns the authenticated actor used by the UI. The request ID is included in replicated lifecycle audit events.

Manual recovery cannot select an arbitrary transition. It cannot force rollback after activation, authorize activation while deployment readiness is missing, or retire a CA before the persisted overlap deadline. If diagnostics recommend await_operator or manual_intervention_required, the recovery endpoint refuses the request.


## Phase 2.9.5 production controls

### Audit retention, pagination and archive

The backward-compatible `/audit` endpoint continues returning a JSON array. `/api/v1/audit/page` and `/api/v1/federation/trust-rotations/{rotation_id}/audit/archive` use an exclusive `before_log_index` cursor and return `{events,next_before_log_index,sha256}`; each page is capped at 200 events and carries the SHA-256 of its canonical JSON event array. Keep source cluster ID with every page because the two Raft index spaces are independent.

Phase 2.9.6 adds a Raft-committed retention protocol. It deletes only archived `audit:*` payloads; `control_request:*` idempotency tombstones and archive proofs are deliberately retained. Never delete these records directly from RocksDB. Retention is opt-in per cluster pair and must be enabled on both clusters before production CA lifecycle operations are allowed to proceed under the policy. A cluster may maintain independent policies for multiple peers; every enabled peer policy must have a current matching checkpoint and mTLS acknowledgement before any CA lifecycle operation is accepted.

For each source cluster, the archive collector must upload every event in the new range to WORM/object-lock storage, persist a manifest, and calculate a cumulative digest. Let `W` be the previous checkpoint watermark (zero initially), `D` the previous cumulative digest (64 zeroes initially), and `E` the ascending canonical JSON array of events with `W < log_index <= N`. Compute `S = SHA256(serde_json(E))` and `D_new = SHA256(UTF8(D + ":" + hex(S)))`. This chained digest commits the entire archive prefix even after earlier online events are pruned. Re-fetch the boundary page after interruption and deduplicate by `(source_cluster_id, log_index)`.

Commit the local checkpoint only after the WORM object and manifest are durable:

    curl -fsS -X POST -H "Authorization: Bearer $DATASPOOL_APPROVER_TOKEN" \
      -H 'Content-Type: application/json' \
      -d '{"source_cluster_id":"cluster-a","through_log_index":12345,"sha256":"<D_new>","manifest_id":"https://archive.example/manifests/cluster-a/manifest-12345.json?versionId=<manifest-version-id>","request_id":"archive-checkpoint-12345"}' \
      http://127.0.0.1:8080/api/v1/audit/retention/checkpoint

For the peer proof, the receiving cluster first commits its own checkpoint with `source_cluster_id` set to the exporting peer's ID (this is a different Raft index space). Then, on the receiving cluster, submit the peer attestation:

    curl -fsS -X POST -H "Authorization: Bearer $DATASPOOL_APPROVER_TOKEN" \
      -H 'Content-Type: application/json' \
      -d '{"source_cluster_id":"cluster-a","through_log_index":12345,"sha256":"<D_new>","manifest_id":"https://archive.example/manifests/cluster-a/manifest-12345.json?versionId=<manifest-version-id>","request_id":"peer-ack-cluster-a-12345"}' \
      http://127.0.0.1:8080/api/v1/audit/retention/peer-ack

The receiving cluster's scheduled verifier independently checks the imported source checkpoint's WORM manifest and every object. After the report is committed in Raft, it calls the source cluster's `TaskService.AcknowledgeAuditArchive` RPC over pinned mTLS. The source verifies the registered mTLS peer identity and commits the acknowledgement in its own Raft log, retaining the peer's committed Raft index as evidence. `FederatedTrustRotationCoordinator::acknowledge_peer_audit_archive` and `GrpcClient::acknowledge_remote_audit_archive` implement this flow. The manual peer-ack endpoint remains available for controlled recovery, but it refuses to attest unless the local object-level verification is fresh and matches the imported checkpoint. Repeat in the opposite direction; each cluster must have its own local checkpoint and peer-mTLS acknowledgement before enabling retention:

    curl -fsS -X POST -H "Authorization: Bearer $DATASPOOL_APPROVER_TOKEN" \
      -H 'Content-Type: application/json' \
      -d '{"local_cluster_id":"cluster-a","peer_cluster_id":"cluster-b","request_id":"enable-audit-retention-a-b"}' \
      http://127.0.0.1:8080/api/v1/audit/retention/enable

Once enabled, prune only through a watermark covered by every configured peer's exact matching local checkpoint, fresh WORM verification and mTLS acknowledgement. The effective prune limit is the minimum peer watermark; one fast peer cannot authorize deletion ahead of a slower peer:

    curl -fsS -X POST -H "Authorization: Bearer $DATASPOOL_APPROVER_TOKEN" \
      -H 'Content-Type: application/json' \
      -d '{"source_cluster_id":"cluster-a","peer_cluster_id":"cluster-b","through_log_index":12345,"request_id":"prune-audit-through-12345"}' \
      http://127.0.0.1:8080/api/v1/audit/retention/prune

`GET /api/v1/audit/retention/{source_cluster_id}?peer_cluster_id=...` reports the local checkpoint, imported peer checkpoints, peer ACKs, retention policies and verification reports. Supplying `peer_cluster_id` narrows the policy/ACK view; omitting it returns every configured peer for that source cluster. `GET /api/v1/audit/retention/verifications` returns the durable verification history. A missing or mismatched proof blocks pruning. With multiple configured peers, a prune request is accepted only when every peer has a fresh matching local WORM verification and mTLS acknowledgement; the effective prune watermark is bounded by the minimum peer watermark, never by the fastest peer. After policy enablement, any new business audit event beyond the checkpoint also blocks CA Stage/Activate/Retire/Rollback until both sides advance, verify and acknowledge the archive watermark. Checkpoint/ack/prune bookkeeping events are themselves retained in Raft metadata and do not create an infinite archive-watermark loop. The external collector remains responsible for uploading archive objects, applying S3 Object Lock Compliance, and publishing the immutable manifest; Dataspool independently verifies the manifest, object digests, sizes and lock metadata before accepting the peer acknowledgement.

Example page/export loop:

    curl -fsS -H "Authorization: Bearer $DATASPOOL_ADMIN_TOKEN" \
      "http://127.0.0.1:8080/api/v1/federation/trust-rotations/$ROTATION_ID/audit/archive?limit=200"

Run the export independently against both clusters; the two Raft log-index spaces are not interchangeable. The UI uses `/audit/page`; the `/audit` array endpoint remains available for older clients. Continue with `&before_log_index=<next_before_log_index>` until it is null. The UI's Load older events control uses the same cursor and displays the digest for each page. A digest proves page integrity, not origin authenticity; preserve the authenticated endpoint identity, cluster ID, retrieval timestamp, and signed archive manifest in the external archive system.

### Role separation and manual handoff

`DlqApi::new_with_operator_roles` accepts `(actor, role, token)` credentials. Supported roles are `auditor` (GET only), `operator` (routine mutations but no safety approvals), `approver` (read access plus activation authorization, retirement, and manual handoff), and `admin` (all operations). Tokens remain server-side secrets; actor and role are resolved from the bearer credential, never from caller headers. Use distinct credentials and identities for operator and approver duties; the legacy `new_with_operators` constructor deliberately maps credentials to `admin` for backward compatibility and therefore does not enforce separation of duties. Manual handoff remains audit-only: it cannot modify phase, CA material, expiry, or bypass bilateral quorum. Approval is attributed to the authenticated approver and is revision-bound by the coordinator. For regulated environments, require an external change-management approval before issuing the approver credential; the service does not claim to implement an external ticketing system.

### Audit archive compliance and automated verification

Phase 2.9.7 adds a leader-elected verifier. Every configured peer retention policy is checked on the leader at the configured interval (default 3,600 seconds, minimum 60 seconds). The verifier reads the checkpoint's immutable manifest URL, checks the manifest's own S3 Object Lock metadata, validates its source cluster, watermark and cumulative audit digest, then downloads every listed object and checks exact byte length and SHA-256. Both the manifest and every object must return `x-amz-object-lock-mode: COMPLIANCE` and an `x-amz-object-lock-retain-until-date` at least 30 days in the future by default. Set `DATASPOOL_AUDIT_ARCHIVE_MIN_RETENTION_SECS` to enforce a longer minimum. The configured HTTPS archive origin is a trusted component and must pass through actual S3 `GetObject` Object Lock headers; Dataspool validates those response headers but does not independently query the AWS control plane or prove that a gateway did not fabricate them. Use a directly trusted S3-compatible endpoint or independently audit the gateway's AWS IAM/API path. Governance mode is not accepted. Primary S3 object URLs must share the manifest origin; redirects, URL-embedded credentials, non-HTTPS remote URLs, oversized manifests/objects and cross-origin primary-object references are rejected. The separate GCS replica URLs are accepted only by the independent auditor and must use pinned GCS generations.

The manifest JSON contract is:

    {
      "version": 1,
      "source_cluster_id": "cluster-a",
      "through_log_index": 12345,
      "sha256": "<cumulative-audit-chain-sha256>",
      "objects": [
        {
          "url": "https://archive.example/objects/cluster-a/segment-12345.jsonl?versionId=<object-version-id>",
          "sha256": "<object-sha256>",
          "size_bytes": 123456,
          "immutable": true,
          "replica_urls": [
            "https://storage.googleapis.com/audit-archive/objects/cluster-a/segment-12345.jsonl?generation=<gcs-generation>"
          ]
        }
      ]
    }

`manifest_id` in the Raft checkpoint must be the HTTPS URL of this manifest and must include exactly one non-null S3 `versionId` query parameter. Every object URL in the manifest must also pin exactly one non-null `versionId`. This is essential: Object Lock protects an object version but does not prevent a writer from creating a newer version at the same key; pinning the version prevents a later manifest/object version from silently replacing the one committed in Raft. A GET of the pinned S3 manifest and each primary S3 object must expose the active Object Lock response headers. `replica_urls` is reserved for the independent attestor's GCS mirror and is verified using GCP control-plane credentials, not by the local S3 verifier. Optional archive gateway bearer authentication is configured with `DATASPOOL_AUDIT_ARCHIVE_BEARER_TOKEN`; do not embed credentials in URLs. `DATASPOOL_AUDIT_ARCHIVE_VERIFY_INTERVAL_SECS` controls the interval. The verifier runs only on the current Raft leader, records each result with `RecordAuditArchiveVerification` as a Raft command and emits an `audit.archive_verification` event. The report retains object count, verified bytes, missing/tampered count and elapsed time. The GET endpoint `/api/v1/audit/retention/verifications` returns the durable reports.

The receiver also verifies the remote peer's checkpointed stream from its own storage. Only after that independent object-level verification succeeds does it automatically call the peer coordinator over pinned mTLS to advance the source cluster's peer acknowledgement. This makes ACK replay safe and repeatable. The verifier runs hourly by default, while an unchanged ACK is refreshed only after 12 hours; the lifecycle freshness gate is 24 hours, leaving recovery margin without rewriting the ACK and external anchor on every scan. The external collector remains responsible for uploading the next archive segment and committing its checkpoint through `POST /api/v1/audit/retention/checkpoint`; Dataspool never invents or advances a watermark beyond a durable manifest supplied by that collector.

Retention enablement, pruning and CA lifecycle writes all require a matching checkpoint, a recent mTLS peer acknowledgement, and a successful object-level verification for every configured peer. A missing object, altered digest/size, absent Compliance lock, stale report, watermark regression or unverified peer leaves the system fail-closed. Snapshot restore verifies checkpoint/ACK records against the external version-3 proof anchor. A legacy backup may lack object-level verification reports; it can be restored into quarantine, but CA lifecycle operations remain blocked until the scheduled verifier commits a fresh result after recovery. A legacy checkpoint whose manifest URL is not HTTPS/version-pinned will fail verification. It may be migrated to a new pinned manifest at the same watermark only if that old watermark has never been successfully verified or peer-acknowledged; otherwise publish a new checkpoint at a higher committed audit watermark and obtain fresh peer ACKs.

A dedicated weekly/manual GitHub Actions drill is defined in `.github/workflows/federated-dr-recovery-drill.yml`. It restores a backup using an independently exported retirement anchor, verifies that CA lifecycle writes remain gated until fresh WORM proof exists, then runs the two three-member Raft leader-kill/rejoin scenario and the independent-process bilateral certificate recovery scenario. Trigger it manually before production recovery exercises and after changes to snapshot, Raft membership, or trust-retirement code.

The retirement anchor endpoint now exports retired CA fingerprints, monotonic audit archive watermarks, and SHA-256 proof digests of each committed checkpoint, peer-ACK and enabled retention-policy record. Its canonical SHA-256 covers all three maps; this detects same-watermark manifest/record substitution, retention-policy removal and watermark rollback. Each Raft checkpoint/ACK commit advances the local non-snapshot watermark and record-proof anchors atomically with the replicated metadata; enabling a retention policy similarly anchors its exact peer-pair record. Export and retain the version-3 anchor in an independent WORM location after each archive checkpoint/peer-ACK advancement; full-cluster restore rejects any backup whose checkpoint or peer-ACK watermark is missing or lower than that anchor, even when the CA retirement fingerprints themselves are unchanged. A legacy version-1 and version-2 anchors are accepted only for snapshots without audit-retention policies; they are not sufficient for full-cluster DR of an audit-retention-enabled cluster. The repository script `scripts/export-federated-retirement-anchor.sh` fetches the version-3 anchor, validates its shape, writes it under a unique digest-based S3 key with Object Lock COMPLIANCE, requires a non-null S3 VersionId (bucket versioning must be enabled), and verifies the exact stored version with `HeadObject`. Run it from an external CronJob after each archive checkpoint, peer-ACK or retention-policy advancement (or at a shorter interval), using a dedicated auditor token and an IAM role scoped to the independent anchor bucket. Keep the returned bucket/key pointer in the recovery inventory. During restore, download that exact versioned object to `DATASPOOL_RETIREMENT_ANCHOR_FILE` (for example, `aws s3api get-object --bucket <bucket> --key <key> --version-id <version_id> /etc/dataspool/retirement-anchor.json`) and set `DATASPOOL_RETIREMENT_ANCHOR_SHA256` to the digest returned by the exporter, sourced from the independent recovery inventory. The restore path verifies this outer file digest before parsing the anchor's internal canonical digest. `DATASPOOL_DISASTER_RECOVERY=true` requires both the file and expected SHA-256. After the initial full-cluster restore is complete, unset `DATASPOOL_DISASTER_RECOVERY`, `DATASPOOL_RETIREMENT_ANCHOR_FILE` and `DATASPOOL_RETIREMENT_ANCHOR_SHA256` on the running cluster. The local non-snapshot anchors then protect ordinary Raft snapshot installs and member rejoin, while the independent WORM copy remains the source for the next full-cluster DR.

The following environment variables are optional (defaults shown):

    DATASPOOL_AUDIT_ARCHIVE_VERIFY_INTERVAL_SECS=3600
    DATASPOOL_AUDIT_ARCHIVE_MIN_RETENTION_SECS=2592000
    DATASPOOL_AUDIT_ARCHIVE_BEARER_TOKEN=<secret-if-required>
    DATASPOOL_DISASTER_RECOVERY=true
    DATASPOOL_RETIREMENT_ANCHOR_FILE=/etc/dataspool/retirement-anchor.json
    DATASPOOL_RETIREMENT_ANCHOR_SHA256=<sha256-from-independent-recovery-inventory>

Prometheus metrics include `dataspool_audit_archive_verification_status`, `..._age_seconds`, `..._duration_seconds`, `..._objects_checked`, `..._bytes_checked`, `..._missing_objects`, `..._tampered_objects`, `..._verification_missing`, `..._peer_ack_fresh`, `..._capacity_bytes`, `..._unarchived_oldest_seconds`, `..._prune_delay_seconds`, and `dataspool_dr_recovery_restore_duration_seconds`, `dataspool_dr_recovery_pending_unlock_age_seconds`, `dataspool_dr_recovery_unlock_duration_seconds`. The DR metrics measure external-anchor snapshot installation through the first successful CA lifecycle write after fresh bilateral verification. Alert rules are in `deploy/prometheus/federated-audit-compliance-alerts.yml`; validate and test them with:

    promtool check rules deploy/prometheus/federated-audit-compliance-alerts.yml
    promtool test rules deploy/prometheus/federated-audit-compliance-alerts.test.yml

### Phase 2.9.8: independent archive attestation and zero-trust recovery

The local Dataspool verifier remains a content-integrity check, not an independent proof of provider control-plane state. In zero-trust mode, configure a separately deployed archive auditor through `DATASPOOL_AUDIT_ATTESTOR_URL`. The auditor must use a separate cloud account/role, query each provider's control plane using its own credentials, and return a detached Ed25519 signature over the exact archive claims. Dataspool verifies the signature against the active Raft-managed auditor trust keys before committing a successful report. The signature binds source/peer identity, watermark, manifest URL, cumulative digest, object counts/bytes, verification time, auditor identity, provider/account inventory, versioning and Compliance lock counts, earliest retention expiry, and the control-plane verification assertion. A report without a valid signature cannot enable retention, peer ACK, pruning, or CA lifecycle operations when enforcement is enabled.

For backward-compatible rollout, signature enforcement is opt-in and defaults to disabled. Configure the attestor endpoint and runtime account, register and activate the auditor public key through the authenticated Raft trust-key API, then commit `attestation_required=true` with `PUT /api/v1/federation/auditor-trust-policy`. The environment switch is only a bootstrap fallback before the cluster has committed this policy value:

    DATASPOOL_AUDIT_ATTESTOR_URL=https://archive-auditor.example/v1/attest
    DATASPOOL_RUNTIME_CLOUD_ACCOUNT_ID=<dataspool-runtime-account-id>
    DATASPOOL_AUDIT_ATTESTOR_BEARER_TOKEN=<secret-if-required>
    # Optional bootstrap fallback only; the committed Raft policy is authoritative.
    DATASPOOL_AUDIT_ATTESTATION_REQUIRED=true

The auditor endpoint accepts the `AuditArchiveVerification` JSON report (with `independent_attestation: null`) and returns an `IndependentArchiveAttestation` JSON object. `storage_proofs` must contain at least two independently queried WORM replicas, covering either two distinct cloud accounts or two distinct providers. Each proof identifies provider, account, region and bucket; it must assert that every report object is versioned and Compliance-locked, the provider control plane was queried, and the earliest retention expiry exceeds `DATASPOOL_AUDIT_ARCHIVE_MIN_RETENTION_SECS`. The returned signature uses Ed25519 over canonical compact JSON serialization of the following ordered claims: domain `dataspool-independent-worm-attestation-v1`, version, source/peer cluster IDs, watermark, manifest URL, cumulative digest, verification timestamp, object/byte/immutable/missing/tampered counts, watermark regression flag, auditor identity, storage_proofs array and attested timestamp. The attestation envelope contains `version`, `key_id`, `signature` (base64), `auditor_identity`, `storage_proofs` and `attested_at_ms`. The public keys are registered in the Raft-managed trust store; never accept a public key supplied only by the attestor response. The attestor HTTP response is treated as an untrusted envelope until the Raft state machine verifies its signature against the active committed key. The auditor signing key must be held outside the Dataspool runtime account, preferably in a cloud KMS/HSM. Do not reuse the archive upload credential as the auditor identity.

For recovered Raft members, enable identity re-authentication before startup/rejoin:

    DATASPOOL_DR_MEMBER_REAUTH_REQUIRED=true
    DATASPOOL_RAFT_CLUSTER_ID=<expected-cluster-id>
    DATASPOOL_DR_MEMBER_ATTESTATION_FILE=/etc/dataspool/member-rejoin-attestation.json
    DATASPOOL_DR_MEMBER_CERTIFICATE_FILE=/etc/dataspool/node.crt
    DATASPOOL_MEMBER_ATTESTATION_TRUSTED_KEYS='{"recovery-identity-2026":"<base64-ed25519-public-key>"}'

The external identity authority signs a short-lived (maximum 15-minute) JSON assertion containing domain `dataspool-member-rejoin-v1`, version, exact Raft node ID, cluster ID, member identity, SHA-256 of the exact local TLS certificate file, issued/expiry timestamps and key ID. Dataspool verifies the signature, certificate fingerprint and all identity/time bindings before a recovered member is allowed to proceed through `prepare_join`; this check also runs for an existing member with a prior applied-state marker. Issue a fresh assertion per member and per recovery attempt. A copied token for another node, cluster, or expired session is rejected. Keep the identity authority's signing key and its cloud identity independent from the archive endpoint and Dataspool runtime.

The `dataspool_audit_attestation_required` and `dataspool_audit_archive_independent_attestation_valid{source_cluster_id,peer_cluster_id}` gauges expose the Raft-committed enforcement policy and per-report signature state. `DataspoolIndependentArchiveAttestationInvalid` fires when enforcement is on and the report has no valid independent signature. Public keys and revocations are replicated Raft records; do not distribute per-node trusted-key or revoked-key environment maps. Rotate keys by registering and activating the new public key through Raft, switching the auditor to the new key ID, waiting for fresh reports, then revoking the old key through Raft. The signature verifies provider-side assertions but does not itself replace independent provider IAM, CloudTrail/Audit Logs, bucket-policy review, or periodic restore tests.

### CA retirement invariant

Every successful local CA retirement adds the retired CA SHA-256 fingerprint to `FederatedCluster.retired_trust_bundle_fingerprints` before clearing the previous PEM/fingerprint/expiry. The tombstone is durable Raft application metadata, is included in snapshots and backup exports, and is never removed by log compaction. Staging rejects any candidate whose fingerprint appears in this tombstone list. Do not restore only the active CA fields or manually edit the registry: restore the complete Raft snapshot and its application metadata. During a backup/restore drill, verify that the retired fingerprint is present on every replica and that a Stage request using the retired CA is rejected after snapshot installation. The tombstone is monotonic. Snapshot exports carry a digest manifest for CA retirement tombstones and audit-retention metadata; installation refuses altered manifests, missing policy proofs, or business audit events newer than the bilateral archive watermark. Each existing node also retains a local restore anchor outside portable snapshots, so an internally consistent older backup cannot erase tombstones already observed by that node.

For full-cluster disaster recovery, export the independent restore anchor with `scripts/export-federated-retirement-anchor.sh` and store the returned S3 bucket/key/version ID plus SHA-256 in a recovery inventory separate from the Raft snapshot. Before restoring into a replacement cluster after all local RocksDB anchors have been lost, download that exact WORM-locked version to every node and set:

    DATASPOOL_DISASTER_RECOVERY=true
    DATASPOOL_RETIREMENT_ANCHOR_FILE=/etc/dataspool/retirement-anchor.json
    DATASPOOL_RETIREMENT_ANCHOR_SHA256=<sha256-from-independent-recovery-inventory>

Snapshot installation verifies the raw file SHA-256 against the independent inventory, verifies the anchor's internal version-3 canonical checksum, and refuses any snapshot that omits a retired fingerprint or moves an audit checkpoint/peer-ACK watermark backwards. Disaster-recovery mode fails closed if the file or expected digest is missing. Do not allow restored nodes to rejoin voting membership until the external anchor and snapshot agree.

### Fault drills

The alert rules now separately detect local quorum loss, peer gRPC unreachability, reachable peer without peer quorum, and manual-intervention-required. Run the following in an isolated environment with independent Source/Target CA roots and disposable Raft data:

1. Kill enough local Raft members to lose quorum. Confirm `local_quorum_available=0`, the local-quorum alert fires, and lifecycle/handoff writes return unavailable without changing expiry.
2. Block the mTLS peer route while keeping the local cluster healthy. Confirm `peer_reachable=0`, the PeerUnreachable alert fires, and no stale peer snapshot is treated as quorum-confirmed.
3. Keep peer gRPC reachable but isolate its Raft majority. Confirm `peer_reachable=1`, `peer_quorum_available=0`, and the PeerRaftQuorumLost alert fires.
4. Hold the outage beyond the manual-intervention threshold. Confirm the manual-intervention metric/alert, reject operator-role handoff, accept only the separately authenticated approver role, and verify the committed actor/request ID/revision in Raft audit.
5. Publish a test manifest referencing a missing object or an object version without active Compliance retention, and replay a lower archive watermark. Confirm failed verification is committed to the audit stream, the corresponding alerts fire, and pruning/CA lifecycle writes remain blocked.
6. Heal the partition, kill and replace leaders repeatedly on both clusters, replay the same recovery request ID and compare the two audit streams. The request must remain idempotent, lifecycle revision and absolute expiry must not drift, and neither cluster may retire CA material unilaterally.

The nightly federation chaos workflow already runs the six-process, two-three-member SIGKILL/leader-change rotation scenario with deterministic replay seeds and 90-day artifacts. Use `workflow_dispatch` to increase seeds/rounds for a release drill. Prometheus rule validation is `promtool check rules deploy/prometheus/federation-trust-rotation-alerts.yml`; load the rules only after this check succeeds.

### Phase 2.9.9: deployable independent auditor and AWS/GCP cross-cloud verification

The repository now includes a separately deployable `archive-attestor` binary and container under `deploy/archive-attestor/`. It is intentionally not part of the Dataspool server process. The auditor uses its own AWS SDK credential chain, verifies its AWS runtime account through STS, reads a separate GCP workload-identity token file, and signs claims through an AWS KMS asymmetric ED25519 key. Startup checks the KMS public key against the configured pinned raw Ed25519 public key; the private key is never loaded into the process.

The manifest schema now supports `replica_urls` (default empty for backwards-compatible deserialization). In enforced cross-cloud deployments, every object must carry one primary S3 URL pinned to a non-null `versionId` and exactly one GCS replica URL pinned to a numeric `generation`. The same manifest bytes must also exist as an immutable generation in GCS, configured by `DATASPOOL_ATTESTOR_GCP_MANIFEST_URL`. The auditor compares the S3 and GCS manifest bytes, checks the actual GCS bucket `projectNumber`, requires the bucket retention policy to be locked, verifies each object's generation/size/SHA-256 and retention expiration, and independently checks each S3 object's version, bucket owner, Object Lock `COMPLIANCE` mode, retain-until date, size and SHA-256. Each cloud must cover the entire manifest object set; partial replicas are rejected. API permission errors and missing/mismatched versions fail the request and produce no attestation.

Deploy using `deploy/archive-attestor/README.md` and `deploy/archive-attestor/compose.yml`. Register and activate the auditor's KMS public key through the Raft-managed trust-key API, set `DATASPOOL_AUDIT_ATTESTOR_URL=https://<tls-proxy>/v1/attest`, then commit `attestation_required=true` through the Raft-managed trust policy. `DATASPOOL_AUDIT_ATTESTATION_REQUIRED=true` is only a bootstrap fallback until the cluster policy is explicitly set. The attestor's own bearer token must match `DATASPOOL_AUDIT_ATTESTOR_BEARER_TOKEN`; never share its AWS/GCP credentials with Dataspool. AWS auditor, AWS archive, GCP auditor, GCP archive and Dataspool runtime identities must be independently provisioned. GCS project numbers are checked against bucket metadata; the GCP access-token file must be supplied by a workload-identity sidecar bound to the separately provisioned auditor principal.

The CI suite compiles the standalone binary and covers signature revocation/tampering, S3 version pin validation, GCS generation pin validation, content digest mismatch, and legacy manifest deserialization. The service's provider API paths are deliberately fail-closed, but no live AWS/GCP credentials or disposable cloud accounts are available in this repository session; therefore the five destructive cloud fault drills (IAM permission revocation, mutable-copy deletion, version/generation mismatch, signature tampering, and auditor-key revocation) have **not** been executed against real provider accounts here. Run the isolated-account drill in `deploy/archive-attestor/README.md` before treating production cross-cloud E2E as certified. For each negative case, capture both the non-success auditor response and the unchanged Raft archive watermark/CA lifecycle state. A deterministic local test or a successful container build is not evidence of a real cloud control-plane drill.

### Raft-managed independent auditor trust keys

Auditor key lifecycle is committed through the Dataspool Raft control plane. Register creates `Pending`; activation requires a separate authorized proposal; revocation is terminal. Each state transition is recorded with its Raft log index and operator identity. Use `GET /api/v1/federation/auditor-trust-keys` for a linearizable view and the corresponding register/activate/revoke endpoints for changes. Do not rely on per-node environment-variable trust maps for production lifecycle management. Key state is part of the replicated metadata snapshot, so snapshot installation and member catch-up restore revoked status as well as active keys.


## Auditor trust-key approval policy

Auditor keys are registered by an operator and remain `pending` for a five-minute default cooling-off interval. The cluster-wide `AuditorTrustPolicy` is itself Raft-managed and snapshot-persistent; an administrator can update it with `PUT /api/v1/federation/auditor-trust-policy` (`activation_cooldown_ms` from 1 second to 30 days, `require_distinct_approver`, and optional `attestation_required`). Once `attestation_required` is committed, it overrides per-node `DATASPOOL_AUDIT_ATTESTATION_REQUIRED`; before the first policy value is committed, that environment variable is used only as a bootstrap compatibility default. Enforcement is monotonic: once committed as `true`, it cannot be disabled through this policy API. Activation requires a separately authenticated `approver` or `admin` principal whose identity differs from the registering actor when the policy requires it. The committed key record preserves `registered_by`, `approved_by`, and `activation_not_before_ms`; these fields are replicated and included in snapshots. A key cannot be activated before its committed cooling-off deadline. The short five-second policy is used only by deterministic process-test fixtures.

Revocation remains a Raft write and therefore requires a live voting quorum. A partition without quorum cannot revoke or otherwise mutate trust state. When revocation commits, the same state-machine batch marks every stored `verified` archive report signed by that key as `failed`, records the revocation log index and invalidation count in the audit event, and prevents those historical reports from satisfying Archive ACK, CA lifecycle, or audit-retention gates. Re-verification requires a currently active auditor key and a new attestation.

The effective policy is returned as the `policy` field by `GET /api/v1/federation/auditor-trust-keys`. A policy increase also extends the activation deadline of already-pending keys; a policy decrease never shortens a deadline already committed into a key record.

Example policy update (admin credential only):

```bash
curl -X PUT "$DATASPOOL_URL/api/v1/federation/auditor-trust-policy" \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"activation_cooldown_ms":300000,"require_distinct_approver":true,"attestation_required":true,"request_id":"auditor-policy-2026-01"}'
```


### Phase 2.9.14: Auditor trust bootstrap and disaster-recovery anchor

The retirement-anchor API now emits version 4. In addition to CA retirement fingerprints and bilateral archive proofs, it includes a SHA-256 proof for every Raft-committed Auditor Trust Store key record (including `revoked` tombstones), the highest key/policy Raft log index, the last applied cluster Raft log index, and the exact committed policy digest. The digest covers `attestation_required`; a recovery snapshot cannot remove the policy, lower its Raft index, reactivate a revoked key, or substitute a key record without failing closed. Snapshot metadata also carries a trust-state digest and highest trust Raft index so corruption or omission is detected before installation.

Export version-4 anchors after every auditor key registration, activation, revocation, or policy change, and retain the exact S3 object version under Object Lock COMPLIANCE in the independent recovery account. The exporter rejects older anchor formats and validates the new trust proof fields. Full-cluster disaster recovery requires the exact externally inventoried anchor file and outer SHA-256; do not regenerate the anchor from the backup being restored. A version-1/2/3 anchor is insufficient when the snapshot contains auditor trust state. A clean recovery target must also use the version-4 anchor, even when the incoming snapshot is empty, so an old backup cannot establish a new trust root.

Initial auditor-root registration is an administrative ceremony: an authenticated `admin` registers the raw Ed25519 public key as `pending`; after the committed cooling-off period, a different authenticated admin/approver activates it. Registration, activation, and revocation endpoints reject non-admin callers, and the Raft policy enforces distinct approvers by default. Do not activate a key merely because it was included in an attestation response. Verify its KMS public key fingerprint and auditor identity through the independent deployment channel before the second operator approves it. Commit `attestation_required=true` before enabling production archive ACK or CA lifecycle operations.

The recovery anchor is a digest and rollback witness, not a substitute for a signed external inventory: protect the anchor pointer, exact S3 VersionId, and outer SHA-256 in the independent recovery account. The local restore path verifies the externally supplied digest and canonical anchor; loss of both the independent anchor and its inventory is an unrecoverable trust-root incident and must remain fail-closed.
