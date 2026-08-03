# Repository-Durable Recovery Implementation Plan

## Purpose and approval status

This document turns the approved repository-durable recovery direction into an
ordered implementation, migration, and verification plan. The objective is to
make complete-cluster recovery select an exact accepted Restic snapshot using
state that survives with the NFS repositories, rather than relying on source
PVC annotations or an unqualified Restic `latest` lookup.

The direction was approved on 2026-08-02. Phases 0 through 3 are complete. The
normal backup path creates an exact typed candidate, performs required
verification, and advances the repository commit and HEAD before source-PVC
finalization and cleanup. Retention and recovery selection remain assigned to
later phases.
[DESIGN.md](DESIGN.md) is the approved contract, while
[IMPLEMENTATION.md](IMPLEMENTATION.md) identifies the current rollout boundary.

This plan is separate from the completed behavior-preserving work in
[CLEANUP_IMPLEMENTATION_PLAN.md](CLEANUP_IMPLEMENTATION_PLAN.md) and the
unapproved questions in
[DESIGN_CHANGE_PROPOSALS.md](DESIGN_CHANGE_PROPOSALS.md).

## Overall status

| Phase | Description | Status |
| --- | --- | --- |
| 0 | Finalize the behavioral contract and decision gates | Complete |
| 1 | Introduce collision-free repository identity and record schemas | Complete |
| 2 | Add structured repository-state runner support | Complete |
| 3 | Separate candidate backup, verification, and repository commit | Complete |
| 4 | Move retention after acceptance and protect the committed snapshot | Not started |
| 5 | Register legacy repositories and provide a safe migration path | Not started |
| 6 | Restore exact committed snapshots after cluster-state loss | Not started |
| 7 | Complete integrated fault testing and operational documentation | Not started |
| 8 | Retire legacy compatibility or relocate legacy repositories | Deferred |

Allowed tracking values are `Not started`, `In progress`, `Blocked`,
`Complete`, and `Deferred`. Update the table and the progress log as phases
land; do not mark a phase complete until all of its acceptance criteria pass.

## Problem statement

The implementation that preceded this plan stored useful information in
Restic, but not enough authoritative recovery state:

- each backup uses the configured cluster as the Restic host and writes the
  namespace and PVC name as snapshot tags;
- a deterministic repository path is derived by concatenating namespace and
  PVC name with a hyphen;
- successful, failed, and verification-failed pipeline results are finalized
  on the source PVC; and
- bootstrap restore treats an existing readable repository as sufficient and
  restores Restic `latest` when the replacement PVC is empty.

This leaves four correctness gaps:

1. Restic tags are written but are not validated by bootstrap probe, automatic
   restore, explicit `latest` restore, or retention.
2. A snapshot can exist even when later retention, finalization, or restore
   verification fails. After Kubernetes state is lost, `latest` cannot
   distinguish that candidate from an accepted backup.
3. Retention runs before restore verification and can remove previously
   accepted snapshots before the replacement candidate is accepted.
4. `<namespace>-<pvc>` is not a collision-free repository key across
   namespaces.

The implementation must close all four gaps as one coordinated behavior
change. Adding tags alone, adding another PVC annotation, or changing only the
restore selector is insufficient.

## Goals

- Store a versioned repository identity and exact accepted-snapshot pointer on
  the same NFS storage as the Restic repository.
- Advance the accepted pointer only after the backup has completed and every
  verification required for that attempt has succeeded.
- Make a crash at any point resolve to either the prior accepted snapshot or
  the newly accepted snapshot, never an inferred in-between state.
- Make bootstrap restoration and the `latest` declarative selector resolve the
  exact repository-committed snapshot ID.
- Validate repository scope, namespace, PVC, Restic repository identity, and
  typed snapshot identity before automatic restoration.
- Run retention only after acceptance and refuse a retention plan that would
  remove the currently committed snapshot.
- Give new repositories a collision-free layout and provide explicit,
  rollback-aware handling for existing repositories.
- Preserve the current finite CronJob-driven CLI, exact Kubernetes ownership
  checks, bounded cleanup, structured runner outcomes, and concurrency
  accounting.

## Non-goals

- Backing up Kubernetes manifests, Secrets, CSI configuration, or application
  deployment state. Those remain externally managed prerequisites.
- Storing the Restic password beside or inside the encrypted repository.
- Turning repository records into authority to adopt, mutate, or delete
  Kubernetes resources.
- Introducing a CRD, long-running controller, database, or generic workflow
  engine.
- Automatically guessing which legacy snapshot was successful when neither a
  valid repository commit record nor a matching source-PVC finalization record
  exists.
- Treating creation time, directory modification time, logs, or Restic
  `latest` as an authoritative recovery identity.

## Durable-state boundaries

The finished design will have two deliberately separate durable-state domains.

### Kubernetes pipeline state

Kubernetes resources and source-PVC finalization metadata remain authoritative
for:

- reconstructing an interrupted in-cluster pipeline;
- proving Job, Pod, VolumeSnapshot, and derived-PVC ownership;
- authorizing normal or explicit cleanup; and
- retaining evidence for failed operations.

Repository metadata must never authorize Kubernetes adoption or deletion.

### Repository recovery state

The repository-side identity and commit records are authoritative for:

- locating the repository for a recreated logical PVC;
- selecting the exact accepted Restic snapshot after Kubernetes state loss;
- distinguishing an accepted snapshot from an uncommitted candidate; and
- carrying the last successful verification facts needed after PVC annotations
  disappear.

When both domains exist, exact snapshot ID, pipeline ID, source identity, and
verification facts must agree before successful in-cluster finalization. A
contradiction fails closed and preserves evidence.

## Target repository layout

New repositories will use a versioned, collision-free hierarchy. The proposed
logical layout is:

```text
/mnt/restic-nfs/
└── restic-k8s-backup/
    └── v2/
        └── <repository-scope>/
            └── <namespace>/
                └── <pvc>/
                    ├── repository/
                    │   ├── config
                    │   ├── data/
                    │   ├── index/
                    │   ├── keys/
                    │   └── snapshots/
                    └── metadata/
                        ├── repository.json
                        ├── HEAD.json
                        ├── commits/
                        │   └── <commit-id>.json
                        └── pending/
```

Kubernetes namespace and PVC names are safe individual path components and
cannot contain `/`, so nested components avoid the current hyphen ambiguity.
`repository-scope` is a new stable logical backup-domain identifier. It must be
path-safe and remain unchanged when a cluster is rebuilt. Separate live
clusters that share an NFS export use different scopes; a replacement cluster
uses the original scope.

The path resolver must be centralized and typed. No shell script or caller may
construct a repository path independently. Metadata records may identify a
supported layout kind, but they must not provide an arbitrary filesystem path,
contain `..`, or authorize symlink traversal.

### Repository scope decision

The implementation should add a `--repository-scope` CLI option and matching
Jsonnet field. The recommended migration default is the configured
`cluster-name` when that value passes the new path-component validation. An
invalid or missing scope must fail configuration validation before Kubernetes
clients or runner Jobs are created.

`cluster-name` remains the human-readable Restic host. Repository scope is the
stable storage identity and must not be derived from a Kubernetes cluster UID,
which would change during the disaster-recovery event this feature supports.

## Repository identity record

`metadata/repository.json` is an immutable, versioned binding between the
logical PVC and one Restic repository. An illustrative version 1 record is:

```json
{
  "version": 1,
  "repositoryScope": "homelab-primary",
  "namespace": "apps",
  "pvc": "postgres-data",
  "layout": "v2",
  "resticRepositoryId": "full-restic-repository-id",
  "createdAt": "2026-08-02T12:00:00Z"
}
```

Required behavior:

- Before first-time Restic initialization, publish a create-only initialization
  intent under `metadata/pending/` containing the expected scope and source.
- Create the identity record only after Restic initialization succeeds and the
  exact repository identity can be read back, then remove the initialization
  intent.
- Resume an interrupted initialization only when the intent is valid, the v2
  path is the exact expected path, and the observed Restic repository contains
  no snapshots or conflicting identity. A repository without either a valid
  identity or a valid initialization intent remains unregistered and fails
  closed.
- Use create-only semantics. If the file already exists, its parsed canonical
  content must match exactly; never overwrite a contradictory identity.
- Reject missing fields, unknown versions, unknown layouts, malformed values,
  a changed Restic repository ID, or a source/scope mismatch.
- Treat an existing Restic repository without a valid identity record as
  unregistered legacy state, not as an automatically safe recovery source.
- Keep the record free of credentials and application data.

## Accepted-backup records

Repository acceptance uses immutable commit records plus one atomically
replaceable exact pointer.

### Immutable commit record

After a candidate satisfies the configured acceptance policy, write
`metadata/commits/<commit-id>.json` using create-only semantics. A normal
pipeline can use its pipeline ID as its commit ID, while legacy registration
uses a distinct generated registration ID. An illustrative record is:

```json
{
  "version": 1,
  "repositoryScope": "homelab-primary",
  "namespace": "apps",
  "pvc": "postgres-data",
  "commitId": "20260802t120000.000000000z-0123456789abcdef",
  "backupPipelineId": "20260802t120000.000000000z-0123456789abcdef",
  "acceptanceMode": "pipeline-policy",
  "snapshotIdentityVersion": "typed-v1",
  "snapshotId": "full-restic-snapshot-id",
  "backupCompletedAt": "2026-08-02T12:05:00Z",
  "acceptedAt": "2026-08-02T12:08:00Z",
  "verification": {
    "status": "succeeded",
    "completedAt": "2026-08-02T12:08:00Z"
  }
}
```

For normal pipeline commits, `verification.status` must distinguish at least:

- `succeeded`: verification was required for this attempt and succeeded;
- `not-required`: verification was not due under the configured policy; and
- no commit: verification was required but failed, was not observable, or did
  not complete.

A failed, unknown, or unsupported verification outcome must never appear in a
normal pipeline commit. An explicitly registered legacy snapshot uses a
different `acceptanceMode` and may record `not-recorded-legacy`; that exception
is allowed only through the audited maintenance command described below and is
never inferred by a scheduled workflow.

### Exact accepted pointer

`metadata/HEAD.json` points to one immutable commit and repeats enough identity
to detect a misplaced or contradictory record:

```json
{
  "version": 1,
  "generation": 17,
  "commitId": "20260802t120000.000000000z-0123456789abcdef",
  "snapshotId": "full-restic-snapshot-id",
  "commitSha256": "sha256-of-canonical-commit-record",
  "latestSuccessfulVerification": {
    "commitId": "20260726t120000.000000000z-fedcba9876543210",
    "completedAt": "2026-07-26T12:08:00Z"
  }
}
```

When the current commit is verified, HEAD updates
`latestSuccessfulVerification` to that commit. When verification is not due,
the new HEAD carries forward the prior validated value unchanged. This lets a
replacement cluster reconstruct verification scheduling without treating a
pruned historical snapshot as the current restore target. The field is null
when no successful verification is recorded.

The HEAD update protocol must be crash-safe and idempotent:

1. Parse and validate the current repository identity and HEAD, if present.
2. Acquire the repository-metadata writer lock using an atomic same-filesystem
   primitive. Readers must not require the writer lock.
3. Write the immutable commit to a temporary file in the same metadata
   filesystem, flush it, and atomically publish it with create-only semantics.
4. Write the new HEAD to a same-directory temporary file, flush it, and replace
   HEAD with one atomic rename.
5. Read back HEAD and the selected commit, verify the canonical hash, and
   verify that both name the exact expected snapshot and source identity.
6. Release the writer lock.

If the process stops before the HEAD rename, the prior HEAD remains
authoritative. If it stops after the rename, the new HEAD is authoritative. An
orphan immutable commit is audit evidence but is never selected by timestamp,
filename ordering, or “newest wins.”

Stale writer locks must fail closed. Automatic age-based lock breaking is not
allowed; an explicit repair operation may remove a lock only after validating
its contents and proving that no matching active repository-state Job exists.

## Typed Restic snapshot identity

New backups will write typed tags at snapshot creation, for example:

```text
restic-k8s-backup:v1
scope:homelab-primary
namespace:apps
pvc:postgres-data
pipeline:20260802t120000.000000000z-0123456789abcdef
```

The exact spelling and length rules must be finalized in Phase 0 and enforced
in Go before a Job is rendered. During the compatibility window, new backups
may also retain the existing raw namespace and PVC tags for operator
familiarity, but only typed tags participate in machine validation.

Typed tags are identity evidence, not acceptance state. No post-verification
tag mutation is required, because changing Restic tags changes snapshot
identity. The commit record and HEAD carry acceptance state without changing
the verified snapshot ID.

Before committing or automatically restoring a snapshot, read that exact
snapshot's structured Restic metadata and require the expected scope,
namespace, PVC, and pipeline tags. Host may be recorded and checked for
operator diagnostics, but repository scope—not the current ephemeral cluster
instance—is the durable recovery boundary.

A registered `legacy-v1` repository is the only compatibility exception. Its
migration commit records a legacy snapshot-identity version, and recovery
validates the exact historical namespace/PVC tags captured during registration.
Every new snapshot written after registration must use typed-v1 identity.

## Target backup and acceptance lifecycle

The current single backup script combines candidate creation and destructive
retention. The target lifecycle separates those responsibilities.

Before entering the lifecycle below, a repository-inspection operation resolves
the exact locator and classifies it as new, valid v2, registered legacy,
unregistered legacy, or contradictory. Normal backup may initialize only a
truly absent v2 repository through the initialization-intent protocol. It must
not initialize over an existing directory, an unreadable repository, missing
identity metadata, or a legacy path. For an existing valid repository and a
PVC without trustworthy in-cluster history, the identity-aware empty-volume
safety check and bootstrap-restore decision run before any candidate backup.

```mermaid
stateDiagram-v2
    [*] --> CandidateBackup
    CandidateBackup --> CandidateFailed : Restic backup or ID capture fails
    CandidateBackup --> Verification : Exact candidate ID captured and verification due
    CandidateBackup --> RepositoryCommit : Exact candidate ID captured and verification not due
    Verification --> VerificationFailed : Restore or comparison fails
    Verification --> RepositoryCommit : Exact candidate verified
    RepositoryCommit --> CommitFailed : Identity or atomic commit fails
    RepositoryCommit --> PVCFinalization : HEAD names exact accepted candidate
    PVCFinalization --> PreserveEvidence : PVC patch fails
    PVCFinalization --> PipelineCleanup : PVC records same commit and snapshot
    PipelineCleanup --> RetentionMaintenance
    RetentionMaintenance --> [*] : Success or separately recorded maintenance failure
    CandidateFailed --> [*]
    VerificationFailed --> [*]
    CommitFailed --> [*]
    PreserveEvidence --> [*]
```

Required ordering and semantics:

1. The backup runner creates a candidate snapshot and captures its full exact
   ID. It does not run forget or prune.
2. If verification is due, the verifier restores and compares that exact
   candidate. Failure leaves HEAD unchanged, records `VerificationFailed` on
   the PVC, and preserves the existing Kubernetes evidence policy.
3. A repository-state runner validates the exact candidate and atomically
   writes its immutable commit and HEAD.
4. The orchestrator patches the source PVC with the same pipeline ID, commit
   ID, exact snapshot ID, acceptance status, and verification facts.
5. Only after source-PVC finalization succeeds may normal pipeline evidence be
   cleaned up.
6. Retention is a post-acceptance maintenance action. Its failure cannot revoke
   the already committed snapshot or cause a new backup to be reported as
   uncommitted.

If repository commit succeeds but source-PVC finalization fails, the completed
repository-state Job and Kubernetes pipeline artifacts remain. Restart must
read its structured outcome, prove it matches HEAD, retry the PVC patch, and
must not create another Restic backup.

## Retention behavior

Retention must become an independently observable post-acceptance stage.

Before executing a destructive retention policy, the runner must:

1. read and validate repository identity, HEAD, and the selected commit;
2. ask Restic for a structured dry-run retention plan constrained by the
   expected typed source identity;
3. prove the plan does not remove the exact HEAD snapshot;
4. fail without mutation if the plan is malformed, ambiguous, unfilterable, or
   includes the committed snapshot; and
5. execute the approved plan and verify that the HEAD snapshot remains
   discoverable afterward.

Retention failure is a maintenance failure, not retroactive backup failure.
The source PVC should retain successful backup/commit fields and separately
record the retention attempt and error. The orchestrator should return a
non-zero overall result so operators see the failure, but resumption must retry
or clean up only the maintenance stage and must never rerun the already
accepted backup because retention failed.

The exact retention retry policy and PVC projection keys are Phase 0 decision
gates. The default recommendation is one idempotent retry on the next scheduled
run, with the failed retention Job preserved until its structured outcome has
been durably projected.

## Disaster-recovery selection rules

Automatic recovery must use the following decision table.

| Repository state | Target PVC | Result |
| --- | --- | --- |
| No repository and no identity record | Empty | Normal mode may initialize a new repository; restore-only records `RepositoryMissing` |
| Valid identity, HEAD, commit, and exact Restic snapshot | Empty | Restore the exact HEAD snapshot ID |
| Valid identity, HEAD, commit, and exact Restic snapshot | Non-empty | Safety-lock rejection; no restore or backup |
| Repository exists but identity or HEAD is missing | Any | `RepositoryStateMissing`; no automatic `latest`, init, restore, or retention |
| Identity, HEAD, commit, tags, repository ID, or snapshot disagree | Any | `NeedsAttention`; preserve everything and report every contradiction |
| HEAD points to a missing Restic snapshot | Any | `NeedsAttention`; never fall back to another snapshot |
| Unregistered legacy repository exists | Any | `LegacyRepositoryRegistrationRequired`; no automatic selection |

For declarative restore:

- `latest` becomes a compatibility spelling for “the exact repository-committed
  HEAD snapshot,” not Restic's raw latest snapshot.
- A specific hexadecimal snapshot ID remains an intentional operator request.
  It must exist in the expected repository and pass source-identity validation,
  but it need not equal HEAD.
- Bootstrap restore never accepts an arbitrary exact ID from PVC annotations;
  it always uses validated HEAD.
- The Restore Job receives an already resolved full snapshot ID. Resolution is
  a structured repository-state operation and is never performed with shell
  text parsing or creation-time selection.

After restore, restore outcome metadata may still be finalized on the PVC. It
does not need to mutate Restic tags or HEAD, because restoring a snapshot does
not change which backup was accepted.

## Structured repository-state runner

Durable JSON and structured Restic output must be parsed and validated in Go.
Do not implement HEAD, commit, identity, migration, or retention-plan parsing
with `grep`, `sed`, shell interpolation, or untyped maps.

The recommended implementation is a small internal repository-state command
executed in a namespace-local Job that mounts the stable NFS PVC. It should
support typed operations such as:

- inspect/resolve recovery state;
- initialize repository identity after Restic initialization;
- commit an accepted snapshot;
- inspect and execute retention safely; and
- register or inspect legacy repositories.

The command must emit the existing versioned termination-result protocol
extended with stage-specific structured fields. Dynamic values arrive through
validated environment variables or mounted structured input, never interpolated
shell source.

Because snapshot and retention validation also require the Restic CLI, Phase 0
must finalize runner packaging. The recommended choice is a project-owned,
version-pinned runner image containing both the small Go helper and the pinned
Restic binary. The image version must be immutable, rendered by the canonical
runner-stage contract, and covered by the same upgrade policy as the current
Restic image. If a separate helper image is chosen instead, the plan must show
how both image identities, structured handoff, and restart validation remain
exact and reviewable.

All active candidate-backup, verification, repository-commit, restore,
repository-inspection, and retention Jobs must be included deliberately in
capacity accounting. Phase 0 must decide whether lightweight metadata-only
Jobs share the Restic capacity limit or use a separate fixed limit; the safest
initial behavior is to count every NFS/repository runner against the existing
limit.

## Legacy repository registration and migration

Existing repositories use `/mnt/restic-nfs/<namespace>-<pvc>` and do not have
repository identity or commit records. They must not be silently promoted from
raw Restic `latest`.

### Compatibility stage

The first compatible release should keep legacy repository data at its current
physical path so rollback to the prior binary remains possible. It creates the
new collision-free metadata hierarchy and records a constrained layout enum
such as `legacy-v1`; the path resolver calculates the legacy path from validated
namespace/PVC identity rather than reading an arbitrary path from JSON.

Only one logical repository identity may register a physical legacy path. A
global registration preflight must detect that `a-b/c` and `a/b-c` resolve to
the same legacy directory and reject both until an operator resolves the
ambiguity.

### Registration sources

Registration based on existing source-PVC state is permitted only when all of
the following are available and agree:

- a complete successful source-PVC finalization record;
- its exact full Restic snapshot ID;
- the exact snapshot still exists;
- the snapshot's legacy host/tags match the expected source;
- no other logical repository claims the physical path; and
- no active Job or Restic lock makes inspection uncertain.

Use an explicit `--register-legacy-repositories` maintenance mode with a
dry-run inventory before mutation. The mode writes repository identity, an
immutable migration commit, and HEAD; it does not create a backup, run
retention, or move repository data.

If the Kubernetes cluster has already been lost, an operator must inspect the
legacy repository and explicitly provide the full snapshot ID to register.
That is a break-glass recovery choice and must be clearly logged in the commit
record with a generated registration commit ID, the operator-selected exact
snapshot ID, `acceptanceMode=legacy-operator-selection`, and
`verification.status=not-recorded-legacy`. The tool must not suggest or default
to raw `latest`.

### Physical relocation

Moving a legacy Restic directory into the v2 hierarchy is deferred until the
compatibility release has been proven and rollback to legacy binaries is no
longer required. Phase 8 requires separate approval and an explicit migration
and rollback procedure. Until then, typed identity, unique registration, and
exact HEAD validation close the collision and wrong-restore risks without
moving repository data.

## Cross-cutting invariants

Every phase must preserve these properties:

- The application remains a finite CLI run from Kubernetes Jobs and CronJobs.
- Repository state selects recovery data but never authorizes Kubernetes
  ownership, adoption, mutation, or deletion.
- Exact full Restic snapshot IDs are carried through candidate, verification,
  commit, PVC finalization, retention, and restore outcomes.
- A candidate cannot become HEAD until all verification required for that
  attempt succeeds.
- A failed or uncertain verification leaves HEAD unchanged and never runs
  destructive retention for that candidate.
- No automatic process infers acceptance from Restic `latest`, time, logs,
  filenames, directory timestamps, or resource creation order.
- Unknown record versions, partial writes, contradictions, missing snapshots,
  ambiguous legacy mappings, and list/read failures fail closed.
- Repository paths come only from validated typed identity and supported layout
  enums.
- The Restic password remains in externally recreated Kubernetes Secret state
  and is never written to repository metadata.
- Source PVC data mounts stay read-only for candidate backup and verification.
- Active repository and Restic Jobs consume bounded capacity and remain
  reconstructable by exact Job/Pod UID.
- Source-PVC finalization still precedes cleanup of the Kubernetes evidence
  that proves the current pipeline result.
- Dynamic inputs remain validated environment values or structured files, not
  shell source.

## Phase 0: Finalize the behavioral contract and decision gates

### Scope

- Update [DESIGN.md](DESIGN.md) before implementation to define the dual
  durability domains, v2 repository identity, commit/HEAD semantics, lifecycle
  ordering, retention rules, recovery decision table, and legacy boundary.
- Reconcile the current statement that Kubernetes metadata is the durable
  pipeline state store with the new, narrower repository recovery authority.
- Approve exact JSON field names, enum values, tag spellings, scope validation,
  and maximum lengths.
- Decide runner packaging, image versioning, and capacity accounting.
- Decide retention maintenance status and retry projections on the PVC.
- Decide the explicit legacy registration CLI and break-glass audit fields.
- Define the accidental-corruption and malicious-storage threat boundaries for
  repository-adjacent metadata and decide whether authenticated records are
  required beyond exact authenticated Restic snapshot/tag validation.
- Document the NFS atomic-rename and flush assumptions that the supported
  storage must provide.

### Acceptance criteria

- No open decision can change record compatibility or lifecycle ordering after
  Phase 1 starts.
- `DESIGN.md` is internally consistent and identifies repository record
  versions as a public recovery contract.
- Unsupported storage semantics and upgrade boundaries are explicit.

## Phase 1: Collision-free identity and schemas

### Scope

- Add typed repository scope/source identity and one centralized resolver for
  v2 and registered legacy layouts.
- Add strict concrete Go types for repository identity, immutable commit, HEAD,
  initialization intent, and any lock or maintenance records.
- Implement canonical JSON serialization, hashing, parsing, validation, and
  unknown-version rejection.
- Add configuration and Jsonnet support for repository scope without changing
  runner behavior yet.
- Add typed tag construction and validation helpers.
- Prohibit symlinks, traversal, arbitrary record-supplied paths, and partial
  identifiers.

### Focused tests

- Round-trip every version 1 record and reject missing, extra-authoritative,
  malformed, contradictory, and unsupported-version fields.
- Prove `a-b/c` and `a/b-c` have distinct v2 paths.
- Prove invalid scope/path/tag values are rejected before Job creation.
- Prove canonical hashes are stable and a one-byte record mutation fails.
- Prove legacy locator collisions are detected across the full scope.

### Acceptance criteria

- One package owns every repository path and durable record.
- No behavior has switched to v2 reads or writes prematurely.
- Existing unit tests plus `go test ./...` and `go vet ./...` pass.

## Phase 2: Structured repository-state runner

### Scope

- Add the repository-state command and canonical Job stages/contracts.
- Package the helper with the pinned Restic runtime according to the Phase 0
  decision.
- Implement strict structured termination results for inspect, initialize,
  commit, and retention operations.
- Add atomic record publishing, idempotent readback, and fail-closed lock
  behavior.
- Validate exact Restic repository and snapshot identity through structured
  output.
- Extend discovery so resumption validates helper image/command/script,
  repository mounts, credentials when required, exact inputs, and result
  expectations from one stage contract.

### Focused tests

- Inject failure before commit publish, after commit publish, before HEAD
  rename, after HEAD rename, during readback, and during lock cleanup.
- Inject failure before Restic initialization, after initialization but before
  identity publication, and after identity publication but before intent
  cleanup.
- Prove every crash point selects the old or new HEAD, never an orphan commit.
- Prove repeated identical operations are idempotent and contradictions fail.
- Prove no runner accepts an arbitrary repository path or malformed JSON.
- Prove active helper Jobs consume the decided capacity and resume by exact UID.

### Acceptance criteria

- Durable records are never parsed or constructed with shell text tools.
- Repository-state Jobs have the same ownership, observation, and retention of
  terminal evidence as existing Restic Jobs.
- Runner image components use explicit version tags and avoid floating tags;
  base-image digest pinning is not required.

## Phase 3: Candidate, verification, and commit sequencing

**Status: Complete.** Review remediation and its final evidence are tracked in
[PHASE_3_REVIEW_REMEDIATION_PLAN.md](PHASE_3_REVIEW_REMEDIATION_PLAN.md).

### Scope

- Remove forget/prune from candidate backup execution.
- Require the backup runner to return the full exact candidate snapshot ID and
  typed identity.
- Calculate verification policy before commit and verify the exact candidate
  when due.
- Create a repository-commit stage only after candidate success and required
  verification success.
- Cross-check repository commit outcome, HEAD, source PVC, pipeline resources,
  and exact snapshot before PVC finalization.
- Extend pipeline reconstruction for active/completed commit stages and the
  partial states between repository commit and PVC finalization.
- Preserve failed-verification evidence and leave HEAD unchanged.

### Focused tests

- Candidate success plus verification failure leaves prior HEAD byte-for-byte
  unchanged and creates no retention Job.
- Commit success plus PVC patch failure preserves all proof and resumes only
  finalization.
- A contradictory HEAD or commit causes `NeedsAttention` and no cleanup.
- Verification-not-required and verification-succeeded commits are
  distinguishable.
- Restarts at every lifecycle boundary never create a duplicate candidate.

### Acceptance criteria

- No code path can commit a failed or uncertain candidate.
- Source PVC success and HEAD always name the same exact snapshot and pipeline.
- Kubernetes evidence cleanup still begins only after PVC finalization.

## Phase 4: Safe post-acceptance retention

### Scope

- Add a distinct retention-maintenance stage after repository and PVC
  acceptance.
- Generate and parse a structured dry-run plan filtered to the expected typed
  identity.
- Refuse mutation if HEAD would be removed or any plan input is uncertain.
- Execute retention, confirm HEAD remains discoverable, and return a structured
  maintenance result.
- Record retention failure separately without revoking backup success.
- Reconstruct and retry only incomplete retention maintenance.

### Focused tests

- Minimal daily/weekly policies cannot remove HEAD.
- A malicious or malformed dry-run plan causes no forget/prune command.
- Retention failure after acceptance leaves HEAD restorable and does not rerun
  backup or verification.
- Restart after forget but before prune/readback has deterministic maintenance
  state and preserves accepted recovery.
- Mixed or mismatched legacy tags cannot broaden retention scope.

### Acceptance criteria

- Destructive retention never runs before acceptance.
- Every accepted snapshot remains discoverable after retention success or
  failure.
- Maintenance alerts remain visible without misreporting backup acceptance.

## Phase 5: Legacy registration

### Scope

- Add dry-run inventory for current flat repositories and collision detection.
- Implement explicit registration from a fully matching PVC finalization
  record.
- Implement break-glass registration from an operator-supplied full snapshot
  ID when cluster metadata is gone.
- Write v2 identity/commit/HEAD records without moving the legacy repository.
- Reject mixed-identity repositories, ambiguous flat paths, active locks,
  missing exact snapshots, or mismatched legacy tags.
- Document the point after which older binaries become unsafe because they
  ignore commit/HEAD semantics, even while the physical repository stays put.

### Focused tests

- Successful registration is idempotent and performs no Restic backup,
  retention, tag mutation, or directory move.
- A flat-path collision reports both logical PVC identities and mutates neither.
- Break-glass registration records the operator-selected exact ID and never
  substitutes latest.
- Registered legacy recovery metadata resolves one exact ID under the new path
  resolver.
- Downgrade gates reject an older binary after new candidate/commit semantics
  have been enabled for that repository.

### Acceptance criteria

- Every legacy repository eligible for later automatic use has an explicit v2
  identity and HEAD.
- Unregistered legacy repositories fail closed with migration instructions.
- Registration metadata can be removed safely only before the repository has
  been written under the new candidate/commit lifecycle; afterward downgrade
  is prohibited rather than described as reversible.

## Phase 6: Exact committed recovery

### Scope

- Replace repository-exists/raw-latest bootstrap selection with structured
  identity, HEAD, commit, and exact-snapshot validation.
- Resolve declarative `latest` to exact HEAD before creating a Restore Job.
- Pass only the full resolved snapshot ID to the restore runner.
- Add durable statuses for missing, unregistered, malformed, contradictory, and
  legacy repository state without initializing or mutating those repositories.
- Carry repository-side verification facts into post-recovery verification
  scheduling when PVC history is absent.
- Preserve the non-empty-target safety lock and explicit exact-ID restore path.

### Focused tests

- Empty replacement PVC restores HEAD even when Restic raw latest is a newer
  uncommitted candidate.
- A failed-verification candidate is never selected after simulated cluster
  loss.
- Missing or corrupt HEAD, missing commit, missing snapshot, wrong tags, wrong
  repository ID, wrong scope, and wrong source all start no Restore Job.
- Multiple scopes containing the same namespace/PVC never cross-restore.
- Explicit exact-ID restore remains intentional and auditable.

### Acceptance criteria

- No automatic restore command contains or resolves raw Restic `latest`.
- Cluster-loss recovery succeeds with no source-PVC result annotations when the
  repository records and external prerequisites are valid.
- Every ambiguity produces a specific actionable status and no mutation.

## Phase 7: Integrated verification and documentation

### Required local verification

Run:

```sh
gofmt -w <changed-go-files>
go test ./...
go vet ./...
go test -race ./...
```

### Required integrated scenarios

Extend the minikube suite to cover at least:

1. fresh v2 repository initialization, identity creation, candidate commit,
   exact restore, and normal cleanup;
2. cluster loss after candidate creation but before commit, proving prior HEAD
   is restored;
3. cluster loss after HEAD update but before PVC finalization, proving new HEAD
   is restored and in-cluster resumption does not duplicate backup;
4. forced verification failure followed by simulated cluster loss, proving the
   failed candidate is not restored;
5. retention failure after commit, proving accepted restore remains available;
6. collision pair `a-b/c` and `a/b-c` under one NFS export;
7. identical namespace/PVC names in two repository scopes;
8. corrupted, partial, unsupported-version, or contradictory repository
   records;
9. unregistered and registered legacy repositories, including ambiguous legacy
   layout rejection; and
10. exact-ID manual restore of a non-HEAD snapshot with identity validation.

Where practical, fault injection should stop the repository-state process at
each atomic publication boundary and inspect the NFS files before resumption.
The suite must inspect structured records and exact Restic IDs, not infer
success from logs.

### Documentation closeout

- Update [DESIGN.md](DESIGN.md) as Phase 0 and later implementation details are
  approved.
- Update [IMPLEMENTATION.md](IMPLEMENTATION.md) with record locations, schemas,
  new stages, flags, runner images, migration commands, and operational states.
- Update [TESTING.md](TESTING.md) with focused commands, fault-injection hooks,
  and the expanded E2E scenarios.
- Update only the AI-authored portion of [README.md](../README.md) with the
  repository scope and disaster-recovery checklist. Do not edit the human
  comment section.
- Add a recovery runbook covering external password restoration, NFS
  configuration, repository inspection, empty-target validation, automatic
  HEAD restore, exact-ID override, and legacy break-glass registration.

### Final acceptance criteria

- All local and integrated checks pass.
- A full recovery drill succeeds after deleting source PVC annotations and all
  ephemeral pipeline resources while retaining only NFS repositories, the
  externally managed password, and declarative cluster manifests.
- The drill restores exact HEAD, not raw latest, and proves the selected
  snapshot's repository identity and acceptance record.
- Public docs clearly distinguish current behavior, migration requirements,
  and unsupported legacy/ambiguous states.

## Phase 8: Legacy retirement or physical relocation

This phase is intentionally deferred and requires separate approval after at
least one compatibility release and successful production recovery drill.

Possible work includes:

- moving registered legacy repositories into the v2 nested physical layout;
- providing a bounded, resumable, same-filesystem relocation command;
- defining rollback markers and old-binary deployment guards;
- removing raw namespace/PVC compatibility tags; and
- eventually removing the legacy flat-path resolver.

No scheduled workflow may relocate repository data automatically.

## Rollout gates

Use a staged rollout:

1. **Schema-only release:** ship path/record types and configuration validation
   without changing repository behavior.
2. **Compatibility release:** ship helper Jobs and legacy inventory/registration;
   keep legacy physical paths and old recovery behavior disabled unless an
   explicit temporary compatibility flag is approved.
3. **Dual-observation release:** write and cross-check repository commits while
   operators compare them with PVC finalization, but gate automatic HEAD
   recovery by configuration.
4. **Enforcement release:** make valid repository identity and HEAD mandatory
   for automatic restore and move retention after acceptance.
5. **Retirement review:** consider Phase 8 only after production registration,
   rollback testing, and a complete recovery drill.

Every rollout step must define the oldest binary that can safely read/write the
same repositories. Deployment must fail closed when a downgrade would ignore a
newer repository-state version or write to a migrated location incorrectly.

## Risks and mitigations

| Risk | Mitigation |
| --- | --- |
| NFS does not provide the assumed atomic same-filesystem rename behavior | Document supported semantics, test the actual CSI/NFS environment, and fail deployment validation where the assumption cannot be met |
| Record outside Restic is accidentally corrupted or points to a different snapshot | Canonical hashes, strict schema, readback, exact authenticated Restic snapshot/tag validation, and fail-closed recovery; Phase 0 separately defines whether malicious NFS writers are in scope |
| Two writers race to advance HEAD | Existing pipeline exclusion plus an atomic metadata writer lock, generation checks, and no automatic stale-lock breaking |
| Retention removes the accepted snapshot | Post-acceptance execution, structured dry-run inspection, exact HEAD protection, and post-run discoverability check |
| New code silently chooses an unsafe legacy snapshot | Explicit registration from exact PVC state or operator-supplied full ID; never default to latest |
| Flat legacy paths collide | Scope-wide registration inventory and unique physical-path claim checks |
| Downgrade initializes a new repository at an old/moved path | Keep legacy data in place during compatibility; defer physical relocation; add explicit version/downgrade gates |
| Helper/image changes drift from discovery validation | One canonical stage contract, immutable image versions, and create/reattach mutation tests |
| Repository metadata is mistaken for Kubernetes ownership | Keep authority boundaries explicit in design, types, APIs, and cleanup tests |

## Implementation checklist

### Contract and schemas

- [x] Phase 0 decisions recorded in `DESIGN.md`.
- [x] Repository scope naming and validation finalized.
- [x] Version 1 identity, commit, HEAD, lock, and maintenance schemas finalized.
- [x] Typed tag vocabulary finalized.
- [x] Runner packaging and capacity accounting finalized.

### Core implementation

- [x] Central v2/legacy repository locator implemented.
- [x] Strict record types and canonical serialization implemented.
- [x] Structured repository-state command and Job contracts implemented.
- [x] Candidate backup no longer runs retention.
- [x] Verification gates repository commit.
- [x] Atomic commit/HEAD protocol implemented and fault-tested.
- [x] PVC finalization cross-checks repository commit.
- [ ] Retention is post-acceptance and HEAD-safe.
- [ ] Bootstrap and declarative latest restore exact HEAD.

### Migration and operations

- [ ] Legacy inventory and collision reporting implemented.
- [ ] Exact-state legacy registration implemented.
- [ ] Break-glass exact-ID registration implemented.
- [ ] Rollback and downgrade behavior tested.
- [ ] Recovery runbook written and exercised.

### Verification and closeout

- [x] Focused unit and reconstruction tests pass.
- [x] `go test ./...` passes.
- [x] `go vet ./...` passes.
- [x] `go test -race ./...` passes.
- [ ] Expanded minikube recovery and migration suite passes.
- [x] Public documentation reflects implemented behavior.
- [ ] Production-like recovery drill completed.

## Progress log

| Date | Phase | Update | Evidence |
| --- | --- | --- | --- |
| 2026-08-02 | Planning | Repository-durable recovery direction approved; detailed plan created | This document |
| 2026-08-02 | 0 | Finalized dual durability domains, exact public v1 schemas, typed identity/tags, publication/storage assumptions, runner/capacity policy, retention projection/retry, recovery selection, legacy CLI, threat boundary, and downgrade gate | `docs/DESIGN.md` |
| 2026-08-02 | 1 | Added schema-only repository identity, locators, records, canonical hashing/parsing, typed tags, scope configuration/Jsonnet support, collision and symlink protection; runtime repository behavior remains unchanged | `internal/repository`, `internal/config`, `jsonnet/backup.libsonnet`; `go test ./...`; `go vet ./...`; `go test -race ./...`; `make e2e` |
| 2026-08-02 | 2 | Implemented the structured repository-state command, exact Job/discovery contracts, version-tagged combined helper/Restic image, atomic initialization/commit/HEAD publication, strict results, helper reconstruction, shared capacity accounting, and crash-boundary tests; normal backup/restore sequencing remains unchanged pending Phases 3 and 4 | `internal/repositorystate`, `internal/restic`, `internal/pipeline`, `internal/kube`, `internal/orchestrator`, `Dockerfile`; `go test ./...`; `go vet ./...`; `go test -race ./...`; image build and Restic 0.18.1 runtime check; `make e2e` |
| 2026-08-02 | 3 | Separated candidate creation from repository acceptance: backups now use typed v2 identity and return an exact full snapshot ID without retention, required verification gates an atomic repository commit/HEAD update, PVC finalization cross-checks the same source/pipeline/snapshot/commit, reconstruction resumes repository stages without duplicating the candidate, failed or contradictory evidence is preserved fail-closed, and read-only repository inspection uses lock-free Restic reads | `internal/restic`, `internal/repositorystate`, `internal/pipeline`, `internal/kube`, `internal/orchestrator`, `jsonnet/environments/minikube/e2e`; `go test ./...`; `go vet ./...`; `go test -race ./...`; `make e2e` |
| 2026-08-02 | 3 remediation | Completed the explicit immutable combined runner image, complete repository/PVC acceptance agreement, restored orchestration-level clone-failure coverage, removal of unreachable candidate restore behavior, and integrated contradiction/image checks | [PHASE_3_REVIEW_REMEDIATION_PLAN.md](PHASE_3_REVIEW_REMEDIATION_PLAN.md); Go test/vet/race, Jsonnet render, Bash syntax, ShellCheck 0.11.0, diff check, container smoke, and default E2E all passed |
