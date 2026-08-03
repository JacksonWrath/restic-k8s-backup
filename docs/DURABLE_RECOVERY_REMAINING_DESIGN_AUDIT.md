# Durable Recovery Remaining-Phase Design Audit

## Purpose and status

This audit reviews the unimplemented portions of the repository-durable
recovery plan after the retention-ledger remediation. It covers Phase 4
destructive retention, Phase 5 exact committed recovery, and Phase 6 integrated
verification. The approved decisions are incorporated into
[DESIGN.md](DESIGN.md) and the executable phase gates are incorporated into
[REPOSITORY_DURABLE_RECOVERY_PLAN.md](REPOSITORY_DURABLE_RECOVERY_PLAN.md).

**Status: Complete.** No implementation-significant decision remains open in
Phases 4 through 6. The phases remain unimplemented and retain their existing
status; this audit changes their contract, not their implementation status.

## Audit method

The review traced every remaining phase through:

- durable repository and Kubernetes authority;
- identity generation and selection without time-based inference;
- every pre-mutation, mutation, publication, projection, and cleanup boundary;
- terminal failure, interruption, retry, and replay behavior;
- exact Restic command inputs and result identity;
- source-PVC state after cluster loss and after a successful restore; and
- the documentation and E2E evidence required to close the phase.

Open proposals in [DESIGN_CHANGE_PROPOSALS.md](DESIGN_CHANGE_PROPOSALS.md) were
not imported. In particular, this audit does not choose a replacement for the
existing general source-PVC finalization representation.

## Resolved findings

### Removed compatibility remnants

Two design sentences still allowed `registration-<pipeline-id>` commit IDs and
registration Job reconstruction after registration support had been removed.
Commit IDs are now exactly pipeline IDs, and registration is absent from the
runner lifecycle. The reserved `legacyRegistration:null` commit field remains
only because it is part of the already implemented canonical version-1 bytes.

### Deterministic retention action identity

An automatic maintenance action now uses the accepted commit/pipeline ID as
its maintenance ID. An explicit action uses a fresh maintenance ID that must
not collide with the automatic ID or any existing ledger directory. This
makes the automatic action for a commit discoverable without timestamps,
directory ordering, or a new schema field.

The scheduled path considers only the deterministic automatic ID for current
HEAD. The explicit maintenance-only path resumes exactly one actionable ledger
or Job for current HEAD before it may allocate a new ID. Multiple actionable
actions, changed HEAD, or contradictory projection is `NeedsAttention`; no
"newest" action is inferred.

### Retention retry and command boundaries

Attempt 2 is a new dry-run and a new immutable authorization under the same
source, HEAD, policy, and filter. Its exact considered/kept/removed sets may
differ from attempt 1 because attempt 1 may have partially reconciled the
repository, but neither intent is ever changed and attempt 2 cannot run after
HEAD changes.

Destructive execution uses one invocation containing the sorted full removal
IDs, without policy flags or `--prune`. An empty removal set skips that
invocation. Once the set is reconciled, including when it was initially empty,
one separate prune runs. The metadata writer lock remains held through
terminal result publication.

### Retention projection and disabled sources

Retention projection is an exact compare-and-patch transaction. It changes
only `last-retention-*`; it never changes `last-attempt-*` or `last-backup-*`.
A terminal Job or ledger result is cleaned up only after the exact projection
is readable. A disabled PVC creates no automatic maintenance Job, including a
replacement for an intent-only attempt, though an already-created Job is still
observed and finalized. Explicit maintenance may target a disabled but
existing PVC.

### Complete recovery classification

The prior selection table conflated an absent repository with an existing
repository missing identity and omitted the non-empty/no-repository case. The
contract now distinguishes:

- truly absent v2 state, where normal mode may begin the ordinary backup path
  for either an empty or non-empty target;
- a valid initialized repository with zero snapshots and no HEAD, where normal
  mode may create the first candidate;
- incomplete or contradictory existing state, which fails closed; and
- a valid committed repository, which can supply exact recovery data.

Restore-only mode never initializes a repository.

### Durable restore request and replay prevention

Before a Restore Job is created, the orchestrator atomically publishes a
canonical versioned restore request on the source PVC. It binds a request ID,
operation, selector kind and original selector, source and repository identity,
observed HEAD proof, and the resolved full snapshot ID. The Job contract must
match those bytes exactly.

Two concrete read-only repository-state stages own the boundary. Resolve turns
`latest` or the validated typed prefix into exact repository, HEAD snapshot,
and selected-snapshot proof before request publication. Validate accepts only
the exact published request and must reproduce that proof after restore before
success finalization. Their exact success and fail-closed statuses are fixed in
`DESIGN.md`; neither stage delegates selection to the restore shell or chooses
a fallback.

An explicit trigger without a request ID receives a generated ID before any
Job starts. Success removes the trigger and pending request in the same patch
that records the exact terminal result. Failure preserves the request, trigger,
and Job and cannot replay automatically. After explicit cleanup, an operator
must supply a fresh request ID; the old pending request can be replaced only
when its exact failure is projected and every old resource is absent.

### Restore selection and source safety

`latest` means validated exact HEAD. A hexadecimal selector is resolved by
listing snapshots through the full conjunctive source filter, matching the
lowercase prefix, and requiring exactly one full ID. It is an intentional
operator override and may select a typed non-HEAD snapshot; it never changes
HEAD or snapshot tags.

Before any Restore Job, the orchestrator must prove that no other non-terminal
Pod mounts the target PVC. A terminating non-terminal Pod and any list or owner
uncertainty block the restore. Bootstrap restore additionally rechecks target
emptiness in the Restore Job immediately before mutation. Explicit restore
may target non-empty data but retains the exclusive-mount precondition.

### Post-restore recovery anchor

Successful restore finalization records the request ID, selection kind,
repository scope and ID, observed HEAD generation/commit/hash, and exact
HEAD and restored snapshots separately from backup acceptance. The validation
stage revalidates
the same repository and HEAD proof after the Restore Job before success is
projected.

This exact restore proof is a source baseline, not a new accepted backup. A
subsequent normal backup may proceed when either the existing accepted-backup
projection or a successful restore baseline matches current repository state.
A changed HEAD, missing selected typed snapshot, or contradictory proof becomes
`NeedsAttention`. This closes the former post-bootstrap loop in which a
correctly restored new PVC still had no safe authorization to create its first
post-recovery backup.

### Restore failure evidence and manual fallback

A failed restore may have partially mutated the target. It is durably recorded,
preserves its exact Job and request evidence, and is never automatically
retried or cleaned as though it were a harmless terminal probe. The manual
fallback documentation now uses the v2 repository path and a validated full
snapshot ID; it no longer demonstrates an obsolete flat path or raw Restic
`latest`.

## Phase handoff

Phase 4 must implement the retention decisions and focused detectors before
destructive execution is enabled. Phase 5 must replace the current pre-cutover
raw-selector restore runner with the canonical restore-request and exact-ID
contract. Phase 6 must exercise every matrix row and crash/replay boundary in
minikube and publish the recovery runbook.
