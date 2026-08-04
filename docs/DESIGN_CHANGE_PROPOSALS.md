# Deferred Design Change Proposals

## Purpose and status

This document records design questions identified during the post-refactor
simplification review. These proposals are **not approved behavior** and are
not part of the ordered implementation work in
[CLEANUP_IMPLEMENTATION_PLAN.md](CLEANUP_IMPLEMENTATION_PLAN.md).

This is a historical pre-cutover document. It is not an approved source for
new work. [HOMELAB_DESIGN.md](HOMELAB_DESIGN.md) is the approved target
contract, and [HOMELAB_SIMPLIFICATION_PLAN.md](HOMELAB_SIMPLIFICATION_PLAN.md)
defines the clean cutover that supersedes these proposals.

The separately approved repository-durable recovery direction is tracked in
[REPOSITORY_DURABLE_RECOVERY_PLAN.md](REPOSITORY_DURABLE_RECOVERY_PLAN.md). It
is not one of the open proposals below and does not describe current behavior
until its contract and implementation phases are completed.

| Proposal | Status |
| --- | --- |
| Use one authoritative versioned durable finalization record | Open |
| Define explicit managed-resource cleanup as break-glass or fully validated | Open |
| Choose global or per-group failure isolation for explicit cleanup | Open |

## Proposal 1: One authoritative durable finalization record

### Current behavior

The source PVC stores a generic attempt record across several
`last-attempt-*` annotations and projects successful results into separate
backup- or restore-specific annotations. Reconstruction treats the combined
fields as one durable transaction and cross-validates repeated status,
operation, timestamp, run, and exact Restic snapshot values.

This provides strong contradiction detection, but it also means one logical
record is represented and parsed in multiple places. Benign drift in a
duplicated convenience field can block cleanup-only reconstruction even when
the pipeline identity, operation, result status, and exact snapshot identity
are otherwise unambiguous.

### Proposed direction

Store one versioned, structured annotation as the authoritative machine-readable
attempt record. For example, an eventual schema could resemble:

```json
{
  "version": 1,
  "pipelineId": "20260801t120000.000000000z-0123456789abcdef",
  "operation": "backup",
  "status": "Succeeded",
  "timestamp": "2026-08-01T12:00:00Z",
  "resticSnapshotId": "3a0c598b...",
  "orchestratorRun": "backup-orchestrator-28634120",
  "verified": true
}
```

Backup- and restore-specific annotations could remain as convenient projections
for operators and selectors, but reconstruction and cleanup authorization would
read only the canonical record. All fields would still be written in one source
PVC patch before evidence cleanup.

### Invariants that must remain

- The record is durable before any evidence is deleted.
- Pipeline ID, operation, status, and exact Restic snapshot ID remain explicit.
- A successful backup or restore without an exact snapshot ID is invalid.
- Restore results never imply backup success.
- A failed verification remains distinguishable and preserves its evidence.
- A record for another pipeline remains ordinary history and cannot authorize
  cleanup of current resources.
- Partial or malformed authoritative records fail closed.

### Alternatives

1. **Versioned JSON record**: One canonical annotation plus non-authoritative
   convenience projections. This provides the clearest transaction boundary
   and easiest future schema versioning.
2. **Normalized flat annotations**: Keep flat fields, add an authoritative
   `last-attempt-restic-snapshot-id`, and stop treating backup/restore
   convenience fields as part of cleanup authorization. This is easier to
   inspect but retains a wider metadata namespace.
3. **Operation-specific authoritative records**: Make backup and restore
   records independently authoritative and remove the generic attempt record.
   This is human-readable but makes generic cleanup reconstruction more
   conditional.

### Migration questions

- What annotation key and schema version should be used?
- Should new releases dual-write the canonical record and legacy projections?
- For how long must readers accept the existing flattened record?
- Does a legacy record authorize cleanup-only state during migration, or must
  remaining legacy evidence be removed explicitly before upgrade?
- When may cross-validation of convenience projections be removed?
- Should a failed attempt include the runner exit code and detail, or should
  those remain in retained Job evidence and logs?

### Required verification after approval

- Round-trip parsing for every finalization status and operation.
- Successful and failed backup, verification, explicit restore,
  bootstrap-restore, and bootstrap-probe records.
- Malformed, partial, unsupported-version, mismatched-pipeline, and mismatched
  result-identity cases.
- Cleanup-only reconstruction after every partial cleanup point.
- Upgrade tests covering every approved legacy/new reader and writer pairing.

## Proposal 2: Define explicit managed-resource cleanup semantics

### Current behavior

`--cleanup-managed-resources` is an explicitly destructive maintenance command.
It inventories the configured scope, preflights before mutation, deletes in
dependency order, and uses one bounded deadline. NFS cleanup validates the full
expected pair and active mounts.

For ordinary pipeline PVCs, VolumeSnapshots, and non-NFS PVs, however, the
broad cleanup ownership value checks only the `managed-by` label. Since the API
list is already filtered by that label, part of the preflight repeats the
selector without proving the pipeline identity or immutable relationships
required during normal adoption and cleanup.

The command therefore occupies a middle ground: it has the ceremony of a fully
validated cleanup plan but break-glass-like ownership semantics for several
resource kinds.

### Option A: Explicit break-glass cleanup

Define the command as an intentional, managed-label-scoped destroy operation.
The operator's explicit invocation authorizes deletion of resources that carry
the orchestrator management identity within the configured namespace scope.

Under this option:

- Document the command as a deliberate exception to normal pipeline adoption
  and deletion identity requirements.
- Retain a current-object read and management-label check immediately before
  every deletion.
- Retain exact Job/Pod UID validation, dependency order, bounded execution,
  NFS full-pair validation, active-mount checks, and source-Secret exclusion.
- Remove preflight work that only repeats the managed-label selector and adds
  no safety signal.
- Consider renaming the command or strengthening its help text so the
  break-glass semantics are unmistakable.

Advantages:

- Smallest and clearest implementation.
- Provides a reliable escape hatch for legacy or internally inconsistent
  pipeline groups.
- Matches the operator's explicit destructive intent.

Costs:

- A mistakenly copied `managed-by` label can place a resource in cleanup scope.
- The universal design statement that metadata alone never authorizes deletion
  would need an explicit maintenance-command exception.

### Option B: Fully identity-validated cleanup

Require explicit cleanup to validate pipeline groups before deleting their
resources, using the same source, pipeline, operation, stage, relationship, and
immutable runner contract used by reconstruction.

Under this option:

- Group candidate resources by namespace, source PVC, and pipeline ID.
- Validate each group through a cleanup-specific form of the canonical
  reconstruction rules.
- Delete only groups whose ownership and relevant immutable relationships are
  proven.
- Define a separate migration rule for legacy resources without pipeline IDs;
  otherwise the cleanup command intended to remove them cannot operate.
- Continue to handle stable credentials and NFS infrastructure as their own
  validated resource classes.

Advantages:

- Keeps one ownership promise for normal and explicit cleanup.
- Reduces the chance that a stray management label authorizes deletion.
- Produces precise group-level diagnostics.

Costs:

- More implementation and migration complexity.
- Risks making explicit cleanup unable to recover the malformed or legacy
  resources for which it is most needed.
- Requires care not to duplicate the pipeline reconstruction model again.

### Decision questions

- Is this command primarily a break-glass recovery tool or a normal reconciled
  lifecycle operation?
- Is the `managed-by` label sufficient authorization when the operator invokes
  an explicitly destructive command?
- How should legacy resources without pipeline IDs be removed under the fully
  validated option?
- Should credentials be deleted from every namespace in scope, or only from
  namespaces with validated managed resources?
- Should the CLI require an additional confirmation flag or a more destructive
  name?
- Which parts of the normal ownership contract, if any, may have a documented
  explicit-cleanup exception?

### Invariants common to either option

- Never delete a resource because its name matches.
- Re-read and validate the current object before deletion.
- Bind Job and Pod operations to exact UIDs and fail on ambiguous ownership.
- Keep runner/Pod deletion before derived PVC and VolumeSnapshot deletion.
- Never force-delete finalizers or unrelated Pods.
- Never delete the operator-owned source password Secret.
- Delete NFS infrastructure only after rendering and validating the expected
  immutable PV/PVC pair and proving no non-terminal Pod may mount it.
- Keep the entire command bounded and return actionable errors for retained
  resources.

## Proposal 3: Failure isolation for explicit cleanup

### Current behavior

Explicit cleanup inventories and preflights the full configured scope before
ordinary mutation. A non-NFS preflight failure blocks all mutation, and an
error in one deletion phase preserves every later phase across the full scope.
NFS preflight errors are handled separately so independently validated
non-NFS cleanup may proceed first.

This is maximally conservative, but one malformed resource or stuck Pod in one
namespace can prevent cleanup of unrelated, otherwise valid resources in
another namespace.

### Option A: Keep global fail-closed phases

Retain the current all-scope inventory and phase barriers. This is simple to
reason about and makes partial dependency cleanup unlikely, but can make a
cluster-wide maintenance command operationally brittle.

### Option B: Isolate by validated resource group

Preflight and clean independently validated groups while preserving only the
group whose ownership, observation, or deletion failed. Dependencies remain
ordered within a group, and shared namespace infrastructure is removed only
after every dependent group in that namespace is closed.

Possible isolation keys include:

- pipeline ID for ephemeral backup and restore resources;
- namespace for runner credentials; and
- the expected PV/PVC pair for NFS infrastructure.

This option improves progress and aligns with the normal rule that PVC
pipelines finalize independently, but it should be pursued only if it can reuse
the canonical state/contract model instead of creating a second resource graph.

### Decision questions

- Is partial progress desirable for an explicitly destructive maintenance
  operation?
- Should failure isolation be per pipeline, per source PVC, or per namespace?
- Must credentials and NFS infrastructure wait for every pipeline in their
  namespace, including malformed legacy groups?
- How should the final command result summarize deleted and preserved groups?
- Does the chosen cleanup authorization model from Proposal 2 make one failure
  isolation option materially simpler?

### Required verification after approval

- Failures during inventory, ownership validation, Pod inspection, and every
  deletion phase.
- Multiple namespaces containing a mixture of valid, invalid, active, terminal,
  legacy, and already-absent resources.
- Deadline and cancellation at every dependency boundary.
- Proof that no group loses a PVC or VolumeSnapshot while its runner may still
  mount it.
- Proof that shared credentials and NFS resources remain while any dependent
  work is active or unproven.
