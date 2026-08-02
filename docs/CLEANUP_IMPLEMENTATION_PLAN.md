# Codebase Cleanup Implementation Plan

## Purpose

This document turns the post-refactor simplification review into an ordered,
behavior-preserving implementation plan. The objective is to reduce duplicated
representation and plumbing while retaining the resilience and safety
properties established by the redesign.

The approved behavioral contract remains [DESIGN.md](DESIGN.md). The current
code boundaries remain documented in [IMPLEMENTATION.md](IMPLEMENTATION.md),
and verification procedures remain documented in [TESTING.md](TESTING.md).
Nothing in this plan authorizes a behavioral contract change.

Proposals that would change the durable metadata contract or the semantics of
explicit managed-resource cleanup are intentionally excluded. They are tracked
separately in [DESIGN_CHANGE_PROPOSALS.md](DESIGN_CHANGE_PROPOSALS.md).

## Status

| Phase | Description | Status |
| --- | --- | --- |
| 1 | Remove dead and redundant plumbing | Complete |
| 2 | Unify runner deletion and cleanup reporting | Complete |
| 3 | Discover actionable work before reconciling prerequisites | Complete |
| 4 | Flatten the pipeline state representation | Complete |
| 5 | Make one runner-stage contract drive creation and validation | Complete |
| 6 | Compare only relevant immutable NFS configuration | Complete |
| 7 | Reorganize tests and reduce documentation duplication | Complete |
| 8 | Run integrated verification and reconcile implementation docs | Complete |

## Non-negotiable invariants

Every phase must preserve these properties:

- The application remains a finite CronJob-driven CLI. Do not introduce a
  controller, CRD, database, local state file, or generic workflow engine.
- Kubernetes resources and source-PVC metadata remain the durable state store.
- A resource is never adopted, observed as authoritative, mutated, or deleted
  from its name alone.
- Resumption remains bound to source identity, pipeline identity, operation,
  stage, relevant immutable configuration, and exact Job/Pod ownership.
- Successful backup and restore results retain the exact Restic snapshot ID.
- Source-PVC finalization succeeds before evidence cleanup begins.
- A durably finalized pipeline with remaining resources reconstructs as
  cleanup-only work and cannot create another runner.
- Failed verification evidence remains intact until explicit managed cleanup.
- Active backup, verification, restore, and bootstrap-probe Jobs all consume
  runner capacity. Observation uncertainty does not release capacity.
- Cleanup remains ownership-aware, ordered, bounded, and fail-closed. No phase
  may add force deletion or unbounded post-cancellation work.
- Stable NFS infrastructure remains outside normal pipeline cleanup.
- Dynamic values continue to reach shell scripts only through validated
  environment variables or structured data.

## Change workflow

Implement each phase as a small, reviewable change. Do not combine the state
model and runner contract phases into one rewrite. At the start and end of each
phase, run the focused tests for the touched packages plus:

```sh
go test ./...
go vet ./...
```

Run `go test -race ./...` after phases that change shared state, scheduling, or
concurrent reconciliation. Run the relevant minikube scenarios when a phase
changes Kubernetes resource specifications or end-to-end lifecycle behavior.

## Phase 1: Remove dead and redundant plumbing

### Objective

Delete unused production helpers, test-only wrappers, redundant fields, and
correlated inputs that add maintenance surface without enforcing behavior.

### Scope

- Remove `pipeline.Identity.StartedAt`. The timestamp used to construct the
  pipeline ID remains local to identity generation; no workflow reads the
  stored field.
- Replace the `Clock` and `IDSource` object hierarchy with narrow injected
  function fields where deterministic time and ID generation are needed by
  tests. Preserve production defaults for UTC time and cryptographic random
  IDs.
- Remove the unused orchestrator `pollWithContext` helper.
- Remove the unused orchestrator `waitForJobPod` wrapper.
- Remove unused Kubernetes facade entry points such as `InspectJob` and
  `JobContainerExitCode`, retaining the internal helpers still used by Job
  observation and structured-result reads.
- Remove production wrappers used only by tests, including `listBackupPVCs`
  and `cleanupAllNFSVolumes`. Tests should exercise the actual public workflow
  or the owning Kubernetes facade operation instead.
- Remove unused orchestrator aliases for Kubernetes metadata constants. Tests
  that need a constant should reference its owning package.
- Remove unused `SnapshotInfo` creation and deletion timestamps. Keeping them
  suggests that recency selection is supported even though the contract
  explicitly rejects it.
- Change `ensureNFSVolumesForNamespaces` to return only an error; its returned
  namespace-to-claim map is never consumed.
- Remove `restic.ResultExpectation` and its constants. A runner's result
  requirements are already determined completely by its stage. Keep result
  validation itself in the structured runner protocol.

Do not remove `DryRun`, typed operations/stages/outcomes, structured termination
results, or ownership checks as part of this phase.

### Focused tests

- Identity generation remains deterministic under injected time and ID
  functions and continues to produce label-safe, unique pipeline IDs.
- Runner Job construction still rejects unsupported stages after
  `ResultExpectation` is removed.
- Existing facade and orchestrator tests compile against the reduced API rather
  than preserving test-only production wrappers.

### Acceptance criteria

- No production helper remains solely to support a white-box test.
- No retained field implies creation-time or newest-resource selection.
- The resulting API reduction does not alter rendered resources or lifecycle
  behavior.

## Phase 2: Unify runner deletion and cleanup reporting

### Objective

Give every runner stage one exact, bounded deletion path and make cleanup
failures visible consistently after durable finalization.

### Scope

- Replace the split `DeleteJobAndPods` and `DeleteJob` behavior with one clearly
  named runner deletion operation.
- The operation must:
  - read and validate the exact Job;
  - validate management, pipeline, operation, and stage ownership supplied by
    the caller;
  - resolve the sole Pod controlled by the exact Job UID;
  - fail closed on missing or ambiguous owner references;
  - delete the Pod and Job with UID preconditions; and
  - remain bounded by its caller's cleanup context.
- Use the same operation for backup, verification, restore,
  bootstrap-probe, cleanup-only, and explicit managed cleanup paths.
- Consolidate the repeated two-minute normal-cleanup context construction into
  one helper or constant. Intentional post-cancellation cleanup must still use
  `context.WithoutCancel` followed immediately by `context.WithTimeout`.
- After a successful durable restore finalization, return a runner cleanup
  failure instead of logging it and returning success. Restart will use the
  durable record to resume cleanup-only work without rerunning Restic.
- When a failed restore is durably recorded and cleanup also fails, return an
  error that retains both the restore failure and cleanup failure.
- Preserve the existing failed-verification evidence policy.

This phase does not change the broad ownership semantics of
`--cleanup-managed-resources`; that decision belongs in the design-proposals
document.

### Focused tests

- Restore cleanup explicitly removes the controlled Pod before deleting its
  Job.
- All runner deletion paths use Pod and Job UID preconditions.
- An owner mismatch or multiple controlled Pods causes no mutation.
- Successful restore finalization followed by cleanup failure returns an error,
  and restart reconstructs cleanup-only rather than creating a Restore Job.
- Failed restore plus failed cleanup reports both errors.
- Cleanup remains bounded when a Pod never disappears.

### Acceptance criteria

- There is one runner deletion implementation.
- Backup, verification, restore, and bootstrap-probe cleanup have the same
  ownership and error rules.
- Durable finalization continues to precede every cleanup attempt.

## Phase 3: Discover actionable work before reconciling prerequisites

### Objective

Avoid requiring credentials or mutating stable infrastructure for an idle run,
skipped work, cleanup-only work, or resources already classified as needing
attention.

### Scope

- Keep active-runner inventory before PVC filtering and selection.
- List enabled PVCs and return the existing no-work result before reading the
  source Restic password.
- Reconstruct and prepare pipeline work before ensuring namespace-local runner
  credentials or NFS infrastructure.
- Derive prerequisite namespaces conservatively from enabled PVC work that may
  create another runner. Exclude only work proven to be:
  - skipped;
  - cleanup-only;
  - needs-attention; or
  - filtered out by restore-only eligibility rules.
- Do not make an orphaned or disabled active runner eligible for new work.
  Existing compatible active runners continue to be observed using the
  already-validated resources and credential relationship they carry.
- Load the source password only when at least one selected namespace needs
  credential reconciliation.
- Preserve the existing ordering that credentials and NFS infrastructure are
  valid before a new runner is created.

### Focused tests

- An idle normal run succeeds without reading the source password Secret.
- A cleanup-only run does not reconcile credentials or NFS resources.
- A needs-attention pipeline remains untouched and does not trigger unrelated
  infrastructure creation or rotation.
- A ready backup or restore pipeline still ensures credentials and NFS before
  runner creation.
- Active-runner inventory and capacity behavior remain unchanged.

### Acceptance criteria

- No-work and cleanup-only runs have no prerequisite side effects.
- Every newly created runner still has validated namespace-local credentials
  and NFS infrastructure.
- Inventory uncertainty continues to reserve capacity and stop queued dispatch.

## Phase 4: Flatten the pipeline state representation

### Objective

Retain explicit typed phases and validated reconstruction while removing the
sealed-interface, private-implementation, resource-group, getter, copy, and
transition layering used to represent one state value.

### Target shape

- Replace the `State` interface plus private `state` implementation with one
  concrete `pipeline.State` type whose fields remain unexported.
- Represent resource names and exact result identity in one compact artifact
  value returned by copy, rather than one getter per optional field where that
  improves call-site clarity.
- Keep `Phase`, `Outcome`, `Identity`, finalization status, reasons, active
  runner detection, and failed-verification preservation explicit.
- Keep reconstruction constructors in `internal/pipeline` as the only boundary
  that turns observed Kubernetes resources into an authoritative state.
- Simplify in-process advancement after successful Kubernetes mutations. Do
  not return and check errors for transitions already proven by the surrounding
  phase branch. Never advance the in-memory state before the associated API
  operation succeeds.
- Construct reconstructed states directly after their full resource graph has
  been validated instead of replaying transition methods and discarding their
  errors.
- Preserve `NeedsAttention` reason normalization and deterministic ordering.

Do not replace this with untyped maps, a generic workflow engine, reflection,
or a set of one-struct-per-phase types.

### Focused tests

- Preserve table-driven reconstruction coverage for every valid backup,
  verification, restore, bootstrap-probe, cleanup-only, skipped, and
  needs-attention phase.
- Preserve tests for multiple pipeline IDs, missing resources, broken
  relationships, terminating resources, partial cleanup, finalization mismatch,
  and failed-verification evidence.
- Replace tests of the removed transition API with observable workflow tests:
  an API creation failure must leave durable resources as the only source of
  truth, and a restart must reconstruct the correct phase.

### Acceptance criteria

- The pipeline package has one concrete state representation.
- Reconstruction remains deterministic and fail-closed.
- Orchestrator phase handlers contain materially less transition boilerplate.
- No invalid resource group can be adopted from Kubernetes.

## Phase 5: Make one runner-stage contract drive creation and validation

### Objective

Eliminate drift between Job construction and restart adoption by defining each
runner stage's immutable behavior once.

### Scope

- Introduce one internal stage-contract definition containing the immutable
  facts shared by construction and validation:
  - container name;
  - embedded script;
  - command and restart/backoff policy;
  - required logical PVC roles, mount paths, and read-only settings;
  - whether an exact Restic selector is required; and
  - required common credential and repository environment relationships.
- Prefer small typed builders for backup, verification, restore, and
  bootstrap-probe Jobs over a generic `RunnerSpec` containing several fields
  callers must keep mutually consistent.
- Keep a shared private Job renderer for common Kubernetes Job and Pod policy.
- Derive common environment, stage script, container name, mounts, volumes, and
  result requirements from the stage contract and typed logical inputs.
- Use that same contract to validate discovered Job specifications before
  reattachment.
- Reduce the Kubernetes runner discovery DTOs to one normalized immutable view.
  Do not add a new generic resource package or expose unstructured
  VolumeSnapshots outside `internal/kube`.
- Continue to exclude mutable deployment defaults such as current image and
  retention values from restart compatibility checks.
- Continue to validate the actual rendered script, target namespace/PVC,
  repository, credential `SecretKeyRef`, selector, and PVC relationships.

### Focused tests

- Each typed stage builder renders the expected shared policy and stage-specific
  contract.
- A Job rendered by each builder passes discovery validation without manually
  repeating an expectation table in the test.
- Mutating one immutable fact at a time—script, container, target PVC,
  credential reference, selector, volume claim, mount path, or read-only
  setting—causes `NeedsAttention`.
- Changing image or retention defaults does not prevent compatible reattachment.
- Structured result parsing remains stage-aware and requires exact snapshot IDs
  where applicable.

### Acceptance criteria

- Runner creation and adoption consume one stage-contract definition.
- Callers cannot supply a stage, container name, script, and result expectation
  that disagree.
- Raw log text remains informational and is not promoted to a result protocol.

## Phase 6: Compare only relevant immutable NFS configuration

### Objective

Align NFS compatibility checks with the documented promise to validate relevant
immutable configuration, rather than comparing entire Kubernetes API structs
that may acquire harmless defaulted fields.

### Scope

- Replace whole-spec semantic equality with explicit normalized comparisons.
- Validate the PV fields that determine ownership, source, and binding:
  - CSI driver, volume handle, server, and share, or the supported test
    `hostPath` source;
  - storage class;
  - access modes;
  - requested/capacity contract;
  - volume mode with Kubernetes defaults normalized;
  - reclaim policy; and
  - claim namespace/name relationship while ignoring stale UID and resource
    version fields handled by the existing repair logic.
- Validate the PVC fields that determine its static binding:
  - storage class;
  - access modes;
  - requested capacity;
  - volume mode; and
  - exact PV name.
- Preserve management and pair-label validation, including the current legacy
  pair-label compatibility path.
- Preserve full-pair preflight before creation, claim-UID repair, or deletion.
- Preserve active-Pod inspection and fail-closed behavior for NFS deletion.

### Focused tests

- Compatible API-defaulted or irrelevant fields do not reject reuse.
- Every relevant field listed above has a mutation test that rejects reuse and
  cleanup.
- An unmanaged collision, incompatible pair, ambiguous legacy/current pair, or
  active mount remains untouched.
- A stale claim UID is repaired only after both sides pass validation.

### Acceptance criteria

- NFS compatibility is explicit and reviewable.
- Kubernetes API evolution in unrelated/defaulted fields does not create false
  incompatibility.
- No ownership, pair, binding, or active-mount safety check is relaxed.

## Phase 7: Reorganize tests and reduce documentation duplication

### Objective

Make the codebase easier to navigate without reducing behavioral coverage or
creating another source of architectural truth.

### Scope

- Split the large orchestrator `service_test.go` by production concern, such as
  run/discovery, backup, restore, runner observation, infrastructure, and
  explicit cleanup.
- Move Kubernetes facade tests into files matching their production concerns
  where that improves discovery.
- Prefer tests at the owning boundary over white-box tests of forwarding
  wrappers removed in Phase 1.
- Keep focused regression tests for all documented behavioral invariants; do
  not chase statement coverage by preserving obsolete APIs.
- Shorten `README.md` to the human introduction, scope, quick start,
  configuration, common operations, and links to authoritative documents.
- Remove repeated behavioral-contract prose from the README when the same rule
  is already defined in `DESIGN.md`.
- Keep `IMPLEMENTATION.md` focused on current package boundaries, CLI behavior,
  resource rendering, and operational mechanics.
- Keep `TESTING.md` authoritative for local and minikube verification.

### Acceptance criteria

- Tests are grouped by the code and behavior they protect.
- `DESIGN.md` remains the sole approved behavioral contract.
- Public operational instructions remain discoverable from the README.
- No behavioral guarantee is lost during documentation deduplication.

## Phase 8: Integrated verification and documentation reconciliation

### Required verification

Run:

```sh
gofmt -w <changed-go-files>
go test ./...
go vet ./...
go test -race ./...
```

Render the minikube Tanka environment and review the CronJob, RBAC, pinned
Restic image, flags, and environment. Because phases 2, 3, 5, and 6 affect
resource lifecycle or specifications, run the relevant minikube reconstruction,
active-runner inventory, restore, failed-verification, and NFS cleanup
scenarios when the environment is available. Prefer the full `make e2e` suite
for final closeout.

### Documentation closeout

- Update [IMPLEMENTATION.md](IMPLEMENTATION.md) to describe the resulting
  concrete state representation, canonical runner contract, prerequisite
  ordering, unified runner deletion, and explicit NFS comparison rules.
- Update [TESTING.md](TESTING.md) if test file names, focused commands, or E2E
  scenario entry points change.
- Update [DESIGN.md](DESIGN.md) only if implementation work reveals a real
  conflict. Stop and obtain approval rather than silently changing an
  invariant.
- Record completion status in this document as phases land.

### Final acceptance criteria

- All required local checks pass.
- Relevant integrated scenarios pass.
- No new runner, cleanup, ownership, or resumption behavior falls outside the
  approved design.
- The codebase has fewer representations of the same state and runner contract,
  fewer production-only test seams, and consistent cleanup behavior.
