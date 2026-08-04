# Phase 3 Review Remediation Plan

## Purpose and status

This plan addresses the issues found during the review of Phase 3 of the
repository-durable recovery implementation. It is written for execution across
multiple AI threads, with explicit workstream boundaries, dependencies,
acceptance criteria, and handoff evidence.

The work remains part of Phase 3. It does not implement Phase 4 retention or
Phase 6 exact-HEAD recovery.

**Status: Complete.** All remediation acceptance criteria and verification
gates passed on 2026-08-02.

This is a completed historical pre-cutover plan. It is not authority for new
work. [HOMELAB_DESIGN.md](HOMELAB_DESIGN.md) is the approved target contract,
and [HOMELAB_SIMPLIFICATION_PLAN.md](HOMELAB_SIMPLIFICATION_PLAN.md) supersedes
the old phase rollout.

## Findings being remediated

1. Normal Phase 3 backups now create repository-state Jobs, but the default
   runner image is still `restic/restic:0.18.1`, which does not contain
   `/usr/local/bin/backup-orchestrator`.
2. The committed-repository/source-PVC agreement check compares only backup
   status, repository scope, commit ID, and snapshot ID. It does not validate
   the complete accepted-state proof required by the design.
3. The clone-creation failure test was changed to call `createClonePVC`
   directly and no longer exercises `reconcileBackup` or its state sequencing.
4. Candidate-backup reconciliation still contains unreachable legacy
   empty-volume safety-lock and raw-`latest` auto-restore branches.

## Scope boundaries

### In scope

- Make the configured runner image compatible with every Phase 3 runner stage.
- Fail configuration validation before Kubernetes clients are created when a
  required immutable combined runner image is missing or malformed.
- Carry enough structured repository proof to compare repository HEAD, its
  selected commit, and the source-PVC accepted result completely.
- Fail closed and preserve evidence when those facts disagree.
- Restore the weakened orchestration-level change detector.
- Remove unreachable legacy backup-path behavior.
- Add focused unit and Phase 3 E2E coverage for the corrected behavior.
- Align public implementation and testing documentation.

### Out of scope

- Destructive retention execution or retry behavior from Phase 4.
- Legacy repository registration from Phase 5.
- Bootstrap or declarative recovery from exact repository HEAD from Phase 6.
- Re-enabling the raw-`latest` restore scenarios currently gated by
  `RUN_RESTORE_TEST=0`.
- A separate repository-helper image or a new image handoff architecture.
- Changes to the public repository record version or approved record schemas.
- Edits to the human-authored section of `README.md`.

## Approved implementation direction

Use the project-owned combined runner image already built by the `Dockerfile`.
That image contains both the orchestrator helper and Restic 0.18.1. Continue
using the existing `resticImage`/`--restic-image` setting for all runner stages
to avoid an unrelated public configuration rename.

Do not replace it with a separate helper-image setting without a separately
approved design change. Do not invent a default semantic-version tag that has
not actually been published. Until a real released image can be named, require
an explicit immutable combined runner image in modes that create Jobs.

## Coordination across AI threads

### Status vocabulary

Use only `Not started`, `In progress`, `Blocked`, and `Complete` in the tracking
table. A workstream is complete only when its focused tests and documented
acceptance criteria pass.

### Workstream tracking

| Workstream | Description | Dependencies | Status | Evidence |
| --- | --- | --- | --- | --- |
| 0 | Reopen Phase 3 and capture the baseline | None | Complete | Baseline Go, vet, race, and diff checks passed; minikube already overrides the unsafe default with the local combined image |
| 1 | Correct the combined runner-image contract | 0 | Complete | Configuration, Jsonnet, builder defense, focused tests, and container smoke check updated |
| 2 | Enforce complete repository/PVC agreement | 0 | Complete | Post-implementation audit added exact source-result comparisons, restored the gate during commit resumption, and passed focused plus integrated checks |
| 3 | Restore the clone-failure orchestration test | 2 | Complete | Test now resumes through `reconcileBackup` with exact repository-inspection evidence |
| 4 | Remove unreachable legacy backup behavior | 2 | Complete | Candidate completion now has one failed-backup path; bootstrap protocol remains isolated |
| 5 | Add and run focused E2E coverage | 1, 2, 3, 4 | Complete | Combined-image and committed-history contradiction scenarios passed in the full default minikube suite |
| 6 | Documentation closeout and final verification | 1, 2, 3, 4, 5 | Complete | Public docs and all Go, race, vet, render, Bash syntax, ShellCheck, diff, image, and default E2E checks passed |

### Thread ownership rules

- One thread should claim one workstream by changing its status to
  `In progress` before editing implementation files.
- Workstreams 1 and 2 may proceed in parallel because their primary production
  files do not need to overlap. Defer shared documentation edits to Workstream
  6.
- Workstreams 3 and 4 must follow Workstream 2 because they touch
  `internal/orchestrator` tests or `service.go`.
- Workstream 5 begins only after all production and focused-test work is
  integrated.
- Before editing, every thread must inspect `git status` and both staged and
  unstaged diffs. Existing changes belong to the user or another thread and
  must not be overwritten.
- Each thread must keep its changes focused. Do not opportunistically implement
  retention, restore selection, legacy migration, or unrelated cleanup.
- Each completed thread must update this table and add one progress-log row
  containing the exact commands it ran and any remaining limitations.

### Handoff template

Every implementing thread should leave a concise handoff containing:

```text
Workstream:
Status:
Files changed:
Behavior changed:
Tests run and results:
Tests not run:
Remaining risks or follow-up:
```

## Workstream 0: Reopen Phase 3 and capture the baseline

### Changes

1. Change Phase 3 from `Complete` to `In progress` in
   `REPOSITORY_DURABLE_RECOVERY_PLAN.md`.
2. Do not change the approved Phase 3 scope or acceptance criteria.
3. Record the pre-fix results of:

   ```sh
   go test ./...
   go vet ./...
   go test -race ./...
   git diff --check
   ```

4. Confirm that the current minikube environment overrides `resticImage` with
   the locally built combined image. Record that this override explains why the
   existing E2E suite does not detect the unsafe general default.

### Acceptance criteria

- Phase 3 is visibly reopened while its acceptance criteria are unmet.
- Baseline failures, if any, are preserved and reported before implementation
  changes begin.

## Workstream 1: Correct the combined runner-image contract

### Production changes

1. Remove the official Restic-only image as the default from
   `internal/config/config.go`.
2. Require `--restic-image` in every non-dry-run, non-cleanup mode that can
   create a runner Job.
3. Treat the setting as the combined project runner image for backup,
   verification, restore, bootstrap-probe, and repository-state stages.
4. Validate an immutable semantic-version tag or digest during configuration
   validation, before Kubernetes clients or namespace prerequisites are
   created.
5. Preserve the `:local` exception only for the minikube development harness.
6. Keep repository-state Job-builder validation as defense in depth.
7. Change `jsonnet/backup.libsonnet` so the library does not silently render
   `restic/restic:0.18.1`. Require the caller to provide the combined runner
   image until a real released default is available.
8. Keep `jsonnet/environments/minikube/main.jsonnet` explicitly pointed at the
   locally built combined image.
9. Correct comments that still describe `resticImage` as a backup/forget/prune
   image rather than the common runner image.

### Focused tests

- Normal configuration without `--restic-image` fails validation.
- Dry-run and explicit-cleanup configuration retain their documented
  exemptions.
- Floating image tags fail validation for runner-creating modes.
- Valid semantic project-image tags and digests pass.
- The minikube `:local` image remains accepted by the local harness.
- Candidate and repository-state Job builders receive the exact same configured
  image.
- A container smoke check proves the built image contains executable
  `backup-orchestrator` and `restic` binaries.

### Acceptance criteria

- No supported default configuration can create a repository-state Job with a
  known Restic-only image.
- Invalid runner-image configuration fails before any Kubernetes mutation.
- No new image configuration field or packaging architecture is introduced.

## Workstream 2: Enforce complete repository/PVC agreement

### Structured repository proof

Extend the concrete repository-state result so a committed inspection carries
the selected commit's:

- backup pipeline ID;
- acceptance mode;
- snapshot identity version;
- verification status;
- verification completion time when applicable; and
- HEAD's latest-successful-verification commit and completion time when one
  exists.

Implementation requirements:

1. Populate the fields only from the already parsed and validated canonical
   commit and HEAD records in `internal/repositorystate`.
2. Extend the strict runner-result protocol with concrete typed fields. Do not
   add untyped maps or `any`.
3. Reject impossible combinations, including:
   - a normal commit whose backup pipeline ID differs from its commit ID;
   - `succeeded` verification without a canonical completion timestamp;
   - `not-required` verification with a current-commit completion timestamp;
   - latest-successful-verification facts that disagree with validated HEAD.
4. Keep exact repository ID, commit hash, HEAD generation, snapshot ID, and
   source validation unchanged.

### Orchestrator agreement check

Replace the four-field annotation comparison in `reconcileBackup` with one
typed validation helper.

The helper must validate:

- `last-attempt-operation` is `backup`;
- `last-attempt-status` is `Succeeded`;
- the previous attempt pipeline equals the inspected normal commit's backup
  pipeline and commit ID;
- `last-backup-status` is `Succeeded`;
- repository scope matches;
- commit ID matches;
- full Restic snapshot ID matches;
- acceptance mode is `pipeline-policy` and matches the commit;
- snapshot identity version is `typed-v1` and matches the commit;
- verification status matches the commit; and
- the PVC's latest successful validation timestamp agrees with the validated
  HEAD verification facts.

Use the existing durable-finalization adapter rather than creating a second
independent parser for the same annotations. Apply the check whenever a backup
pipeline is using an inspection result for an already committed repository,
including pre-commit resumption. Do not require Phase 3 accepted-history fields
for a truly missing or initialized repository.

On disagreement:

1. Record a `NeedsAttention` attempt without overwriting the previous accepted
   `last-backup-*` projection.
2. Preserve the repository-inspection Job and all existing pipeline evidence.
3. Create no new VolumeSnapshot, derived PVC, candidate Job, verification Job,
   or commit Job.
4. Return an error that identifies every mismatched field.

Strengthen current-commit finalization so the canonical commit request,
repository-state result, pipeline identity, and PVC projection contain the same
complete proof before cleanup begins.

### Focused tests

Add table-driven tests that independently corrupt:

- attempt operation;
- attempt status;
- attempt pipeline;
- backup status;
- repository scope;
- commit ID;
- snapshot ID;
- acceptance mode;
- snapshot identity version;
- verification status; and
- verification timestamps.

Each mismatch must produce `NeedsAttention`, preserve prior accepted backup
fields and Kubernetes evidence, and create no data-path resource. Also test:

- a completely matching committed history proceeds;
- `verification=succeeded` requires its exact completion time;
- `verification=not-required` validates carried-forward HEAD verification;
- commit success plus PVC patch failure resumes only finalization;
- contradictory commit results cannot clean up evidence; and
- inspection results with missing or internally inconsistent proof are rejected
  by the strict protocol.

### Acceptance criteria

- No candidate or commit can proceed while repository and PVC acceptance facts
  contradict one another.
- Source-PVC success and repository HEAD name the same exact normal pipeline,
  commit, snapshot, acceptance mode, identity version, and verification facts.
- Contradictions are durable, actionable, and non-destructive.

## Workstream 3: Restore the clone-failure orchestration test

### Test repair

Repair the existing clone-creation failure test so it calls
`reconcileBackup`, not `createClonePVC` directly.

1. Add a terminal-succeeded repository-inspection Job and exact controlled Pod
   result to the fixture.
2. Use a valid repository scope, pipeline ID, structured request, immutable test
   image, and `initialized` inspection result.
3. Keep the ready VolumeSnapshot and injected clone-PVC API failure.
4. Invoke `reconcileBackup` from the reconstructed `snapshot-ready` state.
5. Assert that:
   - the injected clone error is returned;
   - no backup, verification, initialization, or commit Job is created;
   - no existing evidence is deleted;
   - reconstruction remains `snapshot-ready`; and
   - the original snapshot and repository-inspection evidence remain exact.

If a lower-level `createClonePVC` failure test is still valuable, keep it as a
separate accurately named test rather than substituting it for orchestration
coverage.

### Acceptance criteria

- The test fails if repository sequencing or an in-process transition advances
  the pipeline after the Kubernetes clone creation fails.
- Test names and failure messages describe the layer actually being exercised.

## Workstream 4: Remove unreachable legacy backup behavior

### Production cleanup

Remove the `ExitCodeRepositoryExistsEmpty` and
`ExitCodeRepositoryExistsNotEmpty` cases from candidate-backup completion in
`internal/orchestrator/service.go`.

Keep those protocol values where the current bootstrap-probe implementation
still uses them. Do not implement Phase 6 selection or alter the restore-test
feature gate in this workstream.

### Focused tests

- A failed candidate is finalized as a failed backup attempt and never starts
  a restore.
- Candidate-backup reconciliation contains no raw-`latest` transition.
- The candidate script contains no initialization, retention, empty-volume
  safety check, or bootstrap outcome handling.
- Existing bootstrap-probe tests continue to cover missing, empty, and
  non-empty target classifications.

### Acceptance criteria

- Candidate backup has one unambiguous failure path.
- Bootstrap eligibility decisions exist only in the bootstrap workflow.
- No reachable normal backup path performs raw-`latest` recovery.

## Workstream 5: Phase 3 E2E coverage

Keep `RUN_RESTORE_TEST=0`; exact HEAD recovery remains Phase 6 work.

### Combined-image check

During the baseline Phase 3 backup:

1. Prove repository inspection, initialization when present, candidate,
   verification, and commit Pods use the locally built combined image.
2. Compare a live runner Pod's `imageID` with the image loaded into the selected
   minikube profile so a same-tag cache cannot mask the source under test.
3. Continue using forced image removal and `minikube image load --overwrite` in
   setup.

### Durable-state contradiction scenario

1. Begin with the valid baseline repository HEAD and source-PVC accepted
   projection.
2. Capture HEAD bytes and the prior successful PVC fields.
3. Corrupt one authoritative PVC fact, preferably the prior pipeline ID or
   verification status.
4. Run one orchestrator Job.
5. Assert:
   - overall failure with `NeedsAttention`;
   - no new VolumeSnapshot, clone, candidate, verification, or commit resource;
   - the repository-inspection evidence is preserved;
   - prior successful `last-backup-*` fields remain unchanged; and
   - `HEAD.json` is byte-for-byte unchanged.
6. Restore or recreate the fixture before later scenarios.

### Harness constraints

- Keep the new scenario linear with other shared-repository tests.
- Do not add an arbitrary suite-wide timeout increase.
- Use existing bounded wait and debug helpers.
- Run `bash -n` and `shellcheck` on every edited harness script.
- Run `make e2e` directly; it owns profile selection. If manual `kubectl`
  diagnostics are necessary, follow the explicit-context rules in `AGENTS.md`.

### Acceptance criteria

- The E2E suite detects both an incorrect combined runner image and an
  incomplete source-PVC/repository agreement check.
- Existing Phase 3 verification-failure, reconstruction, capacity, and cleanup
  scenarios still pass.
- No Phase 6 restore behavior is silently enabled or claimed as covered.

## Workstream 6: Documentation closeout and final verification

### Documentation

Update:

- `IMPLEMENTATION.md` with the required combined runner-image contract and full
  committed-history agreement behavior;
- `TESTING.md` with the new focused tests and E2E scenarios;
- the AI-authored section of `README.md` with the corrected `resticImage`
  requirement; and
- `REPOSITORY_DURABLE_RECOVERY_PLAN.md` with the final Phase 3 evidence.

Do not edit the human-authored README section. The stale `DESIGN.md` sentence
that described a version-pinned default runner image must be aligned with this
plan's approved explicit combined-image requirement; no other design-contract
change is part of this remediation.

### Final verification order

Run narrow checks before repository-wide and integrated checks:

```sh
go test ./internal/config ./internal/restic
go test ./internal/repositorystate ./internal/pipeline
go test ./internal/orchestrator
go test ./...
go vet ./...
go test -race ./...
bash -n jsonnet/environments/minikube/run-e2e.sh jsonnet/environments/minikube/e2e/*.sh
(cd jsonnet/environments/minikube && shellcheck -x run-e2e.sh)
make e2e
```

The harness modules share configuration and functions through `run-e2e.sh`.
Use ShellCheck's `-x` whole-program mode from that script's directory so every
sourced module is checked with its actual assignments and call context; linting
the modules independently produces false `SC2034`/`SC2154` findings.

If the full E2E suite fails, preserve the first failure evidence and use the
troubleshooting workflow in `AGENTS.md`. Do not repeatedly rerun the full suite
as the primary debugging loop.

### Phase 3 completion gate

Mark Phase 3 `Complete` again only when all of the following are true:

- the combined runner-image contract fails safely before Kubernetes mutation;
- normal backup can execute every repository-state stage with that image;
- full PVC/repository agreement is enforced and fault-tested;
- commit success plus PVC patch failure resumes only finalization;
- candidate failure cannot enter legacy auto-restore behavior;
- the restored orchestration-level clone failure test passes;
- all local, race, shell, render, and Phase 3 E2E checks pass; and
- public documentation accurately describes implemented behavior and deferred
  Phase 4/6 work.

## Suggested reviewable commit sequence

1. **Combined runner-image contract**: configuration, Jsonnet, focused tests,
   and directly related documentation.
2. **Complete accepted-state agreement**: repository results, protocol,
   orchestration, reconstruction/finalization checks, and focused tests.
3. **Test and dead-code cleanup**: restore the clone failure test and remove the
   unreachable candidate auto-restore branch.
4. **E2E and closeout**: add integrated change detectors, run final evidence,
   update documentation, and mark Phase 3 complete.

## Progress log

| Date | Workstream | Status | Update | Evidence / handoff |
| --- | --- | --- | --- | --- |
| 2026-08-02 | Planning | Complete | Recorded the Phase 3 review remediation work, dependencies, thread boundaries, and acceptance gates | This document |
| 2026-08-02 | 0 | Complete | Reopened Phase 3 and captured the pre-fix baseline | `go test ./...`; `go vet ./...`; `go test -race ./...`; `git diff --check` all passed |
| 2026-08-02 | 1-4 | Complete | Implemented the combined-image contract, complete agreement proof, orchestration test repair, and candidate dead-code removal | `go test ./internal/config ./internal/repositorystate ./internal/restic ./internal/orchestrator` passed |
| 2026-08-02 | 5 | Complete | Added combined-image identity and durable contradiction scenarios, repaired affected fixtures, and completed the default suite | `bash -n jsonnet/environments/minikube/run-e2e.sh jsonnet/environments/minikube/e2e/*.sh`; `make e2e` passed with `RUN_RESTORE_TEST=0` |
| 2026-08-02 | 6 | Complete | Aligned public docs, including the stale default-image design sentence, corrected ShellCheck to lint the sourced harness as one program, and completed every final gate | Jsonnet render, Go test/vet/race, Bash syntax, ShellCheck 0.11.0, diff check, container binary smoke, and default E2E passed |
| 2026-08-02 | Post-implementation audit | Complete | Re-read the approved contract and plan, removed the unintended commit-resumption agreement exception, bound committed results to the exact source namespace/PVC, tightened the builder's local-image exception, and expanded focused tests | `go test ./internal/config ./internal/restic ./internal/orchestrator`; `go test ./...`; `go vet ./...`; `go test -race ./...`; Jsonnet render; `bash -n`; `git diff --check`; and `make e2e` all passed |
