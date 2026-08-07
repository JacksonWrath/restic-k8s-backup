# Homelab E2E Simplification Plan

**Status:** Approved and ready. Runtime task S8 is complete. Do not begin E0
until the user starts the required fresh coordinator workstream.

## 1. Purpose and entry guard

This plan replaces the obsolete minikube E2E harness after the runtime
simplification in `docs/HOMELAB_SIMPLIFICATION_PLAN.md` is complete. It is a
separate workstream because the current E2E suite encodes the old repository
transaction, recovery, fixture-cleanup, and orchestration behavior. It is not
a trustworthy checkpoint while the runtime is being simplified, and it does
not need to remain runnable during this work.

Do not start this plan automatically from the runtime simplification thread.
The runtime coordinator must stop after its final local gate. The user will
start a fresh coordinator thread for this plan.

The fresh coordinator must confirm, without running E2E, that:

- The runtime simplification plan is complete.
- `docs/DESIGN.md` contains the finalized homelab behavioral contract.
- `go test ./...`, `go vet ./...`, `go test -race ./...`,
  `make restic-integration`, and the final Jsonnet render pass succeeded.
- No agent from the runtime simplification plan will be reused.

Only then may E0 begin. Updating this plan or its readiness status does not
itself start implementation.

## 2. Acceptance strategy

The E2E suite is a small black-box sanity check, not a second implementation of
the orchestrator's state-machine tests. Its purpose is to prove that the final
rendered deployment, RBAC, Kubernetes resources, CSI snapshot/clone path, NFS
repository, combined image, Restic workers, and public PVC annotations work
together for the product's main workflows.

Use the cheapest layer that can prove each behavior:

- Go unit tests own configuration matrices, state transitions, API-error
  handling, ownership validation, scheduling limits, and exact patch behavior.
- `make restic-integration` owns detailed Restic exit-status, tag mutation,
  selection, retention, prune, and comparison semantics.
- Minikube E2E owns only representative cross-component workflows that cannot
  be established by either of those layers.

E2E assertions use documented external facts: Kubernetes status, the stable
labels and PVC milestones from the design, exact full Restic IDs and tags, and
restored file contents. They must not depend on private Go phases, source file
names, log wording, randomly generated resource names, or a copied worker spec.
Logs remain diagnostic evidence rather than the sole success oracle.

The four scenarios in section 7 intentionally sample representative happy
paths and a few high-value safety boundaries. They do not exhaustively replay
every branch in `docs/DESIGN.md`.

## 3. Scope and cutover boundary

This plan owns only:

- The existing `jsonnet/environments/minikube/run-e2e.sh` and
  `jsonnet/environments/minikube/e2e` tree for deletion at final cutover.
- A temporary side-by-side `jsonnet/environments/minikube/run-e2e-next.py` and
  `jsonnet/environments/minikube/e2e_next` tree during reimplementation, and
  their final `run-e2e.py` and `e2e` names after cutover.
- Test-only minikube environment configuration and fixtures, including narrow
  changes to `jsonnet/environments/minikube/main.jsonnet` or `spec.json` when
  needed to select a supported final mode, interval, or the test NFS service.
- Test-only pinned NFS CSI and in-profile NFS server fixtures. A node-backed
  directory used only by that server is fixture infrastructure, not a
  production `hostPath` storage mode.
- Narrow `Makefile` targets used to select or run E2E scenarios.
- The E2E sections of `docs/TESTING.md`.
- The E2E authority and command guidance in `AGENTS.md` at final cutover.

Production Go code, production Jsonnet libraries, the public behavioral
contract, and ordinary operator documentation are frozen during this plan.
The temporary E2E tree may reuse small context-safe helpers or fixture ideas
from the old harness after inspection, but legacy scenarios and mutation logic
are not copied wholesale.

If an E2E task appears to expose a production defect, the agent must preserve
the exact first failure and report it. It must not change production code,
weaken an assertion, add a compatibility path, or broaden reconciliation to
make the scenario pass. The coordinator stops that task and asks the user
whether to open a separate production-fix thread.

The old suite is not a specification. A failure from an obsolete fixture,
locator, assertion, wait condition, cleanup step, or scenario order is a test
defect until the final design and direct runtime evidence show otherwise.

## 4. Reimplementation and agent model

Build the replacement beside the legacy harness, validate it scenario by
scenario, and switch the public targets only after all replacement scenarios
pass. The legacy harness is retained only as read-only reference until the
cutover; keeping it runnable is not a gate.

Run E0 through E6 strictly in order with one active sub-agent at a time.

- Create every task agent with the `gpt-5.6-terra` model and high reasoning
  effort. Spawn it with `fork_turns="none"` so the model override is valid and
  the agent receives only the task and repository documents named in its
  assignment rather than the coordinator's conversation history.
- Use one fresh sub-agent for every task.
- Never assign one sub-agent to more than one task. A task agent may receive
  follow-up instructions only while completing its current task; after its
  handoff is accepted, do not reuse it for implementation, review,
  remediation, or a later task.
- Do not dispatch the next task until the current task's static or focused gate
  passes.
- An agent must report a needed out-of-scope change instead of making it.

Each handoff records:

1. Files added, changed, and deleted.
2. Exact commands run and their results.
3. The scenario namespace, PVC, repository identity, and cluster-scoped
   resources it created.
4. Whether failure evidence was preserved or cleanup completed.
5. Any possible production defect, without attempting a production fix.

## 5. Test-execution discipline

### 5.1 No legacy baseline run

Do not run the existing suite before or during replacement. Its result is not
an acceptance baseline and must not drive runtime changes.

### 5.2 Focused replacement loop

Before cutover, the focused interface is:

```sh
make e2e-next-infra-smoke
make e2e-next-scenario E2E_SCENARIO=<scenario-name>
```

After cutover, the supported interfaces are:

```sh
make e2e-infra-smoke
make e2e-scenario E2E_SCENARIO=<scenario-name>
make e2e
```

A focused infrastructure run recreates the dedicated profile and proves the
shared cluster prerequisites without running a product scenario. A focused
scenario run recreates the dedicated profile, establishes the already-proven
infrastructure, installs the final runtime, and runs exactly one named
scenario. A missing or unknown scenario name fails before any minikube, Tanka,
Docker, or kubectl mutation.

E0 uses static checks only. E1 runs only the infrastructure smoke. E2, E3, and
E4 run only the replacement scenarios they own. E5 performs the cutover and
documentation update without starting a cluster. `make e2e` is reserved for
E6 and is invoked once.

### 5.3 Diagnose before rerunning

When a focused infrastructure smoke or scenario run fails:

1. Preserve its namespace, Jobs, Pods, PVCs, VolumeSnapshots, annotations,
   Restic state, events, and logs.
2. Determine whether the product workflow or the harness assertion, locator,
   wait, fixture, or cleanup failed.
3. Use focused read-only diagnostics with the explicit E2E context.
4. Fix only the owning test concern and rerun that one focused command.
5. Never run the complete suite to diagnose a focused failure.

A quiet or apparently nonterminating external task is investigated without
erasing its state, then returned to the user for direction. The harness and
task agent must not invent a wall-clock deadline, kill the task, or treat the
lack of progress as permission to retry.

### 5.4 One pre-scenario infrastructure retry

The harness may perform one clean-profile retry only for an unambiguous
external infrastructure startup or transport failure before the
infrastructure assertions or any named scenario begin. Examples include a
failed minikube start, addon startup transport failure, or image-load transport
failure. It records the first attempt and the retry.

There is no retry for an infrastructure-smoke assertion, image-digest
mismatch, product workflow, scenario assertion, diagnostic, or cleanup
failure. Scenario functions have no retry wrapper. Focused scenario reruns
remain manual and occur only after diagnosis and an owning test correction;
the complete suite is not rerun.

## 6. Target harness contract

The replacement harness must:

- Use Python 3 and only its standard library for orchestration. Invoke
  `minikube`, `kubectl`, `tk`, and Docker with argument arrays and parse
  structured JSON; do not use `shell=True`, a Python Kubernetes client, or an
  external test framework.
- Treat `MINIKUBE_PROFILE`, defaulting to `restic-e2e-test`, as an explicit
  input to every minikube command.
- Pass `--context=<profile>` to every kubectl command and never read, set, or
  rely on the caller's current context.
- Render the test deployment with `tk show` and apply the rendered stream with
  explicit-context kubectl. Do not run `tk env set` or `tk apply`, both of
  which would reintroduce environment/current-context state into the harness.
- Delete and recreate the dedicated profile before every focused run and once
  before the final complete-suite run. The complete suite builds and loads its
  image once, then runs scenarios serially in that profile.
- Install a pinned `nfs.csi.k8s.io` driver and a pinned NFSv4 server inside the
  dedicated profile. Give the server a profile-local backing directory that is
  independent from the application-managed PV/PVC pair, and point only the
  minikube render at the server's stable Service DNS name and export.
- Keep the in-profile NFS server, its backing directory, and its fixture
  metadata outside the stable application labels so explicit managed cleanup
  cannot select them. Do not add a production `hostPath` exception or expose
  the server backing directory directly to application workers.
- Build one combined local image, load it into that profile, and compare the
  loaded image digest with the `imageID` of a live smoke Pod before running a
  workflow. Do not infer freshness from the mutable local tag.
- Run scenarios serially. There is no background scenario group, parallel
  toggle, feature gate, or order dependency.
- Give each scenario one unique namespace, source-PVC name, repository path,
  and scenario-specific cluster-scoped fixture names. A scenario must not
  depend on another scenario's repository or Kubernetes resources.
- Delete a successful scenario's namespace and cluster-scoped fixtures before
  the next scenario. Preserve a failed scenario unchanged and print the exact
  commands needed to inspect it.
- Discover ephemeral resources through the documented stable labels and
  relationships. When exactly one object is expected, fail on zero or multiple
  matches instead of selecting `.items[0]` or sorting by creation time.
- Poll exact Kubernetes objects without a harness wall-clock deadline and emit
  focused Job, Pod, PVC, VolumeSnapshot, event, and image-ID diagnostics on
  failure. Cleanup and diagnostic errors must not hide the first scenario
  failure. If a task does not terminate, preserve and inspect its state and
  return control to the user.
- Provide one small finite-poll helper that creates a uniquely named Job from
  the rendered CronJob, observes that exact Job and Pod to terminal state,
  records its success or expected failure, and preserves the first error. A
  scenario may call it repeatedly until a documented public milestone is
  observed. It has no overall deadline and no knowledge of private Go phases.
- Invoke the installed application through the rendered CronJob or the final
  documented CLI modes. Do not reproduce private worker commands or create
  synthetic internal worker Jobs merely to force an orchestrator state.
- Remove historical resource scrub lists, NFS claim-UID patching, repository
  record mutation, legacy-label cleanup, raw-Restic `latest` selection, and
  production fault-injection settings.
- Never delete or rewrite NFS repository data merely to make a scenario or
  explicit cleanup pass. Deleting the whole dedicated minikube profile between
  independent runs is environment disposal, not a product cleanup assertion.

Keep the Python implementation small and grouped by configuration, command
execution, cluster lifecycle, fixtures, Kubernetes queries, diagnostics, and
the four scenarios. Model only the few outcomes the harness needs; do not
create a generic workflow engine or copy the Go orchestrator's state machine.
Use test-only inspector Pods or Jobs only when Kubernetes/PVC access is
required to read a documented observable fact, and keep them independent of
the application's private worker contract. Thin kubectl and minikube wrappers
must always add the explicit context or profile.

The plan review already proved this topology on a fresh minikube 1.38.1,
Kubernetes 1.35.1 Docker-driver profile on ARM64 using NFS CSI v4.13.2 and a
digest-pinned `sharedvolume/nfs-server:v0.1.0` image. The exact static PV/PVC
shape bound through Service DNS, retained its sentinel after PV/PVC deletion,
and remounted read-only after recreation. E1 turns that accepted feasibility
result into the maintained test fixture; it does not reopen production storage
design or run the obsolete harness.

## 7. Scenario boundary

The replacement suite contains exactly these four named scenarios:

| Name | Representative product promise |
| --- | --- |
| `backup-scheduling` | A fresh enabled PVC is backed up from a CSI snapshot/clone, the exact complete Restic snapshot and PVC milestone agree, the terminal worker and temporary data-path resources are cleaned after result projection, an ordinary not-due poll is a no-op, and one force request causes exactly one additional backup. |
| `interrupted-recovery` | Repeated ordinary finite polls while a worker is active do not create duplicate inspection or mutating workers; a poll after terminal completion finalizes the exact snapshot, leaving later not-due polling unblocked. |
| `verification-restore` | A due verification restores and compares the exact new backup, records `verified`, and a successful explicit restore of that full ID into a recreated empty PVC projects the restore milestone, clears the matching override, and restores the expected file contents and tree. |
| `cleanup-isolation` | One invalid PVC does not prevent a valid PVC backup, compatible stable NFS infrastructure is reused, explicit cleanup removes only resources authorized by both stable labels, an unmatched sentinel remains, and the Restic repository data remains readable. |

Scenario checks should validate public outcomes, not every intermediate
transition. In particular:

- `backup-scheduling` may observe the VolumeSnapshot and clone while they
  exist to prove the CSI path, but it locates them by the public run/source
  labels and validates their Kubernetes source relationships rather than
  assuming generated names.
- `interrupted-recovery` is driven by serial CronJob-derived polls rather than
  orchestrator process deletion or passive waiting for a worker to finish. A
  poll while the worker is active proves the same exact run remains in flight
  without a duplicate. The first poll after terminal completion finalizes it,
  and a later poll proves the PVC is not due.
- `verification-restore` uses an exact ID captured from the complete snapshot.
  It does not mutate a verification volume concurrently or inject a private
  comparison failure. Detailed failure/retry behavior remains below E2E.
- `cleanup-isolation` uses a supported invalid per-PVC setting for the failing
  PVC and a valid independent PVC. It does not manufacture malformed internal
  Jobs, partial NFS bindings, or API observation failures.

The following boundaries remain in Go unit or real-Restic integration tests
and must not be duplicated in minikube:

- Restic exit statuses 1 and 3, tag-induced ID changes, explicit parent
  selection, abandoned-candidate forgetting, detailed retention filtering,
  and prune retry semantics.
- Verification failure, skipped maintenance, and the later retry matrix.
- Failed/expired/missing/partially prepared run replacement variants beyond
  the single representative interruption workflow.
- Newest-versus-exact restore selection matrices, partial-restore retry, and
  exact compare-and-patch races for one-shot authorization.
- Active-mount refusal, non-empty-target authorization and refusal, and the
  distinction between pre-worker and worker-side restore rejection.
- Partial, unmanaged, and incompatible NFS pair matrices; credential update
  and collision matrices; per-kind cleanup ordering and revalidation races.
- Shared-capacity permutations, terminal-worker exclusion, disabled or missing
  source inventory, uncertain Kubernetes observations, and API-error paths.
- Result-schema contradictions and configuration/annotation parsing matrices.

## 8. E0 — Inventory the final contract and scaffold the replacement

**Owner:** One fresh harness agent.

**Tasks:**

1. Read the final `docs/DESIGN.md`, relevant `docs/IMPLEMENTATION.md` and
   `docs/TESTING.md` sections, `AGENTS.md`, the final Makefile and minikube
   render, and the existing harness without running it. Only the E2E deferral
   warning in `docs/TESTING.md` is authoritative until this plan's E5 cutover;
   older scenario descriptions are historical.
2. Record in the handoff the final supported CLI flags, annotations, stable
   labels, CronJob identity, rendered mode controls, and fixture prerequisites
   that the replacement will use. If any scenario cannot be driven or observed
   through that public surface, stop rather than guessing an internal hook.
3. Create the side-by-side `run-e2e-next.py` entrypoint and `e2e_next` Python
   package. Do not translate the legacy shell harness wholesale. Reuse only
   small fixture facts that remain valid under the final contract.
4. Implement strict command and scenario validation, argument-array command
   wrappers, structured JSON reads, clean-profile lifecycle, explicit-context
   render and apply, focused diagnostics, success cleanup, and failure
   preservation.
5. Implement the small finite-poll helper from section 6. Keep public milestone
   evaluation in scenario code rather than teaching the helper private phases.
6. Add the exact four-name dispatcher. Scenario functions initially fail with
   a clear `not implemented` result and must never silently pass.
7. Add narrow standard-library tests for pre-mutation input validation,
   explicit profile/context command construction, exact zero/one/many object
   selection, first-error preservation, and the infrastructure-only retry
   classifier.
8. Add only the temporary `make e2e-next-infra-smoke` and
   `make e2e-next-scenario` targets. Do not change the existing `make e2e` or
   legacy entrypoint in this task.

**Verification:**

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s jsonnet/environments/minikube/e2e_next -p 'test_*.py'
git diff --check
```

Exercise missing and unknown scenario validation only through the
standard-library tests or another path guaranteed to fail before cluster
mutation. Do not start minikube or run a scenario in E0.

## 9. E1 — Prove the profile infrastructure and repository storage

**Owner:** One fresh infrastructure agent after E0.

**Tasks:**

1. Add a pinned upstream `nfs.csi.k8s.io` deployment and a pinned, multi-arch
   NFSv4 server for the dedicated profile. Record the exact release, manifest,
   image, and digest choices in the handoff.
2. Back the NFS server with a profile-local node directory independent from
   all application-managed PV/PVC objects. Keep the server privileged only as
   required by the test fixture and outside application stable labels.
3. Point the minikube render at the server's stable Service DNS name, export,
   and `nfs.csi.k8s.io`. Do not add a production `hostPath` branch.
4. Implement `make e2e-next-infra-smoke` to recreate the dedicated profile,
   enable snapshot support, establish source-PVC CSI snapshot/clone support,
   install the NFS fixture, build and load the combined image, and prove the
   live smoke Pod uses the loaded image digest.
5. Create the exact final static repository volume shape: a prebound `manual`
   PV/PVC pair using 100Ti, RWX, `Retain`, the NFS CSI driver, and `server` and
   `share` volume attributes. Prove a test Pod can write and read a sentinel
   containing a nested file and empty directory.
6. Delete only the test client and static PV/PVC mount objects. Recreate the
   same mount shape and prove a read-only client still sees the sentinel and
   cannot write. This proves repository persistence is independent from the
   application-managed Kubernetes objects.
7. Clean the successful smoke profile. Preserve a failed smoke profile and its
   evidence. The single retry from section 5.4 applies only before smoke
   assertions begin.

**Focused verification:**

```sh
make e2e-next-infra-smoke
```

Do not run a product scenario or either complete suite in E1.

## 10. E2 — Backup scheduling and interruption recovery

**Owner:** One fresh scenario agent after E1.

**Tasks:**

1. Implement `backup-scheduling` using source data with a nested directory,
   regular file, and empty directory. Use serial finite polls to drive the
   workflow to its documented milestones.
2. Observe and validate the scenario's ready VolumeSnapshot and snapshot-backed
   read-only clone without depending on their generated names.
3. Assert that the source PVC milestone identifies the same run and exact
   completion time as the one `backup-complete` Restic snapshot with the
   expected source tags.
4. Assert the consumed terminal backup Job/Pod and temporary
   snapshot/clone/verification resources are gone after result projection.
5. Run one ordinary finite poll and prove a not-due PVC creates no new backup.
   Add `force-backup=true`, prove it is absent after the accepted run, and prove
   exactly one additional complete backup is produced. Unit tests retain
   responsibility for the atomic patch boundary.
6. Implement `interrupted-recovery` without deleting an orchestrator process.
   After a finite poll dispatches an observable active worker, promptly run
   another ordinary poll and prove it observes the same run without creating a
   duplicate inspection or mutating worker for that PVC.
7. Continue ordinary serial polls until the exact terminal worker result is
   projected. Prove the PVC completion milestone equals the Restic snapshot
   time, then run a later not-due poll and prove the PVC remains unblocked.

**Focused verification:**

```sh
make e2e-next-scenario E2E_SCENARIO=backup-scheduling
make e2e-next-scenario E2E_SCENARIO=interrupted-recovery
```

Do not run the other replacement scenarios or either complete suite.

## 11. E3 — Verification and explicit restore

**Owner:** One fresh scenario agent after E2.

**Tasks:**

1. Implement `verification-restore` with verification due for its initial
   backup, using serial finite polls to reach the public milestones.
2. Assert the exact new snapshot has `backup-complete` and `verified`, the
   backup and verification milestones advance, and temporary verification
   resources are removed.
3. Capture that full snapshot ID, recreate the same source PVC empty, set the
   exact restore override, deploy the supported restore-only render, and drive
   it with ordinary finite polls.
4. Prove the real Restore Job uses the expected public operation and target
   relationships and reaches terminal success against the NFS repository and
   PVC before its result is consumed.
5. Continue ordinary finite polls until the result is projected. Verify the
   terminal Restore Job/Pod are gone, the exact restore milestone is recorded,
   the matching snapshot override is cleared, and the expected file contents,
   nested directory tree, and empty directory were restored.
6. Do not duplicate active-mount or non-empty-target rejection in minikube.
   Those acceptance and authorization branches remain in focused Go tests. Do
   not inject verification failure, corrupt repository data, or reproduce
   private restore selection logic in the harness.

**Focused verification:**

```sh
make e2e-next-scenario E2E_SCENARIO=verification-restore
```

Do not run another replacement scenario or either complete suite.

## 12. E4 — Isolation and managed cleanup

**Owner:** One fresh scenario agent after E3.

**Tasks:**

1. Implement `cleanup-isolation` with one valid enabled PVC and one PVC carrying
   a supported invalid per-PVC setting. Prove the valid PVC still completes a
   backup even though an ordinary finite poll reports failure.
2. Disable or correct the invalid PVC, run another supported poll or forced
   backup, and prove the stable managed NFS PV/PVC pair is reused rather than
   replaced.
3. Create one sentinel of a Kubernetes kind scanned by explicit cleanup. Give
   it fewer than both stable installation labels and record its UID.
4. Run the explicit managed-resource cleanup mode. Assert managed Kubernetes
   resources are removed in the supported scope, the unmatched sentinel and
   its UID remain, and no active mount is used to manufacture an ambiguous
   cleanup outcome.
5. Use a small independent inspector to prove the exact scenario repository
   and completed snapshot remain readable after cleanup. Do not patch NFS
   bindings or recreate managed application infrastructure merely to perform
   this check.

**Focused verification:**

```sh
make e2e-next-scenario E2E_SCENARIO=cleanup-isolation
```

Do not run another replacement scenario or either complete suite.

## 13. E5 — Cut over the harness and documentation

**Owner:** One fresh cutover/documentation agent after E4.

**Tasks:**

1. Confirm the infrastructure smoke and all four replacement scenario commands
   passed independently and no failure evidence is awaiting diagnosis.
2. Delete the legacy shell entrypoint, `e2e` scripts, and obsolete test-only
   fixtures. Promote the replacement Python package and entrypoint to `e2e`
   and `run-e2e.py` without compatibility wrappers, old feature gates, or
   dormant scenarios.
3. Replace the temporary Make targets with strict `make e2e-infra-smoke` and
   `make e2e-scenario`; point `make e2e` at one infrastructure smoke followed
   by the Python four-scenario serial entrypoint in the same clean profile.
4. Replace only the E2E sections of `docs/TESTING.md` with the final
   infrastructure-smoke command, selector, clean-profile model, four
   workflows, failure-preservation behavior, and layered unit/Restic/E2E
   boundary.
5. Document `make e2e-infra-smoke` and `make e2e-scenario` as focused debugging
   interfaces and `make e2e` as the final clean-suite gate. Preserve every
   section explicitly marked as a human comment.
6. Replace the transitional E2E warning in `AGENTS.md` with the same final
   selector, explicit-profile/context, focused-debugging, infrastructure-only
   retry, and one-final-suite guidance. Keep `docs/DESIGN.md` as the approved
   final behavioral contract.
7. Remove instructions and fixtures for legacy feature gates, raw `latest`,
   repository records, automatic restore, dirty-cluster repair, parallel
   scenarios, private fault injection, and current-context mutation.

**Verification:**

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s jsonnet/environments/minikube/e2e -p 'test_*.py'
rg -n 'run-e2e\.sh|RUN_RESTORE_TEST|E2E_PARALLEL_TESTS|HEAD\.json|repository-state|bootstrap-probe|kubectl config|tk env set|tk apply|forceVerificationFailure' \
  AGENTS.md docs/TESTING.md jsonnet/environments/minikube || true
git diff --check
```

Review every match. A negative safety statement in `AGENTS.md` is allowed; a
legacy harness path, active command, or operator instruction is not. Do not
start minikube or run a scenario in E5.

## 14. E6 — Final E2E verification

**Owner:** One fresh verification agent after E5. It may edit no files while
the gate is running.

Run static checks first:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s jsonnet/environments/minikube/e2e -p 'test_*.py'
TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show jsonnet/environments/minikube \
  --ext-str imageTag=local
git diff --check
```

Then invoke the complete clean-profile suite exactly once:

```sh
make e2e
```

The harness may perform the one internal clean-profile infrastructure retry
defined in section 5.4 only before smoke assertions and scenarios begin. If an
infrastructure assertion or scenario fails, preserve the first failure and
stop. Report whether the evidence points to harness, fixture, assertion,
cleanup, or a possible production defect. Do not rerun the complete suite and
do not modify production code. If an external task appears nonterminating,
inspect it and return to the user for direction rather than killing or
rerunning it.

## 15. Serial dispatch table

| Order | Task | Fresh owner | Start gate |
| --- | --- | --- | --- |
| 1 | E0 final-contract inventory and Python replacement harness | Harness agent | Fresh coordinator confirms runtime plan completion |
| 2 | E1 infrastructure and repository-storage smoke | Infrastructure agent | Static replacement-harness checks pass |
| 3 | E2 backup/recovery | Scenario agent | Focused infrastructure smoke passes |
| 4 | E3 verification/restore | Scenario agent | E2 focused scenarios pass |
| 5 | E4 isolation/cleanup | Scenario agent | E3 focused scenario passes |
| 6 | E5 final cutover and E2E documentation | Cutover/documentation agent | Infrastructure smoke and all four scenarios pass |
| 7 | E6 final verification | Verification agent | Cutover static and documentation checks pass |

There is no concurrency wave, no agent reuse, and no automatic return to the
runtime simplification thread.

## 16. Completion criteria

The E2E simplification is complete only when:

- The legacy shell harness, fixtures, gates, parallelism, scrub logic, and
  obsolete assertions are gone.
- The Python replacement was implemented beside the legacy harness and
  promoted only after the focused infrastructure smoke and all four scenarios
  passed independently.
- The pinned in-profile NFS fixture proves the exact static CSI mount shape and
  repository-data persistence across deletion and recreation of the mount
  PV/PVC objects.
- Each scenario has isolated namespaced, repository, and cluster-scoped state.
- Failed resources and focused diagnostics are preserved until inspected.
- No scenario relies on raw `latest`, log wording, repository records,
  automatic restoration, resource repair, private fault injection, synthesized
  worker contracts, or current-context mutation.
- The suite proves one representative fresh backup and due/force decision,
  finite-poll recovery, successful verification and explicit restore,
  independent-PVC progress, and label-authorized cleanup with repository-data
  preservation.
- The complete clean-profile `make e2e` invocation passes once, with no retry
  beyond the single pre-assertion infrastructure exception.
- `AGENTS.md` and the E2E sections of `docs/TESTING.md` describe only the final
  harness, infrastructure smoke, and four workflows.
- No production behavior was changed merely to satisfy an obsolete test.

After E6 reports success or a preserved failure, this coordinator stops and
returns control to the user.
