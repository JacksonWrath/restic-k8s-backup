# Homelab E2E Simplification Plan

**Status:** Approved but blocked. Do not begin until runtime task S8 completes
and the user starts the required fresh coordinator workstream.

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

Only then may E0 begin.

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
  `jsonnet/environments/minikube/e2e` tree at final cutover.
- A temporary side-by-side `jsonnet/environments/minikube/run-e2e-next.sh` and
  `jsonnet/environments/minikube/e2e-next` tree during reimplementation.
- Test-only minikube environment configuration and fixtures, including narrow
  changes to `jsonnet/environments/minikube/main.jsonnet` or `spec.json` when
  needed to select a supported final mode or interval.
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

Run E0 through E5 strictly in order with one active sub-agent at a time.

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
make e2e-next-scenario E2E_SCENARIO=<scenario-name>
```

After cutover, the supported interfaces are:

```sh
make e2e-scenario E2E_SCENARIO=<scenario-name>
make e2e
```

A focused run recreates the dedicated profile, installs the final runtime, and
runs exactly one named scenario. A missing or unknown scenario name fails
before any minikube, Tanka, Docker, or kubectl mutation.

E0 uses static checks only. E1, E2, and E3 run only the replacement scenarios
they own. E4 performs the cutover and documentation update without starting a
cluster. `make e2e` is reserved for E5 and is run once.

### 5.3 Diagnose before rerunning

When a focused scenario fails:

1. Preserve its namespace, Jobs, Pods, PVCs, VolumeSnapshots, annotations,
   Restic state, events, and logs.
2. Determine whether the product workflow or the harness assertion, locator,
   wait, fixture, or cleanup failed.
3. Use bounded read-only diagnostics with the explicit E2E context.
4. Fix only the owning test concern and rerun that one scenario.
5. Never run the complete suite to diagnose a focused failure.

A quiet command or coordinator timeout is a diagnostic point, not permission
to rerun or erase evidence.

## 6. Target harness contract

The replacement harness must:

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
- Use bounded waits and emit focused Job, Pod, PVC, VolumeSnapshot, event, and
  image-ID diagnostics on failure. Cleanup and diagnostic errors must not hide
  the first scenario failure.
- Invoke the installed application through the rendered CronJob or the final
  documented CLI modes. Do not reproduce private worker commands or create
  synthetic internal worker Jobs merely to force an orchestrator state.
- Remove historical resource scrub lists, NFS claim-UID patching, repository
  record mutation, legacy-label cleanup, raw-Restic `latest` selection, and
  production fault-injection settings.
- Never delete or rewrite NFS repository data merely to make a scenario or
  explicit cleanup pass. Deleting the whole dedicated minikube profile between
  independent runs is environment disposal, not a product cleanup assertion.

Keep the implementation as ordinary Bash grouped by configuration, cluster
lifecycle, fixtures, assertions/diagnostics, and workflows. Do not create a
generic shell testing framework. Use test-only inspector Pods or Jobs only
when Kubernetes/PVC access is required to read a documented observable fact;
keep those helpers independent of the application's private worker contract.
A thin kubectl wrapper that always supplies the context and a thin minikube
wrapper that always supplies the profile are preferred to repeating those
safety arguments throughout every workflow.

## 7. Scenario boundary

The replacement suite contains exactly these four named scenarios:

| Name | Representative product promise |
| --- | --- |
| `backup-scheduling` | A fresh enabled PVC is backed up from a CSI snapshot/clone, the exact complete Restic snapshot and PVC milestone agree, temporary data-path resources are cleaned, the terminal worker remains inspectable, an ordinary not-due poll is a no-op, and one force request causes exactly one additional backup. |
| `interrupted-recovery` | Stopping only the orchestrator after a worker is active does not create a duplicate worker; a later finite invocation observes the existing run and finalizes its exact completed snapshot, leaving later not-due polling unblocked. |
| `verification-restore` | A due verification restores and compares the exact new backup, records `verified`, and an explicit restore of that full ID into a recreated empty PVC restores the expected file contents and tree; a mounted or non-empty target without authorization is refused without a Restore Job. |
| `cleanup-isolation` | One invalid PVC does not prevent a valid PVC backup, compatible stable NFS infrastructure is reused, explicit cleanup removes only resources authorized by both stable labels, an unmatched sentinel remains, and the Restic repository data remains readable. |

Scenario checks should validate public outcomes, not every intermediate
transition. In particular:

- `backup-scheduling` may observe the VolumeSnapshot and clone while they
  exist to prove the CSI path, but it locates them by the public run/source
  labels and validates their Kubernetes source relationships rather than
  assuming generated names.
- `interrupted-recovery` uses only process interruption and ordinary fixture
  data. It does not require a production pause hook. The fixture should contain
  enough data to make an active worker observable with a bounded wait; once
  observed, the orchestrator Pod is deleted and a new CronJob-derived
  invocation is started promptly.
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
   warning in `docs/TESTING.md` is authoritative until this plan's E4 cutover;
   older scenario descriptions are historical.
2. Record in the handoff the final supported CLI flags, annotations, stable
   labels, CronJob identity, rendered mode controls, and fixture prerequisites
   that the replacement will use. If any scenario cannot be driven or observed
   through that public surface, stop rather than guessing an internal hook.
3. Create the side-by-side `run-e2e-next.sh` and `e2e-next` tree. Reuse only
   small helpers that already pass explicit context and do not embed obsolete
   vocabulary or cleanup behavior.
4. Implement strict command/scenario validation, clean profile creation,
   snapshot-addon setup, final Jsonnet render plus explicit-context apply,
   image build/load/smoke proof, bounded diagnostics, per-scenario success
   cleanup, and failure preservation.
5. Add the exact four-name dispatcher. Scenario functions initially fail with
   a clear `not implemented` result and must never silently pass.
6. Add only the temporary `make e2e-next-scenario` target. Do not change the
   existing `make e2e` or legacy entrypoint in this task.

**Verification:**

```sh
bash -n jsonnet/environments/minikube/run-e2e-next.sh \
  jsonnet/environments/minikube/e2e-next/*.sh
shellcheck -x jsonnet/environments/minikube/run-e2e-next.sh
```

Exercise the missing/unknown scenario validation only if it is guaranteed to
fail before cluster mutation. Do not start minikube or run a scenario in E0.

## 9. E1 — Backup scheduling and interruption recovery

**Owner:** One fresh scenario agent after E0.

**Tasks:**

1. Implement `backup-scheduling` using source data with a nested directory,
   regular file, and empty directory.
2. Observe and validate the scenario's ready VolumeSnapshot and snapshot-backed
   read-only clone without depending on their generated names.
3. Assert that the source PVC milestone identifies the same run and exact
   completion time as the one `backup-complete` Restic snapshot with the
   expected source tags.
4. Assert temporary snapshot/clone/verification resources are gone and the
   most recent terminal backup Job/Pod remains inspectable.
5. Create one ordinary Job from the rendered CronJob and prove a not-due poll
   creates no new backup. Add `force-backup=true`, prove it is absent after the
   accepted run, and prove exactly one additional complete backup is produced.
   Unit tests retain responsibility for the atomic patch boundary.
6. Implement `interrupted-recovery`: observe an active backup worker, delete
   only its orchestrator Pod, start a new CronJob-derived invocation, and prove
   the same run is observed and finalized without a second worker for that PVC.
7. Prove the recovered PVC completion milestone equals the original Restic
   snapshot time and that an immediate later poll is not due.

**Focused verification:**

```sh
make e2e-next-scenario E2E_SCENARIO=backup-scheduling
make e2e-next-scenario E2E_SCENARIO=interrupted-recovery
```

Do not run the other replacement scenarios or either complete suite.

## 10. E2 — Verification and explicit restore

**Owner:** One fresh scenario agent after E1.

**Tasks:**

1. Implement `verification-restore` with verification due for its initial
   backup.
2. Assert the exact new snapshot has `backup-complete` and `verified`, the
   backup and verification milestones advance, and temporary verification
   resources are removed.
3. Capture that full snapshot ID. First prove that restore-only mode creates no
   Restore Job while another Pod actively mounts the target, then prove a
   non-empty unmounted target without authorization is also refused.
4. Recreate the same source PVC empty, request the captured full ID, run the
   supported restore-only deployment, and verify the restore milestone, cleared
   snapshot override, file contents, and directory tree.
5. Do not inject verification failure, corrupt repository data, or reproduce
   private restore selection logic in the harness.

**Focused verification:**

```sh
make e2e-next-scenario E2E_SCENARIO=verification-restore
```

Do not run another replacement scenario or either complete suite.

## 11. E3 — Isolation and managed cleanup

**Owner:** One fresh scenario agent after E2.

**Tasks:**

1. Implement `cleanup-isolation` with one valid enabled PVC and one PVC carrying
   a supported invalid per-PVC setting. Prove the valid PVC still completes a
   backup even though the finite orchestrator invocation reports failure.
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
   bindings or recreate managed infrastructure merely to perform this check.

**Focused verification:**

```sh
make e2e-next-scenario E2E_SCENARIO=cleanup-isolation
```

Do not run another replacement scenario or either complete suite.

## 12. E4 — Cut over the harness and documentation

**Owner:** One fresh cutover/documentation agent after E3.

**Tasks:**

1. Confirm all four replacement scenario commands passed independently and no
   failure evidence is awaiting diagnosis.
2. Delete the legacy `e2e` scripts and obsolete test-only fixtures. Promote the
   replacement tree and entrypoint to `e2e` and `run-e2e.sh` without retaining
   compatibility wrappers, old feature gates, or dormant scenarios.
3. Replace the temporary Make target with strict `make e2e-scenario`; point
   `make e2e` at the four-scenario serial entrypoint.
4. Replace only the E2E sections of `docs/TESTING.md` with the final selector,
   clean-profile model, four workflows, failure-preservation behavior, and
   layered unit/Restic/E2E boundary.
5. Document `make e2e-scenario` as the debugging loop and `make e2e` as the
   final clean-suite gate. Preserve every section explicitly marked as a human
   comment.
6. Replace the transitional E2E warning in `AGENTS.md` with the same final
   selector, explicit-profile/context, focused-debugging, and one-final-suite
   guidance. Keep `docs/DESIGN.md` as the approved final behavioral contract.
7. Remove instructions and fixtures for legacy feature gates, raw `latest`,
   repository records, automatic restore, dirty-cluster repair, parallel
   scenarios, private fault injection, and current-context mutation.

**Verification:**

```sh
bash -n jsonnet/environments/minikube/run-e2e.sh \
  jsonnet/environments/minikube/e2e/*.sh
shellcheck -x jsonnet/environments/minikube/run-e2e.sh
rg -n 'RUN_RESTORE_TEST|E2E_PARALLEL_TESTS|HEAD\.json|repository-state|bootstrap-probe|kubectl config|tk env set|tk apply|forceVerificationFailure' \
  AGENTS.md docs/TESTING.md jsonnet/environments/minikube || true
git diff --check
```

Review every match. A negative safety statement in `AGENTS.md` is allowed; a
legacy harness path, active command, or operator instruction is not. Do not
start minikube or run a scenario in E4.

## 13. E5 — Final E2E verification

**Owner:** One fresh verification agent after E4. It may edit no files while
the gate is running.

Run static checks first:

```sh
bash -n jsonnet/environments/minikube/run-e2e.sh \
  jsonnet/environments/minikube/e2e/*.sh
shellcheck -x jsonnet/environments/minikube/run-e2e.sh
TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show jsonnet/environments/minikube \
  --ext-str imageTag=local
git diff --check
```

Then run the complete clean-profile suite exactly once:

```sh
make e2e
```

If it fails, preserve the first failure and stop. Report the failing scenario
and whether the evidence points to harness, fixture, assertion, cleanup, or a
possible production defect. Do not rerun the complete suite and do not modify
production code.

## 14. Serial dispatch table

| Order | Task | Fresh owner | Start gate |
| --- | --- | --- | --- |
| 1 | E0 final-contract inventory and replacement harness | Harness agent | Fresh coordinator confirms runtime plan completion |
| 2 | E1 backup/recovery | Scenario agent | Static replacement-harness checks pass |
| 3 | E2 verification/restore | Scenario agent | E1 focused scenarios pass |
| 4 | E3 isolation/cleanup | Scenario agent | E2 focused scenario passes |
| 5 | E4 final cutover and E2E documentation | Cutover/documentation agent | All four replacement scenarios pass |
| 6 | E5 final verification | Verification agent | Cutover static and documentation checks pass |

There is no concurrency wave, no agent reuse, and no automatic return to the
runtime simplification thread.

## 15. Completion criteria

The E2E simplification is complete only when:

- The legacy harness, fixtures, gates, parallelism, scrub logic, and obsolete
  assertions are gone.
- The replacement was implemented beside the legacy harness and promoted only
  after all four focused scenarios passed independently.
- Each scenario has isolated namespaced, repository, and cluster-scoped state.
- Failed resources and focused diagnostics are preserved until inspected.
- No scenario relies on raw `latest`, log wording, repository records,
  automatic restoration, resource repair, private fault injection, synthesized
  worker contracts, or current-context mutation.
- The suite proves one representative fresh backup and due/force decision,
  interruption recovery, successful verification and explicit restore,
  independent-PVC progress, and label-authorized cleanup with repository-data
  preservation.
- The complete clean-profile `make e2e` run passes once.
- `AGENTS.md` and the E2E sections of `docs/TESTING.md` describe only the final
  harness and its four workflows.
- No production behavior was changed merely to satisfy an obsolete test.

After E5 reports success or a preserved failure, this coordinator stops and
returns control to the user.
