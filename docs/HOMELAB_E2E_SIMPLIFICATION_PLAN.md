# Homelab E2E Simplification Plan

## 1. Purpose and entry guard

This plan replaces the obsolete minikube E2E harness and scenarios after the
runtime simplification in `docs/HOMELAB_SIMPLIFICATION_PLAN.md` is complete.
It is deliberately separate because the current E2E suite encodes the old
repository transaction, recovery, fixture-cleanup, and orchestration behavior.
It is not a trustworthy checkpoint while the runtime is being simplified.

Do not start this plan automatically from the runtime simplification thread.
The runtime coordinator must stop after its final local gate. The user will
start a fresh coordinator thread for this plan.

The fresh coordinator must confirm, without running E2E, that:

- The runtime simplification plan is complete.
- `docs/DESIGN.md` contains the finalized homelab behavioral contract.
- `go test ./...`, `go vet ./...`, `go test -race ./...`,
  `make restic-integration`, and the final Jsonnet render pass.
- No agent from the runtime simplification plan will be reused.

Only then may E0 begin.

## 2. Scope boundary

This plan owns only:

- `jsonnet/environments/minikube/run-e2e.sh`
- Files under `jsonnet/environments/minikube/e2e`
- Test-only minikube fixtures
- Narrow `Makefile` targets used to select or run E2E scenarios
- The E2E sections of `docs/TESTING.md`

Production Go code, production Jsonnet libraries, the public behavioral
contract, and ordinary operator documentation are frozen during this plan.

If an E2E task appears to expose a production defect, the agent must preserve
the exact first failure and report it. It must not change production code,
weaken an assertion, add a compatibility path, or broaden reconciliation to
make the scenario pass. The coordinator stops that task and asks the user
whether to open a separate production-fix thread.

The old suite is not a specification. A failure from an obsolete fixture,
locator, assertion, wait condition, cleanup step, or scenario order is a test
defect until the final design and direct runtime evidence show otherwise.

## 3. Agent execution model

Run E0 through E5 strictly in order with one active sub-agent at a time.

- Create every task agent with the `gpt-5.6-terra` model and high reasoning
  effort.
- Use one fresh sub-agent for every task.
- Never assign one sub-agent to more than one task. A task agent may receive
  follow-up instructions only while completing its current task; after its
  handoff is accepted, do not reuse it for implementation, review, remediation,
  or a later task.
- Do not dispatch the next task until the current task's static or focused gate
  passes.
- An agent must report a needed out-of-scope change instead of making it.

Each handoff records:

1. Files added, changed, and deleted.
2. Exact commands run and their results.
3. The scenario namespace, PVC, repository identity, and shared resources it
   created.
4. Whether failure evidence was preserved or cleanup completed.
5. Any possible production defect, without attempting a production fix.

## 4. Test-execution discipline

### 4.1 No legacy baseline run

Do not run the existing full suite before replacing the harness. Its result is
not an acceptance baseline and must not drive runtime changes.

### 4.2 No interim full-suite runs

`make e2e` is reserved for E5 and is run once. E0 uses static checks only. E1,
E2, and E3 run only the named scenarios they own through the selector added by
E0. E4 changes documentation and runs no cluster test.

The focused interface is:

```sh
make e2e-scenario E2E_SCENARIO=<scenario-name>
```

The target recreates the dedicated profile, installs the final runtime, runs
exactly one named scenario, and leaves failed resources in place. An unknown or
missing scenario name fails before cluster mutation.

### 4.3 Diagnose before rerunning

When a focused scenario fails:

1. Preserve the first failure's namespace, Jobs, Pods, PVCs, VolumeSnapshots,
   annotations, Restic state, and logs.
2. Determine whether the product workflow or the harness assertion, locator,
   wait, fixture, or cleanup failed.
3. Use bounded read-only diagnostics with the explicit E2E context.
4. Fix only the owning test concern and rerun that one scenario.
5. Never run the full suite to diagnose a focused failure.

A quiet command or coordinator timeout is a diagnostic point, not permission to
rerun or erase evidence.

## 5. Target harness contract

The replacement harness must:

- Use `MINIKUBE_PROFILE`, defaulting to `restic-e2e-test`, as an explicit input
  to every minikube command.
- Pass `--context=<profile>` to every kubectl command and never run
  `kubectl config use-context`.
- Delete and recreate the dedicated profile before every focused scenario and
  before the one final full-suite run.
- Build one combined local image, load it into that profile, and verify a live
  test Pod's `imageID` matches the newly loaded image before diagnosing runtime
  behavior.
- Execute scenarios serially. There is no background scenario group or
  parallel toggle.
- Use one unique namespace, source PVC, and repository path for each scenario.
- Give cluster-scoped NFS PVs and RBAC fixtures scenario-specific names.
- Delete a successful scenario's namespace and cluster-scoped fixtures before
  the next scenario. Preserve a failed scenario unchanged.
- Remove historical resource scrub lists, NFS claim-UID patching, repository
  record mutation, legacy-label cleanup, and raw-Restic selection helpers.
- Use bounded waits and print focused Job, Pod, PVC, VolumeSnapshot, event, and
  image-ID diagnostics on failure.
- Avoid log text as the sole result oracle when Kubernetes status, PVC
  milestones, exact Restic IDs, and tags are available.
- Never delete or rewrite NFS repository data merely to make cleanup pass.

## 6. Scenario boundary

The suite contains exactly these six named scenarios:

| Name | Product workflow |
| --- | --- |
| `backup-scheduling` | Fresh backup, exact completion milestone, not-due poll, one-shot force, manual CronJob-derived poll, temporary cleanup, and retained terminal worker |
| `interrupted-recovery` | Active reattachment, failed or expired replacement, crash recovery after `backup-complete`, and due calculation from the original snapshot time |
| `verification-maintenance` | Verification not due, successful exact restore-and-compare, verification failure preserving backup completion, skipped maintenance, and a later eligible retry |
| `restore-safety` | Newest complete and full-ID restore selection, active-mount and non-empty refusal, one-shot non-empty authorization, and no automatic retry after partial failure |
| `infrastructure-cleanup` | NFS create/reuse/refusal, credentials, label-authorized cleanup, active-mount and unmatched-resource preservation, and repository-data preservation |
| `capacity-isolation` | Shared backup/restore capacity, terminal-worker exclusion, uncertain-observation blocking, disabled or missing source inventory, and independent PVC failure isolation |

The following boundaries stay in unit or `make restic-integration` tests and
must not be duplicated in Kubernetes scenarios:

- Restic exit statuses 1 and 3.
- Tag-induced snapshot-ID changes.
- Explicit parent selection.
- Abandoned-candidate forgetting.
- Detailed retention filtering and argument normalization.
- Result-schema contradiction matrices.
- Configuration and annotation parsing matrices.

## 7. E0 — Replace the harness and establish isolation

**Owner:** One fresh harness agent.

**Tasks:**

1. Read the final design and the existing harness without running it.
2. Delete obsolete scenario bodies, helpers, fixture mutations, feature gates,
   parallel execution, and historical scrub logic.
3. Implement the explicit profile/context, profile recreation, image build/load
   verification, bounded diagnostics, success cleanup, and failure-preservation
   rules from section 5.
4. Add the exact six-name scenario dispatcher. Scenario functions may initially
   fail with a clear `not implemented` result; they must not silently pass.
5. Add `make e2e-scenario` with strict `E2E_SCENARIO` validation. Retain
   `make e2e` as the all-scenarios entrypoint but do not run it.
6. Keep sourced Bash files small and grouped by configuration, cluster
   lifecycle, diagnostics, fixtures, assertions, and the six workflows. Do not
   recreate a generic shell framework.

**Verification:**

```sh
bash -n jsonnet/environments/minikube/run-e2e.sh \
  jsonnet/environments/minikube/e2e/*.sh
shellcheck -x jsonnet/environments/minikube/run-e2e.sh
```

Do not start minikube or run any scenario in E0.

## 8. E1 — Backup and interruption workflows

**Owner:** One fresh scenario agent after E0.

**Tasks:**

1. Implement `backup-scheduling` with direct assertions for the exact Restic
   snapshot ID, `backup-complete`, snapshot completion time, PVC milestone,
   temporary cleanup, and retained terminal worker.
2. Prove a later not-due wake and a manually created CronJob-derived Job do not
   back up every PVC.
3. Prove `force-backup=true` is consumed with `current-run` creation and causes
   one immediate backup.
4. Implement `interrupted-recovery` by interrupting the orchestrator at named
   observable boundaries rather than matching arbitrary log text.
5. Prove active reattachment, one replacement of failed or expired work,
   finalization from an exact run-tagged complete snapshot, and due calculation
   from its original snapshot time.

**Focused verification:**

```sh
make e2e-scenario E2E_SCENARIO=backup-scheduling
make e2e-scenario E2E_SCENARIO=interrupted-recovery
```

Do not run the other scenarios or the full suite.

## 9. E2 — Verification, maintenance, and restore safety

**Owner:** One fresh scenario agent after E1.

**Tasks:**

1. Implement `verification-maintenance` using exact snapshot IDs and tags.
2. Prove verification-not-due creates no verification PVC or restore work.
3. Prove due verification restores the exact new snapshot, compares contents
   and directory structure, adds `verified`, and advances only its successful
   milestone.
4. Inject one deterministic comparison failure. Prove the backup remains
   complete, the invocation fails, retention and prune are skipped without
   advancing milestones, and a later eligible backup retries maintenance.
5. Implement `restore-safety` for newest-complete and one exact full-ID
   selection.
6. Prove active mounts and unauthorized non-empty targets are refused.
7. Prove a present non-empty authorization is consumed before Restore Job
   creation and a partial restore failure cannot retry without fresh
   authorization.

**Focused verification:**

```sh
make e2e-scenario E2E_SCENARIO=verification-maintenance
make e2e-scenario E2E_SCENARIO=restore-safety
```

Do not run the other scenarios or the full suite.

## 10. E3 — Infrastructure, cleanup, capacity, and isolation

**Owner:** One fresh scenario agent after E2.

**Tasks:**

1. Implement `infrastructure-cleanup` for absent NFS pair creation, compatible
   reuse, and refusal of partial, unmanaged, and incompatible pairs.
2. Prove matching managed credentials are created or updated and unmanaged
   collisions are preserved.
3. Prove explicit cleanup uses both stable labels, preserves active NFS mounts
   and unmatched resources, and leaves repository data intact.
4. Implement `capacity-isolation` with active backup and restore workers under
   one shared limit.
5. Prove terminal workers release capacity, uncertain observation reserves it,
   and active work for disabled or missing source PVCs remains counted.
6. Prove one PVC failure does not stop safe work for an independent PVC.

**Focused verification:**

```sh
make e2e-scenario E2E_SCENARIO=infrastructure-cleanup
make e2e-scenario E2E_SCENARIO=capacity-isolation
```

Do not run the other scenarios or the full suite.

## 11. E4 — Update E2E documentation

**Owner:** One fresh documentation agent after E3.

**Tasks:**

1. Replace only the E2E sections of `docs/TESTING.md` with the final harness,
   scenario selector, isolation model, failure-preservation behavior, and six
   supported workflows.
2. Document that `make e2e-scenario` is the debugging loop and `make e2e` is the
   final clean-suite gate.
3. Remove every instruction for legacy feature gates, raw latest, repository
   records, automatic restore, dirty-cluster repair, parallel scenarios, and
   ad hoc current-context mutation.
4. Preserve any section explicitly marked as a human comment.

**Verification:**

```sh
rg -n 'RUN_RESTORE_TEST|E2E_PARALLEL_TESTS|HEAD\.json|repository-state|bootstrap-probe|kubectl config use-context' \
  docs/TESTING.md jsonnet/environments/minikube
bash -n jsonnet/environments/minikube/run-e2e.sh \
  jsonnet/environments/minikube/e2e/*.sh
shellcheck -x jsonnet/environments/minikube/run-e2e.sh
```

Review every match and justify only behavior required by the final design.
Do not run a cluster test in E4.

## 12. E5 — Final E2E verification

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

Then run the complete clean-cluster suite exactly once:

```sh
make e2e
```

If it fails, preserve the first failure and stop. Report the failing scenario
and whether the evidence points to harness, fixture, assertion, cleanup, or a
possible production defect. Do not rerun the full suite and do not modify
production code.

## 13. Serial dispatch table

| Order | Task | Fresh owner | Start gate |
| --- | --- | --- | --- |
| 1 | E0 harness and isolation | Harness agent | Fresh coordinator confirms runtime plan completion |
| 2 | E1 backup/recovery | Scenario agent | Static harness checks pass |
| 3 | E2 verification/restore | Scenario agent | E1 focused scenarios pass |
| 4 | E3 infrastructure/capacity | Scenario agent | E2 focused scenarios pass |
| 5 | E4 E2E documentation | Documentation agent | All six focused scenarios pass |
| 6 | E5 final verification | Verification agent | Documentation and static checks pass |

There is no concurrency wave, no agent reuse, and no automatic return to the
runtime simplification thread.

## 14. Completion criteria

The E2E simplification is complete only when:

- The legacy harness, fixtures, gates, parallelism, scrub logic, and obsolete
  assertions are gone.
- Each scenario has isolated namespaced and cluster-scoped state.
- Failed resources and diagnostics are preserved until inspected.
- No scenario relies on raw latest, log text, repository records, automatic
  restoration, resource repair, or current-context mutation.
- All six focused scenario commands pass independently.
- The complete clean-profile `make e2e` run passes once.
- E2E documentation describes only the final harness and workflows.
- No production behavior was changed merely to satisfy an obsolete test.

After E5 reports success or a preserved failure, this coordinator stops and
returns control to the user.
