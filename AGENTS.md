# Repository guidance for AI agents

## Homelab cutover authority

The repository is following an approved clean-cutover path. Until the runtime
simplification promotes the new documents into their final names, use this
precedence:

1. `docs/HOMELAB_DESIGN.md` is the approved target architecture and behavioral
   contract.
2. `docs/HOMELAB_SIMPLIFICATION_PLAN.md` is the only approved execution plan
   for reaching that runtime and documentation contract.
3. `docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md` is the separate, later workstream
   for replacing and validating the integrated minikube suite.

The current `docs/DESIGN.md`, `docs/IMPLEMENTATION.md`, and `docs/TESTING.md`
describe the pre-cutover implementation. They may be consulted to understand
code or assets that still exist, but they are not authoritative when they
conflict with the homelab design or either approved plan. In particular, do
not preserve old repository protocols, pipeline vocabulary, recovery behavior,
or E2E scenarios merely because those documents describe them.

Before changing the Go orchestrator's structure, state handling, Kubernetes
resource lifecycle, Restic jobs, scheduling, cleanup, deployment, or tests:

1. Read `docs/HOMELAB_DESIGN.md` in full.
2. Read the complete approved plan for the active workstream.
3. Use old implementation and testing documentation only as a non-normative
   map of the code being replaced.
4. Preserve the homelab behavioral contract. Do not silently change an
   invariant; document the conflict and ask the user to approve a design
   change.

The runtime documentation task S7 must promote the homelab design to
`docs/DESIGN.md`, rewrite `docs/IMPLEMENTATION.md`, replace the obsolete active
E2E instructions in `docs/TESTING.md` with a clear deferral notice, and update
this section so the final document names become authoritative. The later E2E
cutover task E4 must refresh the E2E sections of `docs/TESTING.md` and this
file again so they describe only the replacement harness and its four
supported workflows.

## Change workflow

- Prefer small, reviewable, behavior-preserving changes over a big-bang rewrite.
- Keep the application a finite CronJob-driven CLI. Do not convert it into a
  long-running controller, add a CRD, or introduce a generic workflow engine.
- Keep Kubernetes resources and metadata as the durable source of pipeline
  state.
- Never adopt, mutate, or delete a Kubernetes resource solely because its name
  matches. Validate ownership and relevant immutable configuration first.
- Record a successful result durably before deleting the resources that prove
  it succeeded.
- Treat every active backup or restore worker, including a backup worker that
  is performing verification, as consuming concurrency capacity.
- Pass dynamic values through validated environment variables or structured
  data. Do not interpolate annotations or other user-controlled values into
  shell source.
- Do not use `latest`, resource creation time, or log text as a substitute for
  an exact resource/result identity when one is available.
- Avoid interfaces that mirror client-go, untyped `any`-based resource
  frameworks, reflection, and one abstraction per Kubernetes kind.

## Verification scope

Keep changes focused and add or update the narrow change detectors needed to
show that moved or corrected behavior remains stable. At minimum, run:

```sh
go test ./...
go vet ./...
```

Do not run the current minikube suite during the runtime simplification. It is
obsolete, is not an acceptance baseline, and must not drive production changes.
During the later E2E workstream, use only the focused and final gates assigned
by `docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md`. After that plan's final cutover,
the refreshed `docs/TESTING.md` becomes the normal source for E2E commands.

## Minikube E2E safety and troubleshooting

The existing `make e2e` entrypoint and harness describe the obsolete
architecture and are not trusted. Do not run them before the E2E replacement
workstream reaches its final gate. During that workstream, use
`make e2e-next-scenario` before cutover, `make e2e-scenario` after cutover, and
`make e2e` only for the one final clean-profile run, exactly as assigned by the
E2E plan.

The replacement harness treats `MINIKUBE_PROFILE`, defaulting to
`restic-e2e-test`, as an explicit command input. It must pass the profile to
every minikube command and `--context=<profile>` to every kubectl command. It
must never run `kubectl config use-context`, `tk env set`, or `tk apply`, and it
must not rely on the caller's current context.

For direct, agent-issued `kubectl` commands outside the E2E harness, treat the
configured E2E minikube profile as an explicit command input. Before issuing
the command:

1. Resolve the intended profile from `MINIKUBE_PROFILE`, defaulting to
   `restic-e2e-test`.
2. Confirm that exact profile is running with `minikube status --profile=...`.
3. Confirm the matching kube context exists and answers with
   `kubectl --context=... cluster-info` or a similarly harmless read.

For example:

```sh
e2e_profile="${MINIKUBE_PROFILE:-restic-e2e-test}"
minikube status --profile="${e2e_profile}"
kubectl --context="${e2e_profile}" cluster-info
```

For every agent-issued `kubectl` command, including reads, logs, execs, applies,
and deletes, pass the explicit `--context=<e2e-profile>` flag. Do not rely on or
change the caller's current kube context for ad hoc troubleshooting. Pass the
same profile explicitly to ad hoc `minikube` commands. Stop before mutation if
the profile, context, or cluster identity does not match the intended E2E
cluster.

Because a full E2E run is expensive, troubleshoot failures from narrowest to
broadest:

- Preserve the first failure's resources and output long enough to inspect
  them. Do not immediately rerun the entire suite and erase the evidence.
- First determine whether the product workflow failed or only a fixture,
  assertion, locator, wait condition, or cleanup step failed. Inspect the
  orchestrator and worker logs, exact PVC milestones, Restic snapshot IDs and
  tags, and relevant Job/Pod status before changing production code.
- If output goes quiet beyond one normal polling interval, inspect live
  Jobs, Pods, PVCs, and VolumeSnapshots immediately. Check container waiting or
  termination state, events, controlled-resource identity, and the exact child
  process rather than waiting for the suite-wide timeout.
- Do not treat an agent command timeout, a quiet harness, or a slow scenario as
  an inconclusive E2E result and give up. A full run may legitimately take up
  to 10 minutes. Continue observing the existing run, and use a stall as a
  diagnostic point: determine whether the harness is still progressing,
  capture and diagnose the first failure, or rerun with a sufficient timeout
  only after preserving the original evidence.
- Use bounded diagnostic commands. Interrupt a clearly stuck run after
  capturing evidence instead of repeatedly consuming the global timeout.
- After building and loading a local image, verify that a live test Pod's
  `imageID` matches the newly built image before diagnosing runtime behavior.
  Same-tag image caches can otherwise make a correct source fix appear broken.
- Prefer a package test, single shell function/scenario, or narrowly reproduced
  Kubernetes stage while iterating. Run `bash -n` for edited harness scripts.
- Once the focused replacement scenario passes, continue with the plan's next
  focused scenario. Run the complete suite once at the final gate; do not use
  repeated complete-suite runs as the debugging loop.

## Documentation editing restrictions

Sections of documentation, including the README, which are labeled as being a "human comment" or otherwise written by the user should not be edited. If a discrepancy is observed, it should be flagged and the user notified of what changes are required.
