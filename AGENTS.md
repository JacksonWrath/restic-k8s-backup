# Repository guidance for AI agents

## Architecture and behavioral contract

The approved architecture and behavioral contract are documented in
`docs/DESIGN.md`; the current package boundaries and operational details are in
`docs/IMPLEMENTATION.md`.

Before changing the Go orchestrator's structure, state handling, Kubernetes
resource lifecycle, Restic jobs, scheduling, or cleanup behavior:

1. Read `docs/DESIGN.md` in full.
2. Read the relevant sections of `docs/IMPLEMENTATION.md` and `docs/TESTING.md`.
3. Preserve the documented behavioral contract and keep the public docs aligned
   with approved behavior changes.

Do not treat the current implementation as the specification when it conflicts
with the approved behavioral contract. Do not silently change an invariant;
document the conflict and ask the user to approve the design change.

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
- Treat all active Restic backup, verification, and restore Jobs as consuming
  concurrency capacity.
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

Run the relevant minikube smoke scenario when a change affects Kubernetes
resource specifications or end-to-end workflow behavior and the environment is
available.

## Minikube E2E safety and troubleshooting

The `make e2e` entrypoint resolves `MINIKUBE_PROFILE`, starts that profile when
needed, and selects the matching kube context itself. Run it directly without
duplicating those profile or context checks. Set `MINIKUBE_PROFILE` only when
overriding the default `restic-e2e-test` profile.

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
  orchestrator log, exact failed stage, durable annotations/records, and
  relevant Job/Pod status before changing production code.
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
- Once the focused reproducer passes, run the relevant smoke subset. Run the
  full default E2E suite once at the end to establish final evidence; avoid
  using repeated full-suite runs as the primary debugging loop.
- Record any staged feature gates used for the smoke run. Do not silently skip
  a failing scenario that belongs to the current implementation phase.

## Documentation editing restrictions

Sections of documentation, including the README, which are labeled as being a "human comment" or otherwise written by the user should not be edited. If a discrepancy is observed, it should be flagged and the user notified of what changes are required.
