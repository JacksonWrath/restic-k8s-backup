# Repository guidance for AI agents

## Documentation authority

The clean cutover is complete for the runtime and operator documentation. Use
this precedence:

1. `docs/DESIGN.md` is the approved architecture and behavioral contract.
2. `docs/IMPLEMENTATION.md` describes the final implementation, deployment,
   and operator-facing configuration surface.
3. `docs/TESTING.md` describes local verification. Its E2E deferral notice is
   authoritative until the separate E2E workstream completes.
4. `docs/HOMELAB_SIMPLIFICATION_PLAN.md` records the completed runtime cutover,
   while `docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md` is the only approved plan
   for the later replacement E2E suite.

Do not preserve removed repository protocols, pipeline vocabulary, recovery
behavior, or E2E scenarios merely because an historical execution plan refers
to them.

Before changing the Go orchestrator's structure, state handling, Kubernetes
resource lifecycle, Restic jobs, scheduling, cleanup, deployment, or tests:

1. Read `docs/DESIGN.md` in full.
2. Read the complete approved plan for the active workstream when one applies.
3. Treat historical cutover plans as execution records, not alternate product
   specifications.
4. Preserve the homelab behavioral contract. Do not silently change an
   invariant; document the conflict and ask the user to approve a design
   change.

E2E validation remains deferred. Do not run, repair, or treat the current E2E
harness as an acceptance baseline. Only the later
`docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md` workstream may replace this stop
boundary and publish active E2E instructions.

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

## E2E stop boundary

The existing minikube E2E harness describes the removed architecture. It is
not trusted and must not be run, repaired, or used to direct production
changes. E2E validation is deferred to
`docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md`; that separate workstream alone may
define its replacement harness and supported workflows.

## Documentation editing restrictions

Sections of documentation, including the README, which are labeled as being a "human comment" or otherwise written by the user should not be edited. If a discrepancy is observed, it should be flagged and the user notified of what changes are required.
