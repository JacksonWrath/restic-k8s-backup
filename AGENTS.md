# Repository guidance for AI agents

## Documentation authority

The clean cutover is complete for the runtime and operator documentation. Use
this precedence:

1. `docs/DESIGN.md` is the approved architecture and behavioral contract.
2. `docs/IMPLEMENTATION.md` describes the final implementation, deployment,
   and operator-facing configuration surface.
3. `docs/TESTING.md` describes local verification, including the final
   Minikube E2E commands.
4. `docs/ORCHESTRATOR_WORK_SET_PLAN.md` is the active approved implementation
   workstream.
5. `docs/HOMELAB_SIMPLIFICATION_PLAN.md` and
   `docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md` are prior workstream records.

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

The final Minikube E2E harness is a narrow acceptance check for the four
documented product workflows. Use the commands and execution boundaries in
`docs/TESTING.md`; historical harness material is not a specification.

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

For Minikube E2E work, use `make e2e-infra-smoke` or
`make e2e-scenario E2E_SCENARIO=<scenario-name>` to diagnose one concern.
Each focused command recreates the dedicated profile. `make e2e` is the single
final clean-suite gate: it recreates one profile, builds and loads the image
once, completes the infrastructure smoke assertions without successful-smoke
teardown, then runs the four scenarios serially in that profile. Do not rerun
the full suite to diagnose a failure. The sole automatic retry is one clean
profile retry for an unambiguous infrastructure startup or transport failure
before infrastructure assertions begin.

## Minikube E2E discipline

Use the explicit `MINIKUBE_PROFILE` (default `restic-e2e-test`) and matching
explicit Kubernetes context for every E2E operation; never rely on or mutate
the caller's current context. A successful focused run cleans its profile. A
failed smoke, scenario, diagnostic, or cleanup preserves the first failure and
its resources for inspection. The final suite likewise cleans only after all
four scenarios succeed.

## Documentation editing restrictions

Sections of documentation, including the README, which are labeled as being a "human comment" or otherwise written by the user should not be edited. If a discrepancy is observed, it should be flagged and the user notified of what changes are required.
