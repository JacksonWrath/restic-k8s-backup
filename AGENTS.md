# Repository guidance for AI agents

## Refactoring plan

The approved Go organization and maintainability plan is documented in
`docs/REFACTOR_PLAN.md`.

Before changing the Go orchestrator's structure, state handling, Kubernetes
resource lifecycle, Restic jobs, scheduling, or cleanup behavior:

1. Read `docs/REFACTOR_PLAN.md` in full.
2. Identify the requested phase and its prerequisites.
3. Implement only that phase unless the user explicitly expands the scope.
4. Preserve the behavioral invariants and obey the "Designs to avoid" section.
5. Update the plan's status table and decision log when a phase is completed or
   an approved design decision changes.

Do not treat the current implementation as the specification when it conflicts
with an invariant or explicit decision in the plan. Do not silently change an
invariant; document the conflict and ask the user to approve the design change.

## Refactoring workflow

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

Test coverage expansion is intentionally a separate effort. During each
refactoring phase, add or update only the narrow change detectors needed to
show that the behavior being moved or corrected remains stable. At minimum,
run:

```sh
go test ./...
go vet ./...
```

Run the relevant minikube smoke scenario when a phase changes Kubernetes
resource specifications or end-to-end workflow behavior and the environment is
available.
