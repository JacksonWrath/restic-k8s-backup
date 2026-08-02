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

## Documentation editing restrictions

Sections of documentation, including the README, which are labeled as being a "human comment" or otherwise written by the user should not be edited. If a discrepancy is observed, it should be flagged and the user notified of what changes are required.