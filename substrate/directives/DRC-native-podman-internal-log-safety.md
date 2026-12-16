---
type: security
priority: high
area: native-podman
---

# Native Podman internal log-read safety

## Purpose & Context

Internal log-reading paths in `testcontainers-go`, specifically container readiness log polling (`wait.LogStrategy`) and failure diagnostic log printing (`DockerContainer.printLogs`), currently consume the full `io.ReadCloser` returned by `Logs(ctx)` into memory via `io.ReadAll` without closing the reader or bounding memory consumption.

When running against the native Podman Libpod provider, a noisy or misbehaving container can emit unbounded log output before readiness is reached or before a startup failure is diagnosed. Unbounded reads expose the Go test or host process to excessive memory growth and out-of-memory termination, while unclosed readers leak underlying Libpod HTTP response streams.

This directive persists the user-approved decision from `/home/luca/artifacts/testcontainers-ulid-20261214T102442Z/go-followup.md` as a production code safeguard for native Podman internal log reads. It is not a local test execution limit or a container resource quota.

## Actors and Roles

### Legitimate roles

- **Test or library caller**: Configures container requests, wait strategies (including `wait.LogStrategy`), and optional log consumers; expects exact readiness match semantics, bounded host memory usage, and unchanged public streaming and Docker-mode behavior.
- **Native Podman provider (`podmanProvider` / `podmanResource`)**: Serves internal and public log streams from the Libpod `/containers/{id}/logs` endpoint via `podmanLogReader`.
- **Docker provider**: Serves container logs via the Moby/Docker client; behavior must remain unchanged.

### Failure and abuse vectors

- **Verbose or runaway container output**: A container emits large or continuous log volumes before matching a readiness pattern or failing startup, exhausting host process memory if read unboundedly.
- **Prematurely cancelled or stalled stream**: A caller context expires or is cancelled while reading logs, risking goroutine or socket leaks if the reader is not closed.

## Implementation Requirements

### Preferred incremental processing

1. Internal log-read paths operating under the native Podman provider must prefer bounded-memory, incremental stream processing whenever exact readiness match semantics can be preserved without buffering the entire log stream.
2. Incremental processing must preserve the exact match semantics of the configured wait strategy (substring counting, regular expression matching, submatch matching, and occurrence thresholds).

### Documented native-only internal ceiling

If exact match semantics require buffering (for example, arbitrary regular expressions or multi-occurrence matching across the full log), apply a documented, native-only internal safety ceiling:

1. Scope the ceiling strictly to internal log reads performed for native Podman containers.
2. Document the ceiling and its rationale directly in the implementation.
3. Do not introduce unapproved public configuration options, environment variables, or hard-coded sizes beyond what is required and documented for the internal safeguard.
4. When the internal ceiling is exceeded during readiness evaluation, fail explicitly with a readiness error indicating that the internal log-read ceiling was exceeded. Never truncate silently and never report false readiness.

### Failure diagnostic log printing

1. Bound internal diagnostic log reads (such as `DockerContainer.printLogs`) for native Podman containers using the same native-only safety discipline.
2. When diagnostic log output exceeds the internal ceiling, emit visibly truncated output that explicitly marks truncation rather than silently dropping data or allocating unbounded memory.

### Context cancellation and reader closure

1. Honor `ctx.Done()` during all internal log-read and polling operations so cancellation or deadline expiration aborts promptly.
2. Always close the `io.ReadCloser` returned by `Logs(ctx)` on every exit path, including successful match, ceiling overflow, read error, and context cancellation.

### Preserved behaviors

1. Preserve `Container.Logs(ctx)` public log streaming behavior, `FollowOutput`, and `LogConsumer` semantics without imposing the internal readiness/diagnostic ceiling on public consumers.
2. Preserve Docker-mode log reading, readiness, and diagnostic behavior unchanged.

## Inputs & Outputs

### Internal inputs

| Input | Source | Handling |
|---|---|---|
| `ctx` | Caller / wait timeout | Checked for cancellation and deadlines; propagated to `Logs(ctx)` |
| Native log stream | `podmanResource.logs` (`podmanLogReader`) | Read incrementally or up to the documented native-only internal ceiling; always closed |
| Readiness matcher | `wait.LogStrategy` configuration | Applied with exact match semantics preserved |

### Internal outputs

| Output | Destination | Behavior on ceiling overflow |
|---|---|---|
| Readiness result | `wait.LogStrategy.WaitUntilReady` | Explicit readiness error; never false readiness or silent truncation |
| Diagnostic log text | `DockerContainer.logger` (`printLogs`) | Visibly truncated output with explicit truncation notice |

## Edge / Failure Cases

- **Ceiling overflow during readiness polling**: Internal read reaches the native-only safety ceiling before the target match count is satisfied; close the reader and return an explicit overflow readiness error.
- **Ceiling overflow during failure diagnostics**: Container fails startup after emitting logs beyond the ceiling; close the reader and log the bounded prefix with a visible truncation indicator.
- **Context cancellation or deadline expiration**: Context is cancelled mid-stream; close the reader immediately and return the context error joined with any relevant prior error.
- **Malformed native log frame or unexpected EOF**: `podmanLogReader` encounters an invalid frame header or truncated frame; close the reader and propagate the read error without reporting readiness.
- **Docker-mode execution**: Container is backed by the Docker provider rather than native Podman; existing Docker-mode behavior applies unchanged.

## Acceptance Criteria

- [ ] Internal native Podman log reads prefer bounded-memory incremental processing that preserves exact readiness match semantics, or use a documented native-only internal safety ceiling when exact semantics require a bounded buffer.
- [ ] Exceeding the internal safety ceiling during readiness checks returns an explicit readiness error without silent truncation or false readiness.
- [ ] Exceeding the internal safety ceiling during failure diagnostic printing produces visibly truncated diagnostic output rather than unbounded allocation or silent truncation.
- [ ] All internal log-read paths respect context cancellation and close the `io.ReadCloser` on every return path (match, error, overflow, and cancellation).
- [ ] Public log streaming (`Logs`, `FollowOutput`, `LogConsumer`) and Docker-mode behavior remain unchanged.
- [ ] No unapproved public options, container resource quotas, or unapproved size prescriptions are introduced.
- [ ] Benign unit and regression tests cover matching, overflow/truncation behavior, context cancellation, reader closure, and regression safety.

## Constraints / Non-goals

- Modifying public log streaming APIs (`Container.Logs`, `LogConsumer`, `FollowOutput`).
- Altering Docker-mode log reading, readiness checking, or diagnostic behavior.
- Implementing container resource quotas or local test-runner resource limits.
- Prescribing unapproved numeric buffer sizes or adding unapproved public configuration options.
- Modifying upstream Podman behavior or Libpod server configuration.
