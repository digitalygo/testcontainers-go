# Native Compose verification

Run from `modules/compose` with the Go 1.26.10 standard library checker. The production conformance tests use a controlled Unix HTTP server and the real SDK, transport and re-executed helper. No running engine is required.

```bash
export GOTOOLCHAIN=go1.26.10
go test -count=1 -v -run '^TestNativeComposeModel$' .
go test -race -count=1 -run '^Test(ConformanceNative|NativeCompose(Project|Unsupported)|ComposeRuntimeRouting)' .
(cd ../.. && go test -race -count=1 -run '^TestHTTPStrategy(StandaloneRedirect|NativeComposeProxy)$' ./wait)
```

`native_model_test.go` explores reachable states until the queue is empty, with no depth cutoff. The initial stack has no handles. A borrowed bridge and a sibling identity already exist. One allocation cycle has one owned bridge, two services, a readiness barrier, one possible lost receipt, one cancellation, a refused duplicate `Up`, at most one transient removal failure per handle and repeatable `Down`. An alternative start loses the only service receipt on a borrowed bridge. The helper owns lost receipts. `drained` means the stack has no returned handles, not that reconciliation has finished. The model explores one more `Up` admission with a detached receipt and one fresh service on a borrowed bridge. It distinguishes admission from completed startup. No transition may lose an allocation, remove a foreign identity, resurrect a retired handle, retire the bridge while a service is live, or admit a partial or canceled start. Only the settled terminal state requires that no helper work remain and only foreign objects survive.

| State or action | Production mapping | Conformance |
| --- | --- | --- |
| Admission and duplicate rejection | `nativeConfig`, `nativeProject`, `planNative`, `nativeUp`, `podmanProvider.PrepareCompose` | `TestConformanceNativePreflight`, `TestNativeComposeProjectFile`, `TestNativeComposeProject`, `TestNativeComposeUnsupported`, `TestConformanceNativeCompose`, `TestConformanceNativeRollback/preflight` |
| Allocation, returned handles and waiting | `startNative`, `RunContainer`, `WaitForService`, `wait.HTTPStrategy` | `TestConformanceNativeHTTP`, `TestConformanceNativeCompose`, `TestConformanceNativeRollback/partial`, `TestConformanceNativeRollback/log` |
| Unconfirmed POST, drained handles and next admission on a borrowed bridge | `libpod.Client.call`, `owner.submit`, `nativeDown`, `nativeUp`, `owner.reconcile` | `TestConformanceNativeRollback/unconfirmed_receipt` |
| Second service pending, bridge retained, helper reconciliation and retry | `owner.acquireNetworks`, `owner.submit`, `owner.reconcile`, `owner.remove`, `nativeDown` | `TestConformanceNativeRollback/lost_second_receipt_on_owned_bridge` |
| HTTP wait origin and proxy policy | `startNative`, `waitpolicy.NativeCompose`, `wait.HTTPStrategy.WaitUntilReady` | `TestConformanceNativeHTTP`, `TestHTTPStrategyNativeComposeProxy`, `TestHTTPStrategyStandaloneRedirect` |
| Cancellation, dependency ordering, retry and repeated teardown | `nativeDown`, `DockerContainer.Terminate`, `DockerNetwork.Remove` | `TestConformanceNativeRollback/cancel`, `TestConformanceNativeRollback/partial`, `TestConformanceNativeCompose` |

For interpolation evidence, run `go test -race -count=1 -v -run '^Test(NativeComposeProjectInterpolation.*|ConformanceNativePreflight)$' .` from `modules/compose`. Check that ordinary and nested substitutions preserve typed ports and escaped dollars. The small-budget test observes what reaches compose-go, including cancellation and the first withheld value. The preflight test checks cumulative overflow across fields and within a scalar, including conditional and required expressions in an unselected service. The preflight test also rejects oversized service and network keys above lists. `TestNativeComposeProjectMappingKeys` accepts a dotted network key at the byte limit with an alias. Rejected inputs must send zero requests to the controlled server.

The borrowed-bridge case hides the committed service from inspection until the next `Up` reaches image preflight. `Down` succeeds without deleting it. The peer then lets the helper verify and delete the first identity before completing preflight, so the fresh allocation does not wait on the old network bind. This schedule checks admission, not a guarantee of immediate allocation. The test checks the fresh handle, duplicate rejection, both exact deletions and the surviving sibling and borrowed bridge.

The owned-bridge case commits `web` but withholds its receipt and delays inspection. Rollback removes the returned `client` handle. The helper holds the network bind for up to 30 seconds. After that grace period, the controlled peer rejects the non-forced bridge removal by name because `web` still uses it. The model blocks successful retirement, not the attempt. The helper then verifies and removes `web` before a repeated `Down` retires the bridge. The test checks the three creates, the exact removal order and the surviving unrelated container and borrowed bridge by name and ID.

The Linux HTTP test starts a fresh test process with a local proxy and no proxy exclusions. Both waits target the same numeric local address, `0.0.0.0`, which Go does not exempt as loopback. Only the standard wait reaches the proxy. Only the native wait reaches the loopback-bound origin. Neither server forwards requests.

Calls on one stack serialize. A retry assumes the caller invokes `Down` again, the helper runs and transient failures settle within the next budget. The model abstracts service execution, clock timing, external changes, helper loss and further allocation cycles. Reconciliation may run independently. The model checks safety, not a deadline or eventual progress under arbitrary scheduling. The [helper models and assumptions](../../internal/libpod/README.md#verification) cover identity verification, binds, late commits and EOF. The log regression covers [the native log safety directive](../../substrate/directives/DRC-native-podman-internal-log-safety.md).

For the opt-in integration test, explicitly set `CONTAINER_HOST` to a private, already running rootless Podman 5.4.2 Unix service with `docker.io/library/busybox:1.37.0` cached. The test does not start or configure an engine. The recorder admits only expected native routes. The observer checks exact identities outside the recorder, including a same-identifier sibling and the caller-owned control bridge before and after the child receives `SIGKILL`. It also checks canceled startup rollback and repeated `Down`.

```bash
TC_GO_COMPOSE_LIVE=1 GOTOOLCHAIN=go1.26.10 go test -race -count=1 -v -run '^TestNativeComposeLive$' .
```
