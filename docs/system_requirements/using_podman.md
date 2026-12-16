# Using Podman instead of Docker

Choose the provider before the first Testcontainers operation. `TESTCONTAINERS_PROVIDER` takes precedence over `provider` in `~/.testcontainers.properties`. If you previously used `podman` to select the Docker-compatible API, see [how to migrate existing tests](../modules/podman.md#migrating-from-the-original-module).

## Native rootless Podman

Use `podman` for the native Libpod API on Linux. You need a running rootless Podman service with a local Unix socket accessible to the user running the tests. Testcontainers does not install Podman or start its service. The native provider is part of the core package and requires no blank import.

```shell
TESTCONTAINERS_PROVIDER=podman go test ./...
```

Alternatively, set `provider=podman` in `~/.testcontainers.properties`.

Testcontainers selects one socket:

1. If `CONTAINER_HOST` is set, it must be a Unix URI with an absolute socket path, for example `unix:///run/user/1000/podman/podman.sock`. An empty or malformed value is an error.
2. Otherwise, it uses `$XDG_RUNTIME_DIR/podman/podman.sock`.
3. If `XDG_RUNTIME_DIR` is empty or unset, it uses `/run/user/<effective-uid>/podman/podman.sock`.

A missing socket, non-Podman endpoint, rootful server or unsupported API version fails the operation. Native mode does not fall back to `DOCKER_HOST`, Docker's API or a CLI. It uses a local cleanup process rather than Ryuk. The test process must be able to start that helper. Keep the Podman service available during cleanup.

### Limits

- The target environment is Linux with rootless Podman 5.4.2 and SELinux disabled. This does not establish support for newer versions, enforcing SELinux configurations, macOS or Windows. Do not disable host security controls to run tests.
- Native `wait.ForLog` checks the complete decoded log on each poll so regular expressions and submatch callbacks see the full input. Above 1 MiB it returns an error without matching a partial log. Startup failure diagnostics show the first 64 KiB and mark any truncation. These limits do not apply to `Logs`, log consumers or Docker-compatible providers.
- `NewDockerCompose` and `NewDockerComposeWith` support the [native fixture profile](#native-compose-fixtures). The deprecated `NewLocalDockerCompose` reports an error through `Invoke` and `Down` without running the Docker executable.
- Docker-specific clients and tools require a Docker-compatible endpoint. Do not assume native support for image builds, file copying or individual technology modules based on Docker compatibility.

### Native Compose fixtures

Use one file or `WithStackReaders` reader and cache the images on the selected rootless server first. `Up` uses compose-go interpolation (`WithEnv` or `WithOsEnv`), validates the complete model, and inspects selected images and borrowed bridges before creating resources. It pins the inspected image IDs. It never pulls, builds or deletes an image. An obsolete `version` field is validated and ignored without a warning.

- Supply one UTF-8 YAML document with string keys and JSON-compatible values. Native Compose accepts an optional UTF-8 BOM but rejects NUL bytes and YAML directives. Before parsing, it rejects any line starting with `%` after optional BOMs. Quote or indent literal text that starts with `%`. Quote dates to keep them strings. The native input check counts at most 100,000 nodes, including keys and the document root, following compose-go's node safety limit. It rejects YAML aliases, merge keys, custom tags such as `!reset` and `!override`, and port ranges, including ranges introduced by interpolation in unselected services.
- After parsing the YAML node tree, native Compose checks keys and nesting before decoding the model or interpolating values. Each decoded mapping key may contain at most 256 UTF-8 bytes, including in unselected services. This limits how much path text compose-go copies and scans for each descendant, even when it expands dots in network names above alias lists. The root mapping is level zero. Each mapping key, mapping value or sequence item adds one level. Only scalars may reach level six, as in `services.web.networks.private.aliases[0]`. A long-form port target at `services.web.ports[0].target` is level five. Unsupported fields still fail within this limit.
- Before substitution, native Compose allows 25,600,000 bytes of estimated scanning across all services. For each decoded string value, it counts the original byte length once plus once per `${` opener. Compose can rescan both a default and the text that follows it. The estimate includes escaped openers and limits each string to 128 openers to bound recursion. Exceeding either limit returns `ErrPodmanUnsupported` before any Libpod request.
- Native Compose reserves the larger of the raw input size and the decoded YAML scalar bytes, then counts every variable value that compose-go looks up against the same 3,200,000-byte limit. Repeated references, nested substitutions, conditions and unselected services all count, even when a condition discards its value. Each bare `environment` list entry and each null mapping value also counts once, before loading or deduplication. Missing implicit values fail. An explicit `KEY=value` is not a lookup key. Overflow returns `ErrPodmanUnsupported` before any Libpod request. This limit applies to local configuration, not container resources.
- Use `StackIdentifier` for the project name, not a top-level `name` or `container_name`. The identifier does not confer ownership. Separate stack instances can use the same identifier. Use `WithLogger` for SDK logs.
- Services support `image`, nonempty `command`, resolved `environment`, `networks` and dynamic TCP `ports` such as `"127.0.0.1:0:8080"` or `"8080"`. The latter leaves the host address to Podman. Image `EXPOSE` declarations alone do not publish ports.
- Omitted networks use a generated default bridge. Declared bridges can specify `driver: bridge`. Each endpoint gets the service key and its own `aliases` as DNS names. Use lowercase DNS labels for both. `external: true` borrows an existing DNS-enabled bridge by exact `name` or network key. The literal external name `default` is reserved. Attachments do not enroll the bridge in cleanup. A shared bridge also shares its DNS namespace.
- `RunServices` accepts one nonempty list of distinct service keys. `WaitForService` runs SDK strategies after all selected services start, in service-key order. Use it instead of `Wait(true)`. SDK HTTP waits, including those in `wait.ForAll`, connect directly without environment proxies and follow redirects only within the original scheme, host and port. Caller-defined strategies remain trusted code. `Services` and `ServiceContainer` expose the active selection by key, not alias. `ServiceContainer` returns the actual SDK handle.
- Overrides across files, `include`, `extends`, profiles, dependencies, custom labels, privilege and namespace controls, non-bridge drivers, static addresses, fixed host ports, recreating services, orphan removal, image removal and volume removal are unsupported. No mounts, Compose volumes or image-declared volumes are accepted. Keep persistent data in caller-managed external services, not this stack. The standalone SDK has separate volume APIs.

Call `Down` before `Close`. A second `Up` requires that the stack hold no returned container or bridge handles. If a create response was lost, the helper reconciles that request independently. `Down` can succeed and the next `Up` can begin while reconciliation continues. A new allocation may still wait for a network bind. On failure, rollback and `Down` use a fresh two-minute budget independent of caller cancellation. They terminate returned containers in reverse order, then remove owned bridges in reverse order. A failed cleanup returns an error and retains outstanding handles for another `Down`. Successful `Down` is repeatable. The helper verifies identity before deletion. Only container deletion uses force, without cascading to dependents or volumes. Owned network and standalone managed-volume removals never use force. After worker loss the helper uses its own bounded reconciliation budget, not project names. Keep the trusted socket and daemon available. Loss of the helper itself or a prolonged outage can leave resources behind.

## Docker compatibility

Use `TESTCONTAINERS_PROVIDER=podman-compat` or `provider=podman-compat` for Podman's Docker-compatible API. This mode uses [Docker host detection](../features/configuration.md#docker-host-detection), including `DOCKER_HOST` and the `docker.host` property, and sets `podman` as the default bridge network.

For example, if your existing Podman service exposes the Docker-compatible API at the user socket:

```shell
DOCKER_HOST="unix://$XDG_RUNTIME_DIR/podman/podman.sock" TESTCONTAINERS_PROVIDER=podman-compat go test ./...
```

The Docker-compatible path retains [Ryuk cleanup](../features/garbage_collector.md#ryuk). Ryuk needs access to the daemon socket from inside its container. Socket paths and permissions can differ across hosts and virtual machines. Check your runtime's socket access policy before using this mode.
