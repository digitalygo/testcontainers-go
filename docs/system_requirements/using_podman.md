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
- Native mode does not orchestrate Compose projects. `NewDockerCompose` and `NewDockerComposeWith` return an unsupported error. The deprecated `NewLocalDockerCompose` reports the error through `Invoke` and `Down` without running the Docker executable.
- Docker-specific clients and tools require a Docker-compatible endpoint. Do not assume native support for image builds, file copying or individual technology modules based on Docker compatibility.

## Docker compatibility

Use `TESTCONTAINERS_PROVIDER=podman-compat` or `provider=podman-compat` for Podman's Docker-compatible API. This mode uses [Docker host detection](../features/configuration.md#docker-host-detection), including `DOCKER_HOST` and the `docker.host` property, and sets `podman` as the default bridge network.

For example, if your existing Podman service exposes the Docker-compatible API at the user socket:

```shell
DOCKER_HOST="unix://$XDG_RUNTIME_DIR/podman/podman.sock" TESTCONTAINERS_PROVIDER=podman-compat go test ./...
```

The Docker-compatible path retains [Ryuk cleanup](../features/garbage_collector.md#ryuk). Ryuk needs access to the daemon socket from inside its container. Socket paths and permissions can differ across hosts and virtual machines. Check your runtime's socket access policy before using this mode.
