# Podman

The `modules/podman` package configures Podman's **Docker-compatible API**. It sets the default bridge network to `podman` and leaves Docker endpoint discovery to Testcontainers. Importing the package does not select a runtime, start a service or open a connection.

For [native rootless Podman on Linux](../system_requirements/using_podman.md#native-rootless-podman), use the core package without this module.

## Migrating from the original module

The module introduced in [v0.45.0](https://github.com/testcontainers/testcontainers-go/releases/tag/v0.45.0) registered `podman` for Docker compatibility. **The meaning of `podman` has changed.** Choose the API you need before the first Testcontainers operation:

- To keep the Docker-compatible API, change `TESTCONTAINERS_PROVIDER=podman` to `TESTCONTAINERS_PROVIDER=podman-compat`, or change `provider=podman` to `provider=podman-compat` in `~/.testcontainers.properties`. Keep your existing Docker socket and Ryuk configuration.
- To use Libpod directly, keep `podman` and remove the blank import and any explicit `ProviderPodman` options. Configure the native socket with `CONTAINER_HOST` if it is not in the default location.

The deprecated `ProviderPodman` option and automatic detection of `podman.sock` in `DOCKER_HOST` remain Docker-compatible paths. Neither opts into Libpod. Leaving the module imported does not override native mode or change the default Docker provider.

## Using the compatibility module

Existing test packages can keep this import:

```go
import _ "github.com/testcontainers/testcontainers-go/modules/podman"
```

The module now registers `podman-compat`. For example, with an existing Docker-compatible Podman endpoint:

```shell
TESTCONTAINERS_PROVIDER=podman-compat go test ./...
```

See [Podman endpoint and cleanup requirements](../system_requirements/using_podman.md) for the differences between the two modes.
