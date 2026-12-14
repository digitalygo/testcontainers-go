// Package podman registers the Docker-compatible podman-compat provider.
// Native Podman is built into Testcontainers and needs no module import.
// Importing this package neither selects a provider nor connects to Podman.
package podman

import (
	"context"

	"github.com/testcontainers/testcontainers-go"
)

// Provider configures the Docker-compatible client for Podman's default network.
// Endpoint and socket discovery use the standard Testcontainers configuration.
type Provider struct{}

var _ testcontainers.RuntimeProvider = (*Provider)(nil)

func init() {
	if err := testcontainers.RegisterProvider("podman-compat", func() testcontainers.RuntimeProvider {
		return &Provider{}
	}); err != nil {
		panic(err)
	}
}

func (*Provider) Initialize(ctx context.Context) (testcontainers.RuntimeConfig, error) {
	if err := ctx.Err(); err != nil {
		return testcontainers.RuntimeConfig{}, err
	}
	return testcontainers.RuntimeConfig{DefaultBridgeNetwork: "podman"}, nil
}
