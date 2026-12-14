package podman

import (
	"context"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/testcontainers/testcontainers-go/internal/core"
)

func TestRegistration(t *testing.T) {
	require.False(t, core.HasRegisteredProvider("podman"))
	require.True(t, core.HasRegisteredProvider("podman-compat"))

	// Runtime selection is cached for the lifetime of the process.
	for _, tc := range []struct {
		name, provider, host, runtime, bridge string
	}{
		{"default", "", "", "docker", "bridge"},
		{"native", "podman", "", "podman", ""},
		{"compat", "podman-compat", "", "podman-compat", "podman"},
		{"auto", "", "unix:///missing/podman.sock", "podman-compat", "podman"},
	} {
		if scenario := os.Getenv("TEST_PODMAN_REGISTRATION"); scenario != "" {
			if scenario != tc.name {
				continue
			}
			require.Equal(t, tc.runtime, core.ConfiguredProviderName())
			if tc.bridge != "" {
				cfg, err := core.Runtime(t.Context())
				require.NoError(t, err)
				require.Equal(t, tc.runtime, cfg.Name)
				require.Equal(t, tc.bridge, cfg.DefaultBridgeNetwork)
			}
			return
		}
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestRegistration$")
			cmd.Env = append(os.Environ(), "TEST_PODMAN_REGISTRATION="+tc.name,
				"HOME="+dir, "USERPROFILE="+dir, "DOCKER_HOST="+tc.host, "TESTCONTAINERS_PROVIDER="+tc.provider)
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, string(output))
		})
	}
}

func TestInitialize(t *testing.T) {
	cfg, err := (&Provider{}).Initialize(t.Context())
	require.NoError(t, err)
	require.Equal(t, "podman", cfg.DefaultBridgeNetwork)
	require.Empty(t, cfg.DockerHost)
	require.Empty(t, cfg.DockerSocketPath)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = (&Provider{}).Initialize(ctx)
	require.ErrorIs(t, err, context.Canceled)
}
