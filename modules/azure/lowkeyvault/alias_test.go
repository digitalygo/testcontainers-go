package lowkeyvault

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/internal/config"
)

type inspectedContainer struct {
	testcontainers.Container
	networks []string
	aliases  []string
}

func (c inspectedContainer) Networks(context.Context) ([]string, error) {
	return c.networks, nil
}

func (c inspectedContainer) NetworkAliases(context.Context) (map[string][]string, error) {
	return map[string][]string{"net": c.aliases}, nil
}

func TestNetworkAlias(t *testing.T) {
	one := []string{"net"}
	vault := []string{"vault"}
	for _, tc := range []struct {
		name       string
		configured string
		provider   testcontainers.ProviderType
		networks   []string
		requested  []string
		reported   []string
		want       string
	}{
		{"native alias last", "podman", testcontainers.ProviderDefault, one, vault, []string{"id", "name", "vault"}, "vault"},
		{"compat alias first", "podman-compat", testcontainers.ProviderDefault, one, vault, []string{"vault", "id"}, "vault"},
		{"explicit compat", "docker", testcontainers.ProviderPodman, one, vault, []string{"id", "vault", "name"}, "vault"}, //nolint:staticcheck // Explicit legacy provider selection must still take precedence.
		{"explicit docker", "podman-compat", testcontainers.ProviderDocker, one, vault, []string{"vault", "id"}, ""},
		{"docker single reported alias", "docker", testcontainers.ProviderDefault, one, vault, []string{"reported"}, "reported"},
		{"docker multiple networks", "docker", testcontainers.ProviderDefault, []string{"net", "other"}, vault, vault, ""},
		{"multiple networks", "podman", testcontainers.ProviderDefault, []string{"net", "other"}, vault, vault, ""},
		{"missing", "podman", testcontainers.ProviderDefault, one, vault, nil, ""},
		{"wrong single alias", "podman-compat", testcontainers.ProviderDefault, one, vault, []string{"Vault"}, ""},
		{"wrong network", "podman", testcontainers.ProviderDefault, []string{"other"}, vault, vault, ""},
		{"multiple requested", "podman", testcontainers.ProviderDefault, one, []string{"vault", "second"}, vault, ""},
		{"empty requested", "podman", testcontainers.ProviderDefault, one, []string{""}, []string{"", "id"}, ""},
		{"no request single", "podman", testcontainers.ProviderDefault, one, nil, vault, "vault"},
		{"no request ambiguous", "podman-compat", testcontainers.ProviderDefault, one, nil, []string{"vault", "id"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TESTCONTAINERS_PROVIDER", tc.configured)
			config.Reset()
			t.Cleanup(config.Reset)
			req := &testcontainers.GenericContainerRequest{ProviderType: tc.provider}
			require.NoError(t, WithNetworkAlias("initial", &testcontainers.DockerNetwork{Name: "net"}).Customize(req))
			req.NetworkAliases["net"] = append([]string(nil), tc.requested...)
			req.Env["LOWKEY_VAULT_ALIASES"] = "localhost=unrelated:<port>"
			c := &Container{Container: inspectedContainer{networks: tc.networks, aliases: tc.reported}}
			require.NoError(t, c.captureAliases(req))
			require.Equal(t, "localhost=unrelated:<port>", req.Env["LOWKEY_VAULT_ALIASES"])
			clear(req.NetworkAliases["net"])
			host, err := c.resolveNetworkHostName(t.Context())
			if tc.want == "" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, host)
		})
	}
}
