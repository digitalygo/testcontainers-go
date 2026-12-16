package compose

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/compose-spec/compose-go/v2/interpolation"
	"github.com/compose-spec/compose-go/v2/template"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/internal/config"
	"github.com/testcontainers/testcontainers-go/wait"
)

const fixtureImage = "docker.io/library/busybox:1.37.0"

const nativeFixture = `services:
  web:
    image: ${IMAGE:?missing}
    command: ["sh", "-c", "echo ready; exec httpd -f -p 8080"]
    environment: {TEST: value}
    ports: ["127.0.0.1:0:8080"]
    networks:
      private: {aliases: [server]}
      shared: {aliases: [public-web]}
  client:
    image: ${IMAGE:?missing}
    command: ["sleep", "300"]
    networks: [private]
networks:
  private: {driver: bridge}
  shared: {external: true, name: "${BRIDGE:-control}"}
`

func nativeEnv(t *testing.T, socket string) {
	t.Helper()
	t.Setenv("TESTCONTAINERS_PROVIDER", "podman")
	t.Setenv("CONTAINER_HOST", "unix://"+socket)
	t.Setenv("DOCKER_HOST", "tcp://127.0.0.1:1")
	t.Setenv("HOME", t.TempDir())
	t.Setenv("TESTCONTAINERS_HUB_IMAGE_NAME_PREFIX", "")
	config.Reset()
	t.Cleanup(config.Reset)
}

func fixture(t *testing.T, content string) *DockerCompose {
	t.Helper()
	d, err := NewDockerComposeWith(StackIdentifier("same"), WithStackReaders(strings.NewReader(content)))
	require.NoError(t, err)
	d.WithEnv(map[string]string{"IMAGE": fixtureImage})
	return d
}

func TestNativeComposeProject(t *testing.T) {
	nativeEnv(t, "/missing.sock")
	d := fixture(t, nativeFixture)
	p, err := d.nativeProject(t.Context())
	require.NoError(t, err)
	plan, err := d.planNative(p, []StackUpOption{Wait(false), RemoveOrphans(false)})
	require.NoError(t, err)
	require.Equal(t, []string{"control"}, plan.external)
	web := plan.requests["web"]
	require.Equal(t, fixtureImage, web.Image)
	require.Equal(t, "value", web.Env["TEST"])
	require.Equal(t, []string{"127.0.0.1:0:8080/tcp"}, web.ExposedPorts)
	require.Equal(t, []string{"web", "server"}, web.NetworkAliases["private"])
	require.Equal(t, []string{"web", "public-web"}, web.NetworkAliases["shared"])
	require.Equal(t, []string{"client"}, plan.requests["client"].NetworkAliases["private"])
	d = fixture(t, "services: {app: {image: busybox, ports: [8080]}}")
	p, err = d.nativeProject(t.Context())
	require.NoError(t, err)
	plan, err = d.planNative(p, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"app"}, plan.requests["app"].NetworkAliases["default"])
	require.Equal(t, []string{":0:8080/tcp"}, plan.requests["app"].ExposedPorts)
}

func TestNativeComposeProjectMappingKeys(t *testing.T) {
	nativeEnv(t, "/missing.sock")
	for _, input := range []string{
		"services: {}\nservices: {}\n",
		`services: {web: {image: busybox, "image": alpine}}`,
		`services: {web: {image: busybox, environment: {MODE: one, 'MODE': two}}}`,
	} {
		_, err := fixture(t, input).nativeProject(t.Context())
		require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
		require.ErrorContains(t, err, "duplicate YAML mapping key")
	}
	_, err := fixture(t, `services: {web: {image: busybox}, other: {"image": alpine}}`).nativeProject(t.Context())
	require.NoError(t, err)

	key := "n" + strings.Repeat(".", maxNativeKeyBytes-1)
	p, err := fixture(t, `services:
  web: {image: busybox, networks: {`+key+`: {aliases: [server]}}}
networks: {`+key+`: {driver: bridge}}`).nativeProject(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"server"}, p.Services["web"].Networks[key].Aliases)
}

func TestNativeComposeProjectPercentLiterals(t *testing.T) {
	nativeEnv(t, "/missing.sock")
	const document = `services:
  web:
    image: busybox
    command:
      - '100%'
      - '%TAG literal'
      - |-
        %YAML literal
`
	for _, prefix := range []string{"", "\ufeff"} {
		p, err := fixture(t, prefix+document).nativeProject(t.Context())
		require.NoError(t, err)
		require.Equal(t, []string{"100%", "%TAG literal", "%YAML literal"}, []string(p.Services["web"].Command))
	}
}

func TestNativeComposeProjectInterpolation(t *testing.T) {
	nativeEnv(t, "/missing.sock")
	d := fixture(t, `services:
  web:
    image: ${IMAGE:?missing}
    command: ['${DATA}-$DATA', '${DATA:+${MISSING:-${DATA}}}', '$$DATA']
    environment: {COPY: '${DATA}', DATA: null, EMPTY: null}
    ports: [{target: '${PORT:-8080}'}]
    networks: {default: {aliases: ['${ALIAS:-server}']}}
  client:
    image: busybox
    environment: ['${KEY}', EMPTY, 'EXPLICIT=value', COMPOSE_PROJECT_NAME]
`)
	d.WithEnv(map[string]string{
		"DATA": "sample", "KEY": "DATA", "EMPTY": "",
		"EXPLICIT=value": "ignored", "DATA=sample": "ignored",
	})
	project, err := d.nativeProject(t.Context())
	require.NoError(t, err)
	web := project.Services["web"]
	require.Equal(t, []string{"sample-sample", "sample", "$DATA"}, []string(web.Command))
	require.Equal(t, "sample", *web.Environment["COPY"])
	require.Equal(t, uint32(8080), web.Ports[0].Target)
	require.Equal(t, []string{"server"}, web.Networks["default"].Aliases)
	for _, name := range []string{"web", "client"} {
		env := project.Services[name].Environment
		require.Equal(t, "sample", *env["DATA"])
		require.Empty(t, *env["EMPTY"])
	}
	client := project.Services["client"]
	require.Equal(t, "value", *client.Environment["EXPLICIT"])
	require.Equal(t, "same", *client.Environment["COMPOSE_PROJECT_NAME"])
}

func TestNativeComposeProjectInterpolationScans(t *testing.T) {
	const scalar = "${A:-${B:-one}}${C:-two}"
	const cost = len(scalar) * 4
	raw := map[string]any{"command": []any{scalar, scalar}}
	calls := 0
	opts := interpolation.Options{
		LookupValue: func(string) (string, bool) { return "", false },
		Substitute: func(s string, mapping template.Mapping) (string, error) {
			calls++
			return template.Substitute(s, mapping)
		},
	}
	budget := nativeBudget{scans: 2*cost - 1}
	_, err := interpolateNative(t.Context(), raw, opts, &budget)
	require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
	require.ErrorContains(t, err, "interpolation scan budget")
	require.Zero(t, calls)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	budget.scans = 2 * cost
	_, err = interpolateNative(ctx, raw, opts, &budget)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2*cost, budget.scans)
	require.Zero(t, calls)

	config, err := interpolateNative(t.Context(), raw, opts, &budget)
	require.NoError(t, err)
	require.Equal(t, []any{"onetwo", "onetwo"}, config["command"])
	require.Equal(t, 2, calls)
	require.Zero(t, budget.scans)
}

func TestNativeComposeProjectInterpolationStops(t *testing.T) {
	raw := map[string]any{"command": []any{"$A-$B-$C", "$D"}}
	var lookups, results []string
	opts := interpolation.Options{
		LookupValue: func(key string) (string, bool) {
			lookups = append(lookups, key)
			return "abc", true
		},
		Substitute: func(s string, mapping template.Mapping) (string, error) {
			result, err := template.Substitute(s, mapping)
			results = append(results, result)
			return result, err
		},
	}
	budget := nativeBudget{values: 3, scans: maxNativeScanBytes}
	_, err := interpolateNative(t.Context(), raw, opts, &budget)
	require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
	require.Equal(t, []string{"A", "B"}, lookups)
	require.Equal(t, []string{"abc--"}, results)

	ctx, cancel := context.WithCancel(t.Context())
	opts.LookupValue = func(string) (string, bool) {
		cancel()
		return "abc", true
	}
	budget.values = 9
	_, err = interpolateNative(ctx, raw, opts, &budget)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, []string{"abc--", "--"}, results)
}

func TestNativeComposeProjectConcurrentVersion(t *testing.T) {
	nativeEnv(t, "/missing.sock")
	_, err := fixture(t, "version: []\n"+nativeFixture).nativeProject(t.Context())
	require.Error(t, err)

	want, err := fixture(t, nativeFixture).nativeProject(t.Context())
	require.NoError(t, err)
	var wg sync.WaitGroup
	for range 4 {
		d := fixture(t, "version: '3.8'\n"+nativeFixture)
		wg.Go(func() {
			got, err := d.nativeProject(t.Context())
			if assert.NoError(t, err) {
				assert.Equal(t, want, got)
			}
		})
	}
	wg.Wait()
}

func TestNativeComposeProjectFile(t *testing.T) {
	nativeEnv(t, "/missing.sock")
	path := filepath.Join(t.TempDir(), "compose.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`services:
  web:
    image: ${IMAGE}
    environment: ["PROJECT=${COMPOSE_PROJECT_NAME}", "LITERAL=$$IMAGE"]
    ports: ["${PORT}", {target: 8081, published: "0"}]
`), 0o600))
	d, err := NewDockerComposeWith(StackIdentifier("sample"), WithStackFiles(path))
	require.NoError(t, err)
	d.WithEnv(map[string]string{"IMAGE": fixtureImage, "PORT": "8080"})
	project, err := d.nativeProject(t.Context())
	require.NoError(t, err)
	plan, err := d.planNative(project, nil)
	require.NoError(t, err)
	web := plan.requests["web"]
	require.Equal(t, map[string]string{"PROJECT": "sample", "LITERAL": "$IMAGE"}, web.Env)
	require.Equal(t, []string{":0:8080/tcp", ":0:8081/tcp"}, web.ExposedPorts)
}

type recordingConfigReader struct{ read bool }

func (r *recordingConfigReader) Read([]byte) (int, error) {
	r.read = true
	return 0, io.EOF
}

func TestNativeComposeProjectValidatesBeforeRead(t *testing.T) {
	nativeEnv(t, "/missing.sock")
	var first, second recordingConfigReader
	for name, opts := range map[string][]ComposeStackOption{
		"file and reader": {WithStackFiles("cfg"), WithStackReaders(&first)},
		"two readers":     {WithStackReaders(&first, &second)},
		"reader options":  {WithStackReaders(&first), WithStackReaders(&second)},
		"invalid name":    {WithStackReaders(&first), StackIdentifier("INVALID")},
		"nil logger":      {WithStackReaders(&first), WithLogger(nil)},
		"profiles":        {WithStackReaders(&first), WithProfiles("debug")},
	} {
		t.Run(name, func(t *testing.T) {
			first.read, second.read = false, false
			_, err := NewDockerComposeWith(opts...)
			require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
			require.False(t, first.read || second.read)
		})
	}
}

func TestNativeComposeProjectInputLimit(t *testing.T) {
	nativeEnv(t, "/missing.sock")
	prefix := "services: {app: {image: busybox}}\n#"
	content := prefix + strings.Repeat("x", maxNativeBytes-len(prefix))
	_, err := fixture(t, content).nativeProject(t.Context())
	require.NoError(t, err)

	r := strings.NewReader(content + "xx")
	_, err = NewDockerComposeWith(WithStackReaders(r))
	require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
	require.ErrorContains(t, err, "bytes")
	require.Equal(t, 1, r.Len(), "read only one overflow byte")

	path := filepath.Join(t.TempDir(), "compose.yaml")
	d, err := NewDockerComposeWith(WithStackFiles(path))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, []byte(content+"x"), 0o600))
	_, err = d.nativeProject(t.Context())
	require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
	require.ErrorContains(t, err, "bytes")
}

func TestNativeComposeUnsupported(t *testing.T) {
	nativeEnv(t, "/missing.sock")
	for _, opt := range []ComposeStackOption{WithProfiles("debug"), StackIdentifier("INVALID"), WithLogger(nil), WithStackReaders(nil), WithStackFiles("one", "two")} {
		_, err := NewDockerComposeWith(WithStackFiles("cfg"), opt)
		require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
	}
	_, err := NewDockerCompose()
	require.ErrorIs(t, err, ErrNoStackConfigured)
	_, err = NewDockerComposeWith(WithStackReaders(strings.NewReader("")), WithStackFiles("abc"))
	require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
	for _, field := range []string{
		"privileged: true", "privileged: false", "build: .", "extends: {file: /missing, service: other}",
		"network_mode: host", "profiles: [x]", "restart: always", "container_name: fixed", "volumes: [/data]",
		"env_file: /missing", "label_file: /missing", "x-custom: value", "ports: ['9000:80']", "ports: ['53/udp']",
		"ports: [{target: 65536}]", "ports: [{target: 4294967297}]", "ports: [{target: 80, name: x}]", "command: []",
		"networks: {default: {aliases: ['bad name']}}", "networks: {default: {ipv4_address: 192.0.2.1}}",
		"environment: [MISSING]", "networks: [undefined]", "depends_on: [first]", "cap_add: [SYS_ADMIN]",
	} {
		t.Run(field, func(t *testing.T) {
			d := fixture(t, "services:\n  first: {image: busybox}\n  second:\n    image: busybox\n    "+field+"\n")
			err := d.Up(t.Context(), RunServices("first"))
			require.Error(t, err)
			require.NotContains(t, err.Error(), "missing.sock")
			require.NotContains(t, err.Error(), "open /missing")
		})
	}
	for _, field := range []string{"include: [/missing]", "name: project", "volumes: {data: {}}", "networks: {default: {driver: host}}", "networks: {default: {name: fixed}}", "networks: {default: {external: true}}", "networks: {default: {internal: true}}"} {
		d := fixture(t, "services: {app: {image: busybox}}\n"+field)
		require.ErrorIs(t, d.Up(t.Context()), testcontainers.ErrPodmanUnsupported, field)
	}
	d := fixture(t, nativeFixture)
	for _, opts := range [][]StackUpOption{{RunServices()}, {RunServices("x", "web")}, {RunServices("web", "web")}, {RunServices("web"), RunServices("client")}, {WithRecreate("never")}, {WithRecreateDependencies("force")}, {Wait(true)}, {RemoveOrphans(true), RemoveOrphans(false)}} {
		require.ErrorIs(t, d.Up(t.Context(), opts...), testcontainers.ErrPodmanUnsupported)
	}
	for _, opt := range []StackDownOption{RemoveImages(99), RemoveImagesLocal, RemoveImagesAll, RemoveVolumes(true), RemoveOrphans(true)} {
		require.ErrorIs(t, d.Down(t.Context(), opt), testcontainers.ErrPodmanUnsupported)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, d.Up(ctx), context.Canceled)
	require.ErrorIs(t, d.WaitForService("client", wait.ForLog("a")).Up(t.Context(), RunServices("web")), testcontainers.ErrPodmanUnsupported)
	require.ErrorIs(t, d.WaitForService("client", (*wait.LogStrategy)(nil)).Up(t.Context()), testcontainers.ErrPodmanUnsupported)
	require.ErrorIs(t, d.WaitForService("web", nil).Up(t.Context()), testcontainers.ErrPodmanUnsupported)
}
