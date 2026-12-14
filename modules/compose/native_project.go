package compose

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/compose-spec/compose-go/v2/cli"
	"github.com/compose-spec/compose-go/v2/consts"
	"github.com/compose-spec/compose-go/v2/interpolation"
	"github.com/compose-spec/compose-go/v2/loader"
	"github.com/compose-spec/compose-go/v2/schema"
	"github.com/compose-spec/compose-go/v2/template"
	"github.com/compose-spec/compose-go/v2/types"
	"github.com/google/uuid"
	"go.yaml.in/yaml/v4"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/log"
	"github.com/testcontainers/testcontainers-go/wait"
)

func unsupported(format string, args ...any) error {
	return fmt.Errorf("native Compose: %s: %w", fmt.Sprintf(format, args...), testcontainers.ErrPodmanUnsupported)
}

// Reject typed nil readers, loggers and strategies before invoking callbacks.
func nilOption(option any) bool {
	v := reflect.ValueOf(option)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func newNativeCompose(opts []ComposeStackOption) (*DockerCompose, error) {
	d := &DockerCompose{
		name:           uuid.NewString(),
		logger:         log.Default(),
		native:         &nativeStack{},
		waitStrategies: make(map[string]wait.Strategy),
		containers:     make(map[string]*testcontainers.DockerContainer),
	}
	var inputs int
	var reader io.Reader
	for _, opt := range opts {
		switch v := opt.(type) {
		case StackIdentifier:
			d.name = v.String()
		case ComposeLoggerOption:
			d.logger = v.logger
		case ComposeStackFiles:
			inputs += len(v)
			if len(v) == 1 {
				d.native.file.Filename = v[0]
			}
		case ComposeStackReaders:
			inputs += len(v)
			if len(v) == 1 {
				reader = v[0]
				if nilOption(reader) {
					return nil, unsupported("nil reader")
				}
				d.native.file.Filename = "compose.yaml"
			}
		default:
			return nil, unsupported("stack option %T", opt)
		}
	}
	if inputs == 0 {
		return nil, ErrNoStackConfigured
	}
	if inputs != 1 || d.native.file.Filename == "" {
		return nil, unsupported("expected one file or reader")
	}
	if nilOption(d.logger) || d.name == "" || loader.NormalizeProjectName(d.name) != d.name {
		return nil, unsupported("invalid logger or project identifier")
	}
	if reader != nil {
		// Construction has no context. Callers must supply responsive readers.
		content, err := readNativeConfig(reader)
		if err != nil {
			return nil, fmt.Errorf("read native Compose configuration: %w", err)
		}
		d.native.file.Content = content
	}
	return d, nil
}

// Validate the compose-go model before normalization can introduce defaults,
// consume fields or load ancillary files. Never reload the input after checking it.
func (d *DockerCompose) nativeProject(ctx context.Context) (*types.Project, error) {
	opts, err := cli.NewProjectOptions(nil, d.projectOptions...)
	if err != nil {
		return nil, err
	}
	details := types.ConfigDetails{ConfigFiles: []types.ConfigFile{d.native.file}, Environment: opts.Environment}
	// Match loader.projectName's environment before interpolating exactly once.
	if details.Environment == nil {
		details.Environment = types.Mapping{}
	}
	details.Environment[consts.ComposeProjectName] = d.name
	config, err := nativeConfig(ctx, details)
	if err != nil {
		return nil, fmt.Errorf("validate native Compose input: %w", err)
	}
	// Ignore obsolete version metadata without warning after validation.
	// compose-go v2.12.1 records warnings in an unsynchronized global slice.
	delete(config, "version")
	details.ConfigFiles[0].Config = config
	configure := func(o *loader.Options) {
		o.Interpolate = nil // SkipInterpolation also suppresses canonical parse errors.
		o.SetProjectName(d.name, true)
		o.SkipInclude, o.SkipExtends, o.SkipNormalization = true, true, true
		o.SkipResolveEnvironment = true // nativeConfig already resolved every service.
		o.ResolvePaths = false
	}
	// All entries are explicit now. ResolveEnvironment in compose-go v2.12.1
	// otherwise looks up even an entire KEY=value list entry as a key.
	model, err := loader.LoadModelWithContext(ctx, types.ConfigDetails{ConfigFiles: details.ConfigFiles}, configure)
	if err != nil {
		return nil, fmt.Errorf("load native Compose model: %w", err)
	}
	if err := validateModel(model, true); err != nil {
		return nil, err
	}
	model["name"] = d.name
	model, err = loader.Normalize(model, nil)
	if err != nil {
		return nil, err
	}
	return loader.ModelToProject(model, loader.ToOptions(&details, []func(*loader.Options){configure}), details)
}

// Match compose-go v2.12.1 loader.defaultMaxNodeVisits. Before YAML builds
// the tree, budget 32 bytes per visit on average for the native profile's
// mostly short keys and scalar values, including indentation and comments.
// This limits the whole input, not individual strings or runtime resources.
const (
	maxNativeNodes = 100_000
	maxNativeBytes = 32 * maxNativeNodes
	// Root mapping at zero: services.web.networks.private.aliases[0]
	// is six edges down, and services.web.ports[0].target is five.
	maxNativeDepth = 6
	// compose-go copies the path for every descendant and splits it for
	// each cast match. Bound every key before Decode, including service
	// and network names above alias lists. Even if every byte is a dot,
	// tree.Path.Next expands a component to at most 1024 UTF-8 bytes.
	maxNativeKeyBytes = 256
)

func readNativeConfig(r io.Reader) ([]byte, error) {
	content, err := io.ReadAll(io.LimitReader(r, maxNativeBytes+1))
	if len(content) > maxNativeBytes {
		return nil, unsupported("configuration exceeds %d bytes", maxNativeBytes)
	}
	return content, err
}

type nativeConfigReader struct {
	ctx context.Context
	r   io.Reader
}

func (r nativeConfigReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func readNativeFile(ctx context.Context, path string) ([]byte, error) {
	// Avoid opening known devices. A path can change after Stat, so use a
	// nonblocking open on Unix and always check the descriptor itself.
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, unsupported("expected a regular configuration file")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDONLY|nativeNonblock, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err = f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, unsupported("expected a regular configuration file")
	}
	return readNativeConfig(nativeConfigReader{ctx, f})
}

// yaml/v4 expands %TAG prefixes while building nodes. Reserve column-one %
// across the entire stream, including later documents, before either Decode.
// Match the scanner's CR, LF, NEL, LS and PS breaks and allow for BOMs.
var nativeDirective = regexp.MustCompile(`(?:^|[\r\n\x{85}\x{2028}\x{2029}])\x{feff}*%`)

// compose-go deduplicates before schema validation and expands short port ranges
// during canonicalization. Admit only the checked document to those steps.
func nativeConfig(ctx context.Context, details types.ConfigDetails) (map[string]any, error) {
	file := details.ConfigFiles[0]
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	content := file.Content
	if content == nil {
		var err error
		content, err = readNativeFile(ctx, file.Filename)
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Keep the byte scan and YAML reader on the same encoding (no UTF-16 BOM).
	if !utf8.Valid(content) || bytes.IndexByte(content, 0) >= 0 {
		return nil, unsupported("expected UTF-8 YAML without NUL bytes")
	}
	if nativeDirective.Match(content) {
		return nil, unsupported("YAML directives are not supported")
	}
	decoder := yaml.NewDecoder(nativeConfigReader{ctx, bytes.NewReader(content)})
	var doc yaml.Node
	err := decoder.Decode(&doc)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	err = decoder.Decode(&yaml.Node{})
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if !errors.Is(err, io.EOF) {
		return nil, unsupported("expected one YAML document")
	}
	remaining, err := checkNativeNodes(&doc)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var raw map[string]any
	if err := doc.Decode(&raw); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Interpolation changes values, not keys. Reject unsupported fields first.
	if err := validateModel(raw, false); err != nil {
		return nil, err
	}
	budget := nativeBudget{values: min(remaining, maxNativeBytes-len(content)), scans: maxNativeScanBytes}
	opts := loader.ToOptions(&details, nil).Interpolate
	config, err := interpolateNative(ctx, raw, *opts, &budget)
	if err != nil {
		return nil, err
	}
	if err := validateModel(config, true); err != nil {
		return nil, err
	}
	if err := schema.Validate(config); err != nil {
		return nil, err
	}
	if err := budget.resolveEnvironment(ctx, config, details.Environment); err != nil {
		return nil, err
	}
	return config, nil
}

// Allow eight full input passes, but cap recursion separately for short strings.
const (
	maxNativeScanBytes = 8 * maxNativeBytes
	maxNativeBraces    = 128
)

type nativeBudget struct {
	values int
	scans  int
}

// Check all values before delegating even the first scalar. In compose-go
// v2.12.1 each braced expression can recursively scan its branch and the
// remainder of the match. Those slices are disjoint, so one extra full pass
// per ${ bounds their combined bytes, even for successive non-nested defaults.
// Count escaped and unconditional openers too rather than parsing templates.
func (b *nativeBudget) chargeScans(ctx context.Context, raw any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	switch v := raw.(type) {
	case map[string]any:
		for _, child := range v {
			if err := b.chargeScans(ctx, child); err != nil {
				return err
			}
		}
	case []any:
		for _, child := range v {
			if err := b.chargeScans(ctx, child); err != nil {
				return err
			}
		}
	case string:
		openers := strings.Count(v, "${")
		if openers > maxNativeBraces {
			return unsupported("more than %d braced interpolation openers in one scalar", maxNativeBraces)
		}
		passes := 1 + openers
		if len(v) > b.scans/passes {
			return unsupported("interpolation scan budget exceeded")
		}
		b.scans -= len(v) * passes
	}
	return nil
}

func (b *nativeBudget) charge(value string) error {
	if len(value) > b.values {
		return unsupported("configuration with interpolation exceeds %d bytes", maxNativeBytes)
	}
	b.values -= len(value)
	return nil
}

// Match the exact-key lookup in loader.Normalize and types.Mapping.Resolve,
// after interpolation of list entries but before loader allocation or deduplication.
func (b *nativeBudget) resolveEnvironment(ctx context.Context, config map[string]any, env types.Mapping) error {
	resolve := func(key string) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		value, ok := env.Resolve(key)
		if !ok {
			return "", unsupported("unresolved environment key %q", key)
		}
		return value, b.charge(value)
	}
	services, _ := config["services"].(map[string]any)
	for _, raw := range services {
		service, _ := raw.(map[string]any)
		switch entries := service["environment"].(type) {
		case []any:
			for i, entry := range entries {
				key, ok := entry.(string)
				if !ok || strings.Contains(key, "=") {
					continue
				}
				value, err := resolve(key)
				if err != nil {
					return err
				}
				entries[i] = key + "=" + value
			}
		case map[string]any:
			for key, entry := range entries {
				if entry != nil {
					continue
				}
				value, err := resolve(key)
				if err != nil {
					return err
				}
				entries[key] = value
			}
		}
	}
	return nil
}

// compose-go passes the same mapping through nested defaults, alternatives and
// required messages. Charge every lookup, even a condition whose value isn't
// emitted. Escapes and literal branches only consume existing scalar text.
func interpolateNative(ctx context.Context, raw map[string]any, opts interpolation.Options, budget *nativeBudget) (map[string]any, error) {
	if err := budget.chargeScans(ctx, raw); err != nil {
		return nil, err
	}
	lookup, substitute := opts.LookupValue, opts.Substitute
	var failure error
	opts.LookupValue = func(key string) (string, bool) {
		// Mapping cannot return errors. Withhold this and all later values
		// until Substitute can stop traversal at the current scalar.
		if failure != nil || ctx.Err() != nil {
			return "", true
		}
		value, ok := lookup(key)
		if ctx.Err() != nil {
			return "", true
		}
		if failure = budget.charge(value); failure != nil {
			return "", true
		}
		return value, ok
	}
	opts.Substitute = func(s string, mapping template.Mapping) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		value, err := substitute(s, mapping)
		if failure != nil {
			return "", failure
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return value, err
	}
	return interpolation.Interpolate(raw, opts)
}

func checkNativeNodes(doc *yaml.Node) (int, error) {
	// Decoding (for example UTF-16 to UTF-8) can grow literal text.
	remaining := maxNativeBytes
	// Config bypasses ResetProcessor, so reject aliases and merge/override semantics before Decode.
	type visit struct {
		node  *yaml.Node
		depth int
	}
	pending := []visit{{doc, -1}}
	for visits := 0; len(pending) > 0; visits++ {
		current := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		n := current.node
		if current.depth >= maxNativeDepth && n.Kind != yaml.ScalarNode {
			return 0, unsupported("YAML nesting exceeds %d levels at line %d", maxNativeDepth, n.Line)
		}
		if visits+len(pending)+len(n.Content) >= maxNativeNodes {
			return 0, unsupported("YAML document exceeds %d nodes", maxNativeNodes)
		}
		if n.Kind == yaml.AliasNode {
			return 0, unsupported("YAML alias at line %d", n.Line)
		}
		if len(n.Value) > remaining {
			return 0, unsupported("decoded configuration exceeds %d bytes", maxNativeBytes)
		}
		remaining -= len(n.Value)
		// Use only JSON-compatible YAML types. A timestamp, for example,
		// validates as a JSON string but is not a Go string in the loader.
		switch n.ShortTag() {
		case "", "!!map", "!!seq", "!!str", "!!int", "!!float", "!!bool", "!!null":
		default:
			return 0, unsupported("YAML tag at line %d", n.Line)
		}
		if n.Kind == yaml.MappingNode {
			// Reject the first duplicate before Decode collects an error for every matching pair.
			seen := make(map[string]struct{}, len(n.Content)/2)
			for i := 0; i < len(n.Content); i += 2 {
				key := n.Content[i]
				if key.Kind != yaml.ScalarNode || key.ShortTag() != "!!str" {
					return 0, unsupported("expected string mapping key at line %d", key.Line)
				}
				if len(key.Value) > maxNativeKeyBytes {
					return 0, unsupported("YAML mapping key exceeds %d bytes at line %d", maxNativeKeyBytes, key.Line)
				}
				if _, duplicate := seen[key.Value]; duplicate {
					return 0, unsupported("duplicate YAML mapping key at line %d", key.Line)
				}
				seen[key.Value] = struct{}{}
			}
		}
		for _, child := range n.Content {
			pending = append(pending, visit{child, current.depth + 1})
		}
	}
	return remaining, nil
}

func allowKeys(path string, value any, allowed ...string) error {
	if value == nil {
		return nil
	}
	fields, ok := value.(map[string]any)
	if !ok {
		return unsupported("expected mapping at %s", path)
	}
	for key := range fields {
		if !slices.Contains(allowed, key) {
			return unsupported("%s.%s", path, key)
		}
	}
	return nil
}

func validateModel(model map[string]any, interpolated bool) error {
	if err := allowKeys("project", model, "services", "networks", "version"); err != nil {
		return err
	}
	networks, _ := model["networks"].(map[string]any)
	for key, raw := range networks {
		fields, _ := raw.(map[string]any)
		allowed := []string{"driver"}
		if !interpolated {
			allowed = []string{"driver", "external", "name"}
		} else if fields["external"] == true {
			allowed = []string{"external", "name"}
		}
		if err := allowKeys("networks."+key, raw, allowed...); err != nil {
			return err
		}
	}
	services, _ := model["services"].(map[string]any)
	if len(services) == 0 {
		return unsupported("empty services")
	}
	for key, raw := range services {
		path := "services." + key
		if err := allowKeys(path, raw, "image", "command", "environment", "networks", "ports"); err != nil {
			return err
		}
		svc, _ := raw.(map[string]any)
		endpoints, _ := svc["networks"].(map[string]any)
		for name, endpoint := range endpoints {
			if err := allowKeys(path+".networks."+name, endpoint, "aliases"); err != nil {
				return err
			}
		}
		ports, _ := svc["ports"].([]any)
		for _, port := range ports {
			switch port.(type) {
			case int, string:
			default:
				if err := allowKeys(path+".ports", port, "target", "published", "protocol", "mode", "host_ip"); err != nil {
					return err
				}
			}
			if interpolated && !nativePortEntry(port) {
				return unsupported("expected dynamic TCP port for %q", key)
			}
		}
	}
	return nil
}

// Check each entry before either compose-go unicity pass. Port identity omits
// mode and equates an omitted host IP with an explicit wildcard.
func nativePortEntry(entry any) bool {
	switch value := entry.(type) {
	case int, string:
		spec := fmt.Sprint(value)
		// ParsePortConfig materializes ranges, so reject them before parsing.
		if strings.Contains(spec, "-") {
			return false
		}
		ports, err := types.ParsePortConfig(spec)
		return err == nil && len(ports) == 1 && nativePort(ports[0])
	case map[string]any:
		// Check before Transform narrows the target to uint32. Seed compose-go
		// v2.12.1's portDefaults and use its integer-to-string published cast.
		if _, err := strconv.ParseUint(fmt.Sprint(value["target"]), 10, 16); err != nil {
			return false
		}
		port := types.ServicePortConfig{Mode: "ingress", Protocol: "tcp"}
		return loader.Transform(value, &port) == nil && nativePort(port)
	default:
		return false
	}
}

func nativePort(port types.ServicePortConfig) bool {
	return port.Target > 0 && port.Target <= 65535 && port.Protocol == "tcp" && port.Mode == "ingress" &&
		(port.Published == "" || port.Published == "0") && (port.HostIP == "" || port.HostIP == "127.0.0.1")
}

var (
	dnsLabel   = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	bridgeName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)
)

func nativeRequest(s types.ServiceConfig) (testcontainers.ContainerRequest, error) {
	req := testcontainers.ContainerRequest{Image: s.Image, Cmd: s.Command, Env: map[string]string{}, NetworkAliases: map[string][]string{}}
	if !dnsLabel.MatchString(s.Name) || s.Image == "" || strings.ContainsAny(s.Image, " \t\r\n\x00") {
		return req, unsupported("service name or image for %q", s.Name)
	}
	if s.Command != nil && len(s.Command) == 0 {
		return req, unsupported("empty command for %q", s.Name)
	}
	for _, arg := range s.Command {
		if strings.ContainsRune(arg, 0) {
			return req, unsupported("invalid command for %q", s.Name)
		}
	}
	for key, value := range s.Environment {
		if key == "" || strings.ContainsAny(key, "=\x00") || value == nil || strings.ContainsRune(*value, 0) {
			return req, unsupported("invalid or unresolved environment key %q", key)
		}
		req.Env[key] = *value
	}
	for _, port := range s.Ports {
		if !nativePort(port) {
			return req, unsupported("expected dynamic TCP port for %q", s.Name)
		}
		req.ExposedPorts = append(req.ExposedPorts, fmt.Sprintf("%s:0:%d/tcp", port.HostIP, port.Target))
	}
	for key, endpoint := range s.Networks {
		aliases := []string{s.Name}
		if endpoint != nil {
			for _, alias := range endpoint.Aliases {
				if !dnsLabel.MatchString(alias) {
					return req, unsupported("DNS alias %q", alias)
				}
				aliases = append(aliases, alias)
			}
		}
		req.NetworkAliases[key] = aliases
	}
	return req, nil
}
