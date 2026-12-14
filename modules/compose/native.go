package compose

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/compose-spec/compose-go/v2/types"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/internal/waitpolicy"
)

type nativeStack struct {
	file    types.ConfigFile
	running bool
	// Only returned handles go on these stacks. Names are never removal authority.
	services []string
	bridges  []*testcontainers.DockerNetwork
}

type nativePlan struct {
	project          *types.Project
	requests         map[string]testcontainers.ContainerRequest
	images, external []string
}

func (d *DockerCompose) planNative(project *types.Project, opts []StackUpOption) (*nativePlan, error) {
	plan := &nativePlan{requests: make(map[string]testcontainers.ContainerRequest)}
	declared := make(map[string]bool)
	for _, key := range project.NetworkNames() {
		n := project.Networks[key]
		if n.External {
			if !bridgeName.MatchString(n.Name) || n.Name == "default" || declared[n.Name] {
				return nil, unsupported("external network name %q", n.Name)
			}
			declared[n.Name] = true
		} else if n.Driver != "" && n.Driver != "bridge" {
			return nil, unsupported("network driver %q", n.Driver)
		}
	}
	for _, key := range project.ServiceNames() {
		req, err := nativeRequest(project.Services[key])
		if err != nil {
			return nil, err
		}
		plan.requests[key] = req
	}
	selected := false
	for _, opt := range opts {
		switch v := opt.(type) {
		case runServices:
			if selected {
				return nil, unsupported("repeated or invalid RunServices")
			}
			selected = true
			services := make(types.Services)
			for _, key := range v {
				svc, exists := project.Services[key]
				if _, duplicate := services[key]; !exists || duplicate {
					return nil, unsupported("unknown or repeated service %q", key)
				}
				services[key] = svc
			}
			if len(services) == 0 {
				return nil, unsupported("empty service selection")
			}
			project.Services = services
		case Wait, RemoveOrphans:
			if v != Wait(false) && v != RemoveOrphans(false) {
				return nil, unsupported("Up option %T (%v)", opt, opt)
			}
		default:
			return nil, unsupported("Up option %T", opt)
		}
	}
	for key, strategy := range d.waitStrategies {
		if _, ok := project.Services[key]; !ok || nilOption(strategy) {
			return nil, unsupported("invalid wait for service %q", key)
		}
	}
	// Inspect and allocate from the same graph after whole-file validation.
	plan.project = project.WithoutUnnecessaryResources()
	for _, key := range plan.project.NetworkNames() {
		if n := plan.project.Networks[key]; n.External {
			plan.external = append(plan.external, n.Name)
		}
	}
	for _, key := range plan.project.ServiceNames() {
		plan.images = append(plan.images, plan.project.Services[key].Image)
	}
	return plan, nil
}

// The native provider is intentionally not part of Docker's Compose API.
type composeProvider interface {
	PrepareCompose(context.Context, []string, []string) (testcontainers.GenericProvider, map[string]string, error)
}

func (d *DockerCompose) nativeUp(ctx context.Context, opts []StackUpOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	n := d.native
	// Down drains returned handles only. A lost create receipt belongs to
	// the helper and may still be reconciling when we admit another Up.
	if len(n.services)+len(n.bridges) != 0 {
		return errors.New("native Compose stack already allocated: call Down first")
	}
	if !nativePodmanConfigured() {
		return errors.New("native Compose provider selection changed")
	}
	project, err := d.nativeProject(ctx)
	if err != nil {
		return err
	}
	plan, err := d.planNative(project, opts)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	provider, err := testcontainers.ProviderDefault.GetProvider(testcontainers.WithLogger(d.logger))
	if err != nil {
		return err
	}
	defer provider.Close()
	backend, ok := provider.(composeProvider)
	if !ok {
		return errNativePodman
	}
	prepared, borrowed, err := backend.PrepareCompose(ctx, plan.images, plan.external)
	if err != nil {
		return err
	}
	d.project = plan.project
	if err := d.startNative(ctx, prepared, plan, borrowed); err != nil {
		return errors.Join(err, d.nativeDown(ctx))
	}
	n.running = true
	return nil
}

func (d *DockerCompose) startNative(ctx context.Context, provider testcontainers.GenericProvider, plan *nativePlan, borrowed map[string]string) error {
	ids := make(map[string]string)
	for _, key := range d.project.NetworkNames() {
		n := d.project.Networks[key]
		if n.External {
			ids[key] = borrowed[n.Name]
			continue
		}
		// Use the prepared provider, not a second runtime/socket discovery.
		nw, err := provider.CreateNetwork(ctx, testcontainers.NetworkRequest{Driver: "bridge"}) //nolint:staticcheck // SDK provider interface requires NetworkRequest.
		if err != nil {
			return fmt.Errorf("create bridge %q: %w", key, err)
		}
		bridge := nw.(*testcontainers.DockerNetwork)
		d.native.bridges = append(d.native.bridges, bridge)
		ids[key] = bridge.ID
	}
	for _, key := range d.project.ServiceNames() {
		req := plan.requests[key]
		aliases := req.NetworkAliases
		req.NetworkAliases = make(map[string][]string)
		for _, network := range slices.Sorted(maps.Keys(aliases)) {
			id := ids[network]
			req.Networks = append(req.Networks, id)
			req.NetworkAliases[id] = aliases[network]
		}
		c, err := provider.RunContainer(ctx, req)
		// RunContainer returns the real handle even on a failed start.
		if c != nil {
			d.containers[key] = c.(*testcontainers.DockerContainer)
			d.native.services = append(d.native.services, key)
		}
		if err != nil {
			return fmt.Errorf("start service %q: %w", key, err)
		}
	}
	// Start all peers before invoking waits that may rely on service DNS.
	for _, key := range d.native.services {
		if err := ctx.Err(); err != nil {
			return err
		}
		if strategy := d.waitStrategies[key]; strategy != nil {
			if err := strategy.WaitUntilReady(waitpolicy.NativeCompose(ctx), d.containers[key]); err != nil {
				return fmt.Errorf("wait for service %q: %w", key, err)
			}
		}
	}
	return ctx.Err()
}

func (d *DockerCompose) nativeDown(parent context.Context) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 2*time.Minute)
	defer cancel()
	n := d.native
	n.running = false
	var errs []error
	for i := len(n.services) - 1; i >= 0; i-- {
		key := n.services[i]
		if err := d.containers[key].Terminate(ctx); err != nil {
			errs = append(errs, fmt.Errorf("terminate service %q: %w", key, err))
			continue
		}
		delete(d.containers, key)
		n.services = slices.Delete(n.services, i, i+1)
	}
	// Keep dependencies until every service handle has retired.
	if len(n.services) == 0 {
		for i := len(n.bridges) - 1; i >= 0; i-- {
			if err := n.bridges[i].Remove(ctx); err != nil {
				errs = append(errs, fmt.Errorf("remove bridge %q: %w", n.bridges[i].ID, err))
				continue
			}
			n.bridges = slices.Delete(n.bridges, i, i+1)
		}
	}
	return errors.Join(errs...)
}
