package testcontainers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sync"

	"github.com/moby/moby/api/types/network"

	"github.com/testcontainers/testcontainers-go/internal/libpod"
)

// ErrPodmanUnsupported identifies Docker-specific operations without a native equivalent here.
var ErrPodmanUnsupported = errors.New("unsupported by native Podman")

type podmanProvider struct {
	*GenericProviderOptions
	client *libpod.Client
}

func newPodmanProvider(ctx context.Context, opts *GenericProviderOptions) (GenericProvider, error) {
	cli, err := libpod.New(ctx)
	if err != nil {
		return nil, err
	}
	return &podmanProvider{opts, cli}, nil
}

func (*podmanProvider) Close() error                 { return nil }
func (*podmanProvider) Config() TestcontainersConfig { return ReadConfig() }
func (p *podmanProvider) Health(ctx context.Context) error {
	return p.client.JSON(ctx, http.MethodGet, "/info", nil, nil, nil)
}

func (*podmanProvider) ReuseOrCreateContainer(context.Context, ContainerRequest) (Container, error) {
	return nil, fmt.Errorf("container reuse: %w", ErrPodmanUnsupported)
}

func (p *podmanProvider) RunContainer(ctx context.Context, req ContainerRequest) (Container, error) {
	c, err := p.CreateContainer(ctx, req)
	if err != nil {
		return c, err
	}
	return c, c.Start(ctx)
}

func (p *podmanProvider) CreateNetwork(ctx context.Context, req NetworkRequest) (Network, error) {
	if req.IPAM != nil || req.Driver != "" && req.Driver != "bridge" {
		return nil, fmt.Errorf("network IPAM or driver %q: %w", req.Driver, ErrPodmanUnsupported)
	}
	spec := map[string]any{"driver": "bridge", "name": req.Name, "labels": req.Labels, "internal": req.Internal, "dns_enabled": true}
	if req.EnableIPv6 != nil {
		spec["ipv6_enabled"] = *req.EnableIPv6
	}
	r, err := p.client.Create(ctx, libpod.Network, spec)
	if err != nil {
		return nil, err
	}
	return &DockerNetwork{ID: r.ID, Name: r.Name, Driver: "bridge", native: &podmanResource{client: p.client, resource: r}}, nil
}

func (p *podmanProvider) GetNetwork(ctx context.Context, req NetworkRequest) (network.Inspect, error) {
	var data struct {
		network.Inspect
		IPv6 bool `json:"ipv6_enabled"`
	}
	err := p.client.JSON(ctx, http.MethodGet, "/networks/"+url.PathEscape(req.Name)+"/json", nil, nil, &data)
	data.EnableIPv6 = data.IPv6
	return data.Inspect, err
}

func (p *podmanProvider) CreateContainer(ctx context.Context, req ContainerRequest) (Container, error) {
	if err := req.validateContextAndImage(); err != nil {
		return nil, err
	}
	if err := req.validateContextOrImageIsSpecified(); err != nil {
		return nil, err
	}
	if len(req.HostAccessPorts) > 0 || req.RegistryCred != "" || len(req.AuthConfigs) > 0 {
		return nil, fmt.Errorf("host forwarding or Docker credentials: %w", ErrPodmanUnsupported)
	}
	if p.defaultNetwork != "" && len(req.Networks) == 0 {
		req.Networks = []string{p.defaultNetwork}
	}
	defaults := []ContainerLifecycleHooks{DefaultLoggingHook(p.Logger), defaultCopyFileToContainerHook(req.Files), defaultLogConsumersHook(req.LogConsumerCfg), defaultReadinessHook()}
	req.LifecycleHooks = []ContainerLifecycleHooks{combineContainerHooks(defaults, req.LifecycleHooks)}
	var img podmanImage
	if req.ShouldBuildImage() {
		if err := req.buildingHook(ctx); err != nil {
			return nil, err
		}
		var err error
		img, err = p.build(ctx, &req)
		if err != nil {
			return nil, err
		}
		if err = req.builtHook(ctx); err != nil {
			return nil, err
		}
	} else {
		for _, sub := range append(req.ImageSubstitutors, newPrependHubRegistry(p.Config().Config.HubImageNamePrefix)) {
			image, err := sub.Substitute(req.Image)
			if err != nil {
				return nil, err
			}
			req.Image = image
		}
	}
	if err := req.creatingHook(ctx); err != nil {
		return nil, err
	}
	spec, volumes, err := podmanSpec(req)
	if err != nil {
		return nil, err
	}
	image := spec["image"].(string)
	if req.ShouldBuildImage() {
		if image != req.Image {
			return nil, fmt.Errorf("overriding a built image: %w", ErrPodmanUnsupported)
		}
	} else {
		img, err = p.ensureImage(ctx, image, req.AlwaysPullImage, req.ImagePlatform)
	}
	if err != nil {
		return nil, err
	}
	spec["image"], spec["raw_image_name"] = img.ID, image
	volumes = img.imageVolumes(spec, volumes)
	mounts := make([]libpod.VolumeMount, len(volumes))
	for i, v := range volumes {
		mounts[i] = libpod.VolumeMount{Name: v.Name, Dest: v.Dest, Options: v.Options, Labels: v.Labels}
	}
	spec["volumes"] = mounts
	native := &podmanResource{client: p.client}
	native.resource, err = p.client.Create(ctx, libpod.Container, spec)
	if err != nil {
		return nil, err
	}
	c := &DockerContainer{native: native, ID: native.resource.ID, Image: image, sessionID: native.resource.Session, WaitingFor: req.WaitingFor, exposedPorts: req.ExposedPorts, logger: p.Logger, lifecycleHooks: req.LifecycleHooks}
	if err = c.createdHook(ctx); err != nil {
		return c, fmt.Errorf("created hook: %w", err)
	}
	return c, nil
}

// The private handle, not mutable public ID/name fields, authorizes teardown.
type podmanResource struct {
	client   *libpod.Client
	resource libpod.Resource
	mu       sync.Mutex
	removed  bool
}

func (p *podmanResource) remove(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.removed {
		if err := p.client.Remove(ctx, p.resource); err != nil {
			return err
		}
		p.removed = true
	}
	return nil
}
