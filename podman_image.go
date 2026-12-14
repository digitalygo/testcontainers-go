package testcontainers

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/containerd/platforms"
	specs "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/testcontainers/testcontainers-go/internal/libpod"
)

type podmanImage struct {
	ID, Architecture, OS, Variant string
	Config                        struct{ Volumes map[string]struct{} }
}

func nativeImageID(id string) bool {
	if len(id) != 64 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

func (p *podmanProvider) inspectImage(ctx context.Context, name string) (podmanImage, error) {
	var img podmanImage
	err := p.client.JSON(ctx, http.MethodGet, "/images/"+url.PathEscape(name)+"/json", nil, nil, &img)
	if err == nil && !nativeImageID(img.ID) {
		err = errors.New("missing full native image ID")
	}
	return img, err
}

func (p *podmanProvider) ensureImage(ctx context.Context, name string, always bool, platform string) (podmanImage, error) {
	var target []specs.Platform
	if platform != "" {
		pf, err := platforms.Parse(platform)
		if err != nil {
			return podmanImage{}, err
		}
		target = []specs.Platform{pf}
	}
	if !always {
		img, err := p.inspectImage(ctx, name)
		if err == nil && (len(target) == 0 || platforms.OnlyStrict(target[0]).Match(specs.Platform{OS: img.OS, Architecture: img.Architecture, Variant: img.Variant})) {
			return img, nil
		}
		if err != nil && !libpod.IsStatus(err, http.StatusNotFound) {
			return img, err
		}
	}
	id, err := p.pull(ctx, name, target)
	if err != nil {
		return podmanImage{}, err
	}
	// Never look up a mutable tag again after releasing the writer bind.
	img, err := p.inspectImage(ctx, id)
	if err == nil && img.ID != id {
		err = errors.New("native pull and inspection image IDs differ")
	}
	return img, err
}

func (p *podmanProvider) PullImage(ctx context.Context, name string) error {
	_, err := p.pull(ctx, name, nil)
	return err
}

func (p *podmanProvider) PullImageWithOpts(ctx context.Context, name string, opts ...PullImageOption) error {
	var options pullImageOptions
	for _, opt := range opts {
		if err := opt(&options); err != nil {
			return err
		}
	}
	_, err := p.pull(ctx, name, options.dockerPullOpts.Platforms)
	return err
}

func (p *podmanProvider) pull(ctx context.Context, name string, target []specs.Platform) (string, error) {
	q := url.Values{"reference": {name}, "quiet": {"true"}, "policy": {"always"}}
	if len(target) > 1 {
		return "", fmt.Errorf("multi-platform pull: %w", ErrPodmanUnsupported)
	}
	if len(target) == 1 {
		q.Set("OS", target[0].OS)
		q.Set("Arch", target[0].Architecture)
		q.Set("Variant", target[0].Variant)
	}
	release, err := libpod.LockImageWriter(ctx)
	if err != nil {
		return "", err
	}
	var report struct {
		ID, Error string
		Images    []string
	}
	err = p.client.JSON(ctx, http.MethodPost, "/images/pull", q, nil, &report)
	release(err != nil)
	if err != nil {
		return "", err
	}
	if report.Error != "" {
		return "", fmt.Errorf("native image pull: %s", report.Error)
	}
	// Quiet Libpod pulls report the last pulled image as ID.
	if len(report.Images) == 0 {
		return "", errors.New("native pull returned no images")
	}
	id := report.Images[len(report.Images)-1]
	if !nativeImageID(id) || report.ID != "" && report.ID != id {
		return "", errors.New("invalid native pull image ID")
	}
	return id, nil
}

func (p *podmanProvider) ListImages(ctx context.Context) ([]ImageInfo, error) {
	var images []struct {
		ID       string
		RepoTags []string
	}
	if err := p.client.JSON(ctx, http.MethodGet, "/images/json", nil, nil, &images); err != nil {
		return nil, err
	}
	var result []ImageInfo
	for _, img := range images {
		for _, name := range img.RepoTags {
			result = append(result, ImageInfo{ID: img.ID, Name: name})
		}
	}
	return result, nil
}

func (*podmanProvider) SaveImages(context.Context, string, ...string) error {
	return fmt.Errorf("save images: %w", ErrPodmanUnsupported)
}

func (*podmanProvider) SaveImagesWithOpts(context.Context, string, []string, ...SaveImageOption) error {
	return fmt.Errorf("save images with options: %w", ErrPodmanUnsupported)
}

// Images are shared outside the cleanup ledger. Never replace a caller's tag
// implicitly or promise to delete an image that could be in use elsewhere.
func (p *podmanProvider) build(ctx context.Context, req *ContainerRequest) (podmanImage, error) {
	if !req.KeepImage || req.BuildOptionsModifier != nil || len(req.ImageSubstitutors) != 0 || req.ImagePlatform != "" || req.AlwaysPullImage {
		return podmanImage{}, fmt.Errorf("build requires KeepImage and no modifiers, substitution or platform override: %w", ErrPodmanUnsupported)
	}
	name := req.GetRepo() + ":" + req.GetTag()
	release, err := libpod.LockImageWriter(ctx)
	if err != nil {
		return podmanImage{}, err
	}
	uncertain := false
	defer func() { release(uncertain) }()
	if _, err := p.inspectImage(ctx, name); err == nil {
		return podmanImage{}, fmt.Errorf("refusing to replace existing image %q", name)
	} else if !libpod.IsStatus(err, http.StatusNotFound) {
		return podmanImage{}, err
	}
	args, err := json.Marshal(req.BuildArgs)
	if err != nil {
		return podmanImage{}, err
	}
	q := url.Values{"t": {name}, "dockerfile": {req.GetDockerfile()}, "rm": {"true"}, "forcerm": {"true"}, "buildargs": {string(args)}}
	body, err := req.GetContext()
	if err != nil {
		return podmanImage{}, err
	}
	defer tryClose(body)
	uncertain = true
	resp, err := p.client.Do(ctx, http.MethodPost, "/build", q, body, http.Header{"Content-Type": {"application/x-tar"}})
	if err != nil {
		return podmanImage{}, err
	}
	defer resp.Body.Close()
	input := &io.LimitedReader{R: resp.Body, N: 64 << 20}
	dec := json.NewDecoder(input)
	var result string
	for {
		var event struct{ Stream, Error string }
		err = dec.Decode(&event)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return podmanImage{}, err
		}
		if event.Error != "" {
			uncertain = false
			return podmanImage{}, fmt.Errorf("native build: %s", event.Error)
		}
		result = strings.TrimSuffix(event.Stream, "\n")
		if _, err = io.WriteString(req.BuildLogWriter(), event.Stream); err != nil {
			return podmanImage{}, err
		}
	}
	if input.N == 0 {
		return podmanImage{}, errors.New("native build output exceeded 64 MiB")
	}
	// Libpod 5.4.2 reports its result in the build stream, not Aux.ID.
	// Never select an image from logs: require the terminal full ID and the
	// newly published tag to agree under the writer bind.
	if !nativeImageID(result) {
		return podmanImage{}, errors.New("missing full native build result ID")
	}
	uncertain = false
	img, err := p.inspectImage(ctx, name)
	if err != nil {
		return podmanImage{}, err
	}
	if img.ID != result {
		return podmanImage{}, errors.New("native build and inspection image IDs differ")
	}
	req.Image = name
	return img, nil
}

// Replace implicit anonymous image volumes with exact helper-owned handles.
func (img podmanImage) imageVolumes(spec map[string]any, volumes []podmanVolume) []podmanVolume {
	spec["image_volume_mode"] = "ignore"
	targets := map[string]bool{}
	for _, m := range spec["mounts"].([]map[string]any) {
		targets[path.Clean(m["destination"].(string))] = true
	}
	for _, v := range volumes {
		targets[path.Clean(v.Dest)] = true
	}
	for dest := range img.Config.Volumes {
		if !targets[path.Clean(dest)] {
			volumes = append(volumes, podmanVolume{Dest: dest})
		}
	}
	spec["volumes"] = volumes
	return volumes
}
