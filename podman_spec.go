package testcontainers

import (
	"fmt"
	"maps"
	"net"
	"net/netip"
	"path"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
)

// Keep the modifier boundary closed: a nonzero option must have an explicit
// translation, including fields introduced by newer Moby versions.
func podmanFields(config any, supported ...string) error {
	value := reflect.ValueOf(config)
	for i := 0; i < value.NumField(); i++ {
		name := value.Type().Field(i).Name
		if !value.Field(i).IsZero() && !slices.Contains(supported, name) {
			return fmt.Errorf("%s.%s: %w", value.Type(), name, ErrPodmanUnsupported)
		}
	}
	return nil
}

func podmanSpec(req ContainerRequest) (map[string]any, []podmanVolume, error) {
	cfg := container.Config{Image: req.Image, Cmd: req.Cmd, Entrypoint: req.Entrypoint, Labels: maps.Clone(req.Labels)}
	if cfg.Labels == nil {
		cfg.Labels = map[string]string{}
	}
	for k, v := range req.Env {
		if strings.Contains(k, "=") {
			return nil, nil, fmt.Errorf("invalid environment key %q", k)
		}
		cfg.Env = append(cfg.Env, k+"="+v)
	}
	host := container.HostConfig{Tmpfs: req.Tmpfs}
	defaultConfigModifier(req)(&cfg)
	defaultHostConfigModifier(req)(&host)
	var err error
	cfg.ExposedPorts, host.PortBindings, err = podmanPorts(req.ExposedPorts)
	if err != nil {
		return nil, nil, err
	}
	for _, m := range req.Mounts {
		if m.Source == nil {
			return nil, nil, ErrInvalidBindMount
		}
		item := mount.Mount{Type: mountTypeMapping[m.Source.Type()], Source: m.Source.Source(), Target: m.Target.Target(), ReadOnly: m.ReadOnly}
		switch s := m.Source.(type) {
		case VolumeMounter:
			item.VolumeOptions = s.GetVolumeOptions()
		case BindMounter:
			item.BindOptions = s.GetBindOptions()
		case TmpfsMounter:
			item.TmpfsOptions = s.GetTmpfsOptions()
		}
		host.Mounts = append(host.Mounts, item)
	}
	if req.ConfigModifier != nil {
		req.ConfigModifier(&cfg)
	}
	if req.HostConfigModifier != nil {
		req.HostConfigModifier(&host)
	}
	if err = podmanFields(cfg, "Image", "Env", "Entrypoint", "Cmd", "Labels", "User", "Hostname", "WorkingDir", "Tty", "ExposedPorts", "Healthcheck"); err != nil {
		return nil, nil, err
	}
	if err = podmanFields(host, "Binds", "Mounts", "Tmpfs", "PortBindings", "NetworkMode", "CapAdd", "CapDrop", "ExtraHosts", "ShmSize", "ReadonlyRootfs"); err != nil {
		return nil, nil, err
	}
	env := map[string]string{}
	for _, entry := range cfg.Env {
		k, v, ok := strings.Cut(entry, "=")
		if !ok || k == "" {
			return nil, nil, fmt.Errorf("environment without key=value: %w", ErrPodmanUnsupported)
		}
		env[k] = v
	}
	if cfg.Image == "" {
		return nil, nil, fmt.Errorf("empty image: %w", ErrPodmanUnsupported)
	}
	spec := map[string]any{
		"image": cfg.Image, "name": req.Name, "env": env, "labels": cfg.Labels,
		"command": cfg.Cmd, "entrypoint": cfg.Entrypoint, "user": cfg.User,
		"hostname": cfg.Hostname, "work_dir": cfg.WorkingDir, "terminal": cfg.Tty,
		"cap_add": host.CapAdd, "cap_drop": host.CapDrop, "hostadd": host.ExtraHosts,
		"healthconfig": cfg.Healthcheck, "read_only_filesystem": host.ReadonlyRootfs,
	}
	if host.ShmSize != 0 {
		spec["shm_size"] = host.ShmSize
	}
	if err = podmanNetworking(req, cfg, host, spec); err != nil {
		return nil, nil, err
	}
	volumes, err := podmanMounts(host, spec)
	return spec, volumes, err
}

func podmanPorts(ports []string) (network.PortSet, network.PortMap, error) {
	exposed := network.PortSet{}
	bindings := network.PortMap{}
	for _, value := range ports {
		var binding network.PortBinding
		target := value
		if strings.Contains(value, ":") {
			if strings.Count(value, ":") == 1 {
				value = ":" + value
			}
			i := strings.LastIndexByte(value, ':')
			target = value[i+1:]
			addr, port, err := net.SplitHostPort(value[:i])
			if err != nil {
				return nil, nil, err
			}
			if addr != "" {
				binding.HostIP, err = netip.ParseAddr(addr)
				if err != nil {
					return nil, nil, err
				}
			}
			binding.HostPort = port
		}
		parsed, err := parseExposedPorts([]string{target})
		if err != nil {
			return nil, nil, err
		}
		for port := range parsed {
			exposed[port] = struct{}{}
			bindings[port] = append(bindings[port], binding)
		}
	}
	return exposed, bindings, nil
}

func podmanNetworking(req ContainerRequest, cfg container.Config, host container.HostConfig, spec map[string]any) error {
	endpoints := map[string]*network.EndpointSettings{}
	for _, name := range req.Networks {
		endpoints[name] = &network.EndpointSettings{Aliases: req.NetworkAliases[name]}
	}
	if req.EndpointSettingsModifier != nil {
		req.EndpointSettingsModifier(endpoints)
	}
	networks := map[string]any{}
	for name, ep := range endpoints {
		if ep == nil || name == "" {
			return fmt.Errorf("empty network endpoint: %w", ErrPodmanUnsupported)
		}
		if err := podmanFields(*ep, "Aliases"); err != nil {
			return err
		}
		networks[name] = map[string]any{"aliases": ep.Aliases}
	}
	mode := string(host.NetworkMode)
	if len(networks) > 0 {
		if mode != "" && mode != "bridge" {
			return fmt.Errorf("network mode with networks: %w", ErrPodmanUnsupported)
		}
		mode = "bridge"
		spec["networks"] = networks
	}
	switch mode {
	case "":
	case "bridge", "host", "none":
		spec["netns"] = map[string]string{"nsmode": mode}
	default:
		return fmt.Errorf("network mode %q: %w", mode, ErrPodmanUnsupported)
	}
	exposed := network.PortSet{}
	maps.Copy(exposed, cfg.ExposedPorts)
	for port := range host.PortBindings {
		exposed[port] = struct{}{}
	}
	var mappings []map[string]any
	for port, bindings := range mergePortBindings(host.PortBindings, exposed) {
		for _, b := range bindings {
			num, err := strconv.ParseUint(b.HostPort, 10, 16)
			if err != nil {
				return fmt.Errorf("host port: %w", err)
			}
			ip := ""
			if b.HostIP.IsValid() {
				ip = b.HostIP.String()
			}
			mappings = append(mappings, map[string]any{"host_ip": ip, "host_port": num, "container_port": port.Num(), "protocol": port.Proto(), "range": 1})
		}
	}
	if len(mappings) > 0 {
		spec["portmappings"] = mappings
	} else if mode != "host" && mode != "none" {
		spec["publish_image_ports"] = true
	}
	return nil
}

type podmanVolume struct {
	Name, Dest string
	Options    []string
	Labels     map[string]string `json:"-"`
}

func podmanMounts(host container.HostConfig, spec map[string]any) ([]podmanVolume, error) {
	for _, bind := range host.Binds {
		fields := strings.Split(bind, ":")
		if len(fields) < 2 || len(fields) > 3 || fields[0] == "" {
			return nil, ErrInvalidBindMount
		}
		m := mount.Mount{Type: mount.TypeVolume, Source: fields[0], Target: fields[1]}
		if path.IsAbs(m.Source) {
			m.Type = mount.TypeBind
		}
		if len(fields) == 3 {
			switch fields[2] {
			case "ro":
				m.ReadOnly = true
			case "rw":
			default:
				return nil, fmt.Errorf("bind options: %w", ErrPodmanUnsupported)
			}
		}
		host.Mounts = append(host.Mounts, m)
	}
	for dest := range host.Tmpfs {
		host.Mounts = append(host.Mounts, mount.Mount{Type: mount.TypeTmpfs, Target: dest})
	}
	var mounts []map[string]any
	var volumes []podmanVolume
	seen := map[string]bool{}
	for _, m := range host.Mounts {
		if !path.IsAbs(m.Target) {
			return nil, ErrInvalidBindMount
		}
		if seen[path.Clean(m.Target)] {
			return nil, ErrDuplicateMountTarget
		}
		seen[path.Clean(m.Target)] = true
		if err := podmanFields(m, "Type", "Source", "Target", "ReadOnly", "VolumeOptions"); err != nil {
			return nil, err
		}
		options := []string{}
		if m.ReadOnly {
			options = append(options, "ro")
		}
		if m.VolumeOptions != nil && m.Type != mount.TypeVolume {
			return nil, ErrInvalidBindMount
		}
		switch m.Type {
		case mount.TypeVolume:
			v := podmanVolume{Name: m.Source, Dest: m.Target, Options: options}
			if m.VolumeOptions != nil {
				if err := podmanFields(*m.VolumeOptions, "Labels", "NoCopy"); err != nil {
					return nil, err
				}
				v.Labels = m.VolumeOptions.Labels
				if m.VolumeOptions.NoCopy {
					v.Options = append(v.Options, "nocopy")
				}
			}
			volumes = append(volumes, v)
		case mount.TypeBind, mount.TypeTmpfs:
			if m.Type == mount.TypeBind {
				if !path.IsAbs(m.Source) {
					return nil, ErrInvalidBindMount
				}
				options = append(options, "rbind")
			} else if opts := host.Tmpfs[m.Target]; opts != "" {
				options = append(options, strings.Split(opts, ",")...)
			}
			mounts = append(mounts, map[string]any{"type": m.Type, "source": m.Source, "destination": m.Target, "options": options})
		default:
			return nil, fmt.Errorf("mount %q: %w", m.Type, ErrPodmanUnsupported)
		}
	}
	spec["mounts"] = mounts
	spec["volumes"] = volumes
	return volumes, nil
}
