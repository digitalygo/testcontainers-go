package libpod

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"syscall"
	"time"
)

// VolumeMount carries creation labels to the helper, not to container setup.
type VolumeMount struct {
	Name, Dest string
	Options    []string
	Labels     map[string]string `json:",omitempty"`
}

// Bind an abstract Linux Unix address per kind and name, not per socket:
// two paths (including recording proxies) can reach the same service. No files,
// daemon configuration or lock service. Closing the descriptor drops the bind.
func lockNames(ctx context.Context, kind Kind, names []string) (func(), error) {
	slices.Sort(names)
	var held []net.PacketConn
	release := func() {
		for _, c := range held {
			_ = c.Close()
		}
	}
	for _, name := range slices.Compact(names) {
		address := fmt.Sprintf("@tc-libpod-%s-%x", strings.TrimSuffix(string(kind), "s"), sha256.Sum256([]byte(name)))
		for {
			if err := ctx.Err(); err != nil {
				release()
				return nil, err
			}
			var lc net.ListenConfig
			c, err := lc.ListenPacket(ctx, "unixgram", address)
			if err == nil {
				held = append(held, c)
				break
			}
			if !errors.Is(err, syscall.EADDRINUSE) {
				release()
				return nil, err
			}
			select {
			case <-ctx.Done():
				release()
				return nil, ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	return release, nil
}

// LockImageWriter serializes participating builds and pulls. Only the daemon
// knows its short-name aliases, registry search order and build dependencies.
// Do not rewrite references or guess which spellings might share a tag.
func LockImageWriter(ctx context.Context) (func(uncertain bool), error) {
	release, err := lockNames(ctx, "image", []string{"writers"})
	if err != nil {
		return nil, err
	}
	return func(uncertain bool) {
		if uncertain {
			time.AfterFunc(commitGrace, release)
		} else {
			release()
		}
	}, nil
}

func (e *entry) lock(ctx context.Context, kind Kind, names []string) error {
	if len(names) == 0 {
		return nil
	}
	release, err := lockNames(ctx, kind, names)
	if err != nil {
		return err
	}
	previous := e.release
	e.release = func() {
		release()
		if previous != nil {
			previous()
		}
	}
	return nil
}

func (o *owner) acquire(ctx context.Context, e *entry, spec map[string]json.RawMessage) error {
	// Always acquire sorted networks before any volume. Attachment borrows
	// names only: never enroll a network from a container specification.
	if err := o.acquireNetworks(ctx, e, spec); err != nil {
		return err
	}
	var mounts []VolumeMount
	for key, raw := range spec {
		if strings.EqualFold(key, "volumes") {
			if key != "volumes" {
				return errors.New("expected lowercase volumes key")
			}
			if err := json.Unmarshal(raw, &mounts); err != nil {
				return err
			}
		}
	}
	if len(mounts) == 0 {
		return nil
	}
	var names []string
	reserved := make(map[string]bool)
	for _, m := range mounts {
		if m.Name != "" {
			names = append(names, m.Name)
			reserved[m.Name] = true
		}
	}
	if err := e.lock(ctx, Volume, names); err != nil {
		return err
	}
	var generated []string
	for i, m := range mounts {
		mounts[i].Labels = nil
		if m.Name != "" {
			if err := o.namedVolume(ctx, m); err != nil {
				return err
			}
			continue
		}
		v, err := o.allocate(ctx, Volume, make(map[string]json.RawMessage), m.Labels, reserved)
		if err != nil {
			return err
		}
		e.volumes = append(e.volumes, o.entries[v.Marker])
		mounts[i].Name = v.Name
		reserved[v.Name] = true
		generated = append(generated, v.Name)
	}
	if len(generated) > 0 {
		// Only this helper owns these fresh volumes. Keep their binds through setup too.
		if err := e.lock(ctx, Volume, generated); err != nil {
			return err
		}
	}
	spec["volumes"], _ = json.Marshal(mounts)
	return nil
}

// An explicit mount is caller-owned even if this request creates it. Never
// put its name in the ledger or forward the helper's reserved labels.
func (o *owner) namedVolume(ctx context.Context, m VolumeMount) error {
	if !validName.MatchString(m.Name) {
		return errors.New("invalid Libpod volume name")
	}
	var obj inspection
	err := o.inspect(ctx, Volume, m.Name, &obj)
	if IsStatus(err, 404) {
		delete(m.Labels, SessionLabel)
		delete(m.Labels, ResourceLabel)
		spec := map[string]any{"name": m.Name, "labels": m.Labels}
		if err = o.client.JSON(ctx, http.MethodPost, "/volumes/create", nil, spec, &obj); err != nil {
			return err
		}
		if obj.Name != m.Name {
			return errForeign
		}
		obj = inspection{}
		err = o.inspect(ctx, Volume, m.Name, &obj)
	}
	if err != nil {
		return err
	}
	if obj.Name != m.Name {
		return errForeign
	}
	return nil
}

func (e *entry) unlock() {
	if e.release != nil {
		e.release()
		e.release = nil
	}
}

func (o *owner) retire(e *entry) {
	e.unlock()
	delete(o.entries, e.Marker)
	for _, v := range e.volumes {
		v.pendingUntil = time.Now()
	}
}

// An explicit retry can still use the container handle after a busy volume.
// Reconciliation also retries those volumes if the caller never comes back.
func (o *owner) removeOwned(ctx context.Context, e *entry) error {
	if !e.removed {
		if err := o.remove(ctx, e); err != nil {
			return err
		}
		e.removed = true
	}
	var errs []error
	for _, v := range e.volumes {
		if o.entries[v.Marker] == v {
			if err := o.remove(ctx, v); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if len(errs) > 0 {
		o.entries[e.Marker] = e
	} else {
		delete(o.entries, e.Marker)
	}
	return errors.Join(errs...)
}
