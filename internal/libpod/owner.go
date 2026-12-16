package libpod

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const commitGrace = 30 * time.Second

var (
	validName  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)
	fullID     = regexp.MustCompile(`^[0-9a-f]{64}$`)
	errExists  = &StatusError{409, "Libpod resource already exists"}
	errForeign = errors.New("refusing to remove a resource with a different Libpod identity")
)

// Only the helper's event loop touches this ledger. An entry precedes each
// POST and survives cancellation, lost replies and client process termination.
type owner struct {
	id      string
	client  *Client
	entries map[string]*entry
}
type entry struct {
	Resource
	created         string
	pendingUntil    time.Time
	volumes         []*entry
	removed         bool
	networkConflict bool
	release         func()
}

func newOwner(c *Client) *owner { return &owner{token(), c, make(map[string]*entry)} }

func (o *owner) execute(cmd command) reply {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	var r Resource
	var err error
	if cmd.Remove != nil {
		e, ok := o.entries[cmd.Remove.Marker]
		if !ok || e.Resource != *cmd.Remove || !e.pendingUntil.IsZero() {
			return reply{Error: "not an owned Libpod handle"}
		}
		err = o.removeOwned(ctx, e)
		if err != nil && cmd.Abandon {
			// The canceled caller has no handle with which to retry rollback.
			e.pendingUntil = time.Now()
		}
	} else {
		r, err = o.create(ctx, cmd.Kind, cmd.Spec)
	}
	if err == nil {
		return reply{Resource: r}
	}
	var status *StatusError
	if errors.As(err, &status) {
		return reply{Status: status.StatusCode, Error: status.Message}
	}
	return reply{Error: err.Error()}
}

type inspection struct {
	ID, Name, CreatedAt string
	Labels              map[string]string
	Config              struct{ Labels map[string]string }
}

func (o *owner) create(ctx context.Context, k Kind, data []byte) (Resource, error) {
	if k != Container && k != Network && k != Volume {
		return Resource{}, errors.New("invalid collection")
	}
	var spec map[string]json.RawMessage
	if err := json.Unmarshal(data, &spec); err != nil || spec == nil {
		return Resource{}, errors.New("expected an object for Libpod creation")
	}
	var name string
	var labels map[string]string
	for key, value := range spec {
		switch strings.ToLower(key) {
		case "name":
			if err := json.Unmarshal(value, &name); err != nil {
				return Resource{}, err
			}
		case "labels":
			if err := json.Unmarshal(value, &labels); err != nil {
				return Resource{}, err
			}
		case "ignoreifexists", "label":
			if k != Volume {
				continue
			}
		default:
			continue
		}
		delete(spec, key)
	}
	if name == "" {
		if k != Container {
			return o.allocate(ctx, k, spec, labels, nil)
		}
		name = "tc-" + strings.ToLower(token())
	}
	return o.submit(ctx, k, name, spec, labels)
}

func (o *owner) submit(ctx context.Context, k Kind, name string, spec map[string]json.RawMessage, labels map[string]string) (Resource, error) {
	if !validName.MatchString(name) {
		return Resource{}, errors.New("invalid managed Libpod name")
	}
	if labels == nil {
		labels = make(map[string]string)
	}
	e := &entry{Resource: Resource{Kind: k, Name: name, Session: o.id, Marker: token()}}
	if k != Container {
		// Never request ignore-if-exists. A competing creator between this check
		// and the POST must get a distinct marker, not become ours by name.
		var existing inspection
		err := o.inspect(ctx, k, name, &existing)
		if err == nil {
			if existing.Name != name {
				return Resource{}, errForeign
			}
			return Resource{}, errExists
		}
		if !IsStatus(err, 404) {
			return Resource{}, err
		}
	}
	labels[SessionLabel], labels[ResourceLabel] = o.id, e.Marker
	spec["labels"], _ = json.Marshal(labels)
	spec["name"], _ = json.Marshal(name)
	if k == Network {
		if err := e.lock(ctx, Network, []string{networkCreateLock}); err != nil {
			return Resource{}, err
		}
	}
	if k == Container {
		if err := o.acquire(ctx, e, spec); err != nil {
			o.retire(e)
			return Resource{}, err
		}
	}
	o.entries[e.Marker] = e
	var created inspection
	err := o.client.JSON(ctx, http.MethodPost, "/"+string(k)+"/create", nil, spec, &created)
	e.networkConflict = k == Network && IsStatus(err, http.StatusConflict)
	if err != nil && o.collision(ctx, e, err) {
		o.retire(e)
		return Resource{}, errExists
	}
	if err == nil {
		switch {
		case k == Volume:
			if created.Name != name || created.CreatedAt == "" || !e.matches(created.Labels) {
				err = errForeign
			} else {
				e.ID = name
				e.created = created.CreatedAt
			}
		case fullID.MatchString(created.ID):
			e.ID = created.ID
		default:
			err = errors.New("missing full ID in native create response")
		}
	}
	if err == nil {
		err = o.verify(ctx, e)
	}
	if err != nil {
		// Even an HTTP error can precede a late daemon-side commit. Do not
		// repeat a POST or infer ownership from an already existing name.
		e.pendingUntil = time.Now().Add(commitGrace)
		if release := e.release; release != nil {
			// A new command may itself be waiting for this name while the
			// event loop cannot reconcile. Never wait past the grace period.
			timer := time.AfterFunc(commitGrace, release)
			e.release = func() {
				if timer.Stop() {
					release()
				}
			}
		}
		return Resource{}, fmt.Errorf("create %s %s: %w", k, name, err)
	}
	e.unlock()
	return e.Resource, nil
}

func (e *entry) matches(labels map[string]string) bool {
	return labels[SessionLabel] == e.Session && labels[ResourceLabel] == e.Marker
}

func (o *owner) inspect(ctx context.Context, k Kind, id string, v *inspection) error {
	return o.client.JSON(ctx, http.MethodGet, "/"+string(k)+"/"+id+"/json", nil, nil, v)
}

func (o *owner) verify(ctx context.Context, e *entry) error {
	key := e.Name
	if e.Kind == Container && e.ID != "" {
		key = e.ID
	}
	var obj inspection
	if err := o.inspect(ctx, e.Kind, key, &obj); err != nil {
		return err
	}
	labels := obj.Labels
	if e.Kind == Container {
		labels = obj.Config.Labels
	}
	if !e.matches(labels) || obj.Name != e.Name {
		return errForeign
	}
	if e.Kind == Volume {
		if obj.CreatedAt == "" || e.created != "" && obj.CreatedAt != e.created {
			return errForeign
		}
		e.created = obj.CreatedAt
		e.ID = e.Name
	} else {
		if !fullID.MatchString(obj.ID) || e.ID != "" && e.ID != obj.ID {
			return errForeign
		}
		e.ID = obj.ID
	}
	return nil
}

func (o *owner) remove(ctx context.Context, e *entry) error {
	if e.removed {
		delete(o.entries, e.Marker)
		return nil
	}
	var release func()
	if e.Kind == Volume || e.Kind == Network {
		var err error
		names := []string{e.Name}
		if e.Kind == Network {
			names = append(names, defaultNetworkLock)
		}
		release, err = lockNames(ctx, e.Kind, names)
		if err != nil {
			return err
		}
		defer func() {
			if release != nil {
				release()
			}
		}()
	}
	// An observation begun before grace expired cannot rule out a late
	// commit. In particular, another container may still occupy the name.
	expired := !time.Now().Before(e.pendingUntil)
	if err := o.verify(ctx, e); err != nil {
		// A foreign observation alone cannot settle a lost network POST.
		// A duplicate response followed by foreign identity can.
		if errors.Is(err, errForeign) && (e.Kind == Volume || e.networkConflict || e.ID != "" || expired) {
			o.retire(e)
		}
		if IsStatus(err, 404) && expired {
			o.retire(e)
			return nil
		}
		return err
	}
	// Setup or creation has settled. Network removal still holds its own
	// canonical name and default binds, not the creation bind.
	e.unlock()
	// NetworkRm in Podman 5.4.2 checks attached containers by network NAME.
	// Supplying the ID instead can bypass that check. Volumes have no UUID.
	key := e.Name
	var query url.Values
	if e.Kind == Container {
		key = e.ID
		query = url.Values{"force": {"true"}, "timeout": {"2"}}
	}
	path := "/" + string(e.Kind) + "/" + key
	var err error
	if e.Kind == Network {
		// NetworkRm may return HTTP 200 and encode an error in its report.
		var reports []struct{ Err any }
		err = o.client.JSON(ctx, http.MethodDelete, path, query, nil, &reports)
		if err == nil && (len(reports) != 1 || reports[0].Err != nil) {
			return fmt.Errorf("failed to remove Libpod network %s", key)
		}
	} else {
		err = o.client.JSON(ctx, http.MethodDelete, path, query, nil, nil)
	}
	if err == nil || IsStatus(err, 404) {
		o.retire(e)
		return nil
	}
	var status *StatusError
	if release != nil && !errors.As(err, &status) {
		// A dropped connection does not prove the daemon stopped deleting.
		time.AfterFunc(commitGrace, release)
		release = nil
	}
	return err
}

// Reconcile only abandoned transactions while the consumer is still alive.
func (o *owner) reconcile() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, e := range o.entries {
		if !e.pendingUntil.IsZero() {
			_ = o.remove(ctx, e)
		}
	}
}

func (o *owner) cleanup() error {
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	failures := make(map[Kind]int)
	for len(o.entries) > 0 {
		for _, k := range []Kind{Container, Network, Volume} {
			unresolved := false
			for _, e := range o.entries {
				if e.Kind != k {
					continue
				}
				pending := time.Now().Before(e.pendingUntil)
				attempt, stop := context.WithTimeout(ctx, 8*time.Second)
				err := o.remove(attempt, e)
				stop()
				if err != nil && pending && o.entries[e.Marker] == e {
					unresolved = true
				}
			}
			// Give a transient conflict two ordered retries before continuing
			// to unrelated resources. Every sweep still visits dependencies
			// first, and Podman rejects in-use networks and volumes.
			if unresolved {
				break
			}
			if o.has(k) {
				failures[k]++
				if failures[k] <= 2 {
					break
				}
			}
		}
		if len(o.entries) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	return nil
}

func (o *owner) has(k Kind) bool {
	for _, e := range o.entries {
		if e.Kind == k {
			return true
		}
	}
	return false
}
