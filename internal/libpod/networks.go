package libpod

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// Podman 5.4.2 substitutes the configured bridge name for "default" and
// implicit bridge endpoints. /info does not expose that name. Every network
// removal therefore also takes this key, which cannot be a network name.
const defaultNetworkLock = "~default"

// A new network ID can make a unique prefix ambiguous. Take this bind
// before canonical names so a pending creator can reconcile by name without
// waiting for a borrower that is itself waiting for the creator.
const networkCreateLock = "!create"

type networkIdentity struct{ name, id string }

func (o *owner) resolveNetwork(ctx context.Context, key string) (networkIdentity, error) {
	if !validName.MatchString(key) {
		return networkIdentity{}, fmt.Errorf("invalid Libpod network key %q", key)
	}
	var obj inspection
	if err := o.inspect(ctx, Network, key, &obj); err != nil {
		return networkIdentity{}, err
	}
	if !validName.MatchString(obj.Name) || !fullID.MatchString(obj.ID) || key != obj.Name && !strings.HasPrefix(obj.ID, key) {
		return networkIdentity{}, fmt.Errorf("invalid Libpod network identity for %q", key)
	}
	return networkIdentity{obj.Name, obj.ID}, nil
}

func (o *owner) acquireNetworks(ctx context.Context, e *entry, spec map[string]json.RawMessage) error {
	var endpoints map[string]json.RawMessage
	if raw, ok := spec["networks"]; ok {
		if err := json.Unmarshal(raw, &endpoints); err != nil {
			return err
		}
	}
	if len(endpoints) == 0 {
		var ns struct{ NSMode string }
		if raw, ok := spec["netns"]; ok {
			if err := json.Unmarshal(raw, &ns); err != nil {
				return err
			}
		}
		if ns.NSMode == "host" || ns.NSMode == "none" {
			return nil
		}
		return e.lock(ctx, Network, []string{defaultNetworkLock})
	}
	// Use Podman's own lookup for names, full IDs and unique ID prefixes.
	// Keep the original keys and endpoint options intact in the POST.
	resolved := make(map[string]networkIdentity, len(endpoints))
	var names []string
	for key := range endpoints {
		if key == "default" {
			names = append(names, defaultNetworkLock)
			continue
		}
		identity, err := o.resolveNetwork(ctx, key)
		if err != nil {
			return err
		}
		if key != identity.name {
			// Keep ID lookups stable through Podman's own normalization. It
			// validates interface names before merging duplicate endpoints.
			names = append(names, networkCreateLock)
		}
		resolved[key] = identity
		names = append(names, identity.name)
	}
	if err := e.lock(ctx, Network, names); err != nil {
		return err
	}
	for key, before := range resolved {
		after, err := o.resolveNetwork(ctx, key)
		if err != nil {
			return err
		}
		if before != after {
			return fmt.Errorf("native network identity changed for %q", key)
		}
	}
	return nil
}
