package libpod

import (
	"context"
	"crypto/rand"
	"encoding/base32"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

const (
	alphabet           = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
	allocationAttempts = 3
)

var crockford = base32.NewEncoding(alphabet)

func allocationName() string {
	var entropy [10]byte
	rand.Read(entropy[:])
	return "tc-" + ulid(time.Now().UnixMilli(), entropy)
}

// Encode the 48-bit timestamp separately: ULIDs pad at the high end, not the low end.
func ulid(ms int64, entropy [10]byte) string {
	var id [26]byte
	ms &= (1 << 48) - 1
	for i := 9; i >= 0; i-- {
		id[i] = alphabet[ms&31]
		ms >>= 5
	}
	crockford.Encode(id[10:], entropy[:])
	return string(id[:])
}

func (o *owner) allocate(ctx context.Context, k Kind, spec map[string]json.RawMessage, labels map[string]string, reserved map[string]bool) (Resource, error) {
	for range allocationAttempts {
		name := allocationName()
		if reserved[name] {
			continue
		}
		r, err := o.submit(ctx, k, name, spec, labels)
		if !errors.Is(err, errExists) {
			return r, err
		}
	}
	return Resource{}, errExists
}

// Podman 5.4.2 reports duplicate networks as 409 but duplicate volumes as
// 500 with ErrVolumeExists as the cause. Neither status alone proves ownership.
func (o *owner) collision(ctx context.Context, e *entry, err error) bool {
	var status *StatusError
	if !errors.As(err, &status) || e.Kind == Container {
		return false
	}
	if status.StatusCode != http.StatusConflict {
		var body struct{ Cause string }
		if e.Kind != Volume || status.StatusCode != http.StatusInternalServerError || json.Unmarshal([]byte(status.Message), &body) != nil || body.Cause != "volume already exists" {
			return false
		}
	}
	var obj inspection
	return o.inspect(ctx, e.Kind, e.Name, &obj) == nil && obj.Name == e.Name && !e.matches(obj.Labels)
}
