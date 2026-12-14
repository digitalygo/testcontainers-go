package libpod

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

// Kind identifies a managed native collection.
type Kind string

const (
	Container     Kind = "containers"
	Network       Kind = "networks"
	Volume        Kind = "volumes"
	SessionLabel       = "org.testcontainers.libpod.session"
	ResourceLabel      = "org.testcontainers.libpod.resource"
)

// Resource is a handle issued by the helper. Names alone never authorize removal.
type Resource struct {
	Kind            Kind
	ID, Name        string
	Session, Marker string
}

type command struct {
	Kind    Kind
	Spec    json.RawMessage
	Remove  *Resource
	Abandon bool
}

type reply struct {
	Resource Resource
	Error    string
	Status   int
}

// One helper owns all allocations on a socket. The only writer is a CLOEXEC
// pipe in this process. Losing the helper invalidates the session permanently.
var sessions sync.Map // socket -> *session

type session struct {
	gate           chan struct{}
	writer, reader *os.File
	replies        *json.Decoder
	done           chan struct{}
}

func sessionFor(socket string) *session {
	s, _ := sessions.LoadOrStore(socket, &session{gate: make(chan struct{}, 1), done: make(chan struct{})})
	return s.(*session)
}

// Create submits a native spec, including optional name and labels. The helper
// completes the transaction even if the creating process dies during the POST.
func (c *Client) Create(ctx context.Context, kind Kind, spec map[string]any) (Resource, error) {
	if kind != Container && kind != Network && kind != Volume {
		return Resource{}, errors.New("unknown Libpod resource kind")
	}
	data, err := json.Marshal(spec)
	if err != nil {
		return Resource{}, err
	}
	if len(data) > 8<<20 {
		return Resource{}, errors.New("native create spec exceeds 8 MiB")
	}
	return c.call(ctx, command{Kind: kind, Spec: data})
}

func (c *Client) Remove(ctx context.Context, r Resource) error {
	_, err := c.call(ctx, command{Remove: &r})
	return err
}

func (c *Client) call(ctx context.Context, cmd command) (Resource, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	s := sessionFor(c.Socket)
	select {
	case s.gate <- struct{}{}:
	case <-ctx.Done():
		return Resource{}, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		<-s.gate
		return Resource{}, err
	}
	result := make(chan reply)
	go func() {
		defer func() { <-s.gate }()
		response := s.exchange(c.Socket, cmd)
		select {
		case result <- response:
		case <-ctx.Done():
			// The caller never saw the handle. Roll back before the next transaction.
			if cmd.Remove == nil && response.Error == "" {
				s.exchange(c.Socket, command{Remove: &response.Resource, Abandon: true})
			}
		}
	}()
	select {
	case <-ctx.Done():
		return Resource{}, ctx.Err()
	case response := <-result:
		if response.Status != 0 {
			return Resource{}, &StatusError{response.Status, response.Error}
		}
		if response.Error != "" {
			return Resource{}, errors.New(response.Error)
		}
		return response.Resource, nil
	}
}

func (s *session) exchange(socket string, cmd command) reply {
	if s.writer == nil {
		if cmd.Remove != nil {
			return reply{Error: "no owning Libpod session"}
		}
		if err := s.start(socket); err != nil {
			return reply{Error: fmt.Sprintf("start native cleanup: %v", err)}
		}
	}
	deadline := time.Now().Add(90 * time.Second)
	var response reply
	err := s.writer.SetWriteDeadline(deadline)
	if err == nil {
		err = s.reader.SetReadDeadline(deadline)
	}
	if err == nil {
		err = json.NewEncoder(s.writer).Encode(cmd)
	}
	if err == nil {
		err = s.replies.Decode(&response)
	}
	if err != nil {
		s.close()
		return reply{Error: fmt.Sprintf("lost native cleanup session: %v", err)}
	}
	return response
}

func (s *session) close() { _ = s.writer.Close(); _ = s.reader.Close() }

func token() string { return rand.Text() }
