package compose

import "testing"

// One owned bridge, two services, a borrowed bridge and an unrelated sibling.
// A create can return a handle plus an error, or lose its receipt entirely.
// The latter belongs to the helper, never to the stack's explicit undo list.
func TestNativeComposeModel(t *testing.T) {
	const (
		idle = iota
		bridge
		first
		second
		waiting
		running
		cleanup
		retry
		drained
		readmitting
		restarted
		done
	)
	const (
		network    = 1
		containers = 6
		foreign    = 24
		lostApp    = 32 // borrowed bridge, no returned handle
		freshApp   = 64 // next Up on the same stack
	)
	type state struct {
		phase, live, handles, pending, todo, failed, removed int
		duplicate, canceled                                  bool
	}
	initial := state{phase: idle, live: foreign}
	queue := []state{initial}
	seen := map[state]bool{initial: true}
	terminals, detachedAdmissions := 0, 0
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		if s.live != foreign|s.handles|s.pending || s.handles&s.pending != 0 || s.live&s.removed != 0 || s.removed&foreign != 0 || s.todo&^s.handles != 0 {
			t.Fatalf("lost ownership, adoption or repeated removal: %+v", s)
		}
		if s.live&containers != 0 && s.live&network == 0 {
			t.Fatalf("lost dependency: %+v", s)
		}
		if (s.phase == drained || s.phase == readmitting) && s.handles != 0 || s.handles&lostApp != 0 || s.phase == restarted && s.handles != freshApp {
			t.Fatalf("premature admission or adoption: %+v", s)
		}
		if s.phase == running && (s.handles != 7 || s.canceled) {
			t.Fatalf("partial admission: %+v", s)
		}
		edges := 0
		push := func(n state) {
			edges++
			if n.live&foreign != foreign || n.removed&s.removed != s.removed {
				t.Fatalf("foreign deletion or resurrection: %+v -> %+v", s, n)
			}
			if !seen[n] {
				seen[n] = true
				queue = append(queue, n)
			}
		}
		down := func(n state) { n.phase, n.todo = cleanup, n.handles; push(n) }
		if s.pending != 0 {
			n := s
			n.live &^= n.pending
			n.removed |= n.pending
			n.pending = 0
			push(n)
		}
		if s.phase >= bridge && s.phase <= waiting {
			n := s
			n.canceled = true
			down(n)
		}
		if (s.phase == running || s.phase == restarted || s.phase == retry) && !s.duplicate {
			n := s
			n.duplicate = true
			push(n) // refused duplicate Up
		}
		switch s.phase {
		case idle:
			n := s
			n.phase = bridge
			push(n)
			down(s)
			// Alternative fixture: the only service uses a borrowed bridge.
			n = s
			n.live |= lostApp
			n.pending = lostApp
			down(n)
		case bridge, first, second:
			bit := 1 << (s.phase - bridge)
			down(s) // failure without a handle
			n := s
			n.live |= bit
			n.pending = bit
			down(n)
			n.pending = 0
			n.handles |= bit
			down(n) // failed start with handle
			n.phase++
			push(n)
		case waiting:
			down(s)
			n := s
			n.phase = running
			push(n)
		case running, restarted, retry:
			down(s)
		case cleanup:
			n := s
			switch {
			case s.handles == 0:
				n.phase = drained
				push(n)
			case s.todo == 0 || s.todo == network && (s.handles&containers != 0 || s.pending != 0):
				// A pending service can prevent bridge removal, leaving a handle.
				n.phase = retry
				push(n)
			default:
				for _, bit := range []int{freshApp, 4, 2, network} {
					if s.todo&bit == 0 {
						continue
					}
					n.todo &^= bit
					if s.failed&bit == 0 {
						f := n
						f.failed |= bit
						push(f)
					}
					n.handles &^= bit
					n.live &^= bit
					n.removed |= bit
					push(n)
					break
				}
			}
		case drained:
			down(s) // successful even while the helper still owns a receipt
			n := s
			if s.pending == 0 {
				n.phase = done
			} else {
				n.phase = readmitting
			}
			push(n)
		case readmitting:
			// Admission precedes reconciliation. The controlled peer lets the
			// helper finish before the new allocation needs a network bind.
			if s.pending == lostApp {
				detachedAdmissions++
			}
			if s.pending == 0 {
				n := s
				n.phase = restarted
				n.live |= freshApp
				n.handles = freshApp
				push(n)
			}
		case done:
			terminals++
			if s.live != foreign || s.handles|s.pending != 0 {
				t.Fatalf("nonempty terminal: %+v", s)
			}
			down(s) // idempotent Down
		}
		if edges == 0 {
			t.Fatalf("stuck: %+v", s)
		}
	}
	if detachedAdmissions == 0 {
		t.Fatal("no admission with a detached service receipt")
	}
	t.Logf("exhausted %d states, %d settled terminals, %d detached service admissions", len(seen), terminals, detachedAdmissions)
}
