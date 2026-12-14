package model

import "testing"

// One owner may remove A, then B can take its name. One borrower looks up
// A by name, ID, prefix, or uses the daemon-default gate. IDs are immutable.
// A lost receipt can precede one unrelated name observation, a late owned
// result, or grace expiry. No permanent failures or changes after grace.
type aliasPhase uint8

const (
	lookup aliasPhase = iota
	resolved
	locked
	submittedAlias
	lost
	otherObserved
	aliasConfirmed
	drained
)

// An independent creator can add C with an ID sharing A's prefix. Even
// after a lost response it can commit until grace expires. C is not B:
// A can stay present while its prefix ceases to be unique.
type createPhase uint8

const (
	idle createPhase = iota
	creating
	createUncertain
	committed
	createExpired
)

type aliasState struct {
	writer                                           createPhase
	phase                                            aliasPhase
	key, current, expected, attached                 string
	deleting, held, ledger, dependency, removedOwned bool
}

func (s aliasState) nextAlias(yield func(aliasState)) {
	n := s
	if s.key == "prefix" {
		switch s.writer {
		case idle:
			if !s.held {
				n.writer = creating
				yield(n)
			}
		case creating:
			n.writer = createUncertain
			yield(n)
			n.writer = committed
			yield(n)
		case createUncertain:
			n.writer = committed
			yield(n)
			n.writer = createExpired
			yield(n)
		}
	}
	n = s
	switch {
	case s.deleting:
		n.deleting, n.current = false, ""
		yield(n)
	case s.current == "A" && !s.held && s.attached == "":
		n.deleting = true
		yield(n)
	case s.current == "":
		n.current = "B"
		yield(n)
	}
	n = s
	if s.phase <= locked {
		n.phase, n.held = drained, false // cancellation or failed validation
		yield(n)
	}
	n = s
	switch s.phase {
	case lookup:
		if s.writer == committed {
			break // ambiguous prefix
		}
		if s.key == "default" || s.current == "A" || s.current == "B" && s.key == "name" {
			n.phase, n.expected = resolved, s.current
			yield(n)
		}
	case resolved:
		if !s.deleting && s.writer != creating && s.writer != createUncertain {
			n.phase, n.held = locked, true
			yield(n)
		}
	case locked:
		if s.writer != committed && s.current != "" && (s.current == s.expected || s.key == "default") {
			n.phase, n.ledger, n.dependency = submittedAlias, true, true
			yield(n)
		}
	case submittedAlias, lost, otherObserved:
		n.phase, n.held, n.attached = aliasConfirmed, false, s.current
		yield(n)
		n = s
		if s.phase == submittedAlias {
			n.phase = lost
			yield(n)
		} else {
			if s.phase == lost {
				n.phase = otherObserved
				yield(n)
			}
			n.phase, n.held, n.ledger, n.dependency = drained, false, false, false // expired
			yield(n)
		}
	case aliasConfirmed:
		n.phase, n.attached, n.ledger, n.dependency, n.removedOwned = drained, "", false, false, true
		yield(n)
	}
}

func TestAliasLifecycle(t *testing.T) {
	var queue []aliasState
	for _, key := range []string{"name", "id", "prefix", "default"} {
		queue = append(queue, aliasState{key: key, current: "A"})
	}
	seen := map[aliasState]bool{}
	var transitions, changed, late, expired, terminals int
	var ambiguous, afterSetup, afterExpiry int
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		if seen[s] {
			continue
		}
		seen[s] = true
		before := transitions
		s.nextAlias(func(n aliasState) {
			transitions++
			pending := n.phase >= submittedAlias && n.phase <= otherObserved
			if n.held && (n.writer == creating || n.writer == createUncertain) || pending && n.writer == committed {
				t.Fatalf("unstable prefix: %+v -> %+v", s, n)
			}
			if s.phase == locked && s.current == "A" && s.writer == committed && n.phase == drained {
				ambiguous++
			}
			if s.attached == "A" && s.writer == createUncertain && n.writer == committed {
				afterSetup++
			}
			if s.writer == createExpired && s.phase == locked && n.phase == submittedAlias {
				afterExpiry++
			}
			if n.held != (pending || n.phase == locked) || n.ledger != (pending || n.phase == aliasConfirmed) || n.ledger != n.dependency {
				t.Fatalf("lost transaction: %+v -> %+v", s, n)
			}
			if (n.held || n.attached != "") && n.deleting || n.attached != "" && n.attached != n.current || pending && (n.current == "" || n.key != "default" && n.expected != n.current) {
				t.Fatalf("identity/exclusion: %+v -> %+v", s, n)
			}
			if !s.removedOwned && n.removedOwned && s.phase != aliasConfirmed || s.current == "B" && n.current != "B" {
				t.Fatalf("foreign teardown: %+v -> %+v", s, n)
			}
			if s.phase == locked && s.key != "default" && s.expected != s.current && n.phase == drained {
				changed++
			}
			if s.phase == otherObserved && n.phase == aliasConfirmed {
				late++
			}
			if s.phase == otherObserved && n.phase == drained {
				expired++
			}
			queue = append(queue, n)
		})
		if before == transitions {
			terminals++
			if s.phase != drained || s.deleting || s.ledger || s.held {
				t.Fatalf("stuck: %+v", s)
			}
		}
	}
	if ambiguous == 0 || afterSetup == 0 || afterExpiry == 0 {
		t.Fatal("missing prefix interleavings")
	}
	t.Logf("%d ambiguous rejections, %d late creates after setup, %d submissions after writer expiry", ambiguous, afterSetup, afterExpiry)
	if changed == 0 || late == 0 || expired == 0 || terminals == 0 {
		t.Fatal("vacuous exploration")
	}
	t.Logf("%d states, %d transitions, %d terminals, %d stale lookups, %d late results, %d expiries", len(seen), transitions, terminals, changed, late, expired)
}
