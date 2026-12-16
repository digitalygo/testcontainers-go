package model

import "testing"

// A may remove the shared name before B acquires it, during setup, or
// afterwards. A owns a previously allocated private volume shared by name.
// A missing explicit mount is created for the caller, never enrolled by B.
// B also allocates a private mount.
type volumeOwner uint8

const (
	missing volumeOwner = iota
	creatorA
	callerCreated
	external
)

type volumePhase uint8

const (
	beforeAcquire volumePhase = iota
	preflight
	posting
	uncertain
	attached
	rollback
	finished
)

type volumeState struct {
	Phase                                    volumePhase
	Shared                                   volumeOwner
	Private, Tracked, Canceled, Busy, Failed bool
}

func (s volumeState) nextVolume(yield func(volumeState)) {
	if s.Shared == creatorA {
		n := s
		switch s.Phase {
		case beforeAcquire, rollback, finished:
			n.Shared = missing
			yield(n)
		case attached:
			if !s.Busy {
				n.Busy = true // non-force delete rejected; A keeps its handle
				yield(n)
			}
		}
	}
	if !s.Canceled && s.Phase >= preflight && s.Phase <= attached {
		n := s
		n.Canceled = true
		yield(n)
	}
	n := s
	switch s.Phase {
	case beforeAcquire:
		n.Phase = preflight
		if n.Shared == missing {
			n.Shared = callerCreated
		}
		yield(n)
	case preflight:
		n.Phase = rollback // remaining acquisition failed, no container submitted
		yield(n)
		n.Phase, n.Private, n.Tracked = posting, true, true
		yield(n)
	case posting:
		n.Phase = uncertain
		yield(n)
		n.Phase = attached
		yield(n)
	case uncertain:
		n.Phase = attached // late commit
		yield(n)
		n.Phase, n.Tracked = rollback, false // grace ended, never committed
		yield(n)
	case attached:
		if !s.Failed {
			n.Failed = true
			yield(n)
		}
		n.Phase, n.Tracked = rollback, false
		yield(n)
	case rollback:
		n.Phase, n.Private = finished, false
		yield(n)
	}
}

func TestVolumeModel(t *testing.T) {
	queue := []volumeState{{Shared: creatorA}, {Shared: external}, {Shared: missing}}
	seen := make(map[volumeState]bool)
	var transitions, terminals, retries, late int
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		if seen[s] {
			continue
		}
		seen[s] = true
		before := transitions
		s.nextVolume(func(n volumeState) {
			transitions++
			if s.Shared >= callerCreated && n.Shared != s.Shared || s.Shared == creatorA && n.Shared == callerCreated {
				t.Fatalf("foreign adoption: %+v -> %+v", s, n)
			}
			if n.Phase >= preflight && n.Phase <= attached && n.Shared == missing {
				t.Fatalf("implicit create or in-use removal: %+v -> %+v", s, n)
			}
			if n.Phase >= posting && n.Phase <= attached && (!n.Private || !n.Tracked) {
				t.Fatalf("lost dependency: %+v", n)
			}
			if s.Failed && s.Phase == attached && n.Phase == rollback {
				retries++
			}
			if s.Canceled && s.Phase == uncertain && n.Phase == attached {
				late++
			}
			queue = append(queue, n)
		})
		if transitions == before {
			terminals++
			if s.Phase != finished || s.Private || s.Tracked || s.Shared == creatorA {
				t.Fatalf("orphan: %+v", s)
			}
		}
	}
	if retries == 0 || late == 0 || terminals == 0 {
		t.Fatal("vacuous exploration")
	}
	t.Logf("%d states, %d transitions, %d terminals, %d retries, %d late commits after cancellation", len(seen), transitions, terminals, retries, late)
}
