package model

import "testing"

// Exhaust all schedules of two one-shot writers (builds or pulls). The tag
// starts absent (0) or external (3). A verified job may start after retagging.
type buildStage uint8

const (
	waiting buildStage = iota
	reserved
	building
	unknown
	verified
	started
	stopped
)

type buildState struct {
	Stage     [2]buildStage
	Tag, Lock int
	Pin       [2]int
	Pull      [2]bool
}

func (s buildState) nextBuild(yield func(buildState)) {
	for i, stage := range s.Stage {
		n, job := s, i+1
		switch stage {
		case waiting:
			n.Stage[i] = stopped // canceled waiter or occupied preflight
			yield(n)
			if s.Lock == 0 && (s.Pull[i] || s.Tag == 0) {
				n.Stage[i], n.Lock = reserved, job
				yield(n)
			}
		case reserved, building, unknown:
			n.Stage[i], n.Lock = stopped, 0 // failure or grace expiry without commit
			yield(n)
			switch stage {
			case reserved:
				n.Stage[i], n.Lock = building, job
			case building:
				n.Stage[i], n.Lock = unknown, job // lost response or cancellation
				yield(n)
				n.Stage[i], n.Lock, n.Tag = stopped, 0, job // inconsistent result: no setup
				yield(n)
				n.Stage[i], n.Pin[i] = verified, job
			case unknown:
				n.Tag = job // late publication before grace expires
			}
			yield(n)
		case verified:
			n.Stage[i] = started
			yield(n)
			n.Stage[i] = stopped // canceled before setup
			yield(n)
		}
	}
}

func TestBuildCoordination(t *testing.T) {
	var queue []buildState
	for _, writers := range [][2]bool{{}, {true, false}, {false, true}, {true, true}} {
		queue = append(queue, buildState{Pull: writers}, buildState{Tag: 3, Pull: writers})
	}
	seen := map[buildState]bool{}
	var transitions, late, starts, terminals, retagged int
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		if seen[s] {
			continue
		}
		seen[s] = true
		before := transitions
		s.nextBuild(func(n buildState) {
			transitions++
			if s.Tag != 0 && s.Tag != n.Tag && (s.Lock == 0 || !s.Pull[s.Lock-1]) {
				t.Fatalf("replacement: %+v -> %+v", s, n)
			}
			for i, stage := range n.Stage {
				if (stage >= reserved && stage <= unknown) != (n.Lock == i+1) {
					t.Fatalf("lost exclusion: %+v", n)
				}
				if s.Stage[i] == unknown && n.Tag == i+1 {
					late++
				}
				if stage == started {
					starts++
					if n.Pin[i] != n.Tag && !s.Pull[i] {
						retagged++
					}
					if n.Pin[i] != i+1 {
						t.Fatalf("wrong image: %+v", n)
					}
				}
			}
			queue = append(queue, n)
		})
		if transitions == before {
			terminals++
			for _, stage := range s.Stage {
				if stage < started || s.Lock != 0 {
					t.Fatalf("stuck: %+v", s)
				}
			}
		}
	}
	if starts == 0 || late == 0 || terminals == 0 || retagged == 0 {
		t.Fatal("vacuous exploration")
	}
	t.Logf("%d states, %d transitions, %d terminals, %d late publications", len(seen), transitions, terminals, late)
}

// A deletes its network, B attaches by name. A lost DELETE holds the
// name until the request settles, just as a lost setup holds it against A.
type networkState struct {
	Phase                    volumePhase
	Shared                   volumeOwner
	Deleting, Canceled, Busy bool
}

func (s networkState) nextNetwork(yield func(networkState)) {
	n := s
	if s.Deleting {
		n.Deleting, n.Shared = false, missing
		yield(n)
		return
	}
	if s.Shared == creatorA {
		switch s.Phase {
		case beforeAcquire, finished:
			n.Deleting = true
			yield(n)
		case attached:
			if !s.Busy {
				n.Busy = true
				yield(n)
			}
		}
	}
	if !s.Canceled && s.Phase != finished {
		n = s
		n.Canceled = true
		yield(n)
	}
	n = s
	switch s.Phase {
	case beforeAcquire:
		n.Phase = finished // missing, canceled or failed acquisition
		yield(n)
		if s.Shared != missing {
			n.Phase = posting
			yield(n)
		}
	case posting:
		n.Phase = uncertain
		yield(n)
		n.Phase = attached
		yield(n)
	case uncertain:
		n.Phase = attached
		yield(n)
		n.Phase = finished
		yield(n)
	case attached:
		n.Phase = finished
		yield(n)
	}
}

func TestNetworkCoordination(t *testing.T) {
	queue := []networkState{{Shared: creatorA}, {Shared: external}, {Shared: missing}}
	seen := map[networkState]bool{}
	var transitions, late, busy, terminals int
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		if seen[s] {
			continue
		}
		seen[s] = true
		before := transitions
		s.nextNetwork(func(n networkState) {
			transitions++
			if s.Shared != creatorA && s.Shared != n.Shared {
				t.Fatalf("foreign mutation: %+v -> %+v", s, n)
			}
			if n.Phase >= posting && n.Phase <= attached && (n.Deleting || n.Shared == missing) {
				t.Fatalf("lost network: %+v", n)
			}
			if s.Phase == uncertain && s.Canceled && n.Phase == attached {
				late++
			}
			if !s.Busy && n.Busy {
				busy++
			}
			queue = append(queue, n)
		})
		if transitions == before {
			terminals++
			if s.Phase != finished || s.Shared == creatorA || s.Deleting {
				t.Fatalf("stuck: %+v", s)
			}
		}
	}
	if late == 0 || busy == 0 || terminals == 0 {
		t.Fatal("vacuous exploration")
	}
	t.Logf("%d states, %d transitions, %d terminals, %d late attachments", len(seen), transitions, terminals, late)
}
