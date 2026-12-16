// Package model exhaustively checks a finite abstraction of helper transactions.
// It deliberately shares no transition code with the implementation.
package model

import "testing"

type phase uint8

const (
	unused phase = iota
	submitted
	ambiguous
	confirmed
	retry
	retired
)

type identity uint8

const (
	absent identity = iota
	owned
	otherSession
	staleIdentity
)

type slot struct {
	Ledger  phase
	Actual  identity
	Deleted bool
}

type state struct {
	Ready, EOF bool
	Resources  [3]slot // container, network, volume
}

func (s state) active() int {
	for i, r := range s.Resources {
		if r.Ledger == submitted {
			return i
		}
	}
	return -1
}

func (s state) first() int {
	for i, r := range s.Resources {
		if r.Ledger != unused && r.Ledger != retired {
			return i
		}
	}
	return -1
}

// Each transition consumes a finite event: readiness, allocation, daemon
// outcome, cancellation, replacement, one conflict, EOF or retirement.
func (s state) next(yield func(state)) {
	if !s.EOF {
		n := s
		n.EOF = true
		yield(n)
	}
	if !s.Ready {
		if !s.EOF {
			n := s
			n.Ready = true
			yield(n)
		}
		return
	}
	active := s.active()
	for i, r := range s.Resources {
		change := func(p phase, a identity, deleted bool) { n := s; n.Resources[i] = slot{p, a, deleted}; yield(n) }
		switch r.Ledger {
		case unused:
			if !s.EOF && active < 0 {
				change(submitted, absent, false)
				change(retired, otherSession, false) // external, reused or failed preflight
			}
		case submitted:
			change(confirmed, owned, false)
			change(ambiguous, absent, false)       // delayed commit or definitive failure
			change(ambiguous, owned, false)        // response lost or caller cancellation
			change(ambiguous, otherSession, false) // competing creator won
		case ambiguous, confirmed, retry:
			if r.Actual == owned {
				change(r.Ledger, staleIdentity, false) // matching labels, wrong ID/time
				change(r.Ledger, otherSession, false)  // wrong session or resource marker
			}
			if r.Actual == absent {
				change(ambiguous, owned, false)
			} // late commit
			if active >= 0 || s.EOF && i != s.first() {
				continue
			}
			// While live, allow explicit removal and abandoned-create reconciliation.
			if r.Actual != owned {
				change(retired, r.Actual, false)
				continue
			}
			if r.Ledger != retry {
				change(retry, owned, false)
			}
			change(retired, absent, true)
		}
	}
}

func TestOwnershipModel(t *testing.T) {
	initial := state{}
	seen := map[state]bool{initial: true}
	queue := []state{initial}
	transitions, terminal, deleted, late := 0, 0, 0, 0
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		before := transitions
		s.next(func(n state) {
			transitions++
			for i, r := range n.Resources {
				prior := s.Resources[i]
				if r.Ledger == submitted && prior.Ledger != submitted && (!s.Ready || s.EOF || s.active() >= 0) {
					t.Fatalf("unsafe admission: %+v -> %+v", s, n)
				}
				if r.Actual == owned && (r.Ledger == retired || r.Ledger == unused) {
					t.Fatalf("orphan: %+v", n)
				}
				if prior.Actual >= otherSession && r.Actual != prior.Actual {
					t.Fatalf("changed foreign resource: %+v -> %+v", s, n)
				}
				if r.Deleted && !prior.Deleted {
					deleted++
					if prior.Actual != owned || prior.Ledger < ambiguous || prior.Ledger >= retired || s.active() >= 0 || s.EOF && s.first() != i {
						t.Fatalf("unauthorized or out-of-order delete: %+v -> %+v", s, n)
					}
				}
				if prior.Ledger == ambiguous && prior.Actual == absent && r.Actual == owned && s.EOF {
					late++
				}
			}
			if !seen[n] {
				seen[n] = true
				queue = append(queue, n)
			}
		})
		if transitions == before {
			terminal++
			if !s.EOF || s.first() != -1 {
				t.Fatalf("stuck: %+v", s)
			}
		}
	}
	if late == 0 || deleted == 0 || terminal == 0 {
		t.Fatal("vacuous exploration")
	}
	t.Logf("%d states, %d transitions, %d terminal states, %d verified deletes, %d post-EOF late commits", len(seen), transitions, terminal, deleted, late)
}
