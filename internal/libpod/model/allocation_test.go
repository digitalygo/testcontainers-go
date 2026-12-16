package model

import "testing"

// Both helpers can draw the same three successive names. Index advancement
// means a fresh name, never a second POST against the uncertain candidate.
type allocation struct {
	Index            int
	Phase            phase
	Grace, Transient bool
}

type allocationState struct {
	Jobs  [2]allocation
	Names [3]int // 0 absent, 1 or 2 owning session, 3 caller-owned
}

func (s allocationState) nextAllocation(i int, yield func(allocationState)) {
	a := s.Jobs[i]
	current := s.Names[a.Index]
	owner := i + 1
	step := func(p phase, value int) {
		n := s
		n.Jobs[i].Phase, n.Names[a.Index] = p, value
		yield(n)
	}
	if (a.Phase == unused || a.Phase == submitted) && current != 0 {
		n := s
		if a.Index+1 == len(s.Names) {
			n.Jobs[i].Phase = retired
		} else {
			n.Jobs[i] = allocation{Index: a.Index + 1}
		}
		yield(n) // exact occupied preflight or positively confirmed POST conflict
	}
	switch a.Phase {
	case unused:
		step(retired, current) // failed preflight
		if current == 0 {
			step(submitted, 0)
		}
	case submitted:
		step(ambiguous, current) // lost receipt or failed collision confirmation
		if current == 0 {
			step(confirmed, owner)
			step(ambiguous, owner)
		}
	case ambiguous:
		if !a.Transient {
			n := s
			n.Jobs[i].Transient = true
			yield(n)
		}
		switch {
		case current == 0 && !a.Grace:
			step(ambiguous, owner) // late commit before the grace deadline
			n := s
			n.Jobs[i].Grace = true
			yield(n)
		case current == owner:
			step(retired, 0)
		default:
			step(retired, current)
		}
	case confirmed:
		step(retired, 0)
	}
}

func TestAllocationModel(t *testing.T) {
	var queue []allocationState
	for mask := 0; mask < 8; mask++ {
		var s allocationState
		for i := range s.Names {
			if mask&(1<<i) != 0 {
				s.Names[i] = 3
			}
		}
		queue = append(queue, s)
	}
	seen := make(map[allocationState]bool)
	var transitions, collisions, late, terminals int
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		if seen[s] {
			continue
		}
		seen[s] = true
		before := transitions
		for i, a := range s.Jobs {
			s.nextAllocation(i, func(n allocationState) {
				transitions++
				b := n.Jobs[i]
				old := s.Names[a.Index]
				if b.Index != a.Index {
					if old == 0 || old == i+1 || b.Index != a.Index+1 || (a.Phase != unused && a.Phase != submitted) {
						t.Fatalf("unconfirmed retry: %+v -> %+v", s, n)
					}
					if old != 3 && a.Phase == submitted {
						collisions++
					}
				}
				if a.Phase == ambiguous {
					if b.Phase != ambiguous && b.Phase != retired || b.Phase == retired && old == 0 && !a.Grace {
						t.Fatalf("unsafe reconciliation: %+v -> %+v", s, n)
					}
					if old == 0 && n.Names[a.Index] == i+1 {
						late++
					}
				}
				for j, id := range n.Names {
					prior := s.Names[j]
					if prior != 0 && prior != i+1 && prior != id {
						t.Fatalf("foreign mutation: %+v -> %+v", s, n)
					}
					if id == 1 || id == 2 {
						job := n.Jobs[id-1]
						if job.Index != j || job.Phase != confirmed && job.Phase != ambiguous {
							t.Fatalf("untracked allocation: %+v", n)
						}
					}
				}
				if b.Phase == confirmed && n.Names[b.Index] != i+1 {
					t.Fatalf("adoption: %+v", n)
				}
				queue = append(queue, n)
			})
		}
		if before == transitions {
			terminals++
			if s.Jobs[0].Phase != retired || s.Jobs[1].Phase != retired {
				t.Fatalf("stuck: %+v", s)
			}
		}
	}
	if collisions == 0 || late == 0 || terminals == 0 {
		t.Fatal("vacuous exploration")
	}
	t.Logf("%d states, %d transitions, %d terminals, %d concurrent POST collisions, %d late commits", len(seen), transitions, terminals, collisions, late)
}
