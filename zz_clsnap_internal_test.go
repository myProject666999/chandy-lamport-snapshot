package snapshot

import (
	"testing"
)

// TestClsnapInternalTrimFrontier verifies the log-retention boundary rule
// documented in DESIGN.md: the trim frontier for a channel is the minimum
// absolute start position of all active snapshot windows; a long-open
// snapshot pinned at lo=0 holds the whole log; aborting it releases its
// position immediately and the frontier advances; with no references the
// log is compacted while the monotonic base is preserved.
func TestClsnapInternalTrimFrontier(t *testing.T) {
	c := NewCluster(WithLogOutput(nil))
	for _, n := range []string{"A", "B", "C"} {
		if err := c.AddNode(n, 100); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{"A", "B", "C"} {
		for _, to := range []string{"A", "B", "C"} {
			if f != to {
				if err := c.AddChannel(f, to); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	keyBA := channelKey{from: "B", to: "A"}
	chBA := c.channels[keyBA]

	// S0 = A#1 starts with its B->A incoming window at absolute position 0.
	id0, err := c.StartSnapshot("A")
	if err != nil || id0 != "A#1" {
		t.Fatalf("StartSnapshot A: id=%q err=%v", id0, err)
	}

	// Two transfers are delivered on B->A before any B#... marker reaches A.
	if err := c.Send("B", "A", 1, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Deliver("B", "A"); err != nil {
		t.Fatal(err)
	}
	if err := c.Send("B", "A", 2, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Deliver("B", "A"); err != nil {
		t.Fatal(err)
	}
	if got := chBA.absLen(); got != 2 {
		t.Fatalf("BA absLen = %d, want 2", got)
	}

	c.mu.Lock()
	c.trimLogsLocked()
	c.mu.Unlock()
	if chBA.base != 0 || len(chBA.log) != 2 {
		t.Fatalf("trim with S0 lo=0 pinned: base=%d len=%d, want 0/2", chBA.base, len(chBA.log))
	}

	// A second active window starting at position 1 does not move the frontier
	// below S0's lo=0.
	s1 := &snapState{
		id:     "X#1",
		status: snapActive,
		doneCh: make(chan struct{}),
		balances: map[string]int64{
			"A": 100,
		},
		ranges: map[channelKey]*chanRange{
			keyBA: {lo: 1, hi: -1},
		},
	}
	c.snaps["X#1"] = s1
	c.mu.Lock()
	c.trimLogsLocked()
	c.mu.Unlock()
	if chBA.base != 0 || len(chBA.log) != 2 {
		t.Fatalf("trim with minLo=0: base=%d len=%d, want 0/2", chBA.base, len(chBA.log))
	}

	// Abort the long-open S0: its log position is released synchronously; the
	// remaining window at lo=1 advances the frontier and drops entry 0.
	if err := c.Abort(id0); err != nil {
		t.Fatalf("Abort A#1: %v", err)
	}
	if chBA.base != 1 || len(chBA.log) != 1 || chBA.log[0].amount != 2 {
		t.Fatalf("after S0 abort: base=%d log=%v, want base1 [2]", chBA.base, chBA.log)
	}
	// Position-based slicing still resolves the remaining window correctly.
	if got := chBA.logSlice(1, 2); len(got) != 1 || got[0] != 2 {
		t.Fatalf("logSlice(1,2) = %v, want [2]", got)
	}

	// Abort the last reference: the log is compacted but absolute indices keep
	// monotonic (base becomes the delivered length 2).
	if err := c.Abort("X#1"); err != nil {
		t.Fatalf("Abort X#1: %v", err)
	}
	if chBA.base != 2 || len(chBA.log) != 0 {
		t.Fatalf("after all refs released: base=%d len=%d, want 2/0", chBA.base, len(chBA.log))
	}
}

// TestClsnapInternalAbortMarkerTombstone ensures an aborted snapshot id stays
// in the map as a tombstone so a late marker is consumed silently without
// creating recording state or forwarding.
func TestClsnapInternalAbortMarkerTombstone(t *testing.T) {
	c := NewCluster(WithLogOutput(nil))
	if err := c.AddNode("A", 100); err != nil {
		t.Fatal(err)
	}
	if err := c.AddNode("B", 100); err != nil {
		t.Fatal(err)
	}
	if err := c.AddChannel("A", "B"); err != nil {
		t.Fatal(err)
	}
	id, err := c.StartSnapshot("A")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Abort(id); err != nil {
		t.Fatal(err)
	}
	// The marker is the head of A->B. Deliver it through the public path.
	k, err := c.Deliver("A", "B")
	if err != nil || k != KindMarker {
		t.Fatalf("late marker deliver = %q,%v", k, err)
	}
	c.mu.Lock()
	s := c.snaps[id]
	status := s.status
	// B must not have recorded the aborted snapshot and no marker was
	// forwarded (B has no outgoing channels in this topology anyway).
	_, bRecorded := s.balances["B"]
	c.mu.Unlock()
	if status != snapAborted {
		t.Fatalf("snapshot status = %d, want snapAborted", status)
	}
	if bRecorded {
		t.Fatal("aborted marker triggered recording at B")
	}
}
