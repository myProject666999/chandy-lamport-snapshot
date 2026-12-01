package snapshot_test

import (
	"bytes"
	"io"
	"sync"
	"testing"

	snapshot "chandy-lamport-snapshot"
)

// secretMemo is the probe memo that must never appear in logs, snapshot
// files or error text.
const secretMemo = "secret-memo-77"

// safeLogBuffer is a concurrency-safe log capture for tests that trigger
// asynchronous events (fake-clock timeout watcher).
type safeLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// expectedV2File is the byte-exact A#1 version-2 file mandated by the spec,
// including the CRC line (CRC32-IEEE of the preceding bytes = ed7e69b6).
const expectedV2File = "CLSNAP 2\n" +
	"id A#1\n" +
	"node A 85\n" +
	"node B 91\n" +
	"node C 95\n" +
	"chan A B 0\n" +
	"chan A C 0\n" +
	"chan B A 1 20\n" +
	"chan B C 1 6\n" +
	"chan C A 0\n" +
	"chan C B 1 3\n" +
	"crc ed7e69b6\n"

// expectedV1File is the byte-exact A#1 version-1 file (CRC = 4f27f106).
const expectedV1File = "CLSNAP 1\n" +
	"id A#1\n" +
	"node A 85\n" +
	"node B 91\n" +
	"node C 95\n" +
	"chan A B 0\n" +
	"chan A C 0\n" +
	"chan B A 20\n" +
	"chan B C 6\n" +
	"chan C A 0\n" +
	"chan C B 3\n" +
	"crc 4f27f106\n"

// newMeshCluster builds the acceptance topology: A, B, C each with 100 and
// one directed channel for every ordered pair of distinct nodes. If logOut
// is non-nil the default text logger writes into it.
func newMeshCluster(t *testing.T, logOut io.Writer, opts ...snapshot.Option) *snapshot.Cluster {
	t.Helper()
	allOpts := make([]snapshot.Option, 0, len(opts)+1)
	if logOut != nil {
		allOpts = append(allOpts, snapshot.WithLogOutput(logOut))
	}
	allOpts = append(allOpts, opts...)
	c := snapshot.NewCluster(allOpts...)
	for _, n := range []string{"A", "B", "C"} {
		if err := c.AddNode(n, 100); err != nil {
			t.Fatalf("AddNode %s: %v", n, err)
		}
	}
	for _, f := range []string{"A", "B", "C"} {
		for _, to := range []string{"A", "B", "C"} {
			if f == to {
				continue
			}
			if err := c.AddChannel(f, to); err != nil {
				t.Fatalf("AddChannel %s->%s: %v", f, to, err)
			}
		}
	}
	return c
}

// driveScriptThroughMarkers performs the shared opening of the acceptance
// script exactly as specified:
//
//	A->B 10, A->C 5, B->A 20, C->B 7, Start A#1, A->C 9,
//	deliver B->A, A->B, C->B (one each), C->B 3, B->C 6,
//	deliver A->B (marker to B), deliver A->C twice (5 then marker to C).
//
// The memo is attached to the first A->B transfer when withSecret is true.
func driveScriptThroughMarkers(t *testing.T, c *snapshot.Cluster, withSecret bool) {
	t.Helper()
	firstMemo := ""
	if withSecret {
		firstMemo = secretMemo
	}
	mustSend(t, c, "A", "B", 10, firstMemo)
	mustSend(t, c, "A", "C", 5, "")
	mustSend(t, c, "B", "A", 20, "")
	mustSend(t, c, "C", "B", 7, "")

	id, err := c.StartSnapshot("A")
	if err != nil {
		t.Fatalf("StartSnapshot(A): %v", err)
	}
	if id != "A#1" {
		t.Fatalf("StartSnapshot(A) = %q, want A#1", id)
	}

	mustSend(t, c, "A", "C", 9, "")

	// Three one-off deliveries before the extra sends.
	k, err := c.Deliver("B", "A")
	if err != nil || k != snapshot.KindTransfer {
		t.Fatalf("Deliver B->A = %q, %v; want transfer", k, err)
	}
	k, err = c.Deliver("A", "B")
	if err != nil || k != snapshot.KindTransfer {
		t.Fatalf("Deliver A->B = %q, %v; want transfer (10)", k, err)
	}
	k, err = c.Deliver("C", "B")
	if err != nil || k != snapshot.KindTransfer {
		t.Fatalf("Deliver C->B = %q, %v; want transfer (7)", k, err)
	}

	mustSend(t, c, "C", "B", 3, "")
	mustSend(t, c, "B", "C", 6, "")

	// A->B head is now the A#1 marker (the 10 was delivered above).
	k, err = c.Deliver("A", "B")
	if err != nil || k != snapshot.KindMarker {
		t.Fatalf("Deliver A->B = %q, %v; want marker (B records 91)", k, err)
	}

	// A->C queue is [5, marker, 9]: the 5 first, then the marker (C records 95).
	k, err = c.Deliver("A", "C")
	if err != nil || k != snapshot.KindTransfer {
		t.Fatalf("first Deliver A->C = %q, %v; want transfer (5)", k, err)
	}
	k, err = c.Deliver("A", "C")
	if err != nil || k != snapshot.KindMarker {
		t.Fatalf("second Deliver A->C = %q, %v; want marker (C records 95)", k, err)
	}
}

func mustSend(t *testing.T, c *snapshot.Cluster, from, to string, amount int64, memo string) {
	t.Helper()
	if err := c.Send(from, to, amount, memo); err != nil {
		t.Fatalf("Send %s->%s %d: %v", from, to, amount, err)
	}
}

func assertBalance(t *testing.T, c *snapshot.Cluster, node string, want int64) {
	t.Helper()
	got, err := c.Balance(node)
	if err != nil {
		t.Fatalf("Balance(%s): %v", node, err)
	}
	if got != want {
		t.Errorf("live balance %s = %d, want %d", node, got, want)
	}
}

func assertSnapshotBalance(t *testing.T, s *snapshot.Snapshot, node string, want int64) {
	t.Helper()
	got, ok := s.BalanceOf(node)
	if !ok {
		t.Errorf("snapshot %s has no node %s", s.ID, node)
		return
	}
	if got != want {
		t.Errorf("snapshot %s balance %s = %d, want %d", s.ID, node, got, want)
	}
}

func assertChannelAmounts(t *testing.T, s *snapshot.Snapshot, from, to string, want []int64) {
	t.Helper()
	got, ok := s.AmountsOf(from, to)
	if !ok {
		t.Errorf("snapshot %s has no channel %s->%s", s.ID, from, to)
		return
	}
	if len(got) != len(want) {
		t.Errorf("snapshot %s channel %s->%s = %v, want %v", s.ID, from, to, got, want)
		return
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("snapshot %s channel %s->%s = %v, want %v", s.ID, from, to, got, want)
			return
		}
	}
}

func assertAllQueuesEmpty(t *testing.T, c *snapshot.Cluster) {
	t.Helper()
	for _, pair := range c.ChannelKeys() {
		if n := c.QueueLength(pair[0], pair[1]); n != 0 {
			t.Errorf("channel %s->%s queue length = %d, want 0", pair[0], pair[1], n)
		}
	}
}
