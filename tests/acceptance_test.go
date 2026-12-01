package snapshot_test

import (
	"os"
	"path/filepath"
	"testing"

	snapshot "chandy-lamport-snapshot"
)

// TestClsnapAcceptanceA1 encodes the exact acceptance script and every
// number in the specification, including the byte-exact CRC files.
func TestClsnapAcceptanceA1(t *testing.T) {
	c := newMeshCluster(t, nil)
	driveScriptThroughMarkers(t, c, false)

	// "接着B发给A 2"
	mustSend(t, c, "B", "A", 2, "")

	// Drain by lexicographically first non-empty channel head.
	n, err := c.DrainLexicographic()
	if err != nil {
		t.Fatalf("DrainLexicographic: %v", err)
	}
	if n != 8 {
		t.Fatalf("drain delivered %d messages, want 8", n)
	}
	assertAllQueuesEmpty(t, c)

	// A#1 cut.
	res, err := c.Result("A#1")
	if err != nil {
		t.Fatalf("Result(A#1): %v", err)
	}
	if res.ID != "A#1" {
		t.Fatalf("result id = %q", res.ID)
	}
	assertSnapshotBalance(t, res, "A", 85)
	assertSnapshotBalance(t, res, "B", 91)
	assertSnapshotBalance(t, res, "C", 95)
	assertChannelAmounts(t, res, "B", "A", []int64{20})
	assertChannelAmounts(t, res, "B", "C", []int64{6})
	assertChannelAmounts(t, res, "C", "B", []int64{3})
	for _, pair := range [][2]string{{"A", "B"}, {"A", "C"}, {"C", "A"}} {
		assertChannelAmounts(t, res, pair[0], pair[1], []int64{})
	}
	if got := res.Total(); got != 300 {
		t.Errorf("A#1 total = %d, want 300", got)
	}

	// Final live balances after every message is delivered.
	assertBalance(t, c, "A", 98)
	assertBalance(t, c, "B", 92)
	assertBalance(t, c, "C", 110)

	if c.ActiveSnapshotCount() != 0 {
		t.Errorf("active snapshots = %d, want 0", c.ActiveSnapshotCount())
	}

	// Byte-exact file rendering for both versions.
	b2, err := c.SnapshotFileBytes("A#1", snapshot.SnapshotVersion2)
	if err != nil {
		t.Fatalf("SnapshotFileBytes v2: %v", err)
	}
	if string(b2) != expectedV2File {
		t.Errorf("v2 file bytes mismatch:\n--- got ---\n%s\n--- want ---\n%s", b2, expectedV2File)
	}
	b1, err := c.SnapshotFileBytes("A#1", snapshot.SnapshotVersion1)
	if err != nil {
		t.Fatalf("SnapshotFileBytes v1: %v", err)
	}
	if string(b1) != expectedV1File {
		t.Errorf("v1 file bytes mismatch:\n--- got ---\n%s\n--- want ---\n%s", b1, expectedV1File)
	}

	// Write through the temp+rename path and read both versions back.
	dir := t.TempDir()
	p2 := filepath.Join(dir, "a1-v2.clsnAP")
	if err := c.WriteSnapshot("A#1", p2, snapshot.SnapshotVersion2); err != nil {
		t.Fatalf("WriteSnapshot v2: %v", err)
	}
	gotBytes, err := os.ReadFile(p2)
	if err != nil {
		t.Fatalf("read written v2: %v", err)
	}
	if string(gotBytes) != expectedV2File {
		t.Errorf("written v2 differs from oracle bytes")
	}
	readBack, err := snapshot.ReadSnapshotFile(p2)
	if err != nil {
		t.Fatalf("ReadSnapshotFile v2: %v", err)
	}
	assertSnapshotBalance(t, readBack, "A", 85)
	assertChannelAmounts(t, readBack, "B", "A", []int64{20})
	assertChannelAmounts(t, readBack, "B", "C", []int64{6})
	assertChannelAmounts(t, readBack, "C", "B", []int64{3})

	p1 := filepath.Join(dir, "a1-v1.clsnAP")
	if err := snapshot.WriteSnapshotFile(p1, res, snapshot.SnapshotVersion1); err != nil {
		t.Fatalf("WriteSnapshotFile v1: %v", err)
	}
	got1, err := os.ReadFile(p1)
	if err != nil {
		t.Fatalf("read written v1: %v", err)
	}
	if string(got1) != expectedV1File {
		t.Errorf("written v1 differs from oracle bytes")
	}
	readV1, err := snapshot.ReadSnapshotFile(p1)
	if err != nil {
		t.Fatalf("ReadSnapshotFile v1: %v", err)
	}
	// Version 1 restores each non-empty channel as one message equal to total.
	assertChannelAmounts(t, readV1, "B", "A", []int64{20})
	assertChannelAmounts(t, readV1, "B", "C", []int64{6})
	assertChannelAmounts(t, readV1, "C", "B", []int64{3})
}

// TestClsnapConcurrentC1 runs the variant where C initiates C#1 right after
// C records the A#1 marker and before B sends A 2. Both snapshots must coexist
// and the shared BC transfer 6 must appear in both cuts.
func TestClsnapConcurrentC1(t *testing.T) {
	c := newMeshCluster(t, nil)
	driveScriptThroughMarkers(t, c, false)

	// Insertion point: C has just recorded A#1 (balance 95); B->A 2 not sent.
	idC, err := c.StartSnapshot("C")
	if err != nil {
		t.Fatalf("StartSnapshot(C): %v", err)
	}
	if idC != "C#1" {
		t.Fatalf("StartSnapshot(C) = %q, want C#1", idC)
	}

	mustSend(t, c, "B", "A", 2, "")

	n, err := c.DrainLexicographic()
	if err != nil {
		t.Fatalf("DrainLexicographic: %v", err)
	}
	if n != 14 {
		t.Fatalf("concurrent drain delivered %d messages, want 14", n)
	}
	assertAllQueuesEmpty(t, c)

	// A#1 is unchanged by the concurrent snapshot.
	a1, err := c.Result("A#1")
	if err != nil {
		t.Fatalf("Result(A#1): %v", err)
	}
	assertSnapshotBalance(t, a1, "A", 85)
	assertSnapshotBalance(t, a1, "B", 91)
	assertSnapshotBalance(t, a1, "C", 95)
	assertChannelAmounts(t, a1, "B", "A", []int64{20})
	assertChannelAmounts(t, a1, "B", "C", []int64{6})
	assertChannelAmounts(t, a1, "C", "B", []int64{3})
	if a1.Total() != 300 {
		t.Errorf("A#1 total = %d, want 300", a1.Total())
	}

	// C#1 cut exactly as specified.
	c1, err := c.Result("C#1")
	if err != nil {
		t.Fatalf("Result(C#1): %v", err)
	}
	assertSnapshotBalance(t, c1, "A", 98)
	assertSnapshotBalance(t, c1, "B", 89)
	assertSnapshotBalance(t, c1, "C", 95)
	assertChannelAmounts(t, c1, "A", "C", []int64{9})
	assertChannelAmounts(t, c1, "B", "C", []int64{6})
	assertChannelAmounts(t, c1, "C", "B", []int64{3})
	for _, pair := range [][2]string{{"A", "B"}, {"B", "A"}, {"C", "A"}} {
		assertChannelAmounts(t, c1, pair[0], pair[1], []int64{})
	}
	if c1.Total() != 300 {
		t.Errorf("C#1 total = %d, want 300", c1.Total())
	}

	// The B->C 6 is referenced by both snapshots' windows into the same log.
	bcA1, _ := a1.AmountsOf("B", "C")
	bcC1, _ := c1.AmountsOf("B", "C")
	if len(bcA1) != 1 || bcA1[0] != 6 || len(bcC1) != 1 || bcC1[0] != 6 {
		t.Fatalf("B->C 6 must appear in both snapshots: A#1=%v C#1=%v", bcA1, bcC1)
	}

	// Final balances are unchanged by the extra snapshot.
	assertBalance(t, c, "A", 98)
	assertBalance(t, c, "B", 92)
	assertBalance(t, c, "C", 110)

	if c.ActiveSnapshotCount() != 0 {
		t.Errorf("active snapshots = %d, want 0", c.ActiveSnapshotCount())
	}
	for _, n := range []string{"A", "B", "C"} {
		if got := c.NodeActiveSnapshotCount(n); got != 0 {
			t.Errorf("node %s active snapshot states = %d, want 0", n, got)
		}
	}
}
