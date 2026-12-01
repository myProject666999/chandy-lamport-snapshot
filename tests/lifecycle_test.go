package snapshot_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	snapshot "chandy-lamport-snapshot"
)

func TestClsnapSetupValidation(t *testing.T) {
	c := snapshot.NewCluster()
	if err := c.AddNode("A", 100); err != nil {
		t.Fatal(err)
	}
	if err := c.AddNode("B", 100); err != nil {
		t.Fatal(err)
	}
	if err := c.AddNode("C", 100); err != nil {
		t.Fatal(err)
	}

	if err := c.AddNode("A", 1); !errors.Is(err, snapshot.ErrDuplicateNode) {
		t.Errorf("duplicate node err = %v, want ErrDuplicateNode", err)
	}
	if err := c.AddChannel("A", "A"); !errors.Is(err, snapshot.ErrSelfLoop) {
		t.Errorf("self-loop err = %v, want ErrSelfLoop", err)
	}
	if err := c.AddChannel("A", "B"); err != nil {
		t.Fatalf("AddChannel A->B: %v", err)
	}
	if err := c.AddChannel("A", "B"); !errors.Is(err, snapshot.ErrDuplicateChannel) {
		t.Errorf("duplicate channel err = %v, want ErrDuplicateChannel", err)
	}
	// The reverse direction is a different channel and must be allowed.
	if err := c.AddChannel("B", "A"); err != nil {
		t.Errorf("reverse channel B->A should be allowed: %v", err)
	}
	if err := c.AddChannel("A", "C"); err != nil {
		t.Fatalf("AddChannel A->C: %v", err)
	}
	if err := c.AddChannel("A", "Z"); !errors.Is(err, snapshot.ErrUnknownNode) {
		t.Errorf("unknown endpoint err = %v, want ErrUnknownNode", err)
	}
	if err := c.AddChannel("Z", "A"); !errors.Is(err, snapshot.ErrUnknownNode) {
		t.Errorf("unknown endpoint err = %v, want ErrUnknownNode", err)
	}
}

func TestClsnapSendAndDeliverErrors(t *testing.T) {
	c := snapshot.NewCluster()
	if err := c.AddNode("A", 10); err != nil {
		t.Fatal(err)
	}
	if err := c.AddNode("B", 0); err != nil {
		t.Fatal(err)
	}
	if err := c.AddNode("C", 0); err != nil {
		t.Fatal(err)
	}
	if err := c.AddChannel("A", "B"); err != nil {
		t.Fatal(err)
	}

	// Insufficient funds: error, balance unchanged, channel unchanged.
	if err := c.Send("A", "B", 11, "x"); !errors.Is(err, snapshot.ErrInsufficientFunds) {
		t.Fatalf("overdraft err = %v, want ErrInsufficientFunds", err)
	}
	assertBalance(t, c, "A", 10)
	if n := c.QueueLength("A", "B"); n != 0 {
		t.Errorf("queue after failed send = %d, want 0", n)
	}

	if err := c.Send("A", "B", 0, ""); !errors.Is(err, snapshot.ErrInvalidAmount) {
		t.Errorf("zero amount err = %v, want ErrInvalidAmount", err)
	}
	if err := c.Send("A", "B", -5, ""); !errors.Is(err, snapshot.ErrInvalidAmount) {
		t.Errorf("negative amount err = %v, want ErrInvalidAmount", err)
	}
	if err := c.Send("A", "Z", 1, ""); !errors.Is(err, snapshot.ErrUnknownNode) {
		t.Errorf("send unknown node err = %v", err)
	}
	if err := c.Send("A", "C", 1, ""); !errors.Is(err, snapshot.ErrUnknownChannel) {
		t.Errorf("send unknown channel err = %v", err)
	}

	// Empty channel delivery.
	if _, err := c.Deliver("A", "B"); !errors.Is(err, snapshot.ErrEmptyChannel) {
		t.Errorf("Deliver empty err = %v, want ErrEmptyChannel", err)
	}
	if _, err := c.Deliver("A", "C"); !errors.Is(err, snapshot.ErrUnknownChannel) {
		t.Errorf("Deliver unknown err = %v, want ErrUnknownChannel", err)
	}

	// A successful transfer is reported as a transfer and credited on delivery.
	if err := c.Send("A", "B", 4, "memo"); err != nil {
		t.Fatal(err)
	}
	assertBalance(t, c, "A", 6) // debited at send
	k, err := c.Deliver("A", "B")
	if err != nil || k != snapshot.KindTransfer {
		t.Fatalf("Deliver = %q, %v; want transfer", k, err)
	}
	assertBalance(t, c, "B", 4) // credited at delivery
}

func TestClsnapUnreachableListsNodesAndDoesNotConsumeSeq(t *testing.T) {
	c := snapshot.NewCluster()
	for _, n := range []string{"A", "B", "C"} {
		if err := c.AddNode(n, 100); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.AddChannel("A", "B"); err != nil {
		t.Fatal(err)
	}

	_, err := c.StartSnapshot("A")
	if !errors.Is(err, snapshot.ErrUnreachable) {
		t.Fatalf("StartSnapshot err = %v, want ErrUnreachable", err)
	}
	var ur *snapshot.UnreachableError
	if !errors.As(err, &ur) {
		t.Fatalf("error %T is not *UnreachableError", err)
	}
	if len(ur.Nodes) != 1 || ur.Nodes[0] != "C" {
		t.Errorf("unreachable nodes = %v, want [C]", ur.Nodes)
	}
	if c.ActiveSnapshotCount() != 0 {
		t.Errorf("active snapshots after failed start = %d, want 0", c.ActiveSnapshotCount())
	}

	// Make C reachable and start again: the sequence was not consumed.
	if err := c.AddChannel("B", "C"); err != nil {
		t.Fatal(err)
	}
	id, err := c.StartSnapshot("A")
	if err != nil {
		t.Fatalf("StartSnapshot after adding path: %v", err)
	}
	if id != "A#1" {
		t.Errorf("id = %q, want A#1 (sequence must not be consumed by failed start)", id)
	}
	n, err := c.DrainLexicographic()
	if err != nil {
		t.Fatal(err)
	}
	// Two directed channels carry one A#1 marker each; the B->C marker is
	// forwarded only when B receives the A->B marker during the drain.
	if n != 2 {
		t.Fatalf("drain delivered %d messages, want 2", n)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := c.WaitSnapshot(ctx, id)
	if err != nil {
		t.Fatalf("WaitSnapshot: %v", err)
	}
	if res.Total() != 300 {
		t.Errorf("total = %d, want 300", res.Total())
	}
}

func TestClsnapAbortReleasesStateAndLateMarkersSilent(t *testing.T) {
	var logBuf bytes.Buffer
	c := newMeshCluster(t, &logBuf)

	id, err := c.StartSnapshot("A")
	if err != nil {
		t.Fatal(err)
	}
	if id != "A#1" {
		t.Fatalf("id = %q", id)
	}
	if err := c.Abort(id); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if _, err := c.Result(id); !errors.Is(err, snapshot.ErrAborted) {
		t.Errorf("Result after abort err = %v, want ErrAborted", err)
	}
	if err := c.Abort(id); !errors.Is(err, snapshot.ErrAborted) {
		t.Errorf("second Abort err = %v, want ErrAborted", err)
	}
	if c.ActiveSnapshotCount() != 0 {
		t.Errorf("active count = %d, want 0", c.ActiveSnapshotCount())
	}
	for _, n := range []string{"A", "B", "C"} {
		if got := c.NodeActiveSnapshotCount(n); got != 0 {
			t.Errorf("node %s active states = %d, want 0", n, got)
		}
	}
	if !strings.Contains(logBuf.String(), "event=作废") || !strings.Contains(logBuf.String(), "reason=abort") {
		t.Errorf("abort log missing category/reason:\n%s", logBuf.String())
	}

	// The two A#1 markers are still in A's outgoing channels. Draining must
	// consume them silently: no recording, no forwarding.
	n, err := c.DrainLexicographic()
	if err != nil {
		t.Fatalf("drain after abort: %v", err)
	}
	if n != 2 {
		t.Errorf("drain delivered %d messages, want 2 aborted markers", n)
	}
	assertAllQueuesEmpty(t, c)
	for _, n := range []string{"A", "B", "C"} {
		if got := c.NodeActiveSnapshotCount(n); got != 0 {
			t.Errorf("node %s active states after late markers = %d, want 0", n, got)
		}
	}

	// Sequence is not recycled: the next A snapshot is A#2 and works cleanly.
	id2, err := c.StartSnapshot("A")
	if err != nil {
		t.Fatalf("StartSnapshot A again: %v", err)
	}
	if id2 != "A#2" {
		t.Errorf("next id = %q, want A#2", id2)
	}
	if _, err := c.DrainLexicographic(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := c.WaitSnapshot(ctx, id2)
	if err != nil {
		t.Fatalf("WaitSnapshot A#2: %v", err)
	}
	if res.Total() != 300 {
		t.Errorf("A#2 total = %d, want 300", res.Total())
	}
	if c.ActiveSnapshotCount() != 0 {
		t.Errorf("active count after A#2 = %d, want 0", c.ActiveSnapshotCount())
	}
}

func TestClsnapAbortCompletedReturnsAlreadyDoneAndKeepsResult(t *testing.T) {
	c := newMeshCluster(t, nil)
	driveScriptThroughMarkers(t, c, false)
	mustSend(t, c, "B", "A", 2, "")
	if _, err := c.DrainLexicographic(); err != nil {
		t.Fatal(err)
	}
	if err := c.Abort("A#1"); !errors.Is(err, snapshot.ErrAlreadyDone) {
		t.Fatalf("Abort completed err = %v, want ErrAlreadyDone", err)
	}
	res, err := c.Result("A#1")
	if err != nil {
		t.Fatalf("Result after failed Abort: %v", err)
	}
	assertSnapshotBalance(t, res, "A", 85)
	assertSnapshotBalance(t, res, "B", 91)
	assertSnapshotBalance(t, res, "C", 95)
	assertChannelAmounts(t, res, "B", "A", []int64{20})
}

func TestClsnapTimeoutWithFakeClockAborts(t *testing.T) {
	fc := snapshot.NewFakeClock(time.Unix(1700000000, 0))
	var logBuf safeLogBuffer
	c := newMeshCluster(t, &logBuf,
		snapshot.WithClock(fc),
		snapshot.WithSnapshotTimeout(time.Second),
	)

	id, err := c.StartSnapshot("A")
	if err != nil {
		t.Fatal(err)
	}
	fc.Advance(2 * time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.WaitSnapshot(ctx, id); !errors.Is(err, snapshot.ErrAborted) {
		t.Fatalf("WaitSnapshot after clock advance err = %v, want ErrAborted", err)
	}
	if c.ActiveSnapshotCount() != 0 {
		t.Errorf("active count after timeout = %d, want 0", c.ActiveSnapshotCount())
	}
	// The timeout watcher emits the abort event just after closing doneCh;
	// wait for the asynchronous log line via the mutex-protected buffer.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(logBuf.String(), "event=作废") && strings.Contains(logBuf.String(), "reason=timeout") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !strings.Contains(logBuf.String(), "event=作废") || !strings.Contains(logBuf.String(), "reason=timeout") {
		t.Errorf("timeout log missing 作废/timeout:\n%s", logBuf.String())
	}
	if _, err := c.Result(id); !errors.Is(err, snapshot.ErrAborted) {
		t.Errorf("Result after timeout err = %v, want ErrAborted", err)
	}
}

func TestClsnapCompletedSnapshotSurvivesClockAdvance(t *testing.T) {
	fc := snapshot.NewFakeClock(time.Unix(1700000000, 0))
	c := newMeshCluster(t, nil,
		snapshot.WithClock(fc),
		snapshot.WithSnapshotTimeout(time.Second),
	)
	driveScriptThroughMarkers(t, c, false)
	mustSend(t, c, "B", "A", 2, "")
	if _, err := c.DrainLexicographic(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.WaitSnapshot(ctx, "A#1"); err != nil {
		t.Fatalf("WaitSnapshot: %v", err)
	}
	// Far beyond the timeout; the timer watcher has exited and the fake timer
	// was stopped, so the completed result must remain.
	fc.Advance(time.Hour)
	res, err := c.Result("A#1")
	if err != nil {
		t.Fatalf("Result after clock advance: %v", err)
	}
	if res.Total() != 300 {
		t.Errorf("total = %d, want 300", res.Total())
	}
	if err := c.Abort("A#1"); !errors.Is(err, snapshot.ErrAlreadyDone) {
		t.Errorf("Abort after completion+advance err = %v, want ErrAlreadyDone", err)
	}
}

func TestClsnapResultUnknownAndPending(t *testing.T) {
	c := newMeshCluster(t, nil)
	if _, err := c.Result("NOPE#9"); !errors.Is(err, snapshot.ErrSnapshotNotFound) {
		t.Errorf("Result unknown err = %v, want ErrSnapshotNotFound", err)
	}
	id, err := c.StartSnapshot("A")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Abort(id) })
	if _, err := c.Result(id); !errors.Is(err, snapshot.ErrSnapshotPending) {
		t.Errorf("Result open err = %v, want ErrSnapshotPending", err)
	}
	if err := c.Abort("NOPE#9"); !errors.Is(err, snapshot.ErrSnapshotNotFound) {
		t.Errorf("Abort unknown err = %v, want ErrSnapshotNotFound", err)
	}
}

// TestClsnapSingleNodeSnapshotCompletesImmediately covers the degenerate
// topology with one node and no channels: the cut has nothing to propagate
// and is complete at StartSnapshot.
func TestClsnapSingleNodeSnapshotCompletesImmediately(t *testing.T) {
	c := snapshot.NewCluster()
	if err := c.AddNode("S", 42); err != nil {
		t.Fatal(err)
	}
	id, err := c.StartSnapshot("S")
	if err != nil {
		t.Fatalf("StartSnapshot: %v", err)
	}
	if id != "S#1" {
		t.Fatalf("id = %q, want S#1", id)
	}
	res, err := c.Result(id)
	if err != nil {
		t.Fatalf("Result immediately after start: %v", err)
	}
	assertSnapshotBalance(t, res, "S", 42)
	if res.Total() != 42 {
		t.Errorf("single-node total = %d, want 42", res.Total())
	}
	if c.ActiveSnapshotCount() != 0 {
		t.Errorf("active snapshots = %d, want 0", c.ActiveSnapshotCount())
	}
	if err := c.Abort(id); !errors.Is(err, snapshot.ErrAlreadyDone) {
		t.Errorf("Abort on completed single-node snapshot err = %v, want ErrAlreadyDone", err)
	}
}
