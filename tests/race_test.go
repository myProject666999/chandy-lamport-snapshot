package snapshot_test

import (
	"context"
	"math/rand/v2"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
)

// TestClsnapCoroutineRace is the mandated concurrency/race acceptance:
// eight goroutines keep sending random transfers while two snapshots are
// started from each of A, B, C (six concurrent snapshots). Every completed
// snapshot must conserve the initial total (300), and the test must pass
// under `go test -race`. The per-node delivery loops order work through
// sync.Cond broadcasts, never sleep.
func TestClsnapCoroutineRace(t *testing.T) {
	c := newMeshCluster(t, nil)
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("Start driver: %v", err)
	}
	defer c.Stop()

	nodes := []string{"A", "B", "C"}

	stopSenders := make(chan struct{})
	var senders sync.WaitGroup
	for g := 0; g < 8; g++ {
		senders.Add(1)
		go func(seed uint64) {
			defer senders.Done()
			r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
			i := 0
			for {
				select {
				case <-stopSenders:
					return
				default:
				}
				f := nodes[r.IntN(len(nodes))]
				to := nodes[r.IntN(len(nodes))]
				for to == f {
					to = nodes[r.IntN(len(nodes))]
				}
				amount := int64(1 + r.IntN(25))
				// Overdraft/unknown errors are expected under random load and
				// simply mean that send is skipped; conservation is unaffected.
				_ = c.Send(f, to, amount, "")
				if i&63 == 0 {
					runtime.Gosched()
				}
				i++
			}
		}(uint64(g + 1))
	}

	// Two snapshots from each of three different initiators, launched
	// concurrently so snapshot ids interleave (A#1/A#2, B#1/B#2, C#1/C#2).
	var starterWG sync.WaitGroup
	idCh := make(chan string, 6)
	for _, node := range nodes {
		for k := 0; k < 2; k++ {
			starterWG.Add(1)
			go func(node string) {
				defer starterWG.Done()
				id, err := c.StartSnapshot(node)
				if err != nil {
					t.Errorf("StartSnapshot(%s): %v", node, err)
					return
				}
				idCh <- id
			}(node)
		}
	}
	starterWG.Wait()
	close(idCh)

	var ids []string
	for id := range idCh {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if len(ids) != 6 {
		t.Fatalf("collected %d snapshot ids, want 6: %v", len(ids), ids)
	}

	waitCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, id := range ids {
		snap, err := c.WaitSnapshot(waitCtx, id)
		if err != nil {
			t.Fatalf("WaitSnapshot(%s): %v", id, err)
		}
		if total := snap.Total(); total != 300 {
			t.Errorf("snapshot %s total = %d, want initial total 300", id, total)
		}
		// Every recorded balance must be non-negative and every channel
		// sequence must be internally consistent (amounts positive).
		for _, n := range snap.Nodes {
			if n.Balance < 0 {
				t.Errorf("snapshot %s node %s negative balance %d", id, n.Name, n.Balance)
			}
		}
		for _, ch := range snap.Channels {
			for _, a := range ch.Amounts {
				if a <= 0 {
					t.Errorf("snapshot %s channel %s->%s bad amount %d", id, ch.From, ch.To, a)
				}
			}
		}
	}

	// Stop the load generators.
	close(stopSenders)
	senders.Wait()

	// Observation requirement: no active snapshot recording state anywhere.
	if got := c.ActiveSnapshotCount(); got != 0 {
		t.Errorf("cluster active snapshots = %d, want 0 (%v)", got, c.ActiveSnapshotIDs())
	}
	for _, n := range nodes {
		if got := c.NodeActiveSnapshotCount(n); got != 0 {
			t.Errorf("node %s active snapshot states = %d, want 0", n, got)
		}
	}

	// Drain residual traffic through the same locked delivery path so the
	// driver is stopped with empty queues. The six snapshots already
	// completed via the coroutine loops above; this is only cleanup.
	if _, err := c.DrainLexicographic(); err != nil {
		t.Fatalf("final drain: %v", err)
	}
	c.Stop()
	for _, pair := range c.ChannelKeys() {
		if n := c.QueueLength(pair[0], pair[1]); n != 0 {
			t.Errorf("after Stop channel %s->%s still has %d messages", pair[0], pair[1], n)
		}
	}
}

// TestClsnapCoroutineDriverConservation runs a smaller fixed workload through
// the coroutine driver with several sequential snapshots and checks the
// invariant repeatedly; it also exercises Start/Stop idempotence of the
// lifecycle (Stop after Stop is safe via WaitGroup reuse? no: wg already
// waited; calling Stop twice would cancel nil and Wait on zero wg is fine).
func TestClsnapCoroutineDriverConservation(t *testing.T) {
	c := newMeshCluster(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer c.Stop()

	nodes := []string{"A", "B", "C"}
	rng := rand.New(rand.NewPCG(7, 77))
	for round := 0; round < 4; round++ {
		for i := 0; i < 40; i++ {
			f := nodes[rng.IntN(3)]
			to := nodes[rng.IntN(3)]
			if f == to {
				to = nodes[(nodesIndex(f)+1)%3]
			}
			_ = c.Send(f, to, int64(1+rng.IntN(10)), "")
		}
		id, err := c.StartSnapshot(nodes[round%3])
		if err != nil {
			t.Fatalf("round %d StartSnapshot: %v", round, err)
		}
		wctx, wc := context.WithTimeout(context.Background(), 10*time.Second)
		snap, err := c.WaitSnapshot(wctx, id)
		wc()
		if err != nil {
			t.Fatalf("round %d WaitSnapshot %s: %v", round, id, err)
		}
		if snap.Total() != 300 {
			t.Errorf("round %d %s total = %d, want 300", round, id, snap.Total())
		}
	}

	cancel()
	c.Stop()
}

func nodesIndex(name string) int {
	switch name {
	case "A":
		return 0
	case "B":
		return 1
	default:
		return 2
	}
}

// TestClsnapCoroutineAcceptanceWorkload replays the exact acceptance send
// set through the coroutine driver (delivery ordering is left to the node
// loops, so the recorded per-node balances are interleaving-dependent, but
// the cut must conserve 300 and the fully drained cluster must reach the
// same final balances A=98 B=92 C=110 as the manual script). This pins the
// semantic equivalence of the two drivers on the same workload.
func TestClsnapCoroutineAcceptanceWorkload(t *testing.T) {
	c := newMeshCluster(t, nil)
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Stop()

	workload := []struct {
		from, to string
		amount   int64
	}{
		{"A", "B", 10}, {"A", "C", 5}, {"B", "A", 20}, {"C", "B", 7},
	}
	for _, s := range workload {
		if err := c.Send(s.from, s.to, s.amount, ""); err != nil {
			t.Fatal(err)
		}
	}
	id, err := c.StartSnapshot("A")
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []struct {
		from, to string
		amount   int64
	}{
		{"A", "C", 9}, {"C", "B", 3}, {"B", "C", 6}, {"B", "A", 2},
	} {
		if err := c.Send(s.from, s.to, s.amount, ""); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	snap, err := c.WaitSnapshot(ctx, id)
	if err != nil {
		t.Fatalf("WaitSnapshot(%s) under coroutine driver: %v", id, err)
	}
	if snap.Total() != 300 {
		t.Errorf("coroutine %s total = %d, want 300", id, snap.Total())
	}

	// Force full quiescence through the shared locked delivery path, then
	// the deterministic end-state of the fixed send set.
	if _, err := c.DrainLexicographic(); err != nil {
		t.Fatal(err)
	}
	assertAllQueuesEmpty(t, c)
	assertBalance(t, c, "A", 98)
	assertBalance(t, c, "B", 92)
	assertBalance(t, c, "C", 110)
}
