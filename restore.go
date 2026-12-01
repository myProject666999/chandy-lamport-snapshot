package snapshot

import "fmt"

// Restore builds a brand-new cluster whose nodes start with the balances
// recorded in snap and whose channels contain exactly the snapshot's
// in-transit amount sequences as queued transfer messages (with empty
// memos; memos are never part of a snapshot).
//
// The snapshot balances are the cut balances, so restored channel messages
// are enqueued directly without debiting any node: conservation holds as
// balance-sum + queued-amount-sum = snap.Total(). Draining the restored
// cluster with DrainLexicographic delivers every restored transfer exactly
// once and yields the post-cut balances.
//
// The returned cluster is in manual-drive mode; call Deliver or
// DrainLexicographic on it (or Start for coroutine driving). Options may
// override logging/clock/file settings.
func Restore(snap *Snapshot, opts ...Option) *Cluster {
	c := NewCluster(opts...)
	if snap == nil {
		return c
	}

	nodes := append([]NodeSnapshot(nil), snap.Nodes...)
	sortNodesByName(nodes)
	for _, n := range nodes {
		// Well-formed snapshots always have unique non-empty node names;
		// AddNode only fails on duplicates which parsing/Result forbid.
		_ = c.AddNode(n.Name, n.Balance)
	}

	chans := append([]ChannelSnapshot(nil), snap.Channels...)
	sortChannelsByKey(chans)
	for _, cs := range chans {
		if err := c.AddChannel(cs.From, cs.To); err != nil {
			// A snapshot produced by this library or by ParseSnapshot has
			// channel endpoints among its node lines and no self-loops.
			panic(fmt.Sprintf("clsnap: Restore: invalid snapshot channel %s->%s: %v", cs.From, cs.To, err))
		}
		c.mu.Lock()
		ch := c.channels[channelKey{from: cs.From, to: cs.To}]
		for _, amount := range cs.Amounts {
			// Restored in-transit messages carry no memo (snapshots exclude
			// memos) and do not touch balances again.
			c.enqueueLocked(ch, transferEnv(amount, ""))
		}
		c.mu.Unlock()
	}
	return c
}
