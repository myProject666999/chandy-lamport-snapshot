package snapshot

import (
	"context"
	"fmt"
	"sort"
)

// Snapshot is the consistent cut returned by Result: the recorded balance
// of every node (sorted by name) and the amount sequence in transit on
// every directed channel (sorted by from,to). Memos are never included.
type Snapshot struct {
	ID       string
	Nodes    []NodeSnapshot
	Channels []ChannelSnapshot
}

// NodeSnapshot is one node's recorded balance.
type NodeSnapshot struct {
	Name    string
	Balance int64
}

// ChannelSnapshot is one channel's in-transit transfer amount sequence in
// FIFO order at the cut. An empty (non-nil) Amounts means the channel was
// empty in the snapshot.
type ChannelSnapshot struct {
	From    string
	To      string
	Amounts []int64
}

// BalanceOf returns the recorded balance of name.
func (s *Snapshot) BalanceOf(name string) (int64, bool) {
	for _, n := range s.Nodes {
		if n.Name == name {
			return n.Balance, true
		}
	}
	return 0, false
}

// AmountsOf returns the in-transit amount sequence of the channel from->to.
func (s *Snapshot) AmountsOf(from, to string) ([]int64, bool) {
	for _, c := range s.Channels {
		if c.From == from && c.To == to {
			return c.Amounts, true
		}
	}
	return nil, false
}

// Total returns the conservation sum: all recorded balances plus every
// in-transit amount. For a consistent Chandy–Lamport cut this equals the
// cluster's initial total.
func (s *Snapshot) Total() int64 {
	var total int64
	for _, n := range s.Nodes {
		total += n.Balance
	}
	for _, c := range s.Channels {
		for _, a := range c.Amounts {
			total += a
		}
	}
	return total
}

func (s *Snapshot) clone() *Snapshot {
	if s == nil {
		return nil
	}
	out := &Snapshot{ID: s.ID, Nodes: append([]NodeSnapshot(nil), s.Nodes...)}
	out.Channels = make([]ChannelSnapshot, len(s.Channels))
	for i, c := range s.Channels {
		out.Channels[i] = ChannelSnapshot{From: c.From, To: c.To, Amounts: append([]int64(nil), c.Amounts...)}
	}
	return out
}

type snapStatus int

const (
	snapActive snapStatus = iota
	snapDone
	snapAborted
)

// chanRange is the snapshot's window into one channel's delivery log.
// Positions are absolute monotonic delivery indices. While recording, hi
// is -1 and the window is [lo, log.absLen()); when the snapshot marker for
// this id arrives on the channel, hi is fixed to the current length.
type chanRange struct {
	lo     int
	hi     int // -1 while open
	closed bool
}

// snapState is the per-snapshot recording state held by the cluster.
type snapState struct {
	id        string
	initiator string
	status    snapStatus

	// balances records each node's balance at the moment that node first
	// received this snapshot's marker (the initiator records at start).
	balances map[string]int64
	// ranges has an entry for every channel once all nodes have recorded;
	// channels into the initiator are created at StartSnapshot, channels
	// into a follower are created when that follower first sees the marker.
	ranges map[channelKey]*chanRange

	doneCh chan struct{}
	result *Snapshot // retained for snapDone
	reason string    // abort reason for snapAborted
}

// StartSnapshot initiates snapshot id "<initiator>#<n>" where n is the
// initiator's per-node sequence starting at 1.
//
// The whole cut initiation is one atomic critical section under c.mu: the
// initiator's balance is recorded, a marker is appended to every outgoing
// channel, and recording begins on every incoming channel (log windows
// opened at the current delivery position).
//
// If any node is unreachable from the initiator over directed channels,
// *UnreachableError (errors.Is ErrUnreachable) is returned listing the
// missing nodes, no state is kept and the sequence number is not consumed.
func (c *Cluster) StartSnapshot(initiator string) (string, error) {
	c.mu.Lock()

	initNode, ok := c.nodes[initiator]
	if !ok {
		c.mu.Unlock()
		return "", fmt.Errorf("%w: %q", ErrUnknownNode, initiator)
	}

	// Reachability over directed edges.
	reachable := make(map[string]bool, len(c.nodes))
	stack := []string{initiator}
	for len(stack) > 0 {
		x := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if reachable[x] {
			continue
		}
		reachable[x] = true
		for _, k := range c.outgoing[x] {
			if !reachable[k.to] {
				stack = append(stack, k.to)
			}
		}
	}
	var missing []string
	for name := range c.nodes {
		if !reachable[name] {
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		// No state, no sequence consumption.
		c.mu.Unlock()
		return "", &UnreachableError{Initiator: initiator, Nodes: missing}
	}

	c.seq[initiator]++
	id := fmt.Sprintf("%s#%d", initiator, c.seq[initiator])

	s := &snapState{
		id:        id,
		initiator: initiator,
		status:    snapActive,
		balances:  make(map[string]int64),
		ranges:    make(map[channelKey]*chanRange),
		doneCh:    make(chan struct{}),
	}
	c.snaps[id] = s

	// Atomic initiator record: balance snapshot + incoming windows + markers
	// on all outgoing channels happen in this same locked section.
	s.balances[initiator] = initNode.balance
	for _, k := range c.incoming[initiator] {
		ch := c.channels[k]
		s.ranges[k] = &chanRange{lo: ch.absLen(), hi: -1}
	}
	for _, k := range c.outgoing[initiator] {
		c.enqueueLocked(c.channels[k], markerEnv(id))
	}

	evs := []Event{{
		SnapshotID: id,
		Node:       initiator,
		Category:   EventRecord,
		Counts:     c.countsForNodeLocked(s, initiator),
	}}

	c.armTimeoutLocked(s)
	// Degenerate topology (e.g. a single node with no channels): the cut is
	// already complete at initiation; finalize immediately instead of waiting
	// for marker deliveries that can never happen.
	if c.snapshotCompleteLocked(s) {
		evs = append(evs, c.finalizeLocked(s))
	}

	c.mu.Unlock()
	c.emit(evs)
	return id, nil
}

// armTimeoutLocked starts the injectable-clock timeout watcher for s.
func (c *Cluster) armTimeoutLocked(s *snapState) {
	if c.timeout < 0 {
		return // timeout disabled explicitly
	}
	tm := c.clock.NewTimer(c.timeout)
	go func() {
		defer tm.Stop()
		select {
		case <-tm.C():
			c.abortWithReason(s.id, ReasonTimeout)
		case <-s.doneCh:
		}
	}()
}

// Result returns a deep copy of the completed snapshot. It returns
// ErrSnapshotPending while the snapshot is open, ErrAborted after abort or
// timeout, and ErrAlreadyDone is never returned here (completed results are
// always available).
func (c *Cluster) Result(id string) (*Snapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.snaps[id]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrSnapshotNotFound, id)
	}
	switch s.status {
	case snapDone:
		return s.result.clone(), nil
	case snapAborted:
		return nil, fmt.Errorf("%w: %s", ErrAborted, id)
	default:
		return nil, fmt.Errorf("%w: %s", ErrSnapshotPending, id)
	}
}

// WaitSnapshot blocks until the snapshot reaches a terminal state or ctx is
// cancelled, then returns the result or the terminal error.
func (c *Cluster) WaitSnapshot(ctx context.Context, id string) (*Snapshot, error) {
	c.mu.Lock()
	s, ok := c.snaps[id]
	if !ok {
		c.mu.Unlock()
		return nil, fmt.Errorf("%w: %q", ErrSnapshotNotFound, id)
	}
	done := s.doneCh
	c.mu.Unlock()

	select {
	case <-done:
		return c.Result(id)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Abort invalidates an active snapshot immediately and releases all of its
// per-node recording state and log position references. A completed snapshot
// is left untouched and Abort returns ErrAlreadyDone. An already-aborted id
// returns ErrAborted.
func (c *Cluster) Abort(id string) error {
	c.mu.Lock()
	s, ok := c.snaps[id]
	if !ok {
		c.mu.Unlock()
		return fmt.Errorf("%w: %q", ErrSnapshotNotFound, id)
	}
	if s.status == snapDone {
		c.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrAlreadyDone, id)
	}
	if s.status == snapAborted {
		c.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrAborted, id)
	}
	ev := c.abortLocked(s, ReasonAbort)
	c.mu.Unlock()
	c.emit([]Event{ev})
	return nil
}

// abortWithReason is the timeout entry point; it is safe to call from the
// timer watcher goroutine.
func (c *Cluster) abortWithReason(id, reason string) {
	c.mu.Lock()
	s, ok := c.snaps[id]
	if !ok || s.status != snapActive {
		c.mu.Unlock()
		return
	}
	ev := c.abortLocked(s, reason)
	c.mu.Unlock()
	c.emit([]Event{ev})
}

// abortLocked performs the synchronous release. The snapshot's ranges are
// the only references it holds into the shared delivery logs; dropping them
// and recomputing trim frontiers releases its log positions immediately.
// Caller holds c.mu.
func (c *Cluster) abortLocked(s *snapState, reason string) Event {
	counts := c.countsAllLocked(s)
	s.status = snapAborted
	s.reason = reason
	s.ranges = nil
	s.balances = nil
	close(s.doneCh)
	c.trimLogsLocked()
	return Event{
		Time:       c.clock.Now(),
		SnapshotID: s.id,
		Node:       "",
		Category:   EventAbort,
		Reason:     reason,
		Counts:     counts,
	}
}

// ActiveSnapshotCount returns the number of snapshots still open.
func (c *Cluster) ActiveSnapshotCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, s := range c.snaps {
		if s.status == snapActive {
			n++
		}
	}
	return n
}

// ActiveSnapshotIDs returns the sorted ids of open snapshots.
func (c *Cluster) ActiveSnapshotIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for id, s := range c.snaps {
		if s.status == snapActive {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

// NodeActiveSnapshotCount returns how many open snapshots currently hold a
// recorded balance state at node.
func (c *Cluster) NodeActiveSnapshotCount(node string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, s := range c.snaps {
		if s.status == snapActive {
			if _, ok := s.balances[node]; ok {
				n++
			}
		}
	}
	return n
}

// handleMarkerLocked applies one marker envelope for sid arriving on ch at
// ch.key.to. It returns lifecycle events to emit after unlocking. All state
// transitions happen under the caller-held c.mu together with the balance
// credit of the preceding transfer.
func (c *Cluster) handleMarkerLocked(ch *channel, sid string) []Event {
	s, ok := c.snaps[sid]
	if !ok || s.status != snapActive {
		// Unknown id or an aborted/completed snapshot: the marker is consumed
		// silently. It neither triggers recording nor is forwarded, and the
		// initiator sequence is never recycled.
		return nil
	}
	node := ch.key.to
	var evs []Event

	if _, recorded := s.balances[node]; !recorded {
		// First marker for this snapshot at this node: atomic record of the
		// node balance. The marker's own channel is cut at the marker: FIFO
		// guarantees every preceding transfer on it was already delivered and
		// booked into the balance just recorded, so its window is empty.
		s.balances[node] = c.nodes[node].balance
		cur := ch.absLen()
		s.ranges[ch.key] = &chanRange{lo: cur, hi: cur, closed: true}

		// Start recording every other incoming channel at the current log
		// position, then forward the marker on all outgoing channels.
		for _, k := range c.incoming[node] {
			if k == ch.key {
				continue
			}
			ic := c.channels[k]
			s.ranges[k] = &chanRange{lo: ic.absLen(), hi: -1}
		}
		for _, k := range c.outgoing[node] {
			c.enqueueLocked(c.channels[k], markerEnv(sid))
		}

		evs = append(evs, Event{
			Time:       c.clock.Now(),
			SnapshotID: sid,
			Node:       node,
			Category:   EventRecord,
			Counts:     c.countsForNodeLocked(s, node),
		})
		evs = append(evs, Event{
			Time:       c.clock.Now(),
			SnapshotID: sid,
			Node:       node,
			Category:   EventChannelClose,
			Channel:    ch.key.String(),
			Recorded:   0,
			Counts:     c.countsForNodeLocked(s, node),
		})
	} else {
		// A later marker on another incoming channel stops recording it.
		r := s.ranges[ch.key]
		if r != nil && !r.closed {
			r.hi = ch.absLen()
			r.closed = true
			cnt := r.hi - r.lo
			evs = append(evs, Event{
				Time:       c.clock.Now(),
				SnapshotID: sid,
				Node:       node,
				Category:   EventChannelClose,
				Channel:    ch.key.String(),
				Recorded:   cnt,
				Counts:     c.countsForNodeLocked(s, node),
			})
		}
	}

	if c.snapshotCompleteLocked(s) {
		evs = append(evs, c.finalizeLocked(s))
	}
	return evs
}

// snapshotCompleteLocked reports whether every node has recorded and every
// channel window has been closed.
func (c *Cluster) snapshotCompleteLocked(s *snapState) bool {
	if len(s.balances) != len(c.nodes) {
		return false
	}
	if len(s.ranges) != len(c.channels) {
		return false
	}
	for _, r := range s.ranges {
		if !r.closed {
			return false
		}
	}
	return true
}

// finalizeLocked builds the retained result, flips the status, wakes waiters
// and releases the snapshot's references into the logs (the result owns
// copied slices). Caller holds c.mu.
func (c *Cluster) finalizeLocked(s *snapState) Event {
	snap := c.buildSnapshotLocked(s)
	s.result = snap
	s.status = snapDone
	close(s.doneCh)

	counts := make(map[string]int, len(snap.Channels))
	for _, ch := range snap.Channels {
		counts[channelKey{from: ch.From, to: ch.To}.String()] = len(ch.Amounts)
	}

	// Release recording state and log positions; Result serves the copied
	// result and Abort now reports ErrAlreadyDone.
	s.ranges = nil
	s.balances = nil
	c.trimLogsLocked()

	return Event{
		Time:       c.clock.Now(),
		SnapshotID: s.id,
		Node:       "",
		Category:   EventComplete,
		Counts:     counts,
	}
}

// buildSnapshotLocked materializes the cut from recorded balances and log
// windows. Caller holds c.mu and all windows are closed.
func (c *Cluster) buildSnapshotLocked(s *snapState) *Snapshot {
	snap := &Snapshot{ID: s.id}
	names := make([]string, 0, len(c.nodes))
	for name := range c.nodes {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		snap.Nodes = append(snap.Nodes, NodeSnapshot{Name: name, Balance: s.balances[name]})
	}

	keys := make([]channelKey, 0, len(c.channels))
	for k := range c.channels {
		keys = append(keys, k)
	}
	sortChannelKeys(keys)
	for _, k := range keys {
		ch := c.channels[k]
		cs := ChannelSnapshot{From: k.from, To: k.to, Amounts: []int64{}}
		if r := s.ranges[k]; r != nil && r.closed {
			cs.Amounts = ch.logSlice(r.lo, r.hi)
			if cs.Amounts == nil {
				cs.Amounts = []int64{}
			}
		}
		snap.Channels = append(snap.Channels, cs)
	}
	return snap
}

// countsForNodeLocked returns, for each incoming channel of node, the number
// of transfer messages currently inside s's window on that channel.
func (c *Cluster) countsForNodeLocked(s *snapState, node string) map[string]int {
	out := make(map[string]int)
	for _, k := range c.incoming[node] {
		ch := c.channels[k]
		r := s.ranges[k]
		switch {
		case r == nil:
			out[k.String()] = 0
		case !r.closed:
			out[k.String()] = ch.absLen() - r.lo
		default:
			out[k.String()] = r.hi - r.lo
		}
	}
	return out
}

// countsAllLocked returns final/current recorded counts for every channel.
func (c *Cluster) countsAllLocked(s *snapState) map[string]int {
	out := make(map[string]int, len(c.channels))
	for k, ch := range c.channels {
		r := s.ranges[k]
		switch {
		case r == nil:
			out[k.String()] = 0
		case !r.closed:
			out[k.String()] = ch.absLen() - r.lo
		default:
			out[k.String()] = r.hi - r.lo
		}
	}
	return out
}

// trimLogsLocked advances each channel's retention frontier to the smallest
// absolute start position still referenced by an active snapshot window.
//
// The frontier is the MINIMUM lo across all open snapshots referencing the
// channel: a single long-lived snapshot whose window starts at 0 pins the
// whole delivery log from 0, even while other snapshots start, complete and
// release their ranges repeatedly. When no active snapshot references the
// channel, the whole log is compacted (completed/aborted results own copies).
// Caller holds c.mu.
func (c *Cluster) trimLogsLocked() {
	for k, ch := range c.channels {
		minLo := -1
		for _, s := range c.snaps {
			if s.status != snapActive || s.ranges == nil {
				continue
			}
			if r := s.ranges[k]; r != nil {
				if minLo == -1 || r.lo < minLo {
					minLo = r.lo
				}
			}
		}
		if minLo == -1 {
			// No live references: retain the monotonic base but drop entries.
			ch.base = ch.absLen()
			ch.log = nil
			continue
		}
		ch.trimBefore(minLo)
	}
}
