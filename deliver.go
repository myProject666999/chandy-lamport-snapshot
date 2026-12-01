package snapshot

import (
	"context"
	"fmt"
	"sort"
)

// Deliver delivers the head message of the directed channel from -> to. It
// returns the kind of message delivered (KindTransfer or KindMarker). For a
// transfer the receiver balance is credited and the transfer is appended to
// the channel delivery log under the same lock that guards snapshot state;
// for a marker the snapshot state machine advances.
//
// An empty channel returns ErrEmptyChannel; an unknown pair returns
// ErrUnknownChannel.
func (c *Cluster) Deliver(from, to string) (DeliveryKind, error) {
	k := channelKey{from: from, to: to}
	c.mu.Lock()
	ch, ok := c.channels[k]
	if !ok {
		c.mu.Unlock()
		return "", fmt.Errorf("%w: %s", ErrUnknownChannel, k)
	}
	if len(ch.q) == 0 {
		c.mu.Unlock()
		return "", fmt.Errorf("%w: %s", ErrEmptyChannel, k)
	}
	kind, evs, err := c.deliverHeadLocked(ch)
	c.mu.Unlock()
	c.emit(evs)
	return kind, err
}

// deliverHeadLocked pops and processes the channel head. The caller holds
// c.mu. All balance updates, log appends and snapshot recording transitions
// happen atomically in this critical section.
func (c *Cluster) deliverHeadLocked(ch *channel) (DeliveryKind, []Event, error) {
	if len(ch.q) == 0 {
		return "", nil, fmt.Errorf("%w: %s", ErrEmptyChannel, ch.key)
	}
	env := ch.q[0]
	ch.q[0] = nil
	ch.q = ch.q[1:]

	switch env.kind {
	case envTransfer:
		// Credit the receiver at delivery time.
		node := c.nodes[ch.key.to]
		node.balance += env.amount
		// Record the delivered transfer in the shared per-channel log.
		// Open snapshot windows cover this entry via their [lo,hi) range;
		// no per-snapshot copy is made.
		ch.appendLog(env.amount)
		return KindTransfer, nil, nil

	case envMarker:
		evs := c.handleMarkerLocked(ch, env.snapID)
		return KindMarker, evs, nil
	default:
		return "", nil, fmt.Errorf("clsnap: unknown envelope kind %d", env.kind)
	}
}

// DrainLexicographic repeatedly delivers the head of the lexicographically
// smallest (by from, then to) non-empty channel until every channel queue is
// empty. This is the canonical "drain remaining messages in channel name
// order" driver used by the acceptance scenario. It performs the whole drain
// in one locked critical section (the manual driver is single-threaded) and
// returns the number of messages delivered, including markers.
func (c *Cluster) DrainLexicographic() (int, error) {
	c.mu.Lock()
	var allEvents []Event
	n := 0
	for {
		var pick *channel
		keys := make([]channelKey, 0, len(c.channels))
		for k := range c.channels {
			keys = append(keys, k)
		}
		sortChannelKeys(keys)
		for _, k := range keys {
			if ch := c.channels[k]; len(ch.q) > 0 {
				pick = ch
				break
			}
		}
		if pick == nil {
			break
		}
		_, evs, err := c.deliverHeadLocked(pick)
		if err != nil {
			c.mu.Unlock()
			c.emit(allEvents)
			return n, err
		}
		allEvents = append(allEvents, evs...)
		n++
	}
	c.mu.Unlock()
	c.emit(allEvents)
	return n, nil
}

// Start launches one delivery loop per node (the coroutine driver). Each
// loop waits on a sync.Cond signalled by every enqueue (Send or marker
// forwarding); no sleep/timer is used to order delivery. Channels remain
// FIFO because only the channel's target node loop pops its head.
//
// Start returns ErrAlreadyRunning if the driver is already active. Stop
// cancels the loops and waits for them to exit.
func (c *Cluster) Start(ctx context.Context) error {
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return ErrAlreadyRunning
	}
	loopCtx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	c.running = true

	names := append([]string(nil), c.nodeOrder...)
	sort.Strings(names)
	c.wg.Add(len(names))
	for _, name := range names {
		go c.nodeLoop(loopCtx, name)
	}
	c.mu.Unlock()

	// Wake all cond-waiting loops when the context is cancelled so they can
	// observe cancellation without relying on a timeout.
	go func() {
		<-loopCtx.Done()
		c.mu.Lock()
		c.cond.Broadcast()
		c.mu.Unlock()
	}()
	return nil
}

// Stop cancels the coroutine driver and blocks until every node loop has
// exited. It is safe to call once after Start.
func (c *Cluster) Stop() {
	c.mu.Lock()
	cancel := c.cancel
	c.running = false
	c.cancel = nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.wg.Wait()
}

// nodeLoop is the per-node delivery coroutine. Under the lock it picks the
// lexicographically smallest non-empty incoming channel and delivers its
// head; when all incoming channels are empty it waits on c.cond, which is
// broadcast on every enqueue.
func (c *Cluster) nodeLoop(ctx context.Context, node string) {
	defer c.wg.Done()
	for {
		c.mu.Lock()
		for {
			if ctx.Err() != nil {
				c.mu.Unlock()
				return
			}
			ch := c.pickIncomingLocked(node)
			if ch != nil {
				_, evs, err := c.deliverHeadLocked(ch)
				c.mu.Unlock()
				c.emit(evs)
				if err != nil {
					// A picked non-empty channel cannot fail; keep looping.
					continue
				}
				break
			}
			// cond.Wait releases c.mu while sleeping and reacquires it.
			c.cond.Wait()
		}
	}
}

// pickIncomingLocked returns the lexicographically smallest incoming
// channel of node with a non-empty queue, or nil. Caller holds c.mu.
func (c *Cluster) pickIncomingLocked(node string) *channel {
	for _, k := range c.incoming[node] { // already sorted
		if ch := c.channels[k]; len(ch.q) > 0 {
			return ch
		}
	}
	return nil
}
