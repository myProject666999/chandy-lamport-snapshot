package snapshot

import (
	"context"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"time"
)

// DefaultSnapshotTimeout is the timeout used when no explicit timeout is
// configured. A snapshot that has not reached a consistent cut by then is
// aborted and its recording state is released.
const DefaultSnapshotTimeout = 60 * time.Second

// options configures a Cluster.
type options struct {
	clock   Clock
	timeout time.Duration
	logger  Logger
	fs      AtomicFS
}

// Option configures a Cluster created with NewCluster.
type Option func(*options)

// WithClock injects the time source used for snapshot timeouts (for example
// *FakeClock in deterministic tests).
func WithClock(c Clock) Option {
	return func(o *options) {
		if c != nil {
			o.clock = c
		}
	}
}

// WithSnapshotTimeout sets the snapshot abort timeout. A zero duration keeps
// the default (60s); a negative duration disables the timeout entirely.
func WithSnapshotTimeout(d time.Duration) Option {
	return func(o *options) {
		if d == 0 {
			d = DefaultSnapshotTimeout
		}
		o.timeout = d
	}
}

// WithLogOutput installs the default text logger writing to w.
func WithLogOutput(w io.Writer) Option {
	return func(o *options) {
		if w != nil {
			o.logger = NewTextLogger(w)
		}
	}
}

// WithLogger installs a custom event logger.
func WithLogger(l Logger) Option {
	return func(o *options) {
		if l != nil {
			o.logger = l
		}
	}
}

// WithAtomicFS injects the filesystem used by Cluster.WriteSnapshot for the
// temp-file-plus-rename atomic write (useful for write-failure injection).
func WithAtomicFS(fs AtomicFS) Option {
	return func(o *options) {
		if fs != nil {
			o.fs = fs
		}
	}
}

// nodeState is the mutable per-node state. Balance is always touched under
// Cluster.mu.
type nodeState struct {
	name    string
	balance int64
}

// Cluster is the in-process simulation: nodes, directed FIFO channels and
// concurrent snapshots. The zero value is not usable; construct with
// NewCluster.
type Cluster struct {
	mu   sync.Mutex
	cond *sync.Cond

	clock   Clock
	timeout time.Duration
	logger  Logger
	fs      AtomicFS

	nodes     map[string]*nodeState
	nodeOrder []string // insertion order; sorted views are produced on demand

	channels map[channelKey]*channel
	// outgoing[node] / incoming[node] hold channel keys, kept sorted.
	outgoing map[string][]channelKey
	incoming map[string][]channelKey

	// seq[initiator] is the per-initiator snapshot sequence counter starting
	// at 0; the first successful snapshot from A is A#1. Counters are never
	// rolled back (unreachable starts do not increment; abort does not reuse).
	seq map[string]int

	// snaps holds every snapshot id ever created, including completed and
	// aborted tombstones (so Result keeps returning the retained result and
	// late markers for aborted ids are silently consumed).
	snaps map[string]*snapState

	// Coroutine driver state.
	running bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewCluster builds an empty cluster. Apply Option values to override the
// clock, timeout, logger or file system.
func NewCluster(opts ...Option) *Cluster {
	o := options{
		clock:   realClock{},
		timeout: DefaultSnapshotTimeout,
		logger:  NewTextLogger(os.Stderr),
		fs:      osAtomicFS{},
	}
	for _, opt := range opts {
		opt(&o)
	}
	c := &Cluster{
		clock:    o.clock,
		timeout:  o.timeout,
		logger:   o.logger,
		fs:       o.fs,
		nodes:    make(map[string]*nodeState),
		channels: make(map[channelKey]*channel),
		outgoing: make(map[string][]channelKey),
		incoming: make(map[string][]channelKey),
		seq:      make(map[string]int),
		snaps:    make(map[string]*snapState),
	}
	c.cond = sync.NewCond(&c.mu)
	return c
}

// AddNode registers a node with the given initial balance. Duplicate names
// are rejected.
func (c *Cluster) AddNode(name string, initialBalance int64) error {
	if name == "" {
		return fmt.Errorf("%w: empty node name", ErrUnknownNode)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.nodes[name]; exists {
		return fmt.Errorf("%w: %q", ErrDuplicateNode, name)
	}
	c.nodes[name] = &nodeState{name: name, balance: initialBalance}
	c.nodeOrder = append(c.nodeOrder, name)
	c.outgoing[name] = nil
	c.incoming[name] = nil
	return nil
}

// AddChannel adds a directed FIFO channel from to to. Self-loops and
// duplicate ordered pairs are rejected; both directions between the same
// pair of nodes are distinct and allowed. The endpoints must exist.
//
// Validation errors are returned before the simulation starts (the setup
// phase); no channel state is changed on error.
func (c *Cluster) AddChannel(from, to string) error {
	if from == "" || to == "" {
		return fmt.Errorf("%w: empty endpoint", ErrUnknownNode)
	}
	if from == to {
		return fmt.Errorf("%w: %q", ErrSelfLoop, from)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.nodes[from]; !ok {
		return fmt.Errorf("%w: channel %s->%s references unknown node %q", ErrUnknownNode, from, to, from)
	}
	if _, ok := c.nodes[to]; !ok {
		return fmt.Errorf("%w: channel %s->%s references unknown node %q", ErrUnknownNode, from, to, to)
	}
	k := channelKey{from: from, to: to}
	if _, exists := c.channels[k]; exists {
		return fmt.Errorf("%w: %s", ErrDuplicateChannel, k)
	}
	ch := newChannel(k)
	c.channels[k] = ch
	c.outgoing[from] = appendSortedKey(c.outgoing[from], k)
	c.incoming[to] = appendSortedKey(c.incoming[to], k)
	return nil
}

func appendSortedKey(keys []channelKey, k channelKey) []channelKey {
	keys = append(keys, k)
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].from != keys[j].from {
			return keys[i].from < keys[j].from
		}
		return keys[i].to < keys[j].to
	})
	return keys
}

// Send performs a transfer from -> to carrying amount and a memo. The
// sender is debited immediately and the transfer envelope is appended to
// the tail of the channel. If the amount is non-positive or the balance is
// insufficient, an error is returned and neither the balance nor the
// channel changes.
//
// The memo is application data only: it travels inside the queued envelope
// until delivery and is never copied into delivery logs, snapshots, files or
// log events.
func (c *Cluster) Send(from, to string, amount int64, memo string) error {
	if amount <= 0 {
		return fmt.Errorf("%w: %d", ErrInvalidAmount, amount)
	}
	k := channelKey{from: from, to: to}
	c.mu.Lock()
	defer c.mu.Unlock()
	fromNode, ok := c.nodes[from]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownNode, from)
	}
	if _, ok := c.nodes[to]; !ok {
		return fmt.Errorf("%w: %q", ErrUnknownNode, to)
	}
	ch, ok := c.channels[k]
	if !ok {
		return fmt.Errorf("%w: %s", ErrUnknownChannel, k)
	}
	if fromNode.balance < amount {
		return fmt.Errorf("%w: node %q balance %d < amount %d",
			ErrInsufficientFunds, from, fromNode.balance, amount)
	}
	// Single atomic critical section: balance mutation and channel enqueue
	// (and, in the delivery path, all snapshot recording updates) share c.mu.
	fromNode.balance -= amount
	c.enqueueLocked(ch, transferEnv(amount, memo))
	return nil
}

// Balance returns the current live balance of a node.
func (c *Cluster) Balance(name string) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.nodes[name]
	if !ok {
		return 0, fmt.Errorf("%w: %q", ErrUnknownNode, name)
	}
	return n.balance, nil
}

// NodeNames returns all node names sorted lexicographically.
func (c *Cluster) NodeNames() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.nodeOrder))
	out = append(out, c.nodeOrder...)
	sort.Strings(out)
	return out
}

// ChannelKeys returns all directed channel keys sorted by (from, to).
func (c *Cluster) ChannelKeys() [][2]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys := make([]channelKey, 0, len(c.channels))
	for k := range c.channels {
		keys = append(keys, k)
	}
	sortChannelKeys(keys)
	out := make([][2]string, len(keys))
	for i, k := range keys {
		out[i] = [2]string{k.from, k.to}
	}
	return out
}

// QueueLength returns the number of undelivered messages currently queued
// in the channel (including markers).
func (c *Cluster) QueueLength(from, to string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch, ok := c.channels[channelKey{from: from, to: to}]
	if !ok {
		return -1
	}
	return len(ch.q)
}

// DeliveryLogLen returns the number of transfer entries currently retained in
// the channel's delivery log after trimming. It is primarily an observability
// hook for the log-retention/trim policy.
func (c *Cluster) DeliveryLogLen(from, to string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch, ok := c.channels[channelKey{from: from, to: to}]
	if !ok {
		return -1
	}
	return len(ch.log)
}

func sortChannelKeys(keys []channelKey) {
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].from != keys[j].from {
			return keys[i].from < keys[j].from
		}
		return keys[i].to < keys[j].to
	})
}

// enqueueLocked appends an envelope and wakes every coroutine driver loop.
// Caller holds c.mu.
func (c *Cluster) enqueueLocked(ch *channel, env *envelope) {
	ch.q = append(ch.q, env)
	c.cond.Broadcast()
}

// emit delivers events to the configured logger outside the lock.
func (c *Cluster) emit(evs []Event) {
	if c.logger == nil {
		return
	}
	for _, e := range evs {
		if e.Time.IsZero() {
			e.Time = c.clock.Now()
		}
		c.logger.LogSnapshotEvent(e)
	}
}
