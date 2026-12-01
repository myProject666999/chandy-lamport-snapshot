package snapshot

// DeliveryKind classifies the message popped from a channel head by Deliver.
type DeliveryKind string

const (
	// KindTransfer is an application transfer message (amount + memo).
	KindTransfer DeliveryKind = "transfer"
	// KindMarker is a Chandy–Lamport marker carrying a snapshot id.
	KindMarker DeliveryKind = "marker"
)

// channelKey identifies a directed channel: From -> To.
type channelKey struct {
	from string
	to   string
}

func (k channelKey) String() string { return k.from + "->" + k.to }

// envKind is the internal envelope discriminator.
type envKind int

const (
	envTransfer envKind = iota + 1
	envMarker
)

// envelope is the single message type travelling a channel. There are only
// two envelope kinds: the one application message (transfer with amount and
// memo) and the control marker. Markers and transfers share the same FIFO
// queue so markers can never overtake the transfers that preceded them.
type envelope struct {
	kind   envKind
	amount int64  // transfer only
	memo   string // transfer only; never stored in logs/snapshots/files
	snapID string // marker only, e.g. "A#1"
}

func transferEnv(amount int64, memo string) *envelope {
	return &envelope{kind: envTransfer, amount: amount, memo: memo}
}

func markerEnv(snapID string) *envelope {
	return &envelope{kind: envMarker, snapID: snapID}
}

// loggedTransfer is one delivered transfer retained in the per-channel
// delivery log. The memo is deliberately not retained: snapshots record
// amount sequences only, and logs/files/errors must never expose the memo.
type loggedTransfer struct {
	amount int64
}

// channel is a directed unbounded FIFO channel plus its append-only delivery
// log.
//
// q holds messages not yet delivered (in transit in the channel). log holds
// every delivered transfer in delivery order using monotonic absolute
// sequence indices; base is the absolute index of log[0]. Snapshot ranges
// are expressed in absolute indices, so trimming the front of the log only
// advances base and never rewrites snapshot positions.
type channel struct {
	key  channelKey
	q    []*envelope
	log  []loggedTransfer
	base int
}

func newChannel(k channelKey) *channel {
	return &channel{key: k}
}

// absLen returns the monotonic number of transfers ever delivered on this
// channel (including trimmed prefix entries).
func (ch *channel) absLen() int { return ch.base + len(ch.log) }

// appendLog records a delivered transfer and returns its absolute index.
func (ch *channel) appendLog(amount int64) int {
	idx := ch.absLen()
	ch.log = append(ch.log, loggedTransfer{amount: amount})
	return idx
}

// trimBefore drops log entries with absolute index < minAbs. It returns the
// number of entries dropped.
func (ch *channel) trimBefore(minAbs int) int {
	if minAbs <= ch.base {
		return 0
	}
	drop := minAbs - ch.base
	if drop > len(ch.log) {
		drop = len(ch.log)
	}
	ch.log = ch.log[drop:]
	ch.base += drop
	return drop
}

// logSlice returns the amounts at absolute half-open range [lo, hi).
func (ch *channel) logSlice(lo, hi int) []int64 {
	if hi < lo {
		return nil
	}
	start := lo - ch.base
	end := hi - ch.base
	if start < 0 {
		start = 0
	}
	if end > len(ch.log) {
		end = len(ch.log)
	}
	if start > end {
		return nil
	}
	out := make([]int64, 0, end-start)
	for _, e := range ch.log[start:end] {
		out = append(out, e.amount)
	}
	return out
}
