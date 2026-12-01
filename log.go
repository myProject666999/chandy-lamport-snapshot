package snapshot

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
)

// Snapshot event categories. The Chinese words are the categories required
// by the task specification and are emitted verbatim in log lines.
const (
	EventRecord       = "记录"   // a node recorded its balance for a snapshot
	EventChannelClose = "通道关闭" // a channel stopped recording for a snapshot
	EventComplete     = "完成"   // snapshot reached a consistent cut
	EventAbort        = "作废"   // snapshot invalidated by Abort or timeout
)

// Abort reasons.
const (
	ReasonAbort   = "abort"
	ReasonTimeout = "timeout"
)

// Event is one structured snapshot lifecycle log record. Counts maps a
// channel key ("from->to") to the number of transfer messages currently
// recorded for that snapshot on that channel at the event moment. A nil
// map means no per-channel counts are attached.
type Event struct {
	Time       time.Time
	SnapshotID string
	Node       string // node name; empty for cluster-wide complete/abort events
	Category   string // one of Event* constants
	Reason     string
	Channel    string // set for EventChannelClose: the closed channel key
	Recorded   int    // set for EventChannelClose: count recorded on Channel
	Counts     map[string]int
}

// Logger receives snapshot lifecycle events. Implementations must be safe
// for concurrent use because the coroutine driver and timeout watchers emit
// from different goroutines.
type Logger interface {
	LogSnapshotEvent(Event)
}

// TextLogger is the default Logger: one key=value line per event, written to
// W. It is concurrency-safe. No message memo is ever part of an Event, so
// the secret application memo can never reach the log through this path.
type TextLogger struct {
	mu sync.Mutex
	w  io.Writer
}

// NewTextLogger writes human-readable structured lines to w.
func NewTextLogger(w io.Writer) *TextLogger {
	return &TextLogger{w: w}
}

// LogSnapshotEvent implements Logger.
func (l *TextLogger) LogSnapshotEvent(e Event) {
	l.mu.Lock()
	defer l.mu.Unlock()

	var b strings.Builder
	ts := e.Time
	if ts.IsZero() {
		ts = time.Now()
	}
	fmt.Fprintf(&b, "clsnap ts=%s snap=%s node=%s event=%s",
		ts.UTC().Format(time.RFC3339Nano), e.SnapshotID, displayNode(e.Node), e.Category)
	if e.Reason != "" {
		fmt.Fprintf(&b, " reason=%s", e.Reason)
	}
	if e.Channel != "" {
		fmt.Fprintf(&b, " channel=%s recorded=%d", e.Channel, e.Recorded)
	}
	if len(e.Counts) > 0 {
		keys := make([]string, 0, len(e.Counts))
		for k := range e.Counts {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s:%d", k, e.Counts[k]))
		}
		fmt.Fprintf(&b, " counts={%s}", strings.Join(parts, ","))
	}
	b.WriteByte('\n')
	_, _ = l.w.Write([]byte(b.String()))
}

func displayNode(node string) string {
	if node == "" {
		return "-"
	}
	return node
}

// multiLogger fans events out to several loggers.
type multiLogger struct{ loggers []Logger }

func (m multiLogger) LogSnapshotEvent(e Event) {
	for _, l := range m.loggers {
		l.LogSnapshotEvent(e)
	}
}
