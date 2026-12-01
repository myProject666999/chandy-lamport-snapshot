package snapshot

import (
	"sync"
	"time"
)

// Clock is the injectable time source used by snapshot timeout handling.
// The default implementation wraps the real clock; tests may inject
// *FakeClock to drive the 60s (or configured) timeout deterministically.
type Clock interface {
	Now() time.Time
	// NewTimer returns a timer that fires after d on its C channel.
	NewTimer(d time.Duration) Timer
}

// Timer is the minimal timer surface the cluster needs.
type Timer interface {
	C() <-chan time.Time
	// Stop stops the timer. It reports whether the timer was already stopped
	// or fired.
	Stop() bool
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) NewTimer(d time.Duration) Timer {
	return &realTimer{Timer: time.NewTimer(d)}
}

type realTimer struct{ *time.Timer }

func (t *realTimer) C() <-chan time.Time { return t.Timer.C }

// FakeClock is a deterministic Clock. Time only advances when Advance is
// called; timers whose deadline is reached are fired synchronously into
// their buffered channel.
type FakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

// NewFakeClock returns a FakeClock set to start.
func NewFakeClock(start time.Time) *FakeClock {
	return &FakeClock{now: start}
}

// Now returns the fake current time.
func (f *FakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// NewTimer registers a fake timer.
func (f *FakeClock) NewTimer(d time.Duration) Timer {
	f.mu.Lock()
	ft := &fakeTimer{at: f.now.Add(d), ch: make(chan time.Time, 1), clock: f}
	f.timers = append(f.timers, ft)
	f.mu.Unlock()
	return ft
}

// Advance moves the clock forward by d and fires every timer due at or
// before the new time. Timer callbacks (the snapshot timeout watcher) run
// in their own goroutine and observe the fired channel.
func (f *FakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	f.now = f.now.Add(d)
	var due []*fakeTimer
	kept := f.timers[:0]
	for _, t := range f.timers {
		if !t.stopped && !t.fired && !t.at.After(f.now) {
			t.fired = true
			due = append(due, t)
		} else {
			kept = append(kept, t)
		}
	}
	f.timers = kept
	now := f.now
	f.mu.Unlock()
	for _, t := range due {
		select {
		case t.ch <- now:
		default:
		}
	}
}

type fakeTimer struct {
	at      time.Time
	ch      chan time.Time
	clock   *FakeClock
	stopped bool
	fired   bool
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }

// Stop removes a pending fake timer. All timer state is guarded by the
// owning FakeClock.mu so Advance and Stop cannot race.
func (t *fakeTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if t.fired || t.stopped {
		return false
	}
	t.stopped = true
	for i, x := range t.clock.timers {
		if x == t {
			t.clock.timers = append(t.clock.timers[:i], t.clock.timers[i+1:]...)
			break
		}
	}
	return true
}
