// Package snapshot implements an in-process simulation of a small payment
// network with单向 FIFO channels and Chandy–Lamport marker snapshots.
//
// A Cluster owns named nodes (balances) and directed, unbounded, FIFO
// channels. Transfers are debited at Send time and credited when the channel
// head is delivered; marker messages carry a snapshot id (for example
// "A#1") and implement the Chandy–Lamport cut. Several snapshots may be open
// at the same time.
//
// Every mutation of a node balance and of any snapshot recording state
// happens while holding Cluster.mu; the manual Deliver path and the
// per-node coroutine driver share the same locked delivery routine.
package snapshot

import (
	"errors"
	"fmt"
)

// Sentinel errors. Callers should use errors.Is; the richer typed errors
// (UnreachableError, UnsupportedVersionError) also carry structured data.
var (
	// ErrUnreachable is returned by StartSnapshot when some nodes cannot be
	// reached from the initiator along directed channels. The offending
	// node names are available via *UnreachableError.
	ErrUnreachable = errors.New("clsnap: some nodes are unreachable from the initiator")

	// ErrAborted is returned by Result/WaitSnapshot for a snapshot that was
	// invalidated by Abort or by the injected clock timeout.
	ErrAborted = errors.New("clsnap: snapshot aborted")

	// ErrAlreadyDone is returned by Abort when the snapshot already completed;
	// its result is retained and is not released.
	ErrAlreadyDone = errors.New("clsnap: snapshot already completed")

	// ErrUnsupportedVersion is returned by the snapshot file reader when the
	// file version is higher than this library knows. The file version is on
	// *UnsupportedVersionError and no content is parsed.
	ErrUnsupportedVersion = errors.New("clsnap: unsupported snapshot file version")

	// ErrInsufficientFunds is returned by Send when the sender balance is
	// smaller than the transfer amount; nothing is debited or enqueued.
	ErrInsufficientFunds = errors.New("clsnap: insufficient balance")

	// ErrInvalidAmount is returned by Send for non-positive amounts.
	ErrInvalidAmount = errors.New("clsnap: invalid transfer amount")

	// ErrDuplicateNode is returned by AddNode for a name already in use.
	ErrDuplicateNode = errors.New("clsnap: duplicate node name")

	// ErrUnknownNode is returned when an operation names a node that does
	// not exist.
	ErrUnknownNode = errors.New("clsnap: unknown node")

	// ErrSelfLoop is returned by AddChannel when from == to.
	ErrSelfLoop = errors.New("clsnap: self-loop channels are not allowed")

	// ErrDuplicateChannel is returned by AddChannel when the same ordered
	// (from,to) pair already exists.
	ErrDuplicateChannel = errors.New("clsnap: duplicate directed channel")

	// ErrUnknownChannel is returned by Deliver/Drain helpers for a pair that
	// has no channel.
	ErrUnknownChannel = errors.New("clsnap: unknown channel")

	// ErrEmptyChannel is returned by Deliver when the named channel has no
	// message at its head.
	ErrEmptyChannel = errors.New("clsnap: channel is empty")

	// ErrSnapshotNotFound is returned when an id is unknown.
	ErrSnapshotNotFound = errors.New("clsnap: unknown snapshot id")

	// ErrSnapshotPending is returned by Result while a snapshot is still in
	// progress (use WaitSnapshot to block until it terminates).
	ErrSnapshotPending = errors.New("clsnap: snapshot not complete yet")

	// ErrAlreadyRunning is returned by Start when the coroutine driver is
	// already running.
	ErrAlreadyRunning = errors.New("clsnap: delivery driver already running")

	// ErrMalformedSnapshot covers a snapshot file that is missing the crc
	// line, has an incomplete/illegal line layout or cannot be parsed.
	ErrMalformedSnapshot = errors.New("clsnap: malformed snapshot file")

	// ErrCRCMismatch is returned when the CRC32(IEEE) recorded in the crc
	// line does not match the bytes preceding it.
	ErrCRCMismatch = errors.New("clsnap: snapshot crc32 mismatch")

	// ErrWriteFailed wraps an injected/OS failure while atomically writing a
	// snapshot file.
	ErrWriteFailed = errors.New("clsnap: snapshot write failed")
)

// UnreachableError lists the nodes that could not be reached from the
// initiator. The list is sorted by node name for deterministic output.
type UnreachableError struct {
	Initiator string
	Nodes     []string
}

func (e *UnreachableError) Error() string {
	return fmt.Sprintf("%s: initiator %q cannot reach nodes %v", ErrUnreachable, e.Initiator, e.Nodes)
}

// Is makes errors.Is(err, ErrUnreachable) true.
func (e *UnreachableError) Is(target error) bool { return target == ErrUnreachable }

// UnsupportedVersionError reports the version found in a snapshot file and
// the highest version this reader understands.
type UnsupportedVersionError struct {
	Version      int
	MaxSupported int
}

func (e *UnsupportedVersionError) Error() string {
	return fmt.Sprintf("%s: file version %d (reader supports up to %d)",
		ErrUnsupportedVersion, e.Version, e.MaxSupported)
}

// Is makes errors.Is(err, ErrUnsupportedVersion) true.
func (e *UnsupportedVersionError) Is(target error) bool { return target == ErrUnsupportedVersion }

// crcError is a typed checksum failure.
type crcError struct{ got, want uint32 }

func (e *crcError) Error() string {
	return fmt.Sprintf("%s: recorded %08x, computed %08x", ErrCRCMismatch, e.got, e.want)
}

func (e *crcError) Is(target error) bool { return target == ErrCRCMismatch }
