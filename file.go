package snapshot

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Snapshot file format (all lines LF-terminated in the canonical writer):
//
//	CLSNAP <version>
//	id <snapshot id>
//	node <name> <balance>
//	... (nodes sorted by name)
//	chan <from> <to> <count> [amount ...]      (version 2)
//	chan <from> <to> <total>                    (version 1)
//	... (channels sorted by from, then to)
//	crc <8 lowercase hex CRC32-IEEE of all preceding bytes>
//
// Version 1 records only the per-channel total; on read every non-empty
// version-1 channel is restored as a single message carrying that total.
const (
	snapMagic      = "CLSNAP"
	snapCRCPrefix  = "crc "
	snapIDPrefix   = "id "
	snapNodePrefix = "node "
	snapChanPrefix = "chan "

	// SnapshotVersion1 is the total-only channel encoding.
	SnapshotVersion1 = 1
	// SnapshotVersion2 is the per-message amount-sequence encoding.
	SnapshotVersion2 = 2
	// MaxSnapshotVersion is the highest file version this reader understands.
	MaxSnapshotVersion = SnapshotVersion2
)

// AtomicFS abstracts the filesystem operations needed by the atomic
// temp-file-plus-rename writer. The default implementation uses os.*;
// tests may inject a faulting implementation to exercise write failure.
type AtomicFS interface {
	CreateTemp(dir, pattern string) (TempFile, error)
	Rename(oldpath, newpath string) error
	Remove(name string) error
}

// TempFile is the writable temporary file handle surface used by AtomicFS.
type TempFile interface {
	Write(p []byte) (int, error)
	Sync() error
	Close() error
	Name() string
}

// osAtomicFS is the real filesystem AtomicFS.
type osAtomicFS struct{}

func (osAtomicFS) CreateTemp(dir, pattern string) (TempFile, error) {
	f, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	return f, nil
}

func (osAtomicFS) Rename(oldpath, newpath string) error {
	return os.Rename(oldpath, newpath)
}

func (osAtomicFS) Remove(name string) error { return os.Remove(name) }

// SerializeSnapshot renders s in the given file version. The returned bytes
// are exactly the prefix whose CRC32-IEEE is appended as the crc line; the
// crc line itself is not included in the returned prefix. Use
// RenderSnapshotFile to get the complete file bytes including the crc line.
func SerializeSnapshot(s *Snapshot, version int) ([]byte, error) {
	if s == nil {
		return nil, errors.New("clsnap: cannot serialize nil snapshot")
	}
	if version != SnapshotVersion1 && version != SnapshotVersion2 {
		return nil, fmt.Errorf("clsnap: unsupported snapshot version %d", version)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "%s %d\n", snapMagic, version)
	fmt.Fprintf(&b, "%s%s\n", snapIDPrefix, s.ID)

	nodes := append([]NodeSnapshot(nil), s.Nodes...)
	sortNodesByName(nodes)
	for _, n := range nodes {
		fmt.Fprintf(&b, "%s%s %d\n", snapNodePrefix, n.Name, n.Balance)
	}

	chans := append([]ChannelSnapshot(nil), s.Channels...)
	sortChannelsByKey(chans)
	for _, c := range chans {
		if version == SnapshotVersion2 {
			fmt.Fprintf(&b, "%s%s %s %d", snapChanPrefix, c.From, c.To, len(c.Amounts))
			for _, a := range c.Amounts {
				fmt.Fprintf(&b, " %d", a)
			}
			b.WriteByte('\n')
		} else {
			var total int64
			for _, a := range c.Amounts {
				total += a
			}
			fmt.Fprintf(&b, "%s%s %s %d\n", snapChanPrefix, c.From, c.To, total)
		}
	}
	return []byte(b.String()), nil
}

// RenderSnapshotFile returns the complete file bytes: the canonical prefix
// followed by the crc line with the CRC32-IEEE of the prefix.
func RenderSnapshotFile(s *Snapshot, version int) ([]byte, error) {
	prefix, err := SerializeSnapshot(s, version)
	if err != nil {
		return nil, err
	}
	crc := crc32.ChecksumIEEE(prefix)
	var b bytes.Buffer
	b.Write(prefix)
	fmt.Fprintf(&b, "%s%08x\n", snapCRCPrefix, crc)
	return b.Bytes(), nil
}

// WriteSnapshotFile writes s to path in version using a temporary file in
// the same directory followed by an atomic rename. Any failure removes the
// temporary file and leaves an existing target untouched.
func WriteSnapshotFile(path string, s *Snapshot, version int) error {
	data, err := RenderSnapshotFile(s, version)
	if err != nil {
		return err
	}
	return atomicWriteFile(path, data, osAtomicFS{})
}

// WriteSnapshot writes the completed snapshot id to path in the requested
// version using the cluster's configured AtomicFS (default OS filesystem).
func (c *Cluster) WriteSnapshot(id, path string, version int) error {
	snap, err := c.Result(id)
	if err != nil {
		return err
	}
	data, err := RenderSnapshotFile(snap, version)
	if err != nil {
		return err
	}
	return atomicWriteFile(path, data, c.fs)
}

// SnapshotFileBytes returns the complete canonical file bytes for id in the
// requested version (including the crc line).
func (c *Cluster) SnapshotFileBytes(id string, version int) ([]byte, error) {
	snap, err := c.Result(id)
	if err != nil {
		return nil, err
	}
	return RenderSnapshotFile(snap, version)
}

// ReadSnapshotFile reads and parses a snapshot file of either supported
// version, verifying the crc line.
func ReadSnapshotFile(path string) (*Snapshot, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("clsnap: read snapshot %q: %w", path, err)
	}
	return ParseSnapshot(data)
}

// ParseSnapshot parses snapshot file bytes of version 1 or 2.
//
// Error precedence: a header version newer than MaxSnapshotVersion returns
// *UnsupportedVersionError (wrapping ErrUnsupportedVersion) without parsing
// anything else; a missing/invalid crc line or incomplete/illegal layout
// returns an error wrapping ErrMalformedSnapshot; a bad checksum returns an
// error wrapping ErrCRCMismatch.
func ParseSnapshot(data []byte) (*Snapshot, error) {
	// --- First line: magic + version, checked before any other parsing. ---
	firstNL := bytes.IndexByte(data, '\n')
	var firstLine []byte
	if firstNL < 0 {
		firstLine = data
	} else {
		firstLine = data[:firstNL]
	}
	firstLine = bytes.TrimSuffix(firstLine, []byte{'\r'})
	version, err := parseHeaderVersion(firstLine)
	if err != nil {
		return nil, err
	}
	if version > MaxSnapshotVersion {
		return nil, &UnsupportedVersionError{Version: version, MaxSupported: MaxSnapshotVersion}
	}

	// --- Locate the final crc line and the exact preceding bytes. ---
	trimmed := bytes.TrimSuffix(data, []byte{'\n'})
	lastNL := bytes.LastIndexByte(trimmed, '\n')
	var crcLine, prefix []byte
	if lastNL < 0 {
		crcLine = trimmed
		prefix = nil
	} else {
		crcLine = trimmed[lastNL+1:]
		prefix = data[:lastNL+1]
	}
	crcLine = bytes.TrimSuffix(crcLine, []byte{'\r'})

	recorded, err := parseCRCLine(crcLine)
	if err != nil {
		return nil, err
	}
	computed := crc32.ChecksumIEEE(prefix)
	if computed != recorded {
		return nil, &crcError{got: computed, want: recorded}
	}

	// --- Parse the verified prefix. ---
	if len(prefix) == 0 {
		return nil, fmt.Errorf("%w: empty snapshot body", ErrMalformedSnapshot)
	}
	bodyLines := bytes.Split(prefix, []byte{'\n'})
	if len(bodyLines) > 0 && len(bodyLines[len(bodyLines)-1]) == 0 {
		bodyLines = bodyLines[:len(bodyLines)-1] // trailing LF after last chan line
	}
	if len(bodyLines) < 2 {
		return nil, fmt.Errorf("%w: missing id/node/channel lines", ErrMalformedSnapshot)
	}

	snap := &Snapshot{}
	seenNode := make(map[string]bool)
	seenChan := make(map[channelKey]bool)
	section := "" // "nodes" then "chans"

	for i, raw := range bodyLines {
		line := bytes.TrimSuffix(raw, []byte{'\r'})
		if len(bytes.TrimSpace(line)) == 0 {
			return nil, fmt.Errorf("%w: blank line at line %d", ErrMalformedSnapshot, i+1)
		}
		switch {
		case i == 0:
			v, err := parseHeaderVersion(line)
			if err != nil {
				return nil, err
			}
			if v != version {
				return nil, fmt.Errorf("%w: header version mismatch", ErrMalformedSnapshot)
			}
		case bytes.HasPrefix(line, []byte(snapIDPrefix)):
			snap.ID = string(bytes.TrimSpace(line[len(snapIDPrefix):]))
			if snap.ID == "" {
				return nil, fmt.Errorf("%w: empty snapshot id", ErrMalformedSnapshot)
			}
			section = "nodes"
		case bytes.HasPrefix(line, []byte(snapNodePrefix)):
			if section != "nodes" {
				return nil, fmt.Errorf("%w: node line after channel section", ErrMalformedSnapshot)
			}
			fields := strings.Fields(string(line))
			if len(fields) != 3 {
				return nil, fmt.Errorf("%w: bad node line %q", ErrMalformedSnapshot, string(line))
			}
			bal, perr := strconv.ParseInt(fields[2], 10, 64)
			if perr != nil {
				return nil, fmt.Errorf("%w: bad node balance %q", ErrMalformedSnapshot, fields[2])
			}
			name := fields[1]
			if seenNode[name] {
				return nil, fmt.Errorf("%w: duplicate node %q", ErrMalformedSnapshot, name)
			}
			seenNode[name] = true
			snap.Nodes = append(snap.Nodes, NodeSnapshot{Name: name, Balance: bal})
		case bytes.HasPrefix(line, []byte(snapChanPrefix)):
			section = "chans"
			cs, err := parseChanLine(line, version)
			if err != nil {
				return nil, err
			}
			k := channelKey{from: cs.From, to: cs.To}
			if seenChan[k] {
				return nil, fmt.Errorf("%w: duplicate channel %s", ErrMalformedSnapshot, k)
			}
			seenChan[k] = true
			snap.Channels = append(snap.Channels, cs)
		default:
			return nil, fmt.Errorf("%w: unrecognized line %q", ErrMalformedSnapshot, string(line))
		}
	}
	if snap.ID == "" {
		return nil, fmt.Errorf("%w: missing id line", ErrMalformedSnapshot)
	}
	if len(snap.Nodes) == 0 {
		return nil, fmt.Errorf("%w: no node lines", ErrMalformedSnapshot)
	}
	sortNodesByName(snap.Nodes)
	sortChannelsByKey(snap.Channels)
	return snap, nil
}

func parseHeaderVersion(line []byte) (int, error) {
	fields := strings.Fields(string(line))
	if len(fields) != 2 || fields[0] != snapMagic {
		return 0, fmt.Errorf("%w: bad header %q", ErrMalformedSnapshot, string(line))
	}
	v, err := strconv.Atoi(fields[1])
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%w: bad version %q", ErrMalformedSnapshot, fields[1])
	}
	return v, nil
}

func parseCRCLine(line []byte) (uint32, error) {
	s := string(line)
	if !strings.HasPrefix(s, snapCRCPrefix) {
		return 0, fmt.Errorf("%w: missing crc line", ErrMalformedSnapshot)
	}
	hexStr := strings.TrimSpace(s[len(snapCRCPrefix):])
	if len(hexStr) != 8 {
		return 0, fmt.Errorf("%w: crc line must carry 8 hex digits, got %q", ErrMalformedSnapshot, hexStr)
	}
	raw, err := hex.DecodeString(hexStr)
	if err != nil || len(raw) != 4 {
		return 0, fmt.Errorf("%w: bad crc hex %q", ErrMalformedSnapshot, hexStr)
	}
	return uint32(raw[0])<<24 | uint32(raw[1])<<16 | uint32(raw[2])<<8 | uint32(raw[3]), nil
}

func parseChanLine(line []byte, version int) (ChannelSnapshot, error) {
	fields := strings.Fields(string(line))
	// fields[0] == "chan"
	if len(fields) < 4 {
		return ChannelSnapshot{}, fmt.Errorf("%w: incomplete channel line %q", ErrMalformedSnapshot, string(line))
	}
	cs := ChannelSnapshot{From: fields[1], To: fields[2], Amounts: []int64{}}
	if cs.From == "" || cs.To == "" || cs.From == cs.To {
		return ChannelSnapshot{}, fmt.Errorf("%w: bad channel endpoints %q", ErrMalformedSnapshot, string(line))
	}
	switch version {
	case SnapshotVersion2:
		count, err := strconv.Atoi(fields[3])
		if err != nil || count < 0 {
			return ChannelSnapshot{}, fmt.Errorf("%w: bad message count %q", ErrMalformedSnapshot, fields[3])
		}
		if len(fields) != 4+count {
			return ChannelSnapshot{}, fmt.Errorf("%w: channel line count mismatch: declared %d, got %d amounts: %q",
				ErrMalformedSnapshot, count, len(fields)-4, string(line))
		}
		for _, f := range fields[4:] {
			a, err := strconv.ParseInt(f, 10, 64)
			if err != nil {
				return ChannelSnapshot{}, fmt.Errorf("%w: bad amount %q", ErrMalformedSnapshot, f)
			}
			cs.Amounts = append(cs.Amounts, a)
		}
	case SnapshotVersion1:
		if len(fields) != 4 {
			return ChannelSnapshot{}, fmt.Errorf("%w: version-1 channel line must be chan from to total: %q", ErrMalformedSnapshot, string(line))
		}
		total, err := strconv.ParseInt(fields[3], 10, 64)
		if err != nil {
			return ChannelSnapshot{}, fmt.Errorf("%w: bad channel total %q", ErrMalformedSnapshot, fields[3])
		}
		if total > 0 {
			// A version-1 channel restores as exactly one message equal to
			// the recorded total.
			cs.Amounts = []int64{total}
		}
	default:
		return ChannelSnapshot{}, &UnsupportedVersionError{Version: version, MaxSupported: MaxSnapshotVersion}
	}
	return cs, nil
}

// atomicWriteFile writes data to path via a temp file in the same directory
// and renames it into place. On any failure the temp file is closed and
// removed; the destination path is never touched until the rename, so an
// existing target remains byte-identical.
func atomicWriteFile(path string, data []byte, fs AtomicFS) (err error) {
	if fs == nil {
		fs = osAtomicFS{}
	}
	dir := filepath.Dir(path)
	f, err := fs.CreateTemp(dir, ".clsnap-*")
	if err != nil {
		return fmt.Errorf("%w: create temp in %q: %v", ErrWriteFailed, dir, err)
	}
	tmpName := f.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = f.Close()
			_ = fs.Remove(tmpName)
		}
	}()

	if _, err := f.Write(data); err != nil {
		return fmt.Errorf("%w: write temp %q: %v", ErrWriteFailed, tmpName, err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("%w: sync temp %q: %v", ErrWriteFailed, tmpName, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("%w: close temp %q: %v", ErrWriteFailed, tmpName, err)
	}
	if err := fs.Rename(tmpName, path); err != nil {
		return fmt.Errorf("%w: rename %q -> %q: %v", ErrWriteFailed, tmpName, path, err)
	}
	renamed = true
	return nil
}

func sortNodesByName(nodes []NodeSnapshot) {
	for i := 1; i < len(nodes); i++ {
		for j := i; j > 0 && nodes[j-1].Name > nodes[j].Name; j-- {
			nodes[j-1], nodes[j] = nodes[j], nodes[j-1]
		}
	}
}

func sortChannelsByKey(chans []ChannelSnapshot) {
	for i := 1; i < len(chans); i++ {
		for j := i; j > 0 && channelGreater(chans[j-1], chans[j]); j-- {
			chans[j-1], chans[j] = chans[j], chans[j-1]
		}
	}
}

// channelGreater reports whether a should sort after b by (from, to).
func channelGreater(a, b ChannelSnapshot) bool {
	if a.From != b.From {
		return a.From > b.From
	}
	return a.To > b.To
}
