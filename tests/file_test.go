package snapshot_test

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	snapshot "chandy-lamport-snapshot"
)

// crcHex computes the 8-digit lowercase CRC32-IEEE hex used by files.
func crcHex(b []byte) string {
	return fmt.Sprintf("%08x", crc32.ChecksumIEEE(b))
}

// buildFileWithCRC assembles prefix + crc line with a correct checksum.
func buildFileWithCRC(prefix string) []byte {
	return []byte(prefix + "crc " + crcHex([]byte(prefix)) + "\n")
}

func TestClsnapParseOracleFiles(t *testing.T) {
	v2, err := snapshot.ParseSnapshot([]byte(expectedV2File))
	if err != nil {
		t.Fatalf("ParseSnapshot v2 oracle: %v", err)
	}
	if v2.ID != "A#1" {
		t.Errorf("id = %q", v2.ID)
	}
	assertSnapshotBalance(t, v2, "A", 85)
	assertSnapshotBalance(t, v2, "B", 91)
	assertSnapshotBalance(t, v2, "C", 95)
	assertChannelAmounts(t, v2, "B", "A", []int64{20})
	assertChannelAmounts(t, v2, "B", "C", []int64{6})
	assertChannelAmounts(t, v2, "C", "B", []int64{3})
	if len(v2.Channels) != 6 {
		t.Errorf("channel lines = %d, want 6 (all channels)", len(v2.Channels))
	}

	v1, err := snapshot.ParseSnapshot([]byte(expectedV1File))
	if err != nil {
		t.Fatalf("ParseSnapshot v1 oracle: %v", err)
	}
	// Version 1 collapses each channel to one message equal to the total.
	assertChannelAmounts(t, v1, "B", "A", []int64{20})
	assertChannelAmounts(t, v1, "B", "C", []int64{6})
	assertChannelAmounts(t, v1, "C", "B", []int64{3})

	// A version-1 channel whose total is the sum of several messages is
	// restored as exactly one message carrying that total.
	multiV1 := string(buildFileWithCRC(
		"CLSNAP 1\nid X#1\nnode A 10\nnode B 20\nchan A B 30\n"))
	parsedMulti, err := snapshot.ParseSnapshot([]byte(multiV1))
	if err != nil {
		t.Fatalf("ParseSnapshot multi-total v1: %v", err)
	}
	assertChannelAmounts(t, parsedMulti, "A", "B", []int64{30})
}

func TestClsnapReaderVersionAndLayoutErrors(t *testing.T) {
	// Higher version: typed error carries the file version and nothing is
	// parsed (garbage body is tolerated because version check comes first).
	high := []byte("CLSNAP 3\nthis is not parsed at all\n")
	_, err := snapshot.ParseSnapshot(high)
	if !errors.Is(err, snapshot.ErrUnsupportedVersion) {
		t.Fatalf("v3 err = %v, want ErrUnsupportedVersion", err)
	}
	var uv *snapshot.UnsupportedVersionError
	if !errors.As(err, &uv) || uv.Version != 3 || uv.MaxSupported != 2 {
		t.Fatalf("UnsupportedVersionError = %#v", err)
	}
	if !strings.Contains(err.Error(), "3") {
		t.Errorf("error text should carry file version: %v", err)
	}

	// Bad magic.
	if _, err := snapshot.ParseSnapshot([]byte("NOPE 2\n")); !errors.Is(err, snapshot.ErrMalformedSnapshot) {
		t.Errorf("bad magic err = %v, want ErrMalformedSnapshot", err)
	}

	// Missing crc line (otherwise complete prefix).
	noCRC := strings.SplitN(expectedV2File, "crc ", 2)[0]
	if _, err := snapshot.ParseSnapshot([]byte(noCRC)); !errors.Is(err, snapshot.ErrMalformedSnapshot) {
		t.Errorf("missing crc err = %v, want ErrMalformedSnapshot", err)
	}

	// Incomplete line count: a channel line declares one amount but none
	// follows, wrapped with a valid crc so the structural error is reached.
	incomplete := "CLSNAP 2\nid A#1\nnode A 85\nnode B 91\nnode C 95\nchan A B 1\n"
	if _, err := snapshot.ParseSnapshot(buildFileWithCRC(incomplete)); !errors.Is(err, snapshot.ErrMalformedSnapshot) {
		t.Errorf("incomplete channel line err = %v, want ErrMalformedSnapshot", err)
	}
	// A header/id/node-only body with a valid crc parses as a topology with
	// no channels (nodes-only clusters are legal); a body missing the id line
	// is malformed.
	missingID := buildFileWithCRC("CLSNAP 2\nnode A 85\n")
	if _, err := snapshot.ParseSnapshot(missingID); !errors.Is(err, snapshot.ErrMalformedSnapshot) {
		t.Errorf("missing id line err = %v, want ErrMalformedSnapshot", err)
	}

	// Bad crc hex.
	badHex := strings.Replace(expectedV2File, "crc ed7e69b6", "crc zzzzzzzz", 1)
	if _, err := snapshot.ParseSnapshot([]byte(badHex)); !errors.Is(err, snapshot.ErrMalformedSnapshot) {
		t.Errorf("bad crc hex err = %v, want ErrMalformedSnapshot", err)
	}

	// Checksum mismatch: mutate a balance without updating the crc line.
	tampered := strings.Replace(expectedV2File, "node A 85", "node A 86", 1)
	if _, err := snapshot.ParseSnapshot([]byte(tampered)); !errors.Is(err, snapshot.ErrCRCMismatch) {
		t.Errorf("tampered err = %v, want ErrCRCMismatch", err)
	}

	// Count/amount mismatch in a version-2 channel line.
	badCount := strings.Replace(expectedV2File, "chan B A 1 20", "chan B A 2 20", 1)
	// Recompute a valid crc over the mutated prefix so the failure is the
	// structural one, not the checksum.
	prefix := strings.SplitN(badCount, "crc ", 2)[0]
	badCount = prefix + "crc " + crcHex([]byte(prefix)) + "\n"
	if _, err := snapshot.ParseSnapshot([]byte(badCount)); !errors.Is(err, snapshot.ErrMalformedSnapshot) {
		t.Errorf("count mismatch err = %v, want ErrMalformedSnapshot", err)
	}
}

func TestClsnapAtomicWriteFailureInjection(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "snap.clsnAP")
	original := []byte("ORIGINAL-TARGET-CONTENT\n")
	if err := os.WriteFile(target, original, 0o600); err != nil {
		t.Fatal(err)
	}

	// --- Fault at Write: target stays, temp removed, rename never happens. ---
	fs := &fakeAtomicFS{writeFail: true}
	c := newMeshCluster(t, nil, snapshot.WithAtomicFS(fs))
	driveScriptThroughMarkers(t, c, false)
	mustSend(t, c, "B", "A", 2, "")
	if _, err := c.DrainLexicographic(); err != nil {
		t.Fatal(err)
	}

	err := c.WriteSnapshot("A#1", target, snapshot.SnapshotVersion2)
	if !errors.Is(err, snapshot.ErrWriteFailed) {
		t.Fatalf("WriteSnapshot with injected fault err = %v, want ErrWriteFailed", err)
	}
	got, rerr := os.ReadFile(target)
	if rerr != nil {
		t.Fatal(rerr)
	}
	if !bytes.Equal(got, original) {
		t.Errorf("target changed after write failure:\n got %q\nwant %q", got, original)
	}
	if len(fs.renames) != 0 {
		t.Errorf("rename attempted %v despite write failure", fs.renames)
	}
	if len(fs.removed) != 1 {
		t.Errorf("temp cleanup removals = %v, want exactly 1", fs.removed)
	}
	if fs.tempName == "" || fs.removed[0] != fs.tempName {
		t.Errorf("removed %v, want temp %q", fs.removed, fs.tempName)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Errorf("directory entries after failed write = %d (%v), want only target", len(entries), entryNames(entries))
	}

	// --- Fault at Rename: temp also cleaned up, target untouched. ---
	fs2 := &fakeAtomicFS{renameFail: true}
	c2 := newMeshCluster(t, nil, snapshot.WithAtomicFS(fs2))
	driveScriptThroughMarkers(t, c2, false)
	mustSend(t, c2, "B", "A", 2, "")
	if _, err := c2.DrainLexicographic(); err != nil {
		t.Fatal(err)
	}
	err = c2.WriteSnapshot("A#1", target, snapshot.SnapshotVersion2)
	if !errors.Is(err, snapshot.ErrWriteFailed) {
		t.Fatalf("rename-fault err = %v, want ErrWriteFailed", err)
	}
	got, _ = os.ReadFile(target)
	if !bytes.Equal(got, original) {
		t.Errorf("target changed after rename failure")
	}
	if len(fs2.removed) != 1 {
		t.Errorf("rename-fault cleanup removals = %v, want 1", fs2.removed)
	}

	// --- The same completed result can still be written through the real FS. ---
	res, err := c.Result("A#1")
	if err != nil {
		t.Fatal(err)
	}
	realTarget := filepath.Join(dir, "real.clsnAP")
	if err := snapshot.WriteSnapshotFile(realTarget, res, snapshot.SnapshotVersion2); err != nil {
		t.Fatalf("package WriteSnapshotFile after injection: %v", err)
	}
	data, err := os.ReadFile(realTarget)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != expectedV2File {
		t.Errorf("real write after injection not byte-exact")
	}
}

func TestClsnapRealAtomicWriteRoundTrip(t *testing.T) {
	dir := t.TempDir()
	c := newMeshCluster(t, nil)
	driveScriptThroughMarkers(t, c, true) // secret memo on A->B 10
	mustSend(t, c, "B", "A", 2, "")
	if _, err := c.DrainLexicographic(); err != nil {
		t.Fatal(err)
	}

	// First write v1 over a non-existent path, then v2 over it (rename replaces).
	path := filepath.Join(dir, "A1.clsnAP")
	res, err := c.Result("A#1")
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshot.WriteSnapshotFile(path, res, snapshot.SnapshotVersion1); err != nil {
		t.Fatal(err)
	}
	if err := snapshot.WriteSnapshotFile(path, res, snapshot.SnapshotVersion2); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != expectedV2File {
		t.Errorf("overwritten file not byte-exact v2")
	}
	// No temp files left behind.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".clsnap-") {
			t.Errorf("leftover temp file %s", e.Name())
		}
	}
	read, err := snapshot.ReadSnapshotFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if read.Total() != 300 {
		t.Errorf("round-tripped total = %d, want 300", read.Total())
	}

	// Writing an unknown version is an error and creates nothing.
	bad := filepath.Join(dir, "bad.clsnAP")
	if err := snapshot.WriteSnapshotFile(bad, res, 9); err == nil {
		t.Error("WriteSnapshotFile version 9 expected error")
	}
	if _, err := os.Stat(bad); !os.IsNotExist(err) {
		t.Errorf("bad-version write should not create file, stat err=%v", err)
	}
}

func TestClsnapRestoreAcceptance(t *testing.T) {
	// Restore from the in-memory A#1 result of the exact script.
	c := newMeshCluster(t, nil)
	driveScriptThroughMarkers(t, c, false)
	mustSend(t, c, "B", "A", 2, "")
	if _, err := c.DrainLexicographic(); err != nil {
		t.Fatal(err)
	}
	a1, err := c.Result("A#1")
	if err != nil {
		t.Fatal(err)
	}

	rc := snapshot.Restore(a1)
	assertBalance(t, rc, "A", 85)
	assertBalance(t, rc, "B", 91)
	assertBalance(t, rc, "C", 95)
	if n := rc.QueueLength("B", "A"); n != 1 {
		t.Errorf("restored B->A queue = %d messages, want 1", n)
	}
	if n := rc.QueueLength("B", "C"); n != 1 {
		t.Errorf("restored B->C queue = %d, want 1", n)
	}
	if n := rc.QueueLength("C", "B"); n != 1 {
		t.Errorf("restored C->B queue = %d, want 1", n)
	}

	n, err := rc.DrainLexicographic()
	if err != nil {
		t.Fatalf("restore drain: %v", err)
	}
	if n != 3 {
		t.Errorf("restored drain delivered %d transfers, want 3", n)
	}
	assertAllQueuesEmpty(t, rc)
	assertBalance(t, rc, "A", 105)
	assertBalance(t, rc, "B", 94)
	assertBalance(t, rc, "C", 101)

	// Restore from the byte-exact version-2 oracle file as well.
	parsed, err := snapshot.ParseSnapshot([]byte(expectedV2File))
	if err != nil {
		t.Fatal(err)
	}
	rc2 := snapshot.Restore(parsed)
	if _, err := rc2.DrainLexicographic(); err != nil {
		t.Fatal(err)
	}
	assertBalance(t, rc2, "A", 105)
	assertBalance(t, rc2, "B", 94)
	assertBalance(t, rc2, "C", 101)

	// Version-1 file restores one total message per non-empty channel; the
	// post-drain balances are identical because each channel had one transfer.
	p1, err := snapshot.ParseSnapshot([]byte(expectedV1File))
	if err != nil {
		t.Fatal(err)
	}
	rc3 := snapshot.Restore(p1)
	if _, err := rc3.DrainLexicographic(); err != nil {
		t.Fatal(err)
	}
	assertBalance(t, rc3, "A", 105)
	assertBalance(t, rc3, "B", 94)
	assertBalance(t, rc3, "C", 101)
}

// ---- fault-injection filesystem ----

type fakeAtomicFS struct {
	writeFail  bool
	renameFail bool
	tempName   string
	removed    []string
	renames    [][2]string
}

type fakeTempFile struct {
	name      string
	writeFail bool
}

func (f *fakeTempFile) Write(p []byte) (int, error) {
	if f.writeFail {
		return 0, errors.New("injected write failure")
	}
	return len(p), nil
}
func (f *fakeTempFile) Sync() error  { return nil }
func (f *fakeTempFile) Close() error { return nil }
func (f *fakeTempFile) Name() string { return f.name }

func (fs *fakeAtomicFS) CreateTemp(dir, pattern string) (snapshot.TempFile, error) {
	fs.tempName = filepath.Join(dir, ".clsnap-fake-tmp")
	return &fakeTempFile{name: fs.tempName, writeFail: fs.writeFail}, nil
}
func (fs *fakeAtomicFS) Rename(oldpath, newpath string) error {
	fs.renames = append(fs.renames, [2]string{oldpath, newpath})
	if fs.renameFail {
		return errors.New("injected rename failure")
	}
	return os.Rename(oldpath, newpath)
}
func (fs *fakeAtomicFS) Remove(name string) error {
	fs.removed = append(fs.removed, name)
	return os.Remove(name)
}

func entryNames(es []os.DirEntry) []string {
	out := make([]string, len(es))
	for i, e := range es {
		out[i] = e.Name()
	}
	return out
}
