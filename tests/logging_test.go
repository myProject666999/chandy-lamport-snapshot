package snapshot_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	snapshot "chandy-lamport-snapshot"
)

// TestClsnapLoggingContentAndSecretRedaction runs the whole acceptance flow
// with the secret memo attached to the A->B 10 transfer and asserts the
// required log fields/categories are present while the memo never appears in
// logs, snapshot files or error text.
func TestClsnapLoggingContentAndSecretRedaction(t *testing.T) {
	var logBuf bytes.Buffer
	c := newMeshCluster(t, &logBuf)
	// The secret-memo transfer is the first A->B 10; it is delivered early
	// and its amount is part of B's recorded balance 91.
	driveScriptThroughMarkers(t, c, true)
	mustSend(t, c, "B", "A", 2, secretMemo) // also carry the memo on a later send
	if _, err := c.DrainLexicographic(); err != nil {
		t.Fatal(err)
	}

	logs := logBuf.String()
	for _, want := range []string{
		"snap=A#1",
		"node=A", "node=B", "node=C",
		"event=记录",
		"event=通道关闭",
		"event=完成",
		"channel=B->A recorded=1",
		"counts={",
		"B->A:1",
		"B->C:1",
		"C->B:1",
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("log output missing %q\nfull logs:\n%s", want, logs)
		}
	}
	if strings.Contains(logs, secretMemo) {
		t.Errorf("secret memo leaked into logs:\n%s", logs)
	}

	// Snapshot files (both versions) must not contain the memo.
	dir := t.TempDir()
	for _, v := range []int{snapshot.SnapshotVersion1, snapshot.SnapshotVersion2} {
		path := filepath.Join(dir, "a1.clsnAP")
		if err := c.WriteSnapshot("A#1", path, v); err != nil {
			t.Fatalf("WriteSnapshot v%d: %v", v, err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte(secretMemo)) {
			t.Errorf("secret memo leaked into v%d snapshot file", v)
		}
		// The v2 file is still byte-exact even with memos in flight.
		if v == snapshot.SnapshotVersion2 && string(data) != expectedV2File {
			t.Errorf("v2 file with memos differs from oracle bytes")
		}
	}

	// Error text must not echo the memo either.
	c2 := snapshot.NewCluster()
	if err := c2.AddNode("A", 1); err != nil {
		t.Fatal(err)
	}
	if err := c2.AddNode("B", 1); err != nil {
		t.Fatal(err)
	}
	if err := c2.AddChannel("A", "B"); err != nil {
		t.Fatal(err)
	}
	err := c2.Send("A", "B", 999, secretMemo)
	if err == nil {
		t.Fatal("expected insufficient funds error")
	}
	if strings.Contains(err.Error(), secretMemo) {
		t.Errorf("secret memo leaked into error text: %v", err)
	}

	// The secret transfer's amount did flow into the recorded cut.
	res, err := c.Result("A#1")
	if err != nil {
		t.Fatal(err)
	}
	assertSnapshotBalance(t, res, "B", 91)
}

// TestClsnapAbortLogCategory checks the 作废 category is emitted by Abort.
func TestClsnapAbortLogCategory(t *testing.T) {
	var buf bytes.Buffer
	c := newMeshCluster(t, &buf)
	id, err := c.StartSnapshot("A")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Abort(id); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "snap="+id) {
		t.Errorf("abort log missing snapshot id %s:\n%s", id, buf.String())
	}
	if !strings.Contains(buf.String(), "event=作废") {
		t.Errorf("abort log missing 作废 category:\n%s", buf.String())
	}
}
