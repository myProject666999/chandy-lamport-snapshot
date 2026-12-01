// Command clsnapdemo runs the exact acceptance scenario from the task
// specification against the snapshot library and prints the byte-exact
// version-1/version-2 snapshot files (with their CRC32 lines) plus the
// post-drain balances. It is a stdlib-only smoke demonstration:
//
//	go run ./cmd/clsnapdemo
package main

import (
	"fmt"
	"io"

	snapshot "chandy-lamport-snapshot"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	c := snapshot.NewCluster(snapshot.WithLogOutput(io.Discard))
	for _, n := range []string{"A", "B", "C"} {
		must(c.AddNode(n, 100))
	}
	for _, f := range []string{"A", "B", "C"} {
		for _, to := range []string{"A", "B", "C"} {
			if f != to {
				must(c.AddChannel(f, to))
			}
		}
	}

	// The prescribed opening sequence.
	must(c.Send("A", "B", 10, "secret-memo-77"))
	must(c.Send("A", "C", 5, ""))
	must(c.Send("B", "A", 20, ""))
	must(c.Send("C", "B", 7, ""))

	id, err := c.StartSnapshot("A")
	must(err)
	if id != "A#1" {
		panic("unexpected id " + id)
	}
	must(c.Send("A", "C", 9, ""))

	_, err = c.Deliver("B", "A")
	must(err)
	_, err = c.Deliver("A", "B")
	must(err)
	_, err = c.Deliver("C", "B")
	must(err)

	must(c.Send("C", "B", 3, ""))
	must(c.Send("B", "C", 6, ""))

	_, err = c.Deliver("A", "B") // marker reaches B
	must(err)
	_, err = c.Deliver("A", "C") // the 5
	must(err)
	_, err = c.Deliver("A", "C") // marker reaches C
	must(err)

	must(c.Send("B", "A", 2, ""))
	_, err = c.DrainLexicographic()
	must(err)

	v2, err := c.SnapshotFileBytes("A#1", snapshot.SnapshotVersion2)
	must(err)
	v1, err := c.SnapshotFileBytes("A#1", snapshot.SnapshotVersion1)
	must(err)

	fmt.Println("==== A#1 version 2 file ====")
	fmt.Print(string(v2))
	fmt.Println("==== A#1 version 1 file ====")
	fmt.Print(string(v1))

	res, err := c.Result("A#1")
	must(err)
	fmt.Printf("A#1 total = %d (want 300)\n", res.Total())
	for _, n := range []string{"A", "B", "C"} {
		b, err := c.Balance(n)
		must(err)
		fmt.Printf("final live balance %s = %d\n", n, b)
	}
}
