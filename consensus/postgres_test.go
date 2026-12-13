package consensus

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"slices"
	"testing"
	"time"
)

type entryStoreFunc func(int, logEntry) error

func (f entryStoreFunc) apply(index int, entry logEntry) error {
	return f(index, entry)
}

func TestApplyCommittedStopsAtCommitIndexAndRetriesFailedWrite(t *testing.T) {
	node := raftNode{id: "A", log: []logEntry{
		{term: 1, command: "set color blue"},
		{term: 1, command: "set color green"},
		{term: 1, command: "set color amber"},
	}, commitIndex: 2}
	var applied []string
	failGreen := true
	cluster := manualCluster{
		nodes: []*raftNode{&node},
		stores: map[string]entryStore{"A": entryStoreFunc(func(index int, entry logEntry) error {
			if index == 2 && failGreen {
				return errors.New("database unavailable")
			}
			applied = append(applied, entry.command)
			return nil
		})},
	}
	if err := cluster.applyCommitted(); err == nil || node.lastApplied != 1 {
		t.Fatalf("first apply returned %v with lastApplied %d, want error and index 1", err, node.lastApplied)
	}
	failGreen = false
	if err := cluster.applyCommitted(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(applied, []string{"set color blue", "set color green"}) || node.lastApplied != 2 {
		t.Fatalf("applied %v through index %d, want blue and green through index 2", applied, node.lastApplied)
	}
}

func TestPostgresAppliesOnlyCommittedEntries(t *testing.T) {
	if os.Getenv("RAFT_POSTGRES_TEST") != "1" {
		t.Skip("set RAFT_POSTGRES_TEST=1 with the PostgreSQL Compose services running")
	}
	runID := rand.Text()
	stores := make(map[string]*postgresStore)
	cluster := manualCluster{heartbeatIntervalTicks: 2, stores: make(map[string]entryStore)}
	for i, id := range []string{"A", "B", "C"} {
		db, err := openLocalPostgresConnection(55431 + i)
		if err != nil {
			t.Fatalf("open PostgreSQL for %s: %v", id, err)
		}
		t.Cleanup(func() { _ = db.Close() })
		store := &postgresStore{db: db, runID: runID}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		err = store.initialize(ctx)
		cancel()
		if err != nil {
			t.Fatalf("initialize PostgreSQL for %s: %v", id, err)
		}
		stores[id] = store
		cluster.stores[id] = store
		cluster.nodes = append(cluster.nodes, &raftNode{id: id, electionTimeoutTicks: 3 + i})
	}
	a, b, c := cluster.nodes[0], cluster.nodes[1], cluster.nodes[2]
	tick := func(rounds int, nodes ...*raftNode) {
		t.Helper()
		if err := cluster.advanceTicks(rounds, nodes...); err != nil {
			t.Fatal(err)
		}
	}
	submit := func(node *raftNode, command string) {
		t.Helper()
		if _, err := cluster.submitCommand(node, command); err != nil {
			t.Fatal(err)
		}
	}
	assertColors := func(id string, want ...string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		rows, err := stores[id].db.QueryContext(ctx, `
			SELECT setting_value FROM raft_applied_entries
			WHERE run_id = $1 AND setting_key = 'color' ORDER BY log_index
		`, runID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var got []string
		for rows.Next() {
			var color string
			if err := rows.Scan(&color); err != nil {
				t.Fatal(err)
			}
			got = append(got, color)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("PostgreSQL %s has applied colors %v, want %v", id, got, want)
		}
	}

	tick(a.electionTimeoutTicks, a)
	submit(a, "set color blue")
	tick(1, a)
	assertColors(a.id)
	tick(3, a)
	for _, node := range cluster.nodes {
		assertColors(node.id, "blue")
	}

	cluster.disconnect(a.id, b.id)
	cluster.disconnect(a.id, c.id)
	submit(a, "set color amber")
	tick(b.electionTimeoutTicks, cluster.nodes...)
	submit(b, "set color green")
	tick(2*cluster.heartbeatIntervalTicks, cluster.nodes...)
	assertColors(a.id, "blue")
	assertColors(b.id, "blue", "green")
	assertColors(c.id, "blue", "green")

	cluster.reconnect(a.id, b.id)
	cluster.reconnect(a.id, c.id)
	tick(cluster.heartbeatIntervalTicks, b)
	assertColors(a.id, "blue", "green")

	if err := stores[a.id].apply(2, a.log[1]); err != nil {
		t.Fatal(err)
	}
	assertColors(a.id, "blue", "green")
	t.Logf("run %s: each PostgreSQL database applied blue and green, and none applied amber", runID)
}
