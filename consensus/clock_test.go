package consensus

import (
	"slices"
	"testing"
)

func TestLeaderSilenceTriggersElection(t *testing.T) {
	nodeA := raftNode{id: "A", electionTimeoutTicks: 4}
	nodeB := raftNode{id: "B", electionTimeoutTicks: 3}
	nodeC := raftNode{id: "C", electionTimeoutTicks: 5}
	cluster := manualCluster{
		nodes:                  []*raftNode{&nodeB, &nodeC, &nodeA},
		heartbeatIntervalTicks: 2,
	}
	tick := func(nodes ...*raftNode) {
		t.Helper()
		for _, node := range nodes {
			if err := cluster.tick(node); err != nil {
				t.Fatal(err)
			}
		}
	}

	for range nodeA.electionTimeoutTicks - 1 {
		tick(&nodeA)
	}
	if nodeA.role != follower || nodeA.currentTerm != 0 {
		t.Fatalf("before its timeout, A has role %v in term %d, want follower in term 0", nodeA.role, nodeA.currentTerm)
	}
	tick(&nodeA)
	if nodeA.role != leader || nodeA.currentTerm != 1 {
		t.Fatalf("at its timeout, A has role %v in term %d, want leader in term 1", nodeA.role, nodeA.currentTerm)
	}

	for range 3 {
		tick(&nodeB, &nodeC, &nodeA)
		if nodeB.elapsedTicks != 1 || nodeC.elapsedTicks != 1 {
			t.Fatalf("one tick since the last heartbeat, B and C have elapsed ticks %d and %d, want 1 and 1", nodeB.elapsedTicks, nodeC.elapsedTicks)
		}
		tick(&nodeB, &nodeC, &nodeA)
		if nodeB.elapsedTicks != 0 || nodeC.elapsedTicks != 0 {
			t.Fatalf("after the heartbeat, B and C have elapsed ticks %d and %d, want 0 and 0", nodeB.elapsedTicks, nodeC.elapsedTicks)
		}
	}
	if nodeA.role != leader || nodeB.role != follower || nodeC.role != follower ||
		nodeB.currentTerm != 1 || nodeC.currentTerm != 1 {
		t.Fatal("regular heartbeats should keep A as leader and B and C as followers in term 1")
	}

	// skip nodeA's ticks to simulate a silent leader
	for range nodeB.electionTimeoutTicks - 1 {
		tick(&nodeB, &nodeC)
	}
	if nodeB.role != follower || nodeB.currentTerm != 1 {
		t.Fatalf("before its timeout, B has role %v in term %d, want follower in term 1", nodeB.role, nodeB.currentTerm)
	}
	tick(&nodeB)
	if nodeB.role != leader || nodeB.currentTerm != 2 || nodeC.votedFor != "B" {
		t.Fatalf("at its timeout, B has role %v in term %d and C voted for %q, want B as leader in term 2", nodeB.role, nodeB.currentTerm, nodeC.votedFor)
	}
	if nodeA.role != follower || nodeA.currentTerm != 2 || nodeC.elapsedTicks != 0 {
		t.Fatal("B's first heartbeat should make A step down and reset C's timer")
	}
}

func TestAppendEntriesResetsTimerOnlyForCurrentOrNewerTerm(t *testing.T) {
	node := raftNode{role: candidate, currentTerm: 2, elapsedTicks: 2}
	stale := node.AppendEntries(appendRequest{term: 1})
	if stale.success || node.elapsedTicks != 2 || node.role != candidate {
		t.Fatalf("stale heartbeat returned %+v and left node %+v, want rejection with the timer and role unchanged", stale, node)
	}

	mismatch := node.AppendEntries(appendRequest{term: 2, prevLogIndex: 1, prevLogTerm: 2})
	if mismatch.success || node.elapsedTicks != 0 || node.role != follower {
		t.Fatalf("current leader's request returned %+v and left node %+v, want rejection with a reset timer and follower role", mismatch, node)
	}
}

func TestSurvivorsCommitAfterLeaderCrash(t *testing.T) {
	nodeA := raftNode{id: "A", electionTimeoutTicks: 4}
	nodeB := raftNode{id: "B", electionTimeoutTicks: 3}
	nodeC := raftNode{id: "C", electionTimeoutTicks: 5}
	cluster := manualCluster{
		nodes:                  []*raftNode{&nodeA, &nodeB, &nodeC},
		heartbeatIntervalTicks: 2,
	}
	tick := func(rounds int, nodes ...*raftNode) {
		t.Helper()
		for range rounds {
			for _, node := range nodes {
				if err := cluster.tick(node); err != nil {
					t.Fatal(err)
				}
			}
		}
	}

	tick(nodeA.electionTimeoutTicks, &nodeA)
	if _, err := cluster.submitCommand(&nodeA, "set color blue"); err != nil {
		t.Fatal(err)
	}
	tick(2*cluster.heartbeatIntervalTicks, &nodeA)
	wantBlue := []logEntry{{term: 1, command: "set color blue"}}
	for _, node := range cluster.nodes {
		if node.commitIndex != 1 || !slices.Equal(node.log, wantBlue) {
			t.Fatalf("before the crash, %s has log %v and commitIndex %d, want blue committed at index 1", node.id, node.log, node.commitIndex)
		}
	}
	t.Log("A committed blue in term 1")

	cluster.crash(nodeA.id)
	stoppedAt := nodeA.elapsedTicks
	if _, err := cluster.submitCommand(&nodeA, "set color red"); err == nil {
		t.Fatal("crashed A accepted a command")
	}
	tick(nodeB.electionTimeoutTicks, cluster.nodes...)
	_, votedByB := nodeB.votes[nodeB.id]
	_, votedByC := nodeB.votes[nodeC.id]
	if nodeB.role != leader || nodeB.currentTerm != 2 || len(nodeB.votes) != 2 || !votedByB || !votedByC {
		t.Fatalf("after A crashed, B has role %v, term %d and votes %v, want leader in term 2 with votes from B and C", nodeB.role, nodeB.currentTerm, nodeB.votes)
	}
	t.Log("B won term 2 with votes from B and C")

	index, err := cluster.submitCommand(&nodeB, "set color green")
	if err != nil {
		t.Fatal(err)
	}
	if index != 2 || nodeB.commitIndex != 1 {
		t.Fatalf("after appending green, B returned index %d with commitIndex %d, want 2 and 1", index, nodeB.commitIndex)
	}
	tick(cluster.heartbeatIntervalTicks, &nodeB)
	if nodeB.commitIndex != 2 || nodeC.commitIndex != 1 {
		t.Fatalf("after C's reply, B and C have commit indexes %d and %d, want 2 and 1", nodeB.commitIndex, nodeC.commitIndex)
	}
	tick(cluster.heartbeatIntervalTicks, &nodeB)
	wantBoth := []logEntry{{term: 1, command: "set color blue"}, {term: 2, command: "set color green"}}
	for _, node := range []*raftNode{&nodeB, &nodeC} {
		if node.commitIndex != 2 || !slices.Equal(node.log, wantBoth) {
			t.Fatalf("%s has log %v and commitIndex %d, want blue and green committed in order", node.id, node.log, node.commitIndex)
		}
	}
	if nodeA.currentTerm != 1 || nodeA.elapsedTicks != stoppedAt || nodeA.commitIndex != 1 || !slices.Equal(nodeA.log, wantBlue) {
		t.Errorf("crashed A changed state: term %d, elapsed ticks %d, log %v, commitIndex %d", nodeA.currentTerm, nodeA.elapsedTicks, nodeA.log, nodeA.commitIndex)
	}
	t.Log("B committed green at index 2 and C learned about the commit on the next heartbeat")

	cluster.restart(&nodeA)
	if nodeA.role != follower || nodeA.currentTerm != 1 || nodeA.commitIndex != 1 || !slices.Equal(nodeA.log, wantBlue) {
		t.Fatalf("after restart, A has role %v, term %d, commitIndex %d and log %v, want follower in term 1 with blue", nodeA.role, nodeA.currentTerm, nodeA.commitIndex, nodeA.log)
	}
	tick(cluster.heartbeatIntervalTicks, &nodeB)
	if nodeA.role != follower || nodeA.currentTerm != 2 || nodeA.commitIndex != 2 || !slices.Equal(nodeA.log, wantBoth) {
		t.Fatalf("after catch-up, A has role %v, term %d, commitIndex %d and log %v, want follower in term 2 with blue and green", nodeA.role, nodeA.currentTerm, nodeA.commitIndex, nodeA.log)
	}
}

func TestHealingPartitionReplacesUncommittedEntry(t *testing.T) {
	nodeA := raftNode{id: "A", electionTimeoutTicks: 4}
	nodeB := raftNode{id: "B", electionTimeoutTicks: 3}
	nodeC := raftNode{id: "C", electionTimeoutTicks: 5}
	cluster := manualCluster{
		nodes:                  []*raftNode{&nodeA, &nodeB, &nodeC},
		heartbeatIntervalTicks: 2,
	}
	tick := func(rounds int, nodes ...*raftNode) {
		t.Helper()
		for range rounds {
			for _, node := range nodes {
				if err := cluster.tick(node); err != nil {
					t.Fatal(err)
				}
			}
		}
	}

	tick(nodeA.electionTimeoutTicks, &nodeA)
	if _, err := cluster.submitCommand(&nodeA, "set color blue"); err != nil {
		t.Fatal(err)
	}
	tick(2*cluster.heartbeatIntervalTicks, &nodeA)
	for _, node := range cluster.nodes {
		if node.commitIndex != 1 {
			t.Fatalf("before the partition, %s has commitIndex %d, want 1", node.id, node.commitIndex)
		}
	}

	cluster.disconnect(nodeA.id, nodeB.id)
	cluster.disconnect(nodeA.id, nodeC.id)
	if _, err := cluster.submitCommand(&nodeA, "set color amber"); err != nil {
		t.Fatal(err)
	}
	tick(nodeB.electionTimeoutTicks, cluster.nodes...)
	if nodeB.role != leader || nodeB.currentTerm != 2 {
		t.Fatalf("B has role %v in term %d, want leader in term 2", nodeB.role, nodeB.currentTerm)
	}
	if _, err := cluster.submitCommand(&nodeB, "set color green"); err != nil {
		t.Fatal(err)
	}
	tick(2*cluster.heartbeatIntervalTicks, cluster.nodes...)
	wantA := []logEntry{{term: 1, command: "set color blue"}, {term: 1, command: "set color amber"}}
	wantMajority := []logEntry{{term: 1, command: "set color blue"}, {term: 2, command: "set color green"}}
	if nodeA.role != leader || nodeA.currentTerm != 1 || nodeA.commitIndex != 1 || !slices.Equal(nodeA.log, wantA) {
		t.Fatalf("isolated A has role %v, term %d, commitIndex %d and log %v, want leader in term 1 with uncommitted amber", nodeA.role, nodeA.currentTerm, nodeA.commitIndex, nodeA.log)
	}
	for _, node := range []*raftNode{&nodeB, &nodeC} {
		if node.commitIndex != 2 || !slices.Equal(node.log, wantMajority) {
			t.Fatalf("%s has commitIndex %d and log %v, want blue and green committed", node.id, node.commitIndex, node.log)
		}
	}
	t.Log("A has uncommitted amber at index 2 while B and C have committed green there")

	cluster.reconnect(nodeA.id, nodeB.id)
	cluster.reconnect(nodeA.id, nodeC.id)
	tick(cluster.heartbeatIntervalTicks, &nodeB)
	if nodeA.role != follower || nodeA.currentTerm != 2 || nodeA.commitIndex != 2 || !slices.Equal(nodeA.log, wantMajority) {
		t.Fatalf("after healing, A has role %v, term %d, commitIndex %d and log %v, want follower in term 2 with blue and green committed", nodeA.role, nodeA.currentTerm, nodeA.commitIndex, nodeA.log)
	}
	t.Log("A became a follower in term 2 and replaced amber with green")
}
