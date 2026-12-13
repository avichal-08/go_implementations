package consensus

import (
	"slices"
	"testing"
)

func TestCommandCommitsAfterMajorityAcknowledges(t *testing.T) {
	nodeA := raftNode{id: "A"}
	nodeB := raftNode{id: "B"}
	if err := nodeA.startElection(3); err != nil {
		t.Fatal(err)
	}
	nodeA.recordVote(nodeB.id, nodeB.RequestVote(nodeA.makeVoteRequest()))

	index, err := nodeA.appendCommand("set color blue")
	if err != nil {
		t.Fatal(err)
	}
	if index != 1 || nodeA.commitIndex != 0 {
		t.Fatalf("after local append, index = %d and commitIndex = %d, want 1 and 0", index, nodeA.commitIndex)
	}

	request := nodeA.makeAppendRequest(nodeB.id)
	reply := nodeB.AppendEntries(request)
	if !reply.success || reply.matchIndex != index {
		t.Fatalf("B replied %+v, want success at index %d", reply, index)
	}
	if len(nodeB.log) != 1 || nodeB.log[0] != nodeA.log[0] || nodeB.commitIndex != 0 {
		t.Fatalf("B has log %v and commitIndex %d, want a single uncommitted copy of blue", nodeB.log, nodeB.commitIndex)
	}
	if nodeA.commitIndex != 0 {
		t.Fatalf("before the reply is delivered, A has commitIndex %d, want 0", nodeA.commitIndex)
	}

	nodeA.recordAppendResponse(nodeB.id, request, reply)
	if nodeA.commitIndex != 1 {
		t.Fatalf("after B's reply, A has commitIndex %d, want 1", nodeA.commitIndex)
	}

	if retry := nodeB.AppendEntries(request); retry != reply || len(nodeB.log) != 1 {
		t.Fatalf("after retry, B replied %+v and has log %v, want the same reply and one entry", retry, nodeB.log)
	}
	if notice := nodeB.AppendEntries(nodeA.makeAppendRequest(nodeB.id)); !notice.success || nodeB.commitIndex != 1 {
		t.Errorf("after the commit notice, B replied %+v and has commitIndex %d, want success and 1", notice, nodeB.commitIndex)
	}
}

func TestLeaderBacksUpNextIndexAfterRejection(t *testing.T) {
	nodeA := raftNode{id: "A", currentTerm: 1, log: []logEntry{{term: 1, command: "set color blue"}}}
	nodeB := raftNode{id: "B"}
	nodeC := raftNode{id: "C"}
	if err := nodeA.startElection(3); err != nil {
		t.Fatal(err)
	}
	nodeA.recordVote(nodeC.id, nodeC.RequestVote(nodeA.makeVoteRequest()))
	if _, err := nodeA.appendCommand("set color green"); err != nil {
		t.Fatal(err)
	}

	// index 2 requires a matching entry at index 1
	first := nodeA.makeAppendRequest(nodeB.id)
	if first.prevLogIndex != 1 || len(first.entries) != 1 {
		t.Fatalf("first request = %+v, want one entry after index 1", first)
	}
	rejected := nodeB.AppendEntries(first)
	if rejected.success || len(nodeB.log) != 0 || nodeB.commitIndex != 0 {
		t.Fatalf("after the first attempt, B replied %+v with log %v and commitIndex %d, want rejection with an empty log and commitIndex 0",
			rejected, nodeB.log, nodeB.commitIndex)
	}
	nodeA.recordAppendResponse(nodeB.id, first, rejected)
	if nodeA.commitIndex != 0 {
		t.Fatalf("after B's rejection, A has commitIndex %d, want 0", nodeA.commitIndex)
	}
	if progress := nodeA.progressFor(nodeC.id); progress.nextIndex != 2 {
		t.Fatalf("C's nextIndex = %d after B rejected the request, want 2", progress.nextIndex)
	}

	retry := nodeA.makeAppendRequest(nodeB.id)
	if retry.prevLogIndex != 0 || len(retry.entries) != 2 {
		t.Fatalf("retry = %+v, want both entries after index 0", retry)
	}
	accepted := nodeB.AppendEntries(retry)
	if !accepted.success || accepted.matchIndex != 2 || !slices.Equal(nodeB.log, nodeA.log) {
		t.Fatalf("after the retry, B replied %+v with log %v, want success at index 2 with log %v",
			accepted, nodeB.log, nodeA.log)
	}
	nodeA.recordAppendResponse(nodeB.id, retry, accepted)
	if nodeA.commitIndex != 2 {
		t.Errorf("after B's successful reply, A has commitIndex %d, want 2", nodeA.commitIndex)
	}

	nodeA.recordAppendResponse(nodeB.id, first, rejected)
	if progress := nodeA.progressFor(nodeB.id); progress.nextIndex != 3 || progress.matchIndex != 2 {
		t.Errorf("after a delayed rejection, B's progress = %+v, want nextIndex 3 and matchIndex 2", progress)
	}
}

func TestLeaderCommitsOldEntriesWithCurrentTermEntry(t *testing.T) {
	nodeA := raftNode{id: "A", currentTerm: 1, log: []logEntry{{term: 1, command: "set color blue"}}}
	nodeB := raftNode{id: "B"}
	if err := nodeA.startElection(3); err != nil {
		t.Fatal(err)
	}
	nodeA.recordVote(nodeB.id, nodeB.RequestVote(nodeA.makeVoteRequest()))
	if nodeA.role != leader {
		t.Fatal("A did not become leader in term 2")
	}

	request := nodeA.makeAppendRequest(nodeB.id)
	reply := nodeB.AppendEntries(request)
	if reply.success {
		t.Fatal("B accepted a request whose previous entry it does not have")
	}
	nodeA.recordAppendResponse(nodeB.id, request, reply)
	request = nodeA.makeAppendRequest(nodeB.id)
	reply = nodeB.AppendEntries(request)
	if !reply.success || reply.matchIndex != 1 {
		t.Fatalf("B replied %+v, want success at index 1", reply)
	}
	nodeA.recordAppendResponse(nodeB.id, request, reply)
	if nodeA.commitIndex != 0 {
		t.Fatalf("after replicating a term 1 entry, A has commitIndex %d, want 0", nodeA.commitIndex)
	}

	if _, err := nodeA.appendCommand("set color green"); err != nil {
		t.Fatal(err)
	}
	request = nodeA.makeAppendRequest(nodeB.id)
	nodeA.recordAppendResponse(nodeB.id, request, nodeB.AppendEntries(request))
	if nodeA.commitIndex != 2 {
		t.Errorf("after replicating the term 2 entry, A has commitIndex %d, want 2", nodeA.commitIndex)
	}
}

func TestRequestVoteRejectsOutdatedLog(t *testing.T) {
	nodeB := raftNode{id: "B", currentTerm: 1, log: []logEntry{{term: 1, command: "set color blue"}}}
	nodeC := raftNode{id: "C", currentTerm: 1}
	if err := nodeC.startElection(3); err != nil {
		t.Fatal(err)
	}
	response := nodeB.RequestVote(nodeC.makeVoteRequest())
	if response.voteGranted || response.term != 2 || nodeB.votedFor != "" {
		t.Errorf("B replied %+v and voted for %q, want a denial in term 2 and no vote", response, nodeB.votedFor)
	}
}
