package consensus

import "testing"

func TestRequestVoteAcrossTerms(t *testing.T) {
	nodeB := raftNode{currentTerm: 1, votedFor: "A"}
	steps := []struct {
		name         string
		term         int
		candidateID  string
		wantResponse voteResponse
		wantVotedFor string
	}{
		{
			name:         "reject another candidate in the same term",
			term:         1,
			candidateID:  "D",
			wantResponse: voteResponse{term: 1},
			wantVotedFor: "A",
		},
		{
			name:         "grant a vote in a newer term",
			term:         2,
			candidateID:  "D",
			wantResponse: voteResponse{term: 2, voteGranted: true},
			wantVotedFor: "D",
		},
		{
			name:         "grant a retry from the same candidate",
			term:         2,
			candidateID:  "D",
			wantResponse: voteResponse{term: 2, voteGranted: true},
			wantVotedFor: "D",
		},
		{
			name:         "reject a stale request",
			term:         1,
			candidateID:  "A",
			wantResponse: voteResponse{term: 2},
			wantVotedFor: "D",
		},
	}

	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			got := nodeB.RequestVote(voteRequest{term: step.term, candidateID: step.candidateID})
			if got != step.wantResponse {
				t.Errorf("response = %+v, want %+v", got, step.wantResponse)
			}
			if nodeB.role != follower || nodeB.currentTerm != step.wantResponse.term || nodeB.votedFor != step.wantVotedFor {
				t.Errorf("node B = %+v, want follower in term %d with vote for %s", nodeB, step.wantResponse.term, step.wantVotedFor)
			}
		})
	}
}

func TestRequestVoteHigherTermMakesLeaderFollower(t *testing.T) {
	node := raftNode{role: leader, currentTerm: 1, votedFor: "A"}
	response := node.RequestVote(voteRequest{term: 2, candidateID: "D"})
	wantResponse := voteResponse{term: 2, voteGranted: true}
	if response != wantResponse {
		t.Errorf("response = %+v, want %+v", response, wantResponse)
	}
	if node.role != follower || node.currentTerm != 2 || node.votedFor != "D" {
		t.Errorf("node = %+v, want follower in term 2 with vote for D", node)
	}
}

func TestElectionRequiresDistinctVotes(t *testing.T) {
	nodeA := raftNode{id: "A"}
	nodeB := raftNode{id: "B"}
	nodeC := raftNode{id: "C"}
	nodeD := raftNode{id: "D"}
	nodeE := raftNode{id: "E"}
	const configuredSize = 5
	if err := nodeA.startElection(configuredSize); err != nil {
		t.Fatal(err)
	}
	for _, voter := range []*raftNode{&nodeB, &nodeC} {
		nodeA.recordVote(voter.id, voter.RequestVote(nodeA.makeVoteRequest()))
	}
	if nodeA.role != leader {
		t.Fatalf("A has role %v, want leader after votes from A, B, and C", nodeA.role)
	}

	if err := nodeD.startElection(configuredSize); err != nil {
		t.Fatal(err)
	}

	for _, voter := range []*raftNode{&nodeA, &nodeB, &nodeC} {
		nodeD.recordVote(voter.id, voter.RequestVote(nodeD.makeVoteRequest()))
	}
	grantFromE := nodeE.RequestVote(nodeD.makeVoteRequest())
	nodeD.recordVote(nodeE.id, grantFromE)
	nodeD.recordVote(nodeE.id, grantFromE)
	if nodeD.role != candidate || len(nodeD.votes) != 2 {
		t.Fatalf("after three denials and a duplicate grant, D has role %v and votes %v, want candidate with votes from D and E", nodeD.role, nodeD.votes)
	}

	if err := nodeD.startElection(configuredSize); err != nil {
		t.Fatal(err)
	}
	nodeD.recordVote(nodeE.id, grantFromE)
	if nodeD.role != candidate || len(nodeD.votes) != 1 {
		t.Fatalf("after a stale grant, D has role %v and votes %v, want candidate with only its own vote", nodeD.role, nodeD.votes)
	}

	nodeD.recordVote(nodeE.id, nodeE.RequestVote(nodeD.makeVoteRequest()))
	nodeD.recordVote(nodeB.id, nodeB.RequestVote(nodeD.makeVoteRequest()))
	if nodeD.role != leader || len(nodeD.votes) != 3 {
		t.Errorf("D has role %v and votes %v, want leader with three distinct votes", nodeD.role, nodeD.votes)
	}
}
