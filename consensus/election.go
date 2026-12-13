package consensus

type role int

const (
	follower role = iota
	candidate
	leader
)

type raftNode struct {
	id                   string
	role                 role
	currentTerm          int
	votedFor             string
	votes                map[string]struct{}
	votesNeeded          int
	log                  []logEntry
	commitIndex          int
	lastApplied          int
	replication          map[string]followerProgress
	initialNextIndex     int
	electionTimeoutTicks int
	elapsedTicks         int
}

type voteRequest struct {
	term         int
	candidateID  string
	lastLogIndex int
	lastLogTerm  int
}

type voteResponse struct {
	term        int
	voteGranted bool
}

func (n *raftNode) startElection(clusterSize int) error {
	required, err := majority(clusterSize)
	if err != nil {
		return err
	}

	n.currentTerm++
	n.role = candidate
	n.votedFor = n.id
	n.votes = make(map[string]struct{})
	n.votesNeeded = required
	n.replication = nil
	n.elapsedTicks = 0
	n.recordVote(n.id, voteResponse{term: n.currentTerm, voteGranted: true})
	return nil
}

// recordVote assumes voterID belongs to the configured cluster
func (n *raftNode) recordVote(voterID string, response voteResponse) {
	if response.term > n.currentTerm {
		n.followNewTerm(response.term)
		return
	}
	if n.role != candidate || response.term != n.currentTerm || !response.voteGranted {
		return
	}

	n.votes[voterID] = struct{}{}
	if len(n.votes) >= n.votesNeeded {
		n.role = leader
		n.replication = make(map[string]followerProgress)
		n.initialNextIndex = len(n.log) + 1
		n.elapsedTicks = 0
	}
}

func (n *raftNode) followNewTerm(term int) {
	n.currentTerm = term
	n.votedFor = ""
	n.becomeFollower()
}

func (n *raftNode) becomeFollower() {
	n.role = follower
	n.votes = nil
	n.votesNeeded = 0
	n.replication = nil
}

func (n *raftNode) makeVoteRequest() voteRequest {
	lastIndex := len(n.log)
	return voteRequest{
		term:         n.currentTerm,
		candidateID:  n.id,
		lastLogIndex: lastIndex,
		lastLogTerm:  n.logTerm(lastIndex),
	}
}

// RequestVote assumes a nonempty candidateID
func (n *raftNode) RequestVote(request voteRequest) voteResponse {
	if request.term < n.currentTerm {
		return voteResponse{term: n.currentTerm}
	}
	if request.term > n.currentTerm {
		n.followNewTerm(request.term)
	}

	if n.votedFor != "" && n.votedFor != request.candidateID {
		return voteResponse{term: n.currentTerm}
	}
	lastIndex := len(n.log)
	lastTerm := n.logTerm(lastIndex)
	if request.lastLogTerm < lastTerm || (request.lastLogTerm == lastTerm && request.lastLogIndex < lastIndex) {
		return voteResponse{term: n.currentTerm}
	}

	n.votedFor = request.candidateID
	n.elapsedTicks = 0
	return voteResponse{term: n.currentTerm, voteGranted: true}
}
