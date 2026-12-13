package consensus

import (
	"errors"
	"slices"
)

type logEntry struct {
	term    int
	command string
}

type appendRequest struct {
	term         int
	prevLogIndex int
	prevLogTerm  int
	entries      []logEntry
	leaderCommit int
}

type appendResponse struct {
	term       int
	success    bool
	matchIndex int
}

type followerProgress struct {
	nextIndex  int
	matchIndex int
}

// logTerm uses one-based indexes. index 0 represents the empty prefix
func (n *raftNode) logTerm(index int) int {
	if index == 0 {
		return 0
	}
	return n.log[index-1].term
}

func (n *raftNode) appendCommand(command string) (int, error) {
	if n.role != leader {
		return 0, errors.New("only the leader can append a command")
	}
	n.log = append(n.log, logEntry{term: n.currentTerm, command: command})
	n.advanceCommit()
	return len(n.log), nil
}

func (n *raftNode) progressFor(peerID string) followerProgress {
	if progress, ok := n.replication[peerID]; ok {
		return progress
	}
	return followerProgress{nextIndex: n.initialNextIndex}
}

// makeAppendRequest uses an empty suffix for a heartbeat
func (n *raftNode) makeAppendRequest(peerID string) appendRequest {
	prevIndex := n.progressFor(peerID).nextIndex - 1
	return appendRequest{
		term:         n.currentTerm,
		prevLogIndex: prevIndex,
		prevLogTerm:  n.logTerm(prevIndex),
		entries:      slices.Clone(n.log[prevIndex:]),
		leaderCommit: n.commitIndex,
	}
}

func (n *raftNode) AppendEntries(request appendRequest) appendResponse {
	if request.term < n.currentTerm {
		return appendResponse{term: n.currentTerm}
	}
	if request.term > n.currentTerm {
		n.followNewTerm(request.term)
	} else if n.role != follower {
		n.becomeFollower()
	}
	// reset the election timer even when the log needs repair
	n.elapsedTicks = 0

	prevIndex := request.prevLogIndex
	if prevIndex < 0 || prevIndex > len(n.log) || n.logTerm(prevIndex) != request.prevLogTerm {
		return appendResponse{term: n.currentTerm}
	}

	for offset, entry := range request.entries {
		index := prevIndex + offset + 1
		if index <= len(n.log) && n.logTerm(index) == entry.term {
			continue
		}
		if index <= n.commitIndex {
			return appendResponse{term: n.currentTerm}
		}
		n.log = append(n.log[:index-1], request.entries[offset:]...)
		break
	}

	matched := prevIndex + len(request.entries)
	n.commitIndex = max(n.commitIndex, min(request.leaderCommit, matched))
	return appendResponse{term: n.currentTerm, success: true, matchIndex: matched}
}

// recordAppendResponse uses the original request to ignore stale rejections
func (n *raftNode) recordAppendResponse(peerID string, request appendRequest, response appendResponse) {
	if response.term > n.currentTerm {
		n.followNewTerm(response.term)
		return
	}
	if n.role != leader || request.term != n.currentTerm || response.term != n.currentTerm || peerID == n.id {
		return
	}
	progress := n.progressFor(peerID)
	if !response.success {
		if request.prevLogIndex+1 == progress.nextIndex && progress.nextIndex > progress.matchIndex+1 {
			progress.nextIndex--
			n.replication[peerID] = progress
		}
		return
	}
	if response.matchIndex != request.prevLogIndex+len(request.entries) ||
		response.matchIndex <= progress.matchIndex || response.matchIndex > len(n.log) {
		return
	}
	n.replication[peerID] = followerProgress{nextIndex: response.matchIndex + 1, matchIndex: response.matchIndex}
	n.advanceCommit()
}

func (n *raftNode) advanceCommit() {
	for index := len(n.log); index > n.commitIndex; index-- {
		// only a current-term entry can advance commitIndex by counting replicas
		if n.logTerm(index) != n.currentTerm {
			continue
		}
		copies := 1 // count the leader's copy.
		for _, progress := range n.replication {
			if progress.matchIndex >= index {
				copies++
			}
		}
		if copies >= n.votesNeeded {
			n.commitIndex = index
			return
		}
	}
}
