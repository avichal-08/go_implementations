package consensus

import (
	"errors"
	"fmt"
)

type entryStore interface {
	apply(index int, entry logEntry) error
}

// manualCluster delivers messages synchronously in node order on caller-driven ticks
type manualCluster struct {
	nodes                  []*raftNode
	heartbeatIntervalTicks int
	crashed                map[string]bool
	blockedLinks           map[[2]string]bool
	stores                 map[string]entryStore
}

func (c *manualCluster) crash(nodeID string) {
	if c.crashed == nil {
		c.crashed = make(map[string]bool)
	}
	c.crashed[nodeID] = true
}

// restart resumes as a follower with the existing term, vote and log
func (c *manualCluster) restart(node *raftNode) {
	if !c.crashed[node.id] {
		return
	}
	delete(c.crashed, node.id)
	node.becomeFollower()
	node.elapsedTicks = 0
}

func (c *manualCluster) disconnect(a, b string) {
	if c.blockedLinks == nil {
		c.blockedLinks = make(map[[2]string]bool)
	}
	c.blockedLinks[[2]string{a, b}] = true
	c.blockedLinks[[2]string{b, a}] = true
}

func (c *manualCluster) reconnect(a, b string) {
	delete(c.blockedLinks, [2]string{a, b})
	delete(c.blockedLinks, [2]string{b, a})
}

func (c *manualCluster) canDeliver(from, to *raftNode) bool {
	return from != to && !c.crashed[from.id] && !c.crashed[to.id] && !c.blockedLinks[[2]string{from.id, to.id}]
}

func (c *manualCluster) submitCommand(node *raftNode, command string) (int, error) {
	if c.crashed[node.id] {
		return 0, fmt.Errorf("node %s is crashed", node.id)
	}
	if len(c.stores) > 0 {
		if _, _, err := parseSetCommand(command); err != nil {
			return 0, err
		}
	}
	return node.appendCommand(command)
}

// tick assumes positive heartbeat and election intervals
func (c *manualCluster) tick(node *raftNode) error {
	if c.crashed[node.id] {
		return nil
	}
	node.elapsedTicks++
	if node.role == leader {
		if node.elapsedTicks >= c.heartbeatIntervalTicks {
			c.broadcastAppendEntries(node)
		}
	} else if node.elapsedTicks >= node.electionTimeoutTicks {
		if err := c.runElection(node); err != nil {
			return err
		}
	}
	return c.applyCommitted()
}

func (c *manualCluster) advanceTicks(rounds int, nodes ...*raftNode) error {
	for range rounds {
		for _, node := range nodes {
			if err := c.tick(node); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *manualCluster) applyCommitted() error {
	var applyErrors error
	for _, node := range c.nodes {
		store := c.stores[node.id]
		if c.crashed[node.id] || store == nil {
			continue
		}
		for node.lastApplied < node.commitIndex {
			index := node.lastApplied + 1
			if err := store.apply(index, node.log[index-1]); err != nil {
				applyErrors = errors.Join(applyErrors, fmt.Errorf("apply index %d on node %s: %w", index, node.id, err))
				break
			}
			node.lastApplied = index
		}
	}
	return applyErrors
}

func (c *manualCluster) runElection(node *raftNode) error {
	if err := node.startElection(len(c.nodes)); err != nil {
		return err
	}
	request := node.makeVoteRequest()
	for _, peer := range c.nodes {
		if node.role != candidate {
			break
		}
		if c.canDeliver(node, peer) {
			node.recordVote(peer.id, peer.RequestVote(request))
		}
	}
	if node.role == leader {
		c.broadcastAppendEntries(node)
	}
	return nil
}

func (c *manualCluster) broadcastAppendEntries(node *raftNode) {
	node.elapsedTicks = 0
	for _, peer := range c.nodes {
		if node.role != leader {
			return
		}
		if c.canDeliver(node, peer) {
			request := node.makeAppendRequest(peer.id)
			node.recordAppendResponse(peer.id, request, peer.AppendEntries(request))
		}
	}
}
