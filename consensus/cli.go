package consensus

import (
	"bufio"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
)

const liveTickInterval = time.Second

var demoRoleNames = [...]string{follower: "follower", candidate: "candidate", leader: "leader"}

type liveDemo struct {
	cluster      manualCluster
	stores       map[string]*postgresStore
	out          io.Writer
	lastSnapshot string
}

// RunLivePostgresDemo uses postgresql availability to stop or restart nodes
func RunLivePostgresDemo(ctx context.Context, in io.Reader, out io.Writer) error {
	runID := rand.Text()
	demo := liveDemo{
		cluster: manualCluster{
			nodes: []*raftNode{
				{id: "A", electionTimeoutTicks: 4},
				{id: "B", electionTimeoutTicks: 6},
				{id: "C", electionTimeoutTicks: 8},
			},
			heartbeatIntervalTicks: 2,
			stores:                 make(map[string]entryStore),
		},
		stores: make(map[string]*postgresStore),
		out:    out,
	}
	for i, node := range demo.cluster.nodes {
		db, err := openLocalPostgresConnection(55431 + i)
		if err != nil {
			return err
		}
		defer db.Close()
		store := &postgresStore{db: db, runID: runID}
		demo.stores[node.id] = store
		demo.cluster.stores[node.id] = store
		demo.cluster.crash(node.id)
	}
	if _, err := fmt.Fprintf(out, "Raft + PostgreSQL | run %s\nType: set <key> <value> | status | quit\nPostgreSQL ports: A=55431 B=55432 C=55433\n", runID); err != nil {
		return err
	}
	demo.refreshAvailability(ctx)
	if err := demo.show(ctx, false); err != nil {
		return err
	}

	lines := make(chan string)
	readError := make(chan error, 1)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(in)
		for scanner.Scan() {
			select {
			case lines <- scanner.Text():
			case <-ctx.Done():
				return
			}
		}
		readError <- scanner.Err()
	}()

	ticker := time.NewTicker(liveTickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if changed := demo.refreshAvailability(ctx); !changed {
				if err := demo.cluster.advanceTicks(1, demo.cluster.nodes...); err != nil {
					fmt.Fprintf(out, "Raft tick: %v\n", err)
				}
			}
			if err := demo.show(ctx, false); err != nil {
				return err
			}
		case line, open := <-lines:
			if !open {
				select {
				case err := <-readError:
					return err
				case <-ctx.Done():
					return nil
				}
			}
			switch command := strings.TrimSpace(line); command {
			case "quit":
				return nil
			case "status":
				if err := demo.show(ctx, true); err != nil {
					return err
				}
			case "":
			default:
				demo.refreshAvailability(ctx)
				demo.submit(command)
				if err := demo.show(ctx, false); err != nil {
					return err
				}
			}
		}
	}
}

func (d *liveDemo) refreshAvailability(ctx context.Context) bool {
	changed := false
	for _, node := range d.cluster.nodes {
		store := d.stores[node.id]
		check, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
		err := store.db.PingContext(check)
		wasOffline := d.cluster.crashed[node.id]
		if err == nil && wasOffline {
			err = store.initialize(check)
		}
		cancel()
		switch {
		case err != nil && !wasOffline:
			d.cluster.crash(node.id)
			fmt.Fprintf(d.out, "PostgreSQL %s is unavailable; Raft node %s is offline.\n", node.id, node.id)
			changed = true
		case err == nil && wasOffline:
			d.cluster.restart(node)
			fmt.Fprintf(d.out, "PostgreSQL %s is online; Raft node %s is a follower.\n", node.id, node.id)
			changed = true
		}
	}
	return changed
}

func (d *liveDemo) submit(command string) {
	if _, _, err := parseSetCommand(command); err != nil {
		fmt.Fprintln(d.out, err)
		return
	}
	var current *raftNode
	for _, node := range d.cluster.nodes {
		if !d.cluster.crashed[node.id] && node.role == leader && (current == nil || node.currentTerm > current.currentTerm) {
			current = node
		}
	}
	if current == nil {
		fmt.Fprintln(d.out, "No online leader yet. Retry after the election.")
		return
	}
	index, err := d.cluster.submitCommand(current, command)
	if err != nil {
		fmt.Fprintln(d.out, err)
		return
	}
	fmt.Fprintf(d.out, "Node %s appended %q at index %d in term %d.\n", current.id, command, index, current.currentTerm)
}

func (d *liveDemo) show(ctx context.Context, includeTimers bool) error {
	var snapshot strings.Builder
	table := tabwriter.NewWriter(&snapshot, 0, 4, 2, ' ', 0)
	fmt.Fprintln(table, "NODE\tROLE\tTERM\tVOTED FOR\tCOMMIT\tAPPLIED\tPOSTGRES SETTINGS")
	for _, node := range d.cluster.nodes {
		state := demoRoleNames[node.role]
		settingsText := "unavailable"
		if d.cluster.crashed[node.id] {
			state = "offline"
		} else {
			query, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
			settings, err := d.stores[node.id].settings(query)
			cancel()
			if err == nil {
				settingsText = "(unset)"
				if len(settings) > 0 {
					settingsText = strings.Join(settings, ", ")
				}
			}
		}
		vote := node.votedFor
		if vote == "" {
			vote = "-"
		}
		fmt.Fprintf(table, "%s\t%s\t%d\t%s\t%d\t%d\t%s\n", node.id, state, node.currentTerm, vote, node.commitIndex, node.lastApplied, settingsText)
	}
	if err := table.Flush(); err != nil {
		return err
	}
	for _, node := range d.cluster.nodes {
		fmt.Fprintf(&snapshot, "%s log: [%s]\n", node.id, formatDemoLog(node.log))
		if d.cluster.crashed[node.id] || node.role == follower {
			continue
		}
		var voters []string
		for voter := range node.votes {
			voters = append(voters, voter)
		}
		slices.Sort(voters)
		fmt.Fprintf(&snapshot, "%s votes (%d/%d): %s\n", node.id, len(voters), node.votesNeeded, strings.Join(voters, ", "))
		if node.role == leader {
			for _, peer := range d.cluster.nodes {
				if peer != node {
					progress := node.progressFor(peer.id)
					fmt.Fprintf(&snapshot, "%s -> %s: nextIndex=%d matchIndex=%d\n", node.id, peer.id, progress.nextIndex, progress.matchIndex)
				}
			}
		}
	}
	state := snapshot.String()
	if state == d.lastSnapshot && !includeTimers {
		return nil
	}
	d.lastSnapshot = state
	if includeTimers {
		for _, node := range d.cluster.nodes {
			if d.cluster.crashed[node.id] {
				continue
			}
			if node.role == leader {
				fmt.Fprintf(&snapshot, "%s heartbeat timer: %d/%d ticks\n", node.id, node.elapsedTicks, d.cluster.heartbeatIntervalTicks)
			} else {
				fmt.Fprintf(&snapshot, "%s election timer: %d/%d ticks\n", node.id, node.elapsedTicks, node.electionTimeoutTicks)
			}
		}
	}
	_, err := io.WriteString(d.out, "\n"+snapshot.String())
	return err
}

func formatDemoLog(entries []logEntry) string {
	parts := make([]string, 0, len(entries))
	for offset, entry := range entries {
		parts = append(parts, fmt.Sprintf("%d@%d %s", offset+1, entry.term, entry.command))
	}
	return strings.Join(parts, ", ")
}
