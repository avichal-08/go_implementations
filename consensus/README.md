# Raft in Go

A three-node Raft simulator with leader elections, heartbeats, majority commits, and log repair. The Go process keeps Raft state in memory. Each node applies committed entries to its own PostgreSQL container, and the live CLI uses database availability to simulate node failure and recovery.

[demo](https://github.com/user-attachments/assets/55e4d4d2-8572-4b63-a45c-e8870e74118f)

## Run the demo

Requires Go 1.25.5 or later and Docker Compose. From the repository root, start the databases and open the live CLI:

```powershell
cd consensus
docker compose up -d --wait
go run ./cmd/raft
```

1. Wait for A to become leader, then type `set color blue` in the CLI. All three stores should show `blue`.
2. In a second terminal in `consensus`, run `docker compose stop postgres-a`. B and C elect B in term 2.
3. Type `set color green` in the CLI. B appends it first, then commits it after C acknowledges the entry.
4. Run `docker compose start postgres-a`. A returns as a follower, catches up to index 2, and applies `green`.

The CLI shows each node's term, role, log, commit index, and live PostgreSQL values. Type `status` for timers or `quit` to exit.

## Tests

Run `go test ./...` from `consensus`. With the three containers running, set `RAFT_POSTGRES_TEST=1` to include the PostgreSQL integration test.
