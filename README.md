# go implementations

a collection of small Go projects for learning how networking, distributed systems, and concurrency primitives work.

## projects

| project | what it implements |
| --- | --- |
| [circuit breaker](circuit-breaker/) | a failure threshold, cooldown, and half-open recovery probe. |
| [consensus](consensus/) | a Raft simulator with leader elections, majority commits, and log repair. |
| [consistent hashing](consistent-hashing/) | a sharding router with virtual nodes and copy-on-write updates. |
| [concurrent pipeline](cpe-fan-io/) | a fan-out and fan-in pipeline with a sequential baseline. |
| [DAG executor](dag/) | concurrent task execution in dependency order. |
| [HTTP server](http-server/) | a standard-library server with timeouts, graceful shutdown, and concurrency limits. |
| [observability](observability/) | structured logging and Prometheus metrics for an HTTP server. |
| [rate limiter](rate-limiter/) | token-bucket rate limiting with tests and benchmarks. |
| [reliable transport](reliable-transport/) | stop-and-wait over UDP, tested under loss, delay, and reordering. |
| [replication](replication/) | asynchronous replication from a PostgreSQL primary to two read replicas. |
| [ring buffer](ring-buffer/) | bounded queues benchmarked against Go channels and a mutex-backed queue. |

## run a project

each project has its own Go module and uses Go 1.25.5 or later. run commands from the project directory, as shown here for the UDP transport tests.

```sh
cd reliable-transport
go test ./...
```

see the individual project directories for demos, benchmarks, and any service setup.
