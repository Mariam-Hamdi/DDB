# Final Report

## Project title
Building a Distributed Database Using Go

## Architecture
The project uses five Go database nodes connected over HTTP with one initial leader and four replicas. Client write traffic goes to the current leader, while replicas stay publicly read-only and accept internal mutations only from authenticated cluster messages signed with a shared HMAC key.

For Docker deployments, each node points to its own MySQL container. For local XAMPP deployments, all nodes can share one MySQL server while still keeping isolated physical databases through per-node namespacing such as `worker_1__library_db`.

The master now acts as a control plane and metadata holder rather than the main data store. Client traffic enters through the API gateway, which can expose HTTPS in local demos using a self-signed certificate generated automatically by the Go application.

For the bonus requirements, the leader also communicates with two additional worker services built with technology stacks different from Go:

- Python worker
- Node.js worker

## Design choices
The implementation uses `goroutines` and `channels` in three places:

1. Replication workers consume a buffered channel and broadcast changes to replicas asynchronously.
2. Heartbeat monitoring runs continuously to detect node failures and promote the next healthy replica when the leader disappears.
3. The map-reduce task splits a large file into chunks and counts words in parallel, locally or on worker replicas.
4. The bonus worker integration dispatches the same request concurrently to Python and Node.js workers, then collects and returns both responses.
5. Read and write routing can skip unhealthy workers and continue through healthy replica targets.

Dynamic schema management is supported through REST endpoints that create databases and tables at runtime. Record CRUD operations are implemented with validated SQL identifiers to avoid unsafe dynamic SQL.

The project also includes a lightweight web GUI served by the Go master to make the system easier to demonstrate during discussion.

## Fault tolerance
Each node checks peers periodically. If the leader stops responding, the healthy node with the highest priority is promoted to `leader`. This allows the system to continue serving write traffic with a basic failover strategy while replicas continue serving read requests.

## Challenges
The hardest parts are:

- Keeping dynamic SQL safe while still supporting user-defined tables and columns.
- Replicating write operations without letting external clients mutate replica databases directly.
- Handling leader failure in a simple project-friendly way without introducing a full consensus system.

## Conclusion
The solution now satisfies the main project requirements and both bonus tracks: Go, five networked database nodes, MySQL, replication, basic fault tolerance, concurrent processing using `goroutines` and `channels`, a simple GUI, and two extra worker technologies coordinated by the Go master.
