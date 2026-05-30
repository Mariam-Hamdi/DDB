# Distributed Database Using Go

This version is aligned to the refined architecture:

```text
Client
  |
  v
API Gateway :8000
  |
  v
Master :8001
  |--------------------------+
  |                          |
  v                          v
Reducer :8002           Worker Nodes
                        :8003 :8004 :8005 :8006
                        each with MySQL

Bonus workers called by master:
  - Python worker :8091
  - Node.js worker :8092
```

## Implemented architecture

- `Client` talks only to the `API Gateway`
- `API Gateway` validates requests and can expose HTTPS to the client
- `Master` acts as the control plane, stores metadata in memory, and knows worker locations
- `Workers` execute MySQL operations
- `Reducer` merges worker results for map-reduce
- `Python` and `Node.js` workers satisfy the bonus technology-stack requirement

## Ports

- Gateway: `8000`
- Master: `8001`
- Reducer: `8002`
- Worker 1: `8003`
- Worker 2: `8004`
- Worker 3: `8005`
- Worker 4: `8006`
- Python worker: `8091`
- Node worker: `8092`

## What changed to match the new spec

- Added a dedicated `API Gateway`
- Added a dedicated `Reducer` service
- Moved public client APIs to the gateway
- Moved worker MySQL actions behind internal worker endpoints
- Kept master as the request coordinator and metadata holder instead of a primary data store
- Kept worker writes restricted to internal signed master requests only
- Distributed data writes to a `primary worker` plus a `replica worker`
- Kept replication across workers for fault tolerance
- Kept map-reduce chunk splitting and concurrent worker execution with `goroutines` and `channels`
- Added a local XAMPP mode where all nodes share one MySQL server but keep isolated physical databases using per-node namespaces
- Added worker read and write failover so the master can skip unhealthy workers and continue through replicas
- Added optional TLS support with auto-generated self-signed certificates for local HTTPS demos

## Run with Docker

From [distdb](/e:/الموزعة/Project%20specs/distdb:1):

```powershell
docker-compose -f deployments/docker-compose.yml up --build
```

## Run with XAMPP MySQL

If Docker is unavailable, the project can run directly on Windows using XAMPP MySQL.

1. Start MySQL from the XAMPP control panel.
2. From [distdb](/e:/ط§ظ„ظ…ظˆط²ط¹ط©/Project%20specs/distdb:1), run:

```powershell
powershell -ExecutionPolicy Bypass -File .\deployments\start-local-xampp.ps1 -Rebuild
```

If your XAMPP MySQL uses a password, pass it explicitly:

```powershell
powershell -ExecutionPolicy Bypass -File .\deployments\start-local-xampp.ps1 -Rebuild -MySQLUser root -MySQLPassword your_password
```

### Multi-host setup (two devices)

To run the cluster across two machines, set each node with a reachable `NODE_URL` and use real IP addresses in `CLUSTER_PEERS`.

Example on machine A (master + gateway):

```powershell
$env:NODE_ID='master-1'
$env:NODE_ROLE='master'
$env:PORT='8001'
$env:NODE_URL='http://192.168.1.10:8001'
$env:CLUSTER_PEERS='master-1|http://192.168.1.10:8001|master|1;worker-1|http://192.168.1.11:8003|worker|3'
```

Example on machine B (worker):

```powershell
$env:NODE_ID='worker-1'
$env:NODE_ROLE='worker'
$env:PORT='8003'
$env:NODE_URL='http://192.168.1.11:8003'
$env:CLUSTER_PEERS='master-1|http://192.168.1.10:8001|master|1;worker-1|http://192.168.1.11:8003|worker|3'
```

Notes for multi-host mode:

- Use `BIND_ADDRESS=0.0.0.0` to listen on all interfaces.
- `NODE_URL` must be the external address reachable by the other machine.
- `CLUSTER_PEERS` should list every node URL across the cluster.
- Keep `REPLICATION_SECRET` identical on all nodes.

Notes:

- All Go services run locally on ports `8000` to `8006`
- Bonus workers run on `8091` and `8092` when `python` and `node` are available
- In XAMPP mode, each node stores logical databases under its own internal namespace such as `worker_1__library_db`
- The public API still uses the original logical database name such as `library_db`

Then open:

- Gateway UI: `https://localhost:8000`
- Public API base: `https://localhost:8000`

## Main public flow

The client should only call the gateway:

- `POST /api/v1/databases`
- `POST /api/v1/tables`
- `POST /api/v1/records`
- `GET /api/v1/records`
- `GET /api/v1/search`
- `PUT /api/v1/records`
- `DELETE /api/v1/records`
- `DELETE /api/v1/tables`
- `DELETE /api/v1/databases`
- `POST /api/v1/tasks/map-reduce/word-count`
- `POST /api/v1/bonus/analyze`

## Security rule

Workers do not accept direct client writes.

Only the master can send:

- `insert`
- `update`
- `delete`
- schema operations

That request is verified using the signed internal request headers.

The gateway can also run with HTTPS enabled for local demos using an auto-generated self-signed certificate when `TLS_ENABLED=true`.

## MapReduce flow

1. Client sends request to gateway
2. Gateway forwards to master
3. Master splits the file into chunks
4. Master sends chunks to workers concurrently
5. Workers process chunks
6. Reducer merges partial results
7. Master returns final result to gateway
8. Gateway returns final result to client

## Replication and fault tolerance

- `create/drop database` and `create/drop table` go to all workers
- `insert/update/delete` go to a selected primary worker and a replica worker
- Workers therefore hold distributed slices of the data with replicated backup copies
- In XAMPP mode, the replicated copies stay isolated because each node writes into its own namespaced MySQL databases
- Heartbeat checks still exist between the master and worker layer
- If the active master fails, a worker with better priority can be promoted as a basic failover strategy
- If a selected worker is unhealthy, the master reroutes the request to the next healthy replica target

## Bonus workers

`POST /api/v1/bonus/analyze` sends the same text to:

- Python worker
- Node.js worker

The master collects both responses and returns them together.
