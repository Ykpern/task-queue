# Persistent Task Queue

A reliable work queue needs to distinguish a task that is waiting from one that is leased by a worker and one that has actually finished. This project exposes that lifecycle using synthetic worker events.

[![Tests](https://github.com/Ykpern/task-queue/actions/workflows/tests.yml/badge.svg)](https://github.com/Ykpern/task-queue/actions/workflows/tests.yml)

## Start with a reproducible request

**Runtime:** Python 3.12; no external Python packages required.

```sh
git clone https://github.com/Ykpern/task-queue.git
cd task-queue
python report_cli.py --input examples/scenario.json --output report.json
```

The report prints UTF-8 JSON; `--output` also saves it.

### Direct domain commands

Create a fresh local queue database, enqueue a sample payload, run one worker and inspect its status. The database persists between these commands.

```sh
python lease_queue.py --db tasks.db enqueue "Generate report"
python lease_queue.py --db tasks.db worker
python lease_queue.py --db tasks.db list
```

## Leases are not delivery guarantees

The queue uses SQLite to persist task state and a transaction to serialize claims. Expired leases permit work to be recovered. The retry scheduler separately uses a heap ordered by retry time and insertion order; unsuccessful work receives exponential backoff and eventually moves to the dead-letter list.

The persistent claim transaction prevents two claims from succeeding at once in this local model. Expiration permits another attempt; a real job handler would still need to tolerate duplicated side effects.

### Worker claims and retry scheduling

The heap-based retry scheduler advances its simulated clock per worker event; the SQLite lease queue is evaluated by the primary workflow.

```mermaid
flowchart TD
    A["Initialize task heap and simulated clock"] --> B{"Next worker event?"}
    B -->|No| Z["Completed, queued and dead-letter totals"]
    B -->|Yes| C["Advance simulated time"]
    C --> D{"Task ready to claim?"}
    D -->|No| I["Record idle"]
    I --> B
    D -->|Yes| E["Pop earliest task and increment attempts"]
    E --> F{"Worker finishes?"}
    F -->|Yes| G["Mark complete"]
    F -->|No| H{"Attempt limit reached?"}
    H -->|Yes| J["Move to dead-letter list"]
    H -->|No| K["Compute exponential retry delay"]
    K --> L["Push task back into heap"]
    G --> T["Append timeline event"]
    J --> T
    L --> T
    T --> B
```

## Durable worker leases: explicit fencing and retries

The new [`durable_queue.py`](durable_queue.py) implements a persistent SQLite work queue alongside the original lease replay. `DurableQueue` serializes claim/update transactions with `BEGIN IMMEDIATE`, deduplicates enqueues by key, chooses ready work by priority and increments the fencing token on each claim. A completion or renewal checks the token, running state and **unexpired** lease. This prevents an abandoned worker from acknowledging a task after a different worker has reclaimed it.

```mermaid
flowchart TD
    A["Enqueue with idempotency key"] --> B["Pending job"]
    B --> C{"Ready and highest eligible priority?"}
    C -->|Yes| D["Claim transaction; increment token"]
    C -->|No| B
    D --> E{"Current token and active lease?"}
    E -->|No| F["Reject stale operation"]
    E -->|Yes| Q{"Worker operation?"}
    Q -->|Renew| G["Extend expiry without changing token"]
    G --> E
    Q -->|Finish| H["Mark done"]
    Q -->|Failure| I{"Attempt budget exhausted?"}
    I -->|Yes| J["Dead-letter state"]
    I -->|No| K["Schedule bounded exponential backoff"]
    K --> B
    D --> L{"Lease expired?"}
    L -->|No| E
    L -->|Yes| R{"Attempt budget exhausted?"}
    R -->|No| D
    R -->|Yes| J
```

Replay [the fenced-worker scenario](examples/durable.json):

```sh
python report_cli.py --input examples/durable.json --output durable-report.json
```

Both enqueue events refer to job 1. Worker `a` claims token 1 at time zero; at time five worker `b` obtains token 2. The stale completion returns `false`, renewal extends the new lease to time 15 and the second completion succeeds at time 11. The durable job ends `done`, with two attempts. `DurableQueue` also works with a file path; concurrent claims, restart persistence, retry delays and dead-letter outcomes are covered by its tests.

The original `Queue` remains available for the simpler lease demonstration. Use the fenced API for the more complete state machine. External effects still require application-level idempotency.

## Recovering an abandoned claim

`compile` and `test` are enqueued with a five-second lease. A worker leaves work unfinished, the simulated clock advances six seconds, and later workers complete both jobs. The retry model reports the order `test`, then `compile`.

`payloads` lists the work items, `lease_seconds` defines claim validity, and `workers` describes elapsed simulated time and whether the job finishes.

Fixture: [`examples/scenario.json`](examples/scenario.json). Fields — `payloads`: array (2 items; string); `lease_seconds`: integer; `workers`: array (3 items; object).

- Core replay completion ratio: `1.0` (`completion_rate`)
- Completed retry-simulation payloads: `["test", "compile"]` (`engineering_analysis.complete`)
- Tasks still scheduled: `[]` (`engineering_analysis.queued`)

## Local service and batch requests

[`server.py`](server.py) and [`dashboard/`](dashboard/) provide the local editor:

```sh
python server.py --port 8000
```

Open <http://127.0.0.1:8000>; edit, run and export JSON.

In another terminal, run the [client](client.py) or [batch runner](batch_runner.py):

```sh
python client.py --port 8000 --input examples/scenario.json --output report.json
python batch_runner.py examples/batch.json --workers 2
```

- Read: `GET /api/info`, `GET /api/scenario`
- Execute: `POST /api/run`, `POST /api/batch` (body: `{"items": [...], "workers": 2}`). POST request bodies are limited to 256 KiB, with a five-second socket read timeout.
- Batch: ID + scenario per entry; 16 items, 4 workers maximum. Ordered results, isolated failures, successful-input SHA-256 fingerprints.

Raw HTTP request in PowerShell:

```powershell
curl.exe -s -H "Content-Type: application/json" --data-binary "@examples/scenario.json" http://127.0.0.1:8000/api/run
```

These interfaces bind to loopback for local experimentation.

## Regression and integration checks

Core checks: Enqueue, lease acquisition, duplicate claim prevention, expiration recovery and stale completion rejection.

[`test_retry_scheduler.py`](test_retry_scheduler.py) checks the sample invariants, including:

```python
self.assertEqual(len(report['complete']) + len(report['queued']) + len(report['dead']), 2)
```

Commands in [GitHub Actions](.github/workflows/tests.yml):

```sh
python test_lease_queue.py
python test_worker_replay.py
python test_server.py
python test_retry_scheduler.py
python test_client.py
python test_batch_runner.py
python test_durable_queue.py
```

## Implementation entry points

- [`lease_queue.py`](lease_queue.py) — Replay SQLite claim and lease. Code: `Queue`.
- [`worker_replay.py`](worker_replay.py) — Completion and retry timeline (scenario orchestration). Code: `base_run`, `run`.
- [`retry_scheduler.py`](retry_scheduler.py) — Simulate retries and backoff. Code: `simulate`, `analyze`.

## Exercise another request sequence

Delay one worker beyond the lease and alternate failed/completed events. Compare the persisted replay to the retry timeline.

## Deployment boundaries

The scheduler uses a simulated clock and a single local SQLite queue; it is not a distributed worker broker or an exactly-once execution guarantee.

Further work: Coordinated external side effects, distributed infrastructure, observability and long-running worker orchestration.
