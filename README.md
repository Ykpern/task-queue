# Persistent Task Queue

[![Tests](https://github.com/Ykpern/task-queue/actions/workflows/tests.yml/badge.svg)](https://github.com/Ykpern/task-queue/actions/workflows/tests.yml)

A reliable work queue needs to distinguish a task that is waiting from one that is leased by a worker and one that has actually finished. This project exposes that lifecycle using synthetic worker events.

## How it works

The queue uses SQLite to persist task state and a transaction to serialize claims. Expired leases permit work to be recovered. The retry scheduler separately uses a heap ordered by retry time and insertion order; unsuccessful work receives exponential backoff and eventually moves to the dead-letter list.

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

## Getting started

**Requirements:** Python 3.12 (CI version). The repository has no third-party package installation step.

```sh
git clone https://github.com/Ykpern/task-queue.git
cd task-queue
```

Run the complete example without starting a server:

```sh
python report_cli.py --input examples/scenario.json --output report.json
```

For the interactive workbench, start the local service:

```sh
python server.py --port 8000
```

Visit <http://127.0.0.1:8000>. The page loads a sample scenario, lets you edit its JSON, sends it to the local workflow and displays the returned report. Use the export feature to save a JSON result.

### Standalone domain tool

Create a fresh local queue database, enqueue a sample payload, run one worker and inspect its status. The database persists between these commands.

```sh
python lease_queue.py --db tasks.db enqueue "Generate report"
python lease_queue.py --db tasks.db worker
python lease_queue.py --db tasks.db list
```

## Input and sample results

`payloads` lists the work items, `lease_seconds` defines claim validity, and `workers` describes elapsed simulated time and whether the job finishes.

| Field | Shape in the fixture |
| --- | --- |
| `payloads` | array (2 items; string) |
| `lease_seconds` | integer |
| `workers` | array (3 items; object) |

The shipped input in `examples/scenario.json` is reproduced below.

```json
{
  "payloads": [
    "compile",
    "test"
  ],
  "lease_seconds": 5,
  "workers": [
    {
      "advance": 0,
      "finish": false
    },
    {
      "advance": 6,
      "finish": true
    },
    {
      "advance": 1,
      "finish": true
    }
  ]
}
```

### What to look for in the report

The values below come from an actual local run of the shipped fixture. Arrays and long objects are summarized where necessary; the full command output contains every field. Timings, random IDs or platform-dependent measurements can vary.

| Result field | Meaning | Sample result |
| --- | --- | --- |
| `completion_rate` | Core replay completion ratio | `1.0` |
| `engineering_analysis.complete` | Completed retry-simulation payloads | `["test", "compile"]` |
| `engineering_analysis.queued` | Tasks still scheduled | `[]` |

The `engineering_analysis` section comes from `retry_scheduler.py`. It uses the assumptions described in the implementation notes above.

### Experiment

Delay one worker beyond the lease and alternate failed/completed events. Compare the persisted replay to the retry timeline.

## Repository map

| File or directory | Responsibility |
| --- | --- |
| [`lease_queue.py`](lease_queue.py) | Replay SQLite claim and lease. |
| [`worker_replay.py`](worker_replay.py) | Parse the current scenario and assemble the primary and independent reports. |
| [`retry_scheduler.py`](retry_scheduler.py) | Simulate retries and backoff. |
| [`examples/scenario.json`](examples/scenario.json) | Reproducible input used by the report and tests. |
| `report_cli.py` | Offline JSON entry point, validation and optional atomic report output. |
| `server.py` | Loopback HTTP API and static workbench assets. |
| `client.py` | Local HTTP client with JSON responses and structured errors. |
| `batch_runner.py` / `examples/batch.json` | Bounded concurrent execution and its runnable input. |
| `dashboard/` | HTML, CSS and JavaScript for the scenario editor and report view. |
| `test_*` | Standalone core tests plus scenario, analysis and integration verification. |
| `.github/workflows/tests.yml` | CI commands for the repository. |

## Local API and batch execution

The service listens on loopback; it is for development rather than public deployment. While the server is running, the Python client can execute the same scenario through HTTP:

```sh
python client.py --port 8000 --input examples/scenario.json --output report.json
```

| Method | Endpoint | Behavior |
| --- | --- | --- |
| `GET` | `/api/info` | Project title and request-size metadata. |
| `GET` | `/api/scenario` | Complete sample scenario. |
| `POST` | `/api/run` | Accept one JSON scenario and return its report. |
| `POST` | `/api/batch` | Accept `{ "items": [...], "workers": 2 }` and return ordered per-scenario results. |

Example of an equivalent request in PowerShell (with the server running):

```powershell
curl.exe -s -H "Content-Type: application/json" --data-binary "@examples/scenario.json" http://127.0.0.1:8000/api/run
```

Run several scenarios locally without HTTP:

```sh
python batch_runner.py examples/batch.json --workers 2
```

Each batch entry includes a unique ID and a scenario object. The batch runner accepts up to sixteen scenarios and four workers, preserves input order, isolates invalid entries and includes a SHA-256 fingerprint of each successful input. No report is written unless an output path is explicitly requested.

## Tests

Core checks: Enqueue, lease acquisition, duplicate claim prevention, expiration recovery and stale completion rejection.

The scenario and `retry_scheduler.py` tests check sample-specific behavior, the merged report and preservation of the input. Server and client tests make real loopback HTTP requests; the batch tests cover bounded execution, order and failure isolation.

A regression check from [`test_retry_scheduler.py`](test_retry_scheduler.py) pins the following sample expectations (excerpt):

```python
self.assertEqual(len(report['complete']) + len(report['queued']) + len(report['dead']), 2)
```

Run the same standalone test scripts configured in GitHub Actions:

```sh
python test_lease_queue.py
python test_worker_replay.py
python test_server.py
python test_retry_scheduler.py
python test_client.py
python test_batch_runner.py
```

## Scope and trade-offs

The scheduler uses a simulated clock and a single local SQLite queue; it is not a distributed worker broker or an exactly-once execution guarantee.

A natural next step would be to add idempotency, worker heartbeat, retry policies and distributed database infrastructure.
