# Persistent Task Queue

SQLite-backed task queue with atomic task claiming, completion and recovery of expired leases. Multiple local workers can share the same database.

## Run

```sh
python app.py --db tasks.db enqueue 'Generate report'
python app.py --db tasks.db worker
python app.py --db tasks.db list
```

## Test

```sh
python test_app.py
```

This educational prototype uses Python 3.10+ and the standard library.

## Design and implementation

**Domain:** Persistent work scheduling

SQLite stores task payloads and state. An immediate transaction serializes claiming, and leases determine whether a running task can be recovered.

## Data contract and behavior

Tasks progress from pending to running to done. A claim returns an ID, payload and lease expiry; completion must match the lease.

## Repository structure

| File | Responsibility |
|---|---|
| app.py | Core implementation and application entry point |
| README.md | Usage and project documentation |
| test_app.py | Automated functional checks |
| .github/workflows/tests.yml | GitHub Actions workflow |

## Test coverage

Enqueue, lease acquisition, duplicate claim prevention, expiration recovery and stale completion rejection.

The test suite runs locally without third-party dependencies or production credentials. Continuous integration executes the same project-level test command.

## Engineering trade-offs and next steps

This repository is a self-contained implementation prototype. For a larger or production deployment: Add idempotency, worker heartbeat, retry policies and distributed database infrastructure.
