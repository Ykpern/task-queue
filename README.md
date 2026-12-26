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
