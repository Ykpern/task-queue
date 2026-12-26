"""Simulate multiple leased tasks with worker retries, expired leases, stale completion checks, and an execution-state report."""
from lease_queue import Queue

def base_run(data):
    q = Queue(':memory:')
    ids = [q.enqueue(x) for x in data['payloads']]
    trace = []
    now = 0
    lease = data.get('lease_seconds', 5)
    for event in data['workers']:
        now += event['advance']
        task = q.claim(lease_seconds=lease, now=now)
        if not task:
            trace.append({'time': now, 'status': 'idle'})
            continue
        completed = q.complete(task[0], task[2]) if event['finish'] else False
        trace.append({'time': now, 'task': task[0], 'payload': task[1], 'status': 'done' if completed else 'leased'})
    rows = q.db.execute('SELECT id,state FROM tasks ORDER BY id').fetchall()
    states = {str(i): state for i, state in rows}
    return {'trace': trace, 'states': states, 'completion_rate': sum((s == 'done' for s in states.values())) / max(1, len(ids))}


from retry_scheduler import analyze as engineering_analysis
from durable_queue import replay as durable_replay

def run(data):
    """Execute core and independent engineering analyses on a shared scenario."""
    report = base_run(data)
    report = {**report, "engineering_analysis": engineering_analysis(data)}
    if 'durable_events' in data:
        report['durable_queue'] = durable_replay(data)
    return report
