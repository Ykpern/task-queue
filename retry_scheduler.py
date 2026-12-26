"""Priority queue with retry backoff, leases and dead-letter accounting."""

import heapq
from collections import Counter

def simulate(payloads, workers, lease, max_attempts=3):
    heap = [(0, i, value, 0) for i, value in enumerate(payloads)]
    heapq.heapify(heap)
    completed, dead, timeline = [], [], []
    now = 0
    for worker in workers:
        now += worker["advance"]
        if not heap or heap[0][0] > now:
            timeline.append({"time": now, "state": "idle"})
            continue
        _, serial, payload, attempts = heapq.heappop(heap)
        attempts += 1
        if worker["finish"]:
            completed.append(payload)
            state = "complete"
        elif attempts >= max_attempts:
            dead.append(payload)
            state = "dead"
        else:
            delay = lease * 2 ** (attempts - 1)
            heapq.heappush(heap, (now + delay, serial, payload, attempts))
            state = "retry"
        timeline.append({"time": now, "task": payload, "attempt": attempts, "state": state})
    return {"complete": completed, "queued": [x[2] for x in sorted(heap)], "dead": dead,
            "timeline": timeline, "counts": dict(Counter(x["state"] for x in timeline))}

def analyze(data):
    return simulate(data["payloads"], data["workers"], data["lease_seconds"])
