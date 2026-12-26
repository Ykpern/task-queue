from lease_queue import Queue
q = Queue(':memory:')
i = q.enqueue('job')
t = q.claim(now=10, lease_seconds=5)
assert t == (i, 'job', 15)
assert q.claim(now=12) is None
t2 = q.claim(now=15)
assert t2[0] == i
assert not q.complete(i, t[2])
assert q.complete(i, t2[2])
assert q.claim(now=100) is None
print('6 checks passed')
