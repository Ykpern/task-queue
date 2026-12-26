"""Transactional persistent queue with fenced, renewable leases and retry limits."""
from contextlib import contextmanager
from dataclasses import dataclass, asdict
from math import isfinite
import sqlite3
import time


@dataclass(frozen=True)
class Claim:
    id: int
    payload: str
    token: int
    expires_at: float


class DurableQueue:
    def __init__(self, path, retry_base=2):
        if not isfinite(retry_base) or retry_base <= 0:
            raise ValueError('Positive retry base required')
        self.retry_base = retry_base
        self.db = sqlite3.connect(path, timeout=10, isolation_level=None)
        self.db.execute('''CREATE TABLE IF NOT EXISTS durable_jobs(
            id INTEGER PRIMARY KEY, idem_key TEXT UNIQUE NOT NULL, payload TEXT NOT NULL,
            priority INTEGER NOT NULL, max_attempts INTEGER NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'pending',
            ready_at REAL NOT NULL, expires_at REAL, last_error TEXT
        )''')
        self.db.execute('CREATE INDEX IF NOT EXISTS ready_jobs ON durable_jobs(state, priority, ready_at, id)')

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    @staticmethod
    def clock(now):
        stamp = time.time() if now is None else now
        if not isfinite(stamp):
            raise ValueError('Invalid clock')
        return stamp

    @staticmethod
    def deadline(now, seconds):
        if not isfinite(seconds) or seconds <= 0 or not isfinite(now + seconds):
            raise ValueError('Positive finite lease required')
        return now + seconds

    def enqueue(self, payload, key, priority=0, max_attempts=3, now=None):
        if not isinstance(payload, str) or not isinstance(key, str) or not key:
            raise ValueError('Text payload and nonempty idempotency key required')
        if type(priority) is not int or type(max_attempts) is not int or not 1 <= max_attempts <= 20:
            raise ValueError('Invalid priority or attempt limit')
        now = self.clock(now)
        with self.transaction():
            old = self.db.execute('SELECT id,payload,priority,max_attempts FROM durable_jobs WHERE idem_key=?', (key,)).fetchone()
            if old:
                if old[1:] != (payload, priority, max_attempts):
                    raise ValueError('Idempotency key conflicts with existing job')
                return old[0]
            return self.db.execute('''INSERT INTO durable_jobs(idem_key,payload,priority,max_attempts,ready_at)
                VALUES(?,?,?,?,?)''', (key, payload, priority, max_attempts, now)).lastrowid

    def claim(self, lease_seconds=30, now=None):
        now = self.clock(now)
        expires = self.deadline(now, lease_seconds)
        with self.transaction():
            self.db.execute("""UPDATE durable_jobs SET state='dead',expires_at=NULL,last_error='Lease expired'
                WHERE state='running' AND expires_at<=? AND attempts>=max_attempts""", (now,))
            row = self.db.execute('''SELECT id,payload,attempts FROM durable_jobs
                WHERE (state='pending' AND ready_at<=?) OR (state='running' AND expires_at<=?)
                ORDER BY priority DESC, ready_at, id LIMIT 1''', (now, now)).fetchone()
            if row is None:
                return None
            job_id, payload, attempts = row
            token = attempts + 1
            self.db.execute("UPDATE durable_jobs SET state='running',attempts=?,expires_at=? WHERE id=?", (token, expires, job_id))
            return Claim(job_id, payload, token, expires)

    def renew(self, claim, lease_seconds=30, now=None):
        now = self.clock(now)
        expires = self.deadline(now, lease_seconds)
        with self.transaction():
            count = self.db.execute("""UPDATE durable_jobs SET expires_at=MAX(expires_at,?)
                WHERE id=? AND attempts=? AND state='running' AND expires_at>?""",
                (expires, claim.id, claim.token, now)).rowcount
            if not count:
                return None
            deadline = self.db.execute('SELECT expires_at FROM durable_jobs WHERE id=?', (claim.id,)).fetchone()[0]
            return Claim(claim.id, claim.payload, claim.token, deadline)

    def finish(self, claim, now=None):
        now = self.clock(now)
        with self.transaction():
            return self.db.execute("""UPDATE durable_jobs SET state='done',expires_at=NULL,last_error=NULL
                WHERE id=? AND attempts=? AND state='running' AND expires_at>?""",
                (claim.id, claim.token, now)).rowcount == 1

    def fail(self, claim, error, now=None):
        now = self.clock(now)
        with self.transaction():
            row = self.db.execute("""SELECT attempts,max_attempts FROM durable_jobs
                WHERE id=? AND attempts=? AND state='running' AND expires_at>?""",
                (claim.id, claim.token, now)).fetchone()
            if row is None:
                return None
            attempts, maximum = row
            state = 'dead' if attempts >= maximum else 'pending'
            delay = min(3600, self.retry_base * 2 ** (attempts - 1)) if state == 'pending' else 0
            self.db.execute('UPDATE durable_jobs SET state=?,ready_at=?,expires_at=NULL,last_error=? WHERE id=?',
                            (state, now + delay, str(error)[:500], claim.id))
            return state

    def jobs(self):
        columns = ('id','key','payload','priority','attempts','max_attempts','state','ready_at','expires_at','last_error')
        rows = self.db.execute('SELECT id,idem_key,payload,priority,attempts,max_attempts,state,ready_at,expires_at,last_error FROM durable_jobs ORDER BY id')
        return [dict(zip(columns, row)) for row in rows]


def replay(data):
    """Deterministic worker replay; the real queue can also use a file-backed database."""
    queue = DurableQueue(':memory:', data.get('retry_base', 2))
    now, leases, trace = 0, {}, []
    try:
        for event in data['durable_events']:
            delta = event.get('advance', 0)
            if not isfinite(delta) or delta < 0:
                raise ValueError('Clock cannot move backwards')
            now += delta
            action = event['action']
            if action == 'enqueue':
                result = queue.enqueue(event['payload'], event['key'], event.get('priority',0), event.get('max_attempts',3), now)
            elif action == 'claim':
                current = queue.claim(event.get('lease_seconds',30), now)
                leases[event['worker']] = current
                result = asdict(current) if current else None
            elif action in ('finish','renew','fail'):
                current = leases.get(event['worker'])
                if not current:
                    result = None
                elif action == 'finish':
                    result = queue.finish(current, now)
                elif action == 'fail':
                    result = queue.fail(current, event.get('error','failed'), now)
                else:
                    renewed = queue.renew(current, event.get('lease_seconds',30), now)
                    if renewed:
                        leases[event['worker']] = renewed
                    result = asdict(renewed) if renewed else None
            else:
                raise ValueError('Unknown durable event')
            trace.append({'time':now,'action':action,'result':result})
        return {'trace':trace,'jobs':queue.jobs()}
    finally:
        queue.close()
