import argparse
import sqlite3
import time

class Queue:

    def __init__(self, path):
        self.db = sqlite3.connect(path, timeout=10)
        self.db.execute('CREATE TABLE IF NOT EXISTS tasks(id INTEGER PRIMARY KEY, payload TEXT, state TEXT, lease REAL)')
        self.db.commit()

    def enqueue(self, payload):
        with self.db:
            return self.db.execute("INSERT INTO tasks(payload,state,lease) VALUES (?, 'pending', 0)", (payload,)).lastrowid

    def claim(self, lease_seconds=60, now=None):
        now = time.time() if now is None else now
        self.db.execute('BEGIN IMMEDIATE')
        try:
            row = self.db.execute("SELECT id,payload FROM tasks WHERE state='pending' OR (state='running' AND lease<=?) ORDER BY id LIMIT 1", (now,)).fetchone()
            if row:
                self.db.execute("UPDATE tasks SET state='running',lease=? WHERE id=?", (now + lease_seconds, row[0]))
            self.db.commit()
            return (*row, now + lease_seconds) if row else None
        except Exception:
            self.db.rollback()
            raise

    def complete(self, task, lease):
        with self.db:
            return self.db.execute("UPDATE tasks SET state='done' WHERE id=? AND state='running' AND lease=?", (task, lease)).rowcount == 1
if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--db', default='tasks.db')
    p.add_argument('action', choices=['enqueue', 'worker', 'list'])
    p.add_argument('payload', nargs='?')
    a = p.parse_args()
    q = Queue(a.db)
    if a.action == 'enqueue':
        if not a.payload:
            p.error('payload required')
        print(q.enqueue(a.payload))
    elif a.action == 'worker':
        task = q.claim()
        if task:
            print('Processed', task[1])
            q.complete(task[0], task[2])
        else:
            print('No pending tasks')
    else:
        print(q.db.execute('SELECT id,payload,state FROM tasks').fetchall())
