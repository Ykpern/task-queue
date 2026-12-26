import tempfile
import unittest
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from durable_queue import DurableQueue, replay


class DurableQueueTests(unittest.TestCase):
    def test_persistent_fencing_and_idempotency(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'jobs.sqlite'
            one, two = DurableQueue(path), DurableQueue(path)
            try:
                job = one.enqueue('render', 'r1', max_attempts=3, now=0)
                self.assertEqual(two.enqueue('render','r1',max_attempts=3,now=0),job)
                with self.assertRaises(ValueError): two.enqueue('different','r1',now=0)
                first = one.claim(5,now=0)
                self.assertIsNone(two.claim(5,now=4))
                self.assertFalse(one.finish(first,now=5))
                second = two.claim(5,now=5)
                self.assertEqual(second.token,2)
                self.assertFalse(one.finish(first,now=6))
                self.assertIsNone(one.renew(first,5,now=6))
                second = two.renew(second,10,now=6)
                self.assertEqual(second.expires_at,16)
                self.assertTrue(two.finish(second,now=15))
            finally:
                one.close(); two.close()
            reopened = DurableQueue(path)
            try: self.assertEqual(reopened.jobs()[0]['state'],'done')
            finally: reopened.close()

    def test_priority_backoff_and_dead_letter(self):
        q = DurableQueue(':memory:',retry_base=3)
        try:
            low=q.enqueue('low','l',now=0)
            high=q.enqueue('high','h',priority=10,max_attempts=2,now=0)
            first=q.claim(10,now=0)
            self.assertEqual(first.id,high)
            self.assertEqual(q.fail(first,'transient',now=1),'pending')
            self.assertEqual(q.claim(20,now=2).id,low)
            self.assertIsNone(q.claim(10,now=3))
            retry=q.claim(10,now=4)
            self.assertEqual(retry.token,2)
            self.assertEqual(q.fail(retry,'fatal',now=5),'dead')
            self.assertEqual(q.jobs()[1]['last_error'],'fatal')
        finally: q.close()

    def test_final_attempt_expires(self):
        q=DurableQueue(':memory:')
        try:
            q.enqueue('job','x',max_attempts=1,now=0)
            q.claim(2,now=0)
            self.assertIsNone(q.claim(now=2))
            self.assertEqual(q.jobs()[0]['state'],'dead')
        finally:q.close()

    def test_replay_rejects_backwards_clock(self):
        with self.assertRaises(ValueError): replay({'durable_events':[{'action':'claim','worker':'a','advance':-1}]})

    def test_simultaneous_claims_are_serialized(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'queue'; queue=DurableQueue(path)
            queue.enqueue('job','key',now=0);queue.close()
            barrier=Barrier(2,timeout=5)
            def worker():
                q=DurableQueue(path)
                try:barrier.wait();return q.claim(10,now=0)
                finally:q.close()
            with ThreadPoolExecutor(max_workers=2) as executor:
                results=list(executor.map(lambda _:worker(),range(2)))
            self.assertEqual(sum(x is not None for x in results),1)


if __name__=='__main__': unittest.main()
