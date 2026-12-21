"""Offline tests, no Docker commands or real data."""
from unittest import TestCase, main
from unittest.mock import patch,Mock
from tempfile import TemporaryDirectory
from pathlib import Path
from datetime import datetime, timezone
from contextlib import redirect_stdout
from io import StringIO
import types,sys
from demo import broker_failover as f
from monitoring.partition_monitor import KEYS,TARGET,healthy,switched
from monitoring.replication_monitor import progress

def sample(ids=(1,2,3),leader=3,n=100):
    return dict(brokers=list(ids),rows={k:dict(leader=leader,replicas=[3,1,2],isr=list(ids)) for k in KEYS},
                observed="2026-01-01T00:00:00+00:00",
                sale=dict(status="RUNNING",sent=n,processed=n,p0_sent=n//2,
                          sampled_at="2026-01-01T00:00:10+00:00"))

class Offline(TestCase):
    def test_metadata(self):
        self.assertTrue(healthy(sample()))
        self.assertTrue(switched(sample((1,2),1),3))
        self.assertFalse(healthy(sample((1,2),1)))
        self.assertFalse(switched(sample((1,2),3),3))
        missing=sample()
        del missing['rows'][TARGET]
        self.assertFalse(healthy(missing))

    def test_stale(self):
        self.assertFalse(progress([sample()['sale']]*2,"2026-01-01T00:00:11+00:00"))

    def exercise(self,fail=False,stalled=False):
        down=sample((1,2),1)
        nxt=sample((1,2),1,100 if stalled else 150)
        nxt['sale']['sampled_at']="2026-01-01T00:00:15+00:00"
        with TemporaryDirectory() as d, patch.object(f,'REPORT',Path(d)),redirect_stdout(StringIO()):
            t=f.Trial()
            t.worker=Mock(returncode=0)
            t.wait=Mock(side_effect=[sample(),TimeoutError() if fail else down,sample()])
            t.read=Mock(side_effect=[down,nxt,sample()])
            with patch.object(f.control,'stop') as stop,patch.object(f.control,'start') as start, \
                 patch.object(f.lab,'running',side_effect=[{'broker1','broker2'},f.control.ALL]), \
                 patch.object(f,'audit',return_value={'ok':True}),patch.object(f.time,'sleep'), \
                 patch.object(f.time,'monotonic', side_effect=iter(range(100))):
                if fail:
                    with self.assertRaises(TimeoutError): t.exercise(3)
                else: t.exercise(3)
                stop.assert_called_once_with(3)
                start.assert_called_once_with(3)
                self.assertEqual(t.summary['ok'],not (fail or stalled))
    def test_success(self): self.exercise()
    def test_restore_on_timeout(self): self.exercise(fail=True)
    def test_no_progress(self): self.exercise(stalled=True)

    def test_audit(self):
        from contextlib import nullcontext
        run='HATEST'
        event=dict(order_id='ORD-HATEST-1',product_id='P1',status='RESERVED',quantity=1,ok='true')
        stock={'stock':1,'version':1}
        snap=dict(product_id='P1',quantity=1,count=1,initial_stock=2,status='COMPLETED',
                  sent=1,processed=1,attempted=1,send_failed=0,unconfirmed=0,pending_orders=0)
        def db(rows):
            r=Mock()
            r.execute.return_value.fetchall.return_value=rows
            r.execute.return_value.fetchone.return_value=stock
            return types.SimpleNamespace(get_connection=lambda:nullcontext(r))
        notes=[event]
        mod=types.SimpleNamespace(get_flash_sale_result=lambda run:snap,inventory=db([event]),
              payment=db([event]),notification=db(notes),stock_view=db([]))
        modules={'load_testing.flash_sale_controller':mod,
                 'load_testing.flash_sale':types.SimpleNamespace(order_prefix=lambda rid:'ORD-'+rid)}
        from runpy import run_path
        with patch.dict(sys.modules,modules):
            audit=run_path(str(f.lab.ROOT/'demo'/'uc03_audit.py'))['audit']
            self.assertTrue(audit(run)['ok'])
            notes.append(event)
            self.assertFalse(audit(run)['ok'])
            notes.clear()
            self.assertFalse(audit(run)['ok'])

if __name__=="__main__": main()
