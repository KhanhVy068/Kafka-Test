"""No live SSH, Docker calls or writes outside a temporary report directory."""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch
from . import cluster,failover as f
from demo import broker_failover


class Remote(TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root=Path(tmp.name)
        self.enterContext(patch.object(broker_failover,"REPORT",root))
        self.enterContext(patch.multiple(f,REPORT=root,lease=root/"lease.json"))
        self.enterContext(patch.multiple(cluster,LOCAL=False,REMOTE_CLUSTER=True,control_ok=True,
            cluster_id="lab",quorum={"controller":1},previous=None,snapshot={},
            expected={i:"broker"+str(i) for i in (1,2,3)}))
        self.remote=Mock()
        self.enterContext(patch.object(f.control,"controller",self.remote))
        self.data=dict(hosts={i:str(i) for i in (1,2,3)},cluster_id="lab",missing=[],
              names={"orders":"orders.created"},rows={"orders.created:0":dict(
              topic="orders.created",leader=2,replicas=[1,2,3],isr=[1,2,3],minimum=2,rf=3)})
        cluster.update(self.data)

    def test_observation_without_control(self):
        self.assertTrue(f.healthy(cluster.current()))
        cluster.control_ok=False
        cluster.update(self.data)
        self.assertFalse(f.healthy(cluster.current()))
        self.assertEqual(cluster.current()["active"],3)
        self.assertTrue(cluster.current()["control_reason"])
        cluster.unavailable()
        self.assertTrue(all(b["status"]=="UNKNOWN" for b in cluster.current()["brokers"]))

    def test_check_distinguishes_observe_from_ssh_failure(self):
        with patch.object(f.ready,"is_set",return_value=True), \
             patch.object(f.control,"controller",None), \
             patch.object(cluster.lab,"option",return_value="observe"):
            cluster.update(self.data)
            with self.assertRaises(f.HTTPException) as error:
                f.check()
            self.assertEqual(error.exception.status_code,409)
            self.assertIn("Chỉ quan sát",error.exception.detail)
        cluster.control_ok=False
        cluster.update(self.data)
        self.assertIn("quorum",cluster.current()["control_reason"])
        self.assertFalse(cluster.current()["control_available"])

    def test_wrong_cluster(self):
        cluster.update(dict(self.data,cluster_id="other"))
        self.assertFalse(f.healthy(cluster.current()))

    def session(self):
        c=cluster.current()
        t=f.Session(f.Options(),c)
        t.worker=Mock()
        t.worker.poll.return_value=None
        t.sale={"status":"RUNNING"}
        t.sample=Mock(return_value=(c,self.data["rows"][t.key],{"sent":101}))
        return t

    def test_wrong_leader(self):
        t=self.session()
        t.request=3
        with self.assertRaises(RuntimeError):
            t.drive()
        self.remote.stop_owned.assert_not_called()

    def test_timeout_after_dispatch_and_backend_restart(self):
        t=self.session()
        self.remote.stop_owned.side_effect=TimeoutError()
        with self.assertRaises(TimeoutError):
            t.drive()
        item=f.read(f.lease)
        self.assertEqual(item["broker"],2)
        self.assertEqual(item["receipt"]["token"],self.remote.stop_owned.call_args.args[-1])
        self.remote.recover_owned.side_effect=RuntimeError()
        with self.assertRaises(RuntimeError):
            f.recover()
        self.assertTrue(f.lease.exists())
        self.remote.recover_owned.side_effect=None
        with patch.object(f.b,"fs"):
            f.startup()
        self.remote.recover_owned.assert_called_with(2,item["receipt"])
        self.assertFalse(f.lease.exists())
        self.assertFalse(f.read(t.folder/"summary.json")["running"])
