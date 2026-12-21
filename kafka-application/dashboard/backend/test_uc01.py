"""Offline UC01 API, evidence and ownership tests."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from fastapi.testclient import TestClient
from .main import app, demo, consistency

API="/api/v1/uc01/"


class UC01(unittest.TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root=Path(tmp.name)
        self.enterContext(patch.multiple(demo,ROOT=root,lease=root/"consumer.json",active=None))
        self.client=TestClient(app)
        self.addCleanup(self.client.close)
        self.run1=demo.Run(dict(mode="manual",initial=100,hold=0),10000)

    def test_validation(self):
        for path,payload in [("start",{"initial":80}),("products",{"initial":True}),
                             ("start",{"hold":-1}),("update-stock",{"product_id":"P01","stock":20})]:
            self.assertEqual(self.client.post(API+path,json=payload).status_code,422)

    def test_missing_evidence(self):
        self.assertFalse(demo.audit(self.run1.s,[],False)["ok"])
        self.assertFalse(demo.synchronized(dict(fresh=True,consistency={}),"p",0,0))

    def test_duplicate(self):
        row=dict(event_type="InventoryDiscrepancyDetected",alert_id="a",duration_ms=12000)
        result=demo.audit(self.run1.s,[row,row],True)
        self.assertEqual(result["duplicates"],1)
        self.assertFalse(result["ok"])

    def test_unknown_service(self):
        with patch.object(consistency,"enabled",True), patch.object(demo.ready,"is_set",return_value=True), patch.object(consistency,"current",return_value=dict(fresh=False)):
            self.assertEqual(self.client.get(API+"check").status_code,409)

    def test_exclusion(self):
        with demo.failover.sale_lock:
            self.assertEqual(self.client.post(API+"start",json={}).status_code,409)
        demo.active=self.run1
        self.assertEqual(self.client.post("/api/v1/services/stock-view-1/start").status_code,409)
        self.assertEqual(self.client.post(API+"stop").status_code,200)
        self.assertTrue(self.run1.stop.is_set())

    def test_timeout(self):
        with patch.object(self.run1,"observe",return_value={}):
            with self.assertRaises(TimeoutError):
                self.run1.wait(lambda d:False,0)

    def test_abort_cleanup(self):
        demo.lease.touch()
        with patch.object(demo.b,"product",side_effect=TimeoutError("create")), patch.object(demo,"restore") as restore:
            demo.failover.sale_lock.acquire()
            self.run1.execute()
            restore.assert_called_once()
        self.assertFalse(self.run1.s["ok"])
        self.assertTrue(self.run1.done.is_set())
        self.assertTrue((self.run1.folder/"audit.json").exists())

    def test_admin_stop(self):
        with patch.object(demo.b,"call") as call:
            self.assertFalse(demo.restore())
            demo.atomic(demo.lease,dict(id="view",status="exited",finished="a"))
            with patch.object(demo,"instance",return_value=dict(id="view",status="exited",finished="b")):
                with self.assertRaises(RuntimeError):
                    demo.restore()
            call.assert_not_called()

    def test_restore_once(self):
        saved=dict(id="view",status="exited",finished="a")
        demo.atomic(demo.lease,saved)
        with patch.object(demo,"instance",side_effect=[saved,dict(status="running")]), patch.object(demo.b,"call") as call:
            self.assertTrue(demo.restore())
            self.assertFalse(demo.restore())
            call.assert_called_once_with(["docker","start","view"],timeout=60)

    def test_history(self):
        rid=self.run1.s["run_id"]
        self.assertEqual(self.client.get(API+"history").json()[0]["run_id"],rid)
        self.assertEqual(self.client.get(API+"result/"+rid).json()["run"]["initial"],100)
        self.assertIn("offset",self.client.get(API+"result/"+rid+"?format=csv").text)
        self.assertEqual(self.client.get(API+"result/unknown").status_code,404)

    def test_socket(self):
        demo.active=self.run1
        with self.client.websocket_connect("/ws/uc01") as ws:
            self.assertEqual(ws.receive_json()["data"]["run"]["product_id"],self.run1.pid)
