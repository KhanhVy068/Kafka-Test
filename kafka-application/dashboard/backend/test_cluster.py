"""Offline regression checks. No live Kafka or Docker."""
import unittest
from collections import deque
from unittest.mock import patch
from fastapi.testclient import TestClient
from . import cluster as c, failover as f
from .main import app


def metadata(ids=(7,9,12), leader=9):
    row=dict(leader=leader,isr=list(ids),replicas=[7,9,12],rf=3,minimum=2)
    return dict(hosts={i:str(i) for i in ids},rows={"demo:4":row},missing=[],cluster_id="lab")


class MonitorTests(unittest.TestCase):
    def setUp(self):
        ctx=patch.multiple(c,events=deque(),expected={7:"a",9:"b",12:"c"},previous=None,
                           snapshot={},last=0,quorum={"controller":7},LOCAL=True,cluster_id="lab")
        ctx.start()
        self.addCleanup(ctx.stop)

    def test_transitions(self):
        c.update(metadata())
        self.assertEqual(c.snapshot["brokers"][1]["leaders"],1)
        self.assertEqual(c.snapshot["controller"],7)
        c.update(metadata((7,12),12))
        c.update(metadata((7,12),12))
        self.assertCountEqual([e["kind"] for e in c.events],["BROKER_OFFLINE","ISR_SHRINK","LEADER_CHANGED"])
        self.assertEqual(c.snapshot["status"],"DEGRADED")
        c.quorum={"controller":12}
        c.update(metadata(leader=12))
        self.assertEqual(c.snapshot["status"],"ONLINE")
        self.assertTrue({"CONTROLLER_CHANGED","ISR_EXPAND","REPLICA_RECOVERED","BROKER_ONLINE"}
                        <= {e["kind"] for e in c.events})

    def test_unknown(self):
        c.update(metadata())
        c.unavailable()
        c.unavailable()
        self.assertEqual(len(c.events),1)
        self.assertTrue(all(b["status"]=="UNKNOWN" for b in c.current()["brokers"]))
        self.assertFalse(f.healthy(c.current()))

    def test_low_isr_and_no_leader(self):
        c.update(metadata((7,),7))
        self.assertEqual(c.snapshot["partitions"][0]["status"],"CRITICAL")
        c.update(metadata((7,),None))
        self.assertEqual(c.snapshot["offline"],1)
        self.assertFalse(f.healthy(c.current()))

    def test_ownership(self):
        with patch.object(f.control.LocalBrokerController,"instance",return_value={"status":"exited","cid":"new"}), \
             patch.object(f.control,"cmd") as call:
            with self.assertRaises(RuntimeError):
                f.control.LocalBrokerController().recover_owned(1,{"status":"exited","cid":"old"})
            call.assert_not_called()

    def test_routes(self):
        client=TestClient(app)
        self.addCleanup(client.close)
        for x in ({"stock":1},{"count":10},{"hold":0},{"product":"../bad"},{"quantity":True}):
            self.assertEqual(client.post("/api/v1/uc03/start",json=x).status_code,422)
        self.assertEqual(client.post("/api/v1/uc03/brokers/42/stop").status_code,409)
        self.assertEqual(client.post("/api/v1/uc03/start",json={},headers={"origin":"https://bad.test"}).status_code,403)
        self.assertFalse(any(f.criteria({},{}).values()))
        c.update(metadata())
        with client.websocket_connect("/ws/cluster") as ws:
            self.assertEqual(ws.receive_json()["data"]["active"],3)
