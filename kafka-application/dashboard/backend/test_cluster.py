"""Offline regression checks. No live Kafka or Docker."""
import unittest
import io
import json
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
                           snapshot={},last=0,quorum={"controller":7},LOCAL=True,cluster_id="lab",
                           last_sample=None,connected=False)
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
        self.assertEqual(c.snapshot["partitions"][0]["leader_before"],9)
        self.assertEqual(c.snapshot["urp"],1)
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

    def test_monitor_rest_websocket_and_retained_snapshot(self):
        c.update(metadata())
        client=TestClient(app)
        self.addCleanup(client.close)
        sample=client.get("/api/v1/monitor").json()
        with client.websocket_connect("/ws/monitor") as ws:
            self.assertEqual(ws.receive_json()["data"],sample)
        c.update(metadata())
        self.assertGreater(c.live()["snapshot"]["snapshot_id"],sample["snapshot"]["snapshot_id"])
        c.unavailable()
        self.assertFalse(c.live()["connected"])
        self.assertTrue(c.live()["snapshot"]["sampled_at"])
        self.assertFalse(f.healthy(c.current()))

    def test_sale_worker_reuses_snapshot(self):
        data=metadata()
        data.update(names={"orders":"orders"},group_ids={"inventory":"inv"},group_offsets={
            "inv":{"state":"STABLE","topic_lag":{"orders":4},"partitions":[{"topic":"orders","partition":0}]}})
        c.update(data)
        proc=type("Process", (), {})()
        proc.stdin=io.StringIO()
        proc.stdout=io.StringIO('{"request":"kafka_snapshot"}\n{"status":"RUNNING"}\n')
        self.assertEqual(list(c.sale_samples(proc)),[{"status":"RUNNING"}])
        self.assertEqual(json.loads(proc.stdin.getvalue())["snapshot_id"],c.snapshot["snapshot_id"])
        self.assertEqual(json.loads(proc.stdin.getvalue())["consumer_lag"],4)
