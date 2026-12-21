"""Explicit lab run only. Starts a sale and temporarily stops its target leader."""
if __name__=="__main__":
    import time, sys
    manual="--manual" in sys.argv
    from fastapi.testclient import TestClient
    from dashboard.backend.main import app, cluster

    assert cluster.LOCAL
    with TestClient(app) as client:
        api="/api/v1/"
        for _ in range(100):
            c=client.get(api+"cluster/status").json()
            if c.get("controller") is not None and c["status"]=="ONLINE" and set(c["groups"].values())=={"STABLE"}:
                break
            time.sleep(1)
        print({k:c.get(k) for k in ("active","expected","controller","topics","lag","groups","status")})
        print("partitions",len(c["partitions"]),"replicas",sum(p["rf"] for p in c["partitions"]))
        options=dict(mode="manual",partition=1,quantity=2,count=450,rate=5,hold=75) if manual else {}
        start=client.post(api+"uc03/start",json=options)
        node=None
        resumed=False
        print(start.text,flush=True)
        start.raise_for_status()
        rid=start.json()["run_id"]
        assert client.post(api+"uc03/start",json={}).status_code==409
        assert client.post(api+"sales",json=dict(product_id="P01",count=1,quantity=1,rate=1)).status_code==409
        last=None
        for _ in range(360):
            with client.websocket_connect("/ws/uc03") as ws:
                s=ws.receive_json()["data"]
            assert s["run_id"]==rid
            if s["stage"]!=last:
                last=s["stage"]
                print(last,s.get("broker"),s.get("new_leader"),s.get("error"),flush=True)
            if manual and s["running"] and s["stage"] in ("sending","continuity"):
                if node is None and s["samples"] and s["sale_status"]=="RUNNING" and (s["samples"][-1]["sent"] or 0)>=40:
                    c=client.get(api+"cluster/status").json()
                    node=c["rows"][s["target"]]["leader"]
                    cmd=api+f"uc03/brokers/{node}/"
                    client.post(cmd+"stop").raise_for_status()
                    assert client.post(cmd+"stop").status_code==409
                if not resumed and s["stage"]=="continuity" and s.get("offline_delta") and all(v>0 for v in s["offline_delta"].values()):
                    client.post(cmd+"start").raise_for_status()
                    resumed=True
            if not s["running"]:
                break
            time.sleep(2)
        assert not s["running"]
        r=client.get(api+"uc03/result/"+rid).json()
        print(r.get("criteria"),r.get("offline_delta"),r.get("error"))
        assert client.get(api+"uc03/result/"+rid+"?format=csv").is_success
        assert client.get(api+"uc03/history").json()[0]["run_id"]==rid
        assert r["ok"] and (not manual or resumed)
