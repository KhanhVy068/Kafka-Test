"""Explicit integration check with private products. Never resets business groups."""
if __name__=="__main__":
    from uuid import uuid4
    import time
    from fastapi.testclient import TestClient
    from dashboard.backend.main import app,cluster

    assert cluster.LOCAL
    client=TestClient(app)
    def request(path, body=None):
        response=client.request("GET" if body is None else "POST","/api/v1/"+path,json=body)
        assert response.is_success,(path,response.status_code,response.text[:140])
        return response.json()

    prefix="E2E-"+uuid4().hex[:10]
    lines=[dict(product_id=prefix+str(i),quantity=i) for i in (1,2)]
    for item in lines:
        request("products",dict(product_id=item["product_id"],product_name=prefix,stock=100))
    sale=request("sales",dict(**lines[0],count=15,rate=3))
    path="sales/"+sale["run_id"]
    for _ in range(100):
        s=request(path)
        if s["status"]=="COMPLETED":
            break
        time.sleep(1)
    assert s["processed"]==s["sent"]==sum(x["sent"] for x in s["partitions"])==15
    assert request(path+"/result")["snapshots"]
    print("UC02 PASS",sale)
    rp="replay/sessions/"+request("replay/sessions",{})["session_id"]
    assert request(rp+"/orders",dict(items=lines))["phase"]=="FAULTY"
    for action in ("fault-off","prepare","reset-offset","replay"):
        data=request(rp+"/"+action,{})
    assert data["synced"] and request(rp+"/history")[-1]["result"]["synced"]
    print("UC04 PASS",rp)
    for outcome in ("success","failure"):
        d=request("distribution/orders",dict(items=lines,payment_result=outcome))
        path="distribution/orders/"+d["parent_order_id"]
        for _ in range(12):
            d=request(path)
            if d["status"]==outcome.upper() and all("payment_kafka" in i for i in d["items"]):
                break
        assert d["status"]==outcome.upper()
        print("UC05",outcome,path,[r["payment_kafka"] for r in d["items"]])
        assert request(path+"/history")[-1]["result"]==d
