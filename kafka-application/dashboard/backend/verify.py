"""Runtime checks (UC03 observer may log status) against the running local dashboard."""
import httpx
from websockets.sync.client import connect
import json
from scripts.deployment import dashboard_port
with httpx.Client(base_url=f'http://127.0.0.1:{dashboard_port()}',timeout=150,trust_env=False) as client:
    for path in ['/api/v1/health','/docs','/openapi.json','/api/v1/services',
                 '/api/v1/products?q=P01','/api/v1/sales','/api/v1/cluster/status']:
        r=client.get(path)
        r.raise_for_status()
        if path.endswith('/services'):
            assert not any(item['name'].startswith('broker-') for item in r.json())
        if path.endswith('cluster/status'):
            assert r.json().get('active') and r.json()['partitions']
        if path.endswith('P01'):
            assert any(item['product_id']=='P01' for item in r.json())
        print('OK',path)
for channel in ("services","cluster","uc03","uc01"):
    with connect(f"ws://127.0.0.1:{dashboard_port()}/ws/"+channel,open_timeout=10,proxy=None) as ws:
        for _ in range(8):
            data=json.loads(ws.recv(timeout=15))
            assert data.get("channel")==channel
            if data["data"] and (channel!="cluster" or data["data"].get("active")):
                break
        else:
            raise AssertionError("No shared snapshot for "+channel)
        print("OK WebSocket",channel)
