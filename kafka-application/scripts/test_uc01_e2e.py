"""Live E2E against the selected dashboard lab. Explicit --restart tests the state volume."""
import sys
import time
import subprocess
from scripts.deployment import selection,ROOT
from scripts.uc01_consistency import request,check_project


def main():
    check_project()
    dc=selection()[3]
    assert "docker-compose.streams.yml" in dc
    restart="--restart" in sys.argv
    request("uc01/check")
    s=request("uc01/start",{"hold":50 if restart else 15})
    print(s["run_id"],s["product_id"],flush=True)
    phase=None
    restarted=False
    try:
        for _ in range(380):
            d=request("uc01/status")
            s=d["run"]
            if s["stage"]!=phase:
                phase=s["stage"]
                print(phase,d["consumer"],d["streams"].get("state"),s.get("error"),flush=True)
            if not s["running"]:
                break
            if restart and not restarted and s.get("mismatch_db") and s.get("pending") and s.get("detected_at"):
                subprocess.run(dc+["restart","inventory-streams"],cwd=ROOT,check=True,timeout=100)
                restarted=True
            time.sleep(1)
        assert not s["running"] and s["ok"],s.get("criteria")
        data=request("uc01/result/"+s["run_id"])
        assert {x["kind"] for x in data["cdc-events"]}=={"stock_view","inventory"}
        assert [x["value"]["status"] for x in data["alerts"]]==["INCONSISTENT","RESOLVED"]
        assert any(x["value"]["status"]=="PENDING" and x["value"]["absolute_difference"]==50
                   for x in data["consistency"])
        assert all(s["criteria"].values()) and s["output"]["status"]=="CONSISTENT"
        assert s["inventory"]["stock"]==s["stock_view"]["stock"]==30
        assert s["inventory"]["version"]==s["stock_view"]["version"]
        assert d["fresh"] and d["consumer"]=="RUNNING" and (not restart or restarted)
        print("PASS",s["criteria"],s["detection_ms"],s["recovery_ms"])
    finally:
        if s["running"]:
            request("uc01/stop",{})
            for _ in range(90):
                if not request("uc01/status")["run"]["running"]:
                    break
                time.sleep(1)
        if restart and not request("uc01/streams").get("ready"):
            subprocess.run(dc+["start","inventory-streams"],cwd=ROOT,check=True,timeout=90)


if __name__=="__main__":
    main()
