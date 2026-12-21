"""Dashboard client. Use the same session, lock and observer as browser clients."""
import argparse
import json
import re
import time
from urllib.request import Request,urlopen
from urllib.error import HTTPError
from scripts.deployment import selection, dashboard_port
BASE=f"http://127.0.0.1:{dashboard_port()}/api/v1/"


def request(path,body=None):
    req=Request(BASE+path,None if body is None else json.dumps(body).encode(),{"Content-Type":"application/json"})
    try:
        with urlopen(req,timeout=120) as r:
            return json.load(r)
    except HTTPError as exc:
        raise RuntimeError(f"HTTP {exc.code} "+str(json.load(exc).get("detail"))) from None


def check_project():
    if request("health")["project"]!=selection()[0]:
        raise RuntimeError("Dashboard không cùng project với terminal")


def main():
    cli=argparse.ArgumentParser()
    cli.add_argument("action",choices=("check","status","run","history","result","restore","stop"))
    cli.add_argument("--hold",type=int,default=15)
    cli.add_argument("--run-id")
    args=cli.parse_args()
    check_project()
    if args.action=="run":
        s=request("uc01/start",{"hold":args.hold})
        print(s["run_id"],s["product_id"],flush=True)
        phase=None
        while s["running"]:
            time.sleep(1)
            s=request("uc01/status")["run"]
            if phase!=s["stage"]:
                phase=s["stage"]
                print(phase,flush=True)
        print(json.dumps(s,ensure_ascii=False))
        return int(not s["ok"])
    if args.action=="result" and not re.fullmatch("CDC-[a-f0-9]{12}",args.run_id or ""):
        cli.error("result requires --run-id CDC-...")
    path=args.action+("/"+args.run_id if args.action=="result" else "")
    data=request("uc01/"+path,{} if args.action in ("stop","restore") else None)
    if args.action=="status":
        data={k:data.get(k) for k in ("cluster","connect","source","target","consumer","adapter","streams","fresh","run")}
    print(json.dumps(data,indent=2,ensure_ascii=False))


if __name__=="__main__":
    raise SystemExit(main())
