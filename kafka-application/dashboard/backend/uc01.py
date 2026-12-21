"""API for the UC01 observer and exclusive lab scenario."""
import csv
import io
import json
from typing import Literal
from fastapi import APIRouter, HTTPException, Response
from pydantic import BaseModel, ConfigDict, Field
from demo import inventory_consistency as demo
from . import consistency as monitor

router=APIRouter(prefix="/uc01",tags=["UC01"])


class Create(BaseModel):
    model_config=ConfigDict(extra="forbid",strict=True)
    initial:int=Field(default=100,ge=0,le=2147483647)


class Auto(Create):
    initial:int=Field(default=100,ge=81,le=2147483647)
    hold:int=Field(default=15,ge=0,le=180)


class Change(BaseModel):
    model_config=ConfigDict(extra="forbid",strict=True)
    product_id:str=Field(pattern="^UC01-[a-f0-9]{12}$")
    stock:int=Field(ge=0,le=2147483647)


def session():
    t=demo.active
    if not t or not t.s["running"]:
        raise HTTPException(409,"Chưa có phiên đang chạy")
    return t


@router.get("/check")
def check():
    demo.check()
    return {"status":"READY"}


@router.get("/pipeline")
def pipeline():
    return monitor.current(False)


@router.get("/status")
def status():
    data=monitor.current()
    t=demo.active
    if t:
        data.update(run=t.s.copy(),events=t.events.copy())
    return data


@router.get("/products")
def products():
    return list((monitor.current().get("inventory") or {}).values())


@router.get("/connectors")
def connectors():
    d=monitor.current(False)
    return {k:d.get(k) for k in ("source","target","connect")}


@router.get("/streams")
def streams():
    return monitor.current(False)["streams"]


@router.get("/consistency")
def consistency():
    return monitor.current()["consistency"]


@router.get("/alerts")
def alerts():
    return monitor.current()["alerts"]


@router.get("/cdc-events")
def cdc():
    return monitor.current()["cdc"]


@router.post("/products",status_code=202)
def create(body:Create):
    return demo.launch(dict(mode="manual",initial=body.initial,hold=0))


@router.post("/start",status_code=202)
def start(body:Auto=Auto()):
    return demo.launch(dict(mode="auto",**body.model_dump()))


@router.post("/stop")
def stop():
    session().stop.set()
    return {"status":"STOPPING"}


@router.post("/restore")
def restore():
    if not monitor.enabled:
        raise HTTPException(409,"Không hỗ trợ môi trường này")
    with demo.guard:
        if demo.active and demo.active.s["running"]:
            return stop()
        try:
            return {"restored":demo.restore()}
        except RuntimeError as exc:
            raise HTTPException(409,str(exc))


def command(cmd,stock=None):
    t=session()
    try:
        t.command(cmd,stock)
    except (ValueError,RuntimeError) as exc:
        raise HTTPException(409,str(exc))
    return t.s.copy()


@router.post("/consumer/{action}")
def control(action:Literal["stop","start"]):
    return command("pause" if action=="stop" else "resume")


@router.post("/update-stock")
def change(body:Change):
    if body.product_id!=session().pid:
        raise HTTPException(409,"Chỉ cập nhật sản phẩm của phiên hiện tại")
    return command("update",body.stock)


@router.get("/history")
def history():
    return sorted((demo.read(p) for p in demo.ROOT.glob("CDC-*/summary.json")),
                  key=lambda s:s["started_at"],reverse=True)


@router.get("/result/{rid}")
def result(rid:str,format:Literal["json","csv"]="json",download:bool=False):
    import re
    folder=demo.ROOT/rid
    if not re.fullmatch("CDC-[a-f0-9]{12}",rid) or not (folder/"summary.json").is_file():
        raise HTTPException(404,"Không tìm thấy phiên")
    data={"run":demo.read(folder/"summary.json")}
    for name in ("events","alerts","consistency","cdc-events"):
        rows=[]
        for line in (folder/(name+".jsonl")).read_text(encoding="utf8").splitlines():
            try:
                rows.append(json.loads(line))
            except ValueError:
                continue
        data[name]=rows
    if (folder/"audit.json").exists():
        data["audit"]=demo.read(folder/"audit.json")
    headers={"Content-Disposition":f'attachment; filename="{rid}.{format}"'}
    if format=="csv":
        out=io.StringIO()
        writer=csv.writer(out)
        writer.writerow(["run_id","product_id","source","time","phase","inventory","stock_view","difference","alert_id","partition","offset","pass"])
        for name in ("events","consistency","alerts","cdc-events"):
            for r in data[name]:
                v=r.get("value") or {}
                writer.writerow([rid,data["run"]["product_id"],name,r.get("at"),r.get("phase") or v.get("status") or v.get("op"),
                                 v.get("inventory_stock"),v.get("stock_view_stock"),v.get("difference"),v.get("alert_id"),
                                 r.get("partition"),r.get("offset"),data["run"]["ok"]])
        return Response(out.getvalue(),media_type="text/csv",headers=headers)
    if download:
        return Response(json.dumps(data),media_type="application/json",headers=headers)
    return data
