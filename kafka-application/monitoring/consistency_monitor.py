"""One read-only observer per dashboard, in the selected Compose network."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
import sys
from urllib.request import urlopen
from confluent_kafka import Consumer, TopicPartition
from services.inventory import database as inventory
from services.stock_view import database as view

env = os.environ
topics = {
    env["CDC_TOPIC_PREFIX"]+".products": "inventory",
    env["STOCK_VIEW_CDC_TOPIC_PREFIX"]+".levels": "stock_view",
    env["TOPIC_CONSISTENCY"]: "consistency",
    env["TOPIC_DISCREPANCIES"]: "alerts",
    env.get("TOPIC_INVENTORY_UPDATED", "inventory.updated"): "updated",
}
os.environ.update(PGCONNECT_TIMEOUT="3",PGOPTIONS="-c default_transaction_read_only=on -c statement_timeout=3000")


def fetch(path):
    try:
        with urlopen("http://"+path,timeout=2) as r:
            return json.load(r)
    except Exception:
        return None


def connector(name):
    s=fetch("connect:8083/connectors/"+name+"/status") or {}
    return dict(name=name,state=s.get("connector",{}).get("state","UNKNOWN"),
                task=next((t["state"] for t in s.get("tasks",[]) if t["id"]==0),"UNKNOWN"))


def db(module):
    try:
        with module.get_connection() as conn:
            query=("SELECT product_id,product_name,stock,version,updated_at FROM products"
                   if module==inventory else "SELECT product_id,stock_after AS stock,version,updated_at FROM stock_levels")
            return {row["product_id"]:row for row in conn.execute(query)}
    except Exception:
        return None


def observe():
    c=Consumer({"bootstrap.servers":env["STREAMS_BOOTSTRAP_SERVERS"],"group.id":"nt132-uc01-observer",
                "isolation.level":"read_committed","enable.auto.commit":False,"enable.auto.offset.store":False,
                "auto.offset.reset":"earliest","enable.partition.eof":True,"log_level":0})
    meta=c.list_topics(timeout=10)
    parts=[]
    loading={}
    for topic,kind in topics.items():
        for p in meta.topics[topic].partitions:
            low,high=c.get_watermark_offsets(TopicPartition(topic,p),timeout=5)
            start=low if kind=="consistency" else max(low,high-(2000 if kind=="alerts" else 150))
            if high>start:
                loading[topic,p]=high
            parts.append(TopicPartition(topic,p,start))
    c.assign(parts)
    with ThreadPoolExecutor(max_workers=6) as pool:
        try:
            for _ in sys.stdin:
                jobs=dict(inventory=pool.submit(db,inventory),stock_view=pool.submit(db,view),
                          connect=pool.submit(fetch,"connect:8083/connectors"),
                          source=pool.submit(connector,"nt132-inventory"),
                          target=pool.submit(connector,"nt132-stock-view"),
                          streams=pool.submit(fetch,"inventory-streams:7070/status"))
                records=[]
                for m in c.consume(1500,timeout=.55):
                    if m.error():
                        continue
                    try:
                        kind=topics[m.topic()]
                        value=json.loads(m.value()) if m.value() else None
                        key=m.key().decode()
                        if kind in ("inventory", "stock_view"):
                            product = json.loads(key)["product_id"]
                        elif kind == "updated":
                            product = value["data"]["product_id"]
                        else:
                            product = key
                        if value is not None and not isinstance(value,dict):
                            raise ValueError()
                        if value:
                            value.pop("joined",None)
                        ts=m.timestamp()[1]
                        records.append(dict(kind=kind,product_id=product,topic=m.topic(),partition=m.partition(),
                            offset=m.offset(),at=datetime.fromtimestamp(ts/1000,timezone.utc).isoformat() if ts>=0 else None,
                            value=value))
                    except (ValueError,TypeError,KeyError,AttributeError):
                        print("Invalid monitoring record",m.topic(),m.partition(),m.offset(),file=sys.stderr)
                data={k:f.result() for k,f in jobs.items()}
                data["connect"]="RUNNING" if isinstance(data["connect"],list) else "UNKNOWN"
                data["names"]=dict(inventory=env["CDC_TOPIC_PREFIX"]+".products",
                                   stock_view=env["STOCK_VIEW_CDC_TOPIC_PREFIX"]+".levels",
                                   updated=env.get("TOPIC_INVENTORY_UPDATED","inventory.updated"))
                if loading:
                    for pos in c.position(parts):
                        key=(pos.topic,pos.partition)
                        if key in loading and pos.offset>=loading[key]:
                            del loading[key]
                data["caught_up"]=not loading
                data["records"]=records
                data["observed"]=datetime.now(timezone.utc).isoformat()
                print(json.dumps(data,default=str),flush=True)
        finally:
            c.close()


if __name__=="__main__":
    observe()
