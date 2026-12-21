"""Host-side read-only probes. All Kafka dependencies already live in inventory."""
import json
import subprocess
from scripts.deployment import ROOT, selection, host_env

from scripts.deployment import settings,option
TARGET,PROJECT,FILE=settings()
LAB=ROOT.parent/"kafka-infrastructure"/"cluster-local"
KAFKA=["docker","compose","-p","nt132-cluster-local","-f",str(LAB/"compose.yml")] if TARGET=="local-cluster" else None
ENV=host_env(PROJECT,FILE)
APP=selection()[3]
REPORTS=ROOT/"reports"
if TARGET not in ("local-cluster","local-single"):
    REPORTS=REPORTS/PROJECT

def cmd(args, data=None, timeout=30):
    return subprocess.run(args, cwd=ROOT, env=ENV, text=True, encoding="utf8",
                          errors="replace", input=data, stdout=subprocess.PIPE,
                          check=True, timeout=timeout).stdout.strip()

def running():
    from demo.uc03_control import require
    return require().running()


def quorum():
    from demo.uc03_control import require
    return require().quorum()


PROBE = """
import json,sys,datetime
from confluent_kafka.admin import AdminClient
from config.kafka_config import BOOTSTRAP_SERVERS
topics=['orders.created','inventory.results','payments.results','inventory.updated',
        'nt132_inventory.public.products','nt132_inventory.public.reservations']
m=AdminClient({'bootstrap.servers':BOOTSTRAP_SERVERS,'log_level':0}).list_topics(timeout=6)
rows={}
for name in topics:
    topic=m.topics.get(name)
    if not topic or topic.error: raise RuntimeError('Missing topic '+name)
    for n,p in topic.partitions.items():
        rows[name+':'+str(n)]={'leader':p.leader,'replicas':list(p.replicas),'isr':sorted(p.isrs),
                              'followers':[i for i in p.replicas if i!=p.leader]}
sample={}
if sys.argv[1]!='-':
    from services.inventory.database import get_connection
    with get_connection() as db:
        r=db.execute('SELECT snapshot FROM flash_sale_runs WHERE run_id=%s',(sys.argv[1],)).fetchone()
    if r:
        s=r['snapshot']
        sample={k:s.get(k) for k in ('sampled_at','status','sent','processed','consumer_lag','pending_orders')}
        sample['p0_sent']=next((p['sent'] for p in s.get('partitions',[]) if p['partition']==0),None)
print(json.dumps(dict(cluster_id=m.cluster_id,brokers=sorted(m.brokers),rows=rows,sale=sample,
      observed=datetime.datetime.now(datetime.timezone.utc).isoformat())))
"""

def inventory(code,*args):
    return json.loads(cmd(APP+["exec","-T","inventory","python","-B","-",*args],code).splitlines()[-1])

def probe(run="-"):
    return inventory(PROBE,run)

def seed(product,stock):
    ok=inventory("""import sys,json
from services.inventory.database import get_connection, seed_product
with get_connection() as db:
    created=seed_product(db,sys.argv[1],int(sys.argv[2]))
print(json.dumps(created))
""",product,str(stock))
    if not ok:
        raise RuntimeError("Product already exists. Use a fresh run.")
