"""NT132 local 3-node lab. Python 3.9+, Docker Desktop Linux containers."""
import argparse
import json
import os
import ipaddress
import time
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
DC = ['docker', 'compose', '-p', 'nt132-cluster-local', '-f', 'compose.yml']
IDS = {1, 2, 3}
BOOT = ','.join(f'broker{i}:19092' for i in sorted(IDS))
TOPICS = {'orders.created': 2, 'inventory.results': 2, 'payments.results': 2,
          'inventory.updated': 2, 'nt132_inventory.public.products': 1,
          'nt132_inventory.public.reservations': 1}


def dc(*args, capture=False):
    p = subprocess.run(DC + list(args), cwd=ROOT, check=True, timeout=240,
                       stdout=subprocess.PIPE if capture else None)
    return p.stdout.decode('utf-8', 'replace') if capture else ''


def cli(tool, *args):
    running = dc('ps', '--status', 'running', '--services', capture=True).split()
    node = next((x for x in running if x in ('broker1','broker2','broker3')), None)
    if not node:
        raise ValueError('No running broker. Run up first.')
    return dc('exec', '-T', node, '/opt/kafka/bin/kafka-'+tool+'.sh',
              '--bootstrap-server', BOOT, *args, capture=True)


def check_quorum():
    status = cli('metadata-quorum', 'describe', '--status')
    print(status)
    leader = re.search(r'LeaderId:\s*(\d+)', status)
    if not leader or int(leader[1]) not in IDS:
        raise ValueError('No active KRaft leader')
    replicas = cli('metadata-quorum', 'describe', '--replication')
    print(replicas)
    members = {int(s.split()[0]) for s in replicas.splitlines()
               if re.match(r'^\s*\d+\s', s) and s.split()[-1].lower() in ('leader','follower')}
    if members != IDS:
        raise ValueError('Expected three controllers. Inspect CurrentVoters and replication.')
    result = cli('broker-api-versions')
    lines = [s for s in result.splitlines() if '(id:' in s]
    print('\n'.join(lines))
    brokers = {int(m[1]) for s in lines if 'ERROR' not in s
               for m in [re.search(r'\(id:\s*(\d+)', s)] if m}
    if brokers != IDS:
        raise ValueError('Expected live broker IDs 1, 2, 3. Wait and check logs.')
    print('PASS: 3 controllers, 3 brokers')


def create():
    check_quorum()
    for topic,count in TOPICS.items():
        args = ['--create','--if-not-exists','--topic',topic,'--partitions',str(count),
                '--replication-factor','3','--config','min.insync.replicas=2']
        import os
        if topic==os.getenv("TOPIC_CONSISTENCY","inventory.consistency"):
            args+=["--config","cleanup.policy=compact"]
        elif topic==os.getenv("TOPIC_DISCREPANCIES","inventory.discrepancies"):
            args+=["--config","cleanup.policy=delete","--config","retention.ms="+os.getenv("DISCREPANCY_RETENTION_MS","604800000")]
        elif count == 1:
            for cfg in ('cleanup.policy=delete','retention.ms=-1','retention.bytes=-1'):
                args += ['--config',cfg]
        print(cli('topics', *args).strip() or topic)
    print('Creation requests finished. Run verify.')


def verify(output):
    wanted = {(t,i) for t,n in TOPICS.items() for i in range(n)}
    seen = set()
    errors = []
    print(f'{"Topic":38} P  Leader  Followers  Replicas  ISR')
    for line in output.splitlines():
        fields = dict(re.findall(r'(Topic|Partition|Leader|Replicas|Isr):\s*([^\s]+)',line))
        t = fields.get('Topic')
        if t not in TOPICS or 'Partition' not in fields:
            continue
        i = int(fields['Partition'])
        leader = fields.get('Leader','-')
        rep = fields.get('Replicas','')
        isr = fields.get('Isr','')
        followers = ','.join(x for x in rep.split(',') if x != leader)
        print(f'{t:38} {i}  {leader:7} {followers:10} {rep:9} {isr}')
        if (leader not in ('1','2','3') or sorted(rep.split(',')) != ['1','2','3']
                or sorted(isr.split(',')) != ['1','2','3'] or (t,i) in seen):
            errors.append((t,i))
        seen.add((t,i))
    if seen != wanted or errors:
        raise ValueError(f'Invalid leader/replicas/ISR: {errors}. Missing or extra: {sorted(seen ^ wanted)}')
    print(f'PASS: {len(TOPICS)} topics, {len(seen)} partitions, RF=3, ISR=3')


def validate(config, remote):
    services=config["services"]
    if set(services)!={"broker1","broker2","broker3"}:
        raise ValueError("Expected three brokers")
    ids=set()
    ports=set()
    hosts=set()
    for node in sorted(IDS):
        s=services[f"broker{node}"]
        env=s["environment"]
        ids.add(env["CLUSTER_ID"])
        port,=s["ports"]
        ip=ipaddress.IPv4Address(port.get("host_ip",""))
        hosts.add(ip)
        if remote:
            if not any(ip in ipaddress.ip_network(n) for n in ("10.0.0.0/8","172.16.0.0/12","192.168.0.0/16")):
                raise ValueError("Private bind IP required")
        elif not ip.is_loopback:
            raise ValueError("Local broker requires loopback")
        published=int(port["published"])
        ports.add(published)
        if (port["target"]!=9092 or not 1024<=published<=65535 or
            env["KAFKA_NODE_ID"]!=str(node) or
            env["KAFKA_ADVERTISED_LISTENERS"]!=f"INTERNAL://broker{node}:19092,HOST://{ip}:{published}"):
            raise ValueError("Invalid node or advertised listener")
    if len(hosts)!=1 or len(ports)!=3 or len(ids)!=1 or not re.fullmatch(r"[A-Za-z0-9_-]{22}",next(iter(ids))):
        raise ValueError("Invalid port or cluster ID")
    if remote == ("Nt132LabQxeR9bHuor3Gag" in ids):
        raise ValueError("Keep the local ID. Set a unique stable KAFKA_CLUSTER_ID for each VM lab")
    return next(iter(ids))


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['config','up','ps','quorum','topics','verify','logs','stop'])
    parser.add_argument("--uc01",action="store_true",help="Include phase 12 topics")
    parser.add_argument("--env-file",type=Path)
    parser.add_argument("--project",default="nt132-cluster-local")
    parser.add_argument("--wait",type=int,default=0)
    args=parser.parse_args()
    if not re.fullmatch(r"nt132-cluster-[a-z0-9-]+",args.project):
        raise ValueError("Invalid cluster project")
    DC[3]=args.project
    if args.env_file:
        DC.extend(["--env-file",str(args.env_file.resolve(strict=True))])
    remote=args.project!="nt132-cluster-local"
    if remote and not args.env_file:
        raise ValueError("Provide --env-file")
    identity=validate(json.loads(dc("config","--format","json",capture=True)),remote)
    if args.action not in ("up","config","logs","ps","stop"):
        deadline=time.monotonic()+args.wait
        while True:
            try:
                raw=cli("metadata-quorum","describe","--status")
                if not re.search(r"ClusterId:\s*"+re.escape(identity)+r"\s",raw):
                    raise ValueError("Unexpected live Kafka cluster ID")
                break
            except (ValueError,subprocess.CalledProcessError):
                if time.monotonic()>=deadline:
                    raise
                time.sleep(3)
    action=args.action
    if args.uc01:
        import os
        n=int(os.getenv("STREAMS_PARTITIONS","2"))
        TOPICS.update({os.getenv("STOCK_VIEW_CDC_TOPIC_PREFIX","nt132_stock_view")+".public.stock_levels":1,
                       os.getenv("TOPIC_CONSISTENCY","inventory.consistency"):n,
                       os.getenv("TOPIC_DISCREPANCIES","inventory.discrepancies"):n})
    if action in ('config','up'):
        dc('config','-q')
        print('Compose config OK')
        if action=='up':
            dc('up','-d')
            dc('ps','-a')
    elif action=='ps': dc('ps','-a')
    elif action=='quorum': check_quorum()
    elif action=='topics': create()
    elif action=='verify':
        output=cli('topics','--describe')
        verify(output)
        for topic in TOPICS:
            header=next((line for line in output.splitlines() if re.search(
                r"Topic:\s*"+re.escape(topic)+r"\s",line) and "PartitionCount:" in line),"")
            if "min.insync.replicas=2" not in header:
                raise ValueError("Check min ISR on "+topic)
        print("Offline partitions 0, under-replicated partitions 0, min ISR 2")
    elif action=='logs': dc('logs','--tail','60')
    elif action=='stop': dc('stop')


if __name__=='__main__':
    try:
        main()
    except (ValueError,OSError,subprocess.SubprocessError) as exc:
        sys.exit('FAIL: '+str(exc))
