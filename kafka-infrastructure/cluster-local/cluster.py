"""NT132 local 3-node lab. Python 3.9+, Docker Desktop Linux containers."""
import argparse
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
    p = subprocess.run(DC + list(args), cwd=ROOT, check=True,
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
        if count == 1:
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
    print('PASS: 6 topics, 10 partitions, RF=3, ISR=3')


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['config','up','ps','quorum','topics','verify','logs','stop'])
    action=parser.parse_args().action
    if action in ('config','up'):
        dc('config','-q')
        print('Compose config OK')
        if action=='up':
            dc('up','-d')
            dc('ps','-a')
    elif action=='ps': dc('ps','-a')
    elif action=='quorum': check_quorum()
    elif action=='topics': create()
    elif action=='verify': verify(cli('topics','--describe'))
    elif action=='logs': dc('logs','--tail','60')
    elif action=='stop': dc('stop')


if __name__=='__main__':
    try:
        main()
    except (ValueError,OSError,subprocess.CalledProcessError) as exc:
        sys.exit('FAIL: '+str(exc))
