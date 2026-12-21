"""No engine mutations, credentials or SSH. Compose renders are kept in memory."""
import importlib.util
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
from unittest import TestCase,skipUnless
from unittest.mock import patch

from scripts.deployment import ROOT, TARGETS, selection, validate, private_ip
from connect_cluster import initialize
from demo import uc03_control as control


def load(name,path):
    spec=importlib.util.spec_from_file_location(name,ROOT.parent/"kafka-infrastructure"/path)
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


agent=load("control_agent","broker-control/agent.py")
infra=load("infra","cluster-local/cluster.py")
CID="A"*22
TOKEN="a"*32


class Targets(TestCase):
    def test_legacy(self):
        old=dict(STACK_MODE="distributed",STACK_ENV=".env.cluster",COMPOSE_PROJECT_NAME="nt132-kafka-cluster")
        self.assertEqual(selection(old),selection(dict(DEPLOYMENT_TARGET="local-cluster")))

    def test_custom_env(self):
        for target in TARGETS:
            dc=selection(dict(DEPLOYMENT_TARGET=target,STACK_ENV=".env.custom"))[3]
            self.assertEqual("docker-compose.streams.yml" in dc,target!="local-single")
            self.assertEqual("docker-compose.cluster.yml" in dc,target=="local-cluster")
        for ip in ("0.0.0.0","8.8.8.8","127.0.0.1","host.docker.internal"):
            with self.assertRaises(ValueError):
                private_ip(ip)

    def test_secrets(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            for target,(_,file) in TARGETS.items():
                template=".env.example" if target=="local-single" else file+".example"
                (root/template).write_bytes((ROOT/template).read_bytes())
                self.assertTrue(initialize(target,True,root))
                data=(root/file).read_bytes()
                self.assertFalse(initialize(target,True,root))
                self.assertTrue((root/file).read_bytes()==data)

    @skipUnless(os.getenv("COMPOSE_CONFIG_TEST")=="1","Compose opt in")
    def test_matrix(self):
        env={k:v for k,v in os.environ.items() if not k.startswith(("KAFKA_","VM_","CDC_","STACK_","COMPOSE_","STREAMS_","APPLICATION_","DEPLOYMENT_"))}
        for line in (ROOT/".env.example").read_text().splitlines():
            if line.endswith("_PASSWORD="):
                env[line[:-1]]=secrets.token_hex(20)
        def render(folder,cmd):
            result=subprocess.run(cmd+["config","--format","json"],cwd=folder,env=env,capture_output=True,timeout=45)
            if result.returncode:
                self.fail("Compose rejected "+str(folder))
            return json.loads(result.stdout)
        for target,(_,file) in TARGETS.items():
            with self.subTest(target=target):
                template=".env.example" if target=="local-single" else file+".example"
                env["KAFKA_CLUSTER_ID"]=CID if target in ("azure","distributed") else "Nt132LabQxeR9bHuor3Gag"
                dc=selection(dict(DEPLOYMENT_TARGET=target))[3]
                dc[dc.index("--env-file")+1]=template
                cfg=render(ROOT,dc+["--profile","*"])
                validate(cfg,target)
                if target=="local-single":
                    continue
                remote=target!="local-cluster"
                ii=ROOT.parent/"kafka-infrastructure"/"cluster-local"
                env["KAFKA_CLUSTER_ID"]=CID if remote else "Nt132LabQxeR9bHuor3Gag"
                cmd=["docker","compose","--env-file",template]
                kafka=render(ii,cmd+["-f","compose.yml"])
                infra.validate(kafka,remote)
                ui=render(ROOT.parent/"kafbat-ui",cmd+["-f","docker-compose.yml","-f","docker-compose.cluster.yml"])
                service=ui["services"]["kafbat-ui"]
                self.assertEqual(service["ports"][0]["host_ip"],"127.0.0.1")
                self.assertEqual(ui["networks"]["default"]["name"],kafka["networks"]["lab"]["name"])
                connect=cfg["services"]["connect"]
                port=connect["ports"][0]
                url="http://{}:{}".format(port["host_ip"],port["published"]) if remote else "http://connect:8083"
                self.assertEqual(service["environment"]["KAFKA_CLUSTERS_0_KAFKACONNECT_0_ADDRESS"],url)
                self.assertEqual(connect["environment"]["CDC_SOURCE_VIEW_HOST"],"stock-view-postgres")
                if remote:
                    hosts=[s["environment"]["KAFKA_ADVERTISED_LISTENERS"].split("HOST://")[1] for s in kafka["services"].values()]
                    self.assertEqual(sorted(hosts),sorted(connect["environment"]["BOOTSTRAP_SERVERS"].split(",")))
                    self.assertFalse(cfg["services"]["stock-view-postgres"].get("ports"))
                print("PASS",target,"listeners, network, bootstrap, CDC, Streams, Kafbat")


class Controllers(TestCase):
    def setUp(self):
        self.remote=control.RemoteBrokerController("192.168.56.10",str(Path(tempfile.gettempdir())/"mock-key"),str(Path(tempfile.gettempdir())/"mock-hosts"),CID)
        d=tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.enterContext(patch.multiple(agent,CLUSTER=CID,LEASE=Path(d.name)/"receipt"))
        self.s=dict(action="stop",node=1,partition=0,cluster=CID,token=TOKEN)

    def test_invalid(self):
        for n in (True,0,4,"1","broker1"):
            with self.assertRaises(ValueError):
                self.remote.instance(n)
        with self.assertRaises(KeyError):
            agent.dispatch(dict(self.s,action="shell"))
        with self.assertRaises(ValueError):
            agent.dispatch(dict(self.s,extra="ignored"))

    def test_local_no_second(self):
        c=control.LocalBrokerController()
        with patch.object(c,"instance",return_value={"status":"running"}),patch.object(c,"running",return_value={"broker1","broker3"}),patch.object(control,"cmd") as call:
            with self.assertRaises(RuntimeError):
                c.stop_owned(1)
            call.assert_not_called()

    def test_ssh(self):
        with patch.object(subprocess,"run") as run:
            run.return_value.stdout=json.dumps(dict(cluster=CID,result=["broker1"]))
            self.assertEqual(self.remote.running(),{"broker1"})
            self.assertIn("StrictHostKeyChecking=yes",run.call_args.args[0])
            self.assertNotIn(TOKEN,run.call_args.args[0])
            for exc in (subprocess.TimeoutExpired("ssh",10),OSError()):
                run.side_effect=exc
                with self.assertRaises(RuntimeError):
                    self.remote.running()

    def test_mismatch(self):
        with self.assertRaises(ValueError):
            agent.dispatch(dict(self.s,cluster="B"*22))
        with patch.object(subprocess,"run") as run:
            run.return_value.stdout=json.dumps(dict(cluster="B"*22,result=[]))
            with self.assertRaises(RuntimeError):
                self.remote.running()

    def test_leader(self):
        output="\n".join(f"Topic: {t} Partition: {p} Leader: 1 Replicas: 1,2,3 Isr: 2,3,1"
                         for t,n in infra.TOPICS.items() for p in range(n))
        agent.safe_leader(output,1,0)
        for data,node in ((output,2),(output.replace("2,3,1","2,3"),1)):
            with self.assertRaises(ValueError):
                agent.safe_leader(data,node,0)

    def test_lost_reply_and_watchdog(self):
        before=dict(cid="id",status="running",finished="old")
        after=dict(cid="id",status="exited",finished="new")
        with patch.object(agent,"run"),patch.object(agent,"running",return_value=control.ALL),patch.object(agent,"quorum"),patch.object(agent,"cli"),patch.object(agent,"safe_leader"),patch.object(agent,"instance") as inspect,patch.object(agent,"docker") as docker:
            inspect.side_effect=[before,before,after]
            agent.dispatch(self.s)  # Simulate loss of the reply
            with self.assertRaises(ValueError):
                agent.dispatch(dict(self.s,node=2))
            with self.assertRaises(ValueError):
                agent.restore(1,"b"*32)
            inspect.side_effect=[dict(after,finished="admin")]
            with self.assertRaises(ValueError):
                agent.restore(1,TOKEN)
            inspect.side_effect=[after,before]
            self.assertEqual(agent.restore(1,TOKEN),"running")
            docker.assert_called_with("start","id",timeout=60)
            self.assertFalse(agent.LEASE.exists())
