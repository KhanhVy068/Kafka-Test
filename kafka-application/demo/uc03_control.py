"""UC03 control plane. HTTP handlers never receive a command or a host."""
import json
from pathlib import Path
import re
import subprocess
from uuid import uuid4

from monitoring.cluster_monitor import KAFKA, cmd
from scripts.deployment import ROOT, settings, option, private_ip

ALL={"broker1","broker2","broker3"}


def name(node):
    if type(node) is not int or node not in (1,2,3):
        raise ValueError("Invalid broker")
    return "broker"+str(node)


class LocalBrokerController:
    mode="local"

    def running(self):
        return set(cmd(KAFKA+["ps","--status","running","--services"]).split())

    def quorum(self):
        node=next(iter(self.running() & ALL))
        return cmd(KAFKA+["exec","-T",node,"/opt/kafka/bin/kafka-metadata-quorum.sh",
                          "--bootstrap-server",node+":19092","describe","--status"])

    def instance(self,node):
        ids=cmd(KAFKA+["ps","-a","-q",name(node)]).split()
        if len(ids)!=1:
            raise RuntimeError("Không xác định được container")
        state=json.loads(cmd(["docker","inspect","--format","{{json .State}}",ids[0]]))
        return dict(cid=ids[0],status=state["Status"],finished=state["FinishedAt"])

    def stop_owned(self,node,partition=0,token=None):
        before=self.instance(node)
        if self.running()!=ALL or before["status"]!="running":
            raise RuntimeError("Broker không sẵn sàng")
        cmd(["docker","stop","-t","40",before["cid"]],timeout=65)
        after=self.instance(node)
        if after["cid"]!=before["cid"] or after["status"]!="exited":
            raise RuntimeError("Không xác nhận được container đã dừng")
        return after

    def recover_owned(self,node,receipt):
        actual=self.instance(node)
        if actual["status"]=="running":
            return
        if actual!=receipt or actual["status"]!="exited":
            raise RuntimeError("Container đã thay đổi bên ngoài phiên")
        cmd(["docker","start",actual["cid"]],timeout=60)


class RemoteBrokerController:
    mode="ssh"

    def __init__(self,host,identity,known,cluster):
        self.host=private_ip(host)
        self.cluster=cluster
        if not re.fullmatch(r"[A-Za-z0-9_-]{22}",cluster):
            raise ValueError("Missing Kafka cluster ID")
        for file in (identity,known):
            path=Path(file)
            if not path.is_absolute() or ROOT.parent in path.resolve().parents or "%" in file or "\n" in file:
                raise ValueError("Use dedicated SSH files outside the repository")
        self.argv=["ssh","-F","/dev/null","-T","-o","BatchMode=yes","-o","IdentitiesOnly=yes",
                   "-o","IdentityAgent=none","-o","StrictHostKeyChecking=yes","-o","GlobalKnownHostsFile=/dev/null",
                   "-o","UserKnownHostsFile="+known,"-o","ConnectTimeout=5","-o","ClearAllForwardings=yes",
                   "-o","ServerAliveInterval=5","-o","ServerAliveCountMax=3","-i",identity,
                   "nt132-control@"+self.host,"nt132-control"]

    def request(self,action,**fields):
        if action not in ("status","instance","quorum","stop","recover"):
            raise ValueError("Unsupported action")
        if "node" in fields:
            name(fields["node"])
        request=dict(action=action,cluster=self.cluster,**fields)
        try:
            result=subprocess.run(self.argv,input=json.dumps(request)+"\n",text=True,
                                  capture_output=True,check=True,timeout={"stop":110,"recover":85,"quorum":35}.get(action,15))
            reply=json.loads(result.stdout)
            if reply["cluster"]!=self.cluster:
                raise ValueError("Cluster ID mismatch")
            return reply["result"]
        except (subprocess.SubprocessError,OSError,ValueError,KeyError,TypeError):
            raise RuntimeError("Không xác minh được Broker Control qua SSH") from None

    def running(self):
        return set(self.request("status"))

    def quorum(self):
        return self.request("quorum")

    def instance(self,node):
        return self.request("instance",node=node)

    def stop_owned(self,node,partition,token):
        if type(partition) is not int or partition<0 or not re.fullmatch("[0-9a-f]{32}",token):
            raise ValueError("Invalid stop request")
        receipt=self.request("stop",node=node,partition=partition,token=token)
        if receipt.get("token")!=token or receipt.get("status")!="exited":
            raise RuntimeError("Chưa xác nhận quyền khôi phục")
        return receipt

    def recover_owned(self,node,receipt):
        if receipt.get("cluster")!=self.cluster or not re.fullmatch("[0-9a-f]{32}",receipt.get("token","")):
            raise RuntimeError("Sai phiên khôi phục")
        if self.request("recover",node=node,token=receipt["token"])!="running":
            raise RuntimeError("Chưa xác nhận phục hồi")


def configured():
    target=settings()[0]
    if target=="local-cluster" and option("BROKER_CONTROL_MODE","local")=="local":
        return LocalBrokerController()
    if target in ("azure","distributed") and option("BROKER_CONTROL_MODE")=="ssh":
        try:
            return RemoteBrokerController(option("KAFKA_VM_HOST"),option("BROKER_SSH_IDENTITY"),
                                          option("BROKER_KNOWN_HOSTS"),option("KAFKA_CLUSTER_ID"))
        except ValueError:
            pass
    return None


controller=configured()


def require():
    if controller is None:
        raise RuntimeError("Chỉ quan sát. Chưa cấu hình Broker Control")
    return controller


def instance(node):
    return require().instance(node)


def stop_owned(node,partition=0,token=None):
    return require().stop_owned(node,partition,token)


def recover_owned(node,receipt):
    return require().recover_owned(node,receipt)


# Legacy CLI uses the same ownership checks and never starts an arbitrary broker.
def stop(node):
    global owner
    owner=(node,stop_owned(node,0,uuid4().hex))


owner=None


def start(node):
    global owner
    if not owner or owner[0]!=node:
        raise RuntimeError("Không có biên nhận trong phiên này")
    recover_owned(node,owner[1])
    owner=None
