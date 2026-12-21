"""Shared host-side selector. Never evaluate a dotenv file as shell."""
import os
from pathlib import Path
import re
import sys
from ipaddress import IPv4Address

ROOT = Path(__file__).resolve().parents[1]
TARGETS = {
    "local-single": ("nt132-kafka-test-4b", ".env.test4b"),
    "local-cluster": ("nt132-kafka-cluster", ".env.cluster"),
    "distributed": ("nt132-kafka", ".env.vm"),
    "azure": ("nt132-kafka-azure", ".env.azure"),
}


def settings(env=None, *, dashboard=True):
    e = os.environ if env is None else env
    mode = e.get("STACK_MODE")
    if mode not in (None, "local", "distributed"):
        raise ValueError("Unknown STACK_MODE")
    target = e.get("DEPLOYMENT_TARGET") or (
        "local-cluster" if mode=="distributed" and e.get("STACK_ENV")==".env.cluster"
        else "distributed" if mode=="distributed" else "local-single")
    if target not in TARGETS:
        raise ValueError("Invalid DEPLOYMENT_TARGET")
    local = target=="local-single"
    if mode and (mode=="local") != local:
        raise ValueError("STACK_MODE does not match target")
    project, filename = TARGETS[target]
    if local and not dashboard:
        project, filename = "nt132-kafka", ".env"
    project = e.get("COMPOSE_PROJECT_NAME", project)
    filename = e.get("STACK_ENV", filename)
    if not re.fullmatch(r"nt132-kafka(-[a-z0-9-]+)?",project):
        raise ValueError("Unexpected project")
    if not re.fullmatch(r"\.env(\.[a-zA-Z0-9_-]+)?",filename) or filename.endswith(".example"):
        raise ValueError("Unexpected STACK_ENV")
    for key, (reserved, file) in TARGETS.items():
        if filename==file and key!=target:
            raise ValueError("STACK_ENV does not match deployment target")
        if key in ("local-cluster","azure") and project==reserved and key!=target:
            raise ValueError("Reserved Compose project")
    if filename==".env.cluster" and project!=TARGETS[target][0]:
        raise ValueError("Wrong cluster project")
    return target,project,filename


def selection(env=None, *, dashboard=True):
    target, project, filename = settings(env,dashboard=dashboard)
    remote = target!="local-single"  # broker lives outside the application compose
    suffixes = ["", ".local", ".cdc", ".cdc.local"]
    if remote:
        suffixes.append(".distributed")
        suffixes.append(".cluster" if target=="local-cluster" else ".vm")
        suffixes.append(".streams")
    cmd = ["docker","compose","-p",project,"--env-file",filename]
    for suffix in suffixes:
        cmd += ["-f","docker-compose"+suffix+".yml"]
    return project,filename,remote,cmd+["--profile","inventory"]


def option(key, default="", env=None):
    # Only read individual non-secret scalar settings. Compose handles interpolation.
    e=os.environ if env is None else env
    if key in e:
        return e[key]
    path=ROOT/settings(e)[2]
    if path.is_file():
        for line in reversed(path.read_text(encoding="utf-8-sig").splitlines()):
            if line.startswith(key+"="):
                return line.partition("=")[2].strip().strip("'\"")
    return default


def private_ip(text):
    ip=IPv4Address(text)
    if not (ip.packed[0]==10 or ip.packed[:2]==bytes([192,168]) or
            (ip.packed[0]==172 and 16<=ip.packed[1]<=31)):
        raise ValueError("Require RFC1918 private IPv4")
    return str(ip)


def dashboard_port():
    port=int(option("DASHBOARD_PORT","18001"))
    if not 1024<=port<=65535 or option("DASHBOARD_BIND_HOST","127.0.0.1")!="127.0.0.1":
        raise ValueError("Dashboard requires loopback and a valid port")
    return port


def host_env(project, filename):
    env = dict(os.environ, COMPOSE_PROJECT_NAME=project, STACK_ENV=filename,
               PYTHONUTF8="1", MSYS_NO_PATHCONV="1")
    env.pop("COMPOSE_PROFILES", None)
    return env


def validate(config,target):
    apps=config["services"]
    if target=="local-single":
        if "broker" not in apps:
            raise ValueError("Missing single broker")
        return
    if {"broker","topic-init"} & apps.keys():
        raise ValueError("Unexpected broker on application host")
    local=target=="local-cluster"
    boot=apps["connect"]["environment"]["BOOTSTRAP_SERVERS"]
    endpoints=boot.split(",")
    if len(set(endpoints))!=3 or len(endpoints)!=3:
        raise ValueError("Expected exactly three Kafka endpoints")
    if local:
        if set(endpoints)!={f"broker{i}:19092" for i in (1,2,3)}:
            raise ValueError("Use internal listeners for local-cluster")
    else:
        if any(net.get("external") for net in config["networks"].values()):
            raise ValueError("External Docker network on Application VM")
        hosts=set()
        for endpoint in endpoints:
            host,port=endpoint.split(":")
            hosts.add(private_ip(host))
            if not 1024<=int(port)<=65535:
                raise ValueError("Invalid broker port")
        if len(hosts)!=1:
            raise ValueError("Use three ports on the Kafka VM")
        app_ip=private_ip(apps["connect"]["ports"][0]["host_ip"])
        tools=apps["uc02"]["environment"]
        if app_ip in hosts or tools["KAFKA_VM_HOST"] not in hosts:
            raise ValueError("Unexpected private network")
        if not re.fullmatch("[a-zA-Z0-9_-]{22}",tools["EXPECTED_CLUSTER_ID"]):
            raise ValueError("Invalid Kafka VM cluster ID")
    for name,service in apps.items():
        values=service.get("environment",{})
        if values.get("KAFKA_BOOTSTRAP_SERVERS",boot)!=boot or values.get("STREAMS_BOOTSTRAP_SERVERS",boot)!=boot:
            raise ValueError("Bootstrap mismatch on "+name)
        if set(service.get("depends_on",{}))-apps.keys():
            raise ValueError("Unresolved dependency")
        for port in service.get("ports",[]):
            if name!="connect" or local:
                if port.get("host_ip")!="127.0.0.1":
                    raise ValueError("Invalid port binding")
    streams=apps["inventory-streams"]["environment"]
    if (streams["STREAMS_REPLICATION_FACTOR"],streams["STREAMS_MIN_ISR"])!=("3","2"):
        raise ValueError("Require RF3 / minimum ISR2")
    connect=apps["connect"]["environment"]
    if any(connect[f"CONNECT_{k}_STORAGE_REPLICATION_FACTOR"]!="3" for k in ("CONFIG","OFFSET","STATUS")):
        raise ValueError("Require CDC_REPLICATION_FACTOR=3")


if __name__=="__main__":
    import json
    try:
        if sys.argv[1:]==["port"]:
            print(dashboard_port())
        else:
            target,project,file=settings(dashboard=False)
            if sys.argv[1:]==["validate"]:
                validate(json.load(sys.stdin),target)
            else:
                print(target,project,file,*selection(dashboard=False)[3],sep="\n")
    except (KeyError,IndexError,ValueError):
        sys.exit("Invalid target, Compose configuration, private IP, RF or port")
