"""Create a new application env only. Never patch code or rotate existing credentials."""
import argparse
import os
from pathlib import Path
import re
import secrets
from scripts.deployment import TARGETS, ROOT

def initialize(target, apply=False, root=ROOT):
    file=root/TARGETS[target][1]
    if file.exists():
        print("Keeping existing",file.name)
        return False
    template=root/(".env.example" if target=="local-single" else file.name+".example")
    src=template.read_text(encoding="utf8")
    fields=re.findall(r"^(\w+_PASSWORD)=(.*)$",src,re.M)
    if len(set(k for k,v in fields))!=7 or len(fields)!=7 or any(v for k,v in fields):
        raise ValueError("Expected seven unique empty password fields in template")
    if not apply:
        print("Preview",file.name,"Add --apply only for a NEW deployment with empty volumes.")
        return False
    src=re.sub(r"(?m)^(\w+_PASSWORD)=$",lambda m:m[1]+"="+secrets.token_hex(24),src)
    with os.fdopen(os.open(file,os.O_EXCL|os.O_CREAT|os.O_WRONLY,0o600),"wb") as out:
        out.write(src.encode("utf8"))
    print("Created",file.name)
    return True

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--target",choices=TARGETS,default="local-cluster")
    parser.add_argument("--apply",action="store_true")
    args=parser.parse_args()
    initialize(args.target,args.apply)
