TARGET="orders.created:0"
KEYS={f"{name}:{i}" for name in ("orders.created","inventory.results","payments.results","inventory.updated") for i in (0,1)}
KEYS.update("nt132_inventory.public."+table+":0" for table in ("products","reservations"))
IDS={1,2,3}

def healthy(s):
    return (set(s["brokers"])==IDS and set(s["rows"])==KEYS and
            all(set(p["replicas"])==IDS and set(p["isr"])==IDS and p["leader"] in IDS
                for p in s["rows"].values()))

def switched(s, old):
    p=s["rows"].get(TARGET)
    live=IDS-{old}
    return bool(p and p["leader"] in live and set(p["isr"])==live and set(p["replicas"])==IDS)

def show(s):
    print("Brokers",s["brokers"]," | Full ISR:",healthy(s))
    print("Topic:partition".ljust(41),"Leader  Followers   Replicas     ISR")
    for k,p in sorted(s["rows"].items()):
        print(f"{k:41} {p['leader']:<7} {str(p['followers']):11} {str(p['replicas']):12} {p['isr']}")
