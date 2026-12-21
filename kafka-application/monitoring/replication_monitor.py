from datetime import datetime

def changes(prev, current):
    events=[]
    for k,p in current["rows"].items():
        old=prev["rows"].get(k)
        if old:
            for field in ("leader","isr"):
                if old[field]!=p[field]:
                    events.append([k,field,old[field],p[field]])
    return events

def progress(samples, since, target="p0_sent"):
    # Ignore stale snapshots produced before the first observed failover.
    valid=[s for s in samples if s.get("sampled_at") and
           datetime.fromisoformat(s["sampled_at"])>datetime.fromisoformat(since)
           and all(isinstance(s.get(k),int) for k in ("sent","processed",target))]
    if len(valid)<2: return {}
    return {k:valid[-1][k]-valid[0][k] for k in ("sent","processed",target)}
