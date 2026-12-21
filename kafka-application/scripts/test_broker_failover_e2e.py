"""Explicit live E2E. Never triggered by pytest collection."""
if __name__=="__main__":
    from demo.broker_failover import Trial
    raise SystemExit(0 if Trial().execute(25) else 1)
