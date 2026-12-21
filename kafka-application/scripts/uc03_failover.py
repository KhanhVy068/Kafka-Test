"""Run from kafka-application using python -m scripts.uc03_failover."""
from demo.broker_failover import main
if __name__=="__main__":
    raise SystemExit(main())
