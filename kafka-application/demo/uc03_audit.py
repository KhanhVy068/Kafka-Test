"""Piped to the existing uc02 container. Read-only, one product, sufficient stock, variable quantity."""
import json
import sys
from collections import Counter
from load_testing.flash_sale import order_prefix
from load_testing.flash_sale_controller import get_flash_sale_result,inventory,payment,notification,stock_view

def audit(run):
    s=get_flash_sale_result(run)
    pid=s["product_id"]
    prefix=order_prefix(run)
    expected={f"{prefix}-{i}" for i in range(1,s["count"]+1)}
    pattern=f"^{prefix}-[0-9]+$"
    with inventory.get_connection() as db:
        inv=db.execute("SELECT order_id,product_id,status,quantity FROM reservations WHERE order_id ~ %s",(pattern,)).fetchall()
        stock=db.execute("SELECT stock,version FROM products WHERE product_id=%s",(pid,)).fetchone()
    with payment.get_connection() as db:
        pay=db.execute("SELECT order_id,product_id,payment_event->'data'->>'success' AS ok FROM payment_decisions WHERE order_id ~ %s",(pattern,)).fetchall()
    with notification.get_connection() as db:
        notes=db.execute("SELECT order_id FROM notifications WHERE order_id ~ %s",(pattern,)).fetchall()
    with stock_view.get_connection() as db:
        view=db.execute("SELECT stock_after AS stock,version FROM stock_levels WHERE product_id=%s",(pid,)).fetchone()
    diff={}
    for key,rows in [('inventory',inv),('payment',pay),('notification',notes)]:
        counts=Counter(x["order_id"] for x in rows)
        diff[key]=dict(missing=sorted(expected-set(counts)),extra=sorted(set(counts)-expected),
                       duplicate=sorted(k for k,v in counts.items() if v>1))
    decision={x["order_id"]:x["ok"] for x in pay}
    bad={x["order_id"] for x in inv if x["quantity"]!=s["quantity"] or x["product_id"]!=pid or
         x["status"]!={"true":"RESERVED","false":"RELEASED"}.get(decision.get(x["order_id"]))}
    bad.update(x["order_id"] for x in pay if x["product_id"]!=pid)
    success=sum(x["ok"]=="true" for x in pay)
    expected_stock=s["initial_stock"]-success*s["quantity"]
    good=(s["quantity"]>0 and s["status"]=="COMPLETED" and s.get("error") is None and
          s["sent"]==s["processed"]==s["attempted"]==len(expected) and
          s["send_failed"]==s["unconfirmed"]==s["pending_orders"]==0 and
          not any(any(a.values()) for a in diff.values()) and not bad and
          stock is not None and stock==view and stock["stock"]==expected_stock)
    return dict(ok=good,notifications=len(notes),failure=sum(x["ok"]=="false" for x in pay),
                missing=len(set().union(*(v["missing"] for v in diff.values()))),
                duplicate=len(set().union(*(v["duplicate"] for v in diff.values()))),order_diff=diff,bad_decisions=sorted(bad),success=success,
                expected_stock=expected_stock,stock=stock,view=view,session=s)

if __name__=="__main__":
    print(json.dumps(audit(sys.argv[1]),default=str))
