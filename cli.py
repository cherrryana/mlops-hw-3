import sys
import json
from uuid import uuid4
import os
import httpx
from common import headers

op, *args = sys.argv[1:]
auth = headers(os.getenv("USER_ID", "alice"))
key = os.getenv("KEY", uuid4().hex)
with httpx.Client(base_url="http://app:8000", headers=auth, timeout=60, trust_env=False) as c:
    if op=="chat":
        body = dict(session=args[0], text=args[1], idempotency_key=key, config=os.getenv("CONFIG", "baseline"))
        with c.stream("POST", "/chat", json=body) as r:
            r.raise_for_status()
            for line in r.iter_lines():
                if line.startswith("data:"):
                    e = json.loads(line[5:])
                    if e["type"]=="text":
                        print(e["text"], end="", flush=True)
                    else:
                        print("\n", e)
    else:
        if op=="memory":
            r = c.post("/memory", json=dict(memory_key=args[0], value=args[1] if len(args)>1 else None))
        elif op=="confirm":
            r = c.post("/confirm", json=dict(proposal_id=args[0], idempotency_key=key))
        else:
            r = c.get("/"+"/".join([op]+args))
        print(json.dumps(r.json(), indent=2, ensure_ascii=False))
        r.raise_for_status()
        if op=="health" and not all(r.json()[k] for k in ("chunks", "desk", "vector")):
            sys.exit(1)
