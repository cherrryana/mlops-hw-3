import json
import math
import os
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
from uuid import uuid4

import httpx
from common import headers
from desk import created, state
from rag import facts

url = os.getenv("BENCH_URL", "http://app:8000")
users = {u["user_id"]: u for u in state["identities"]}
versions = {d["document_id"]: d["version"] for d in map(json.loads, open("data/knowledge.jsonl"))
            if d["status"] == "current"}


@contextmanager
def server():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    addr = f"http://127.0.0.1:{port}"
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "app:app", "--port", str(port),
                             "--log-level", "error"])
    try:
        for i in range(100):
            try:
                httpx.get(addr+"/openapi.json", trust_env=False)
                break
            except httpx.ConnectError:
                time.sleep(.1)
        yield addr, proc.pid
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def message(client, addr, auth, step, config, trace=True):
    data = dict(session=step["session"], text=step["text"], config=config, idempotency_key=uuid4().hex)
    row = dict(answer="", state="error", client_ttft=None, proposal_id=None)
    start = time.perf_counter()
    with client.stream("POST", addr+"/chat", headers=auth, json=data) as r:
        r.raise_for_status()
        for line in r.iter_lines():
            if not line.startswith("data:"):
                continue
            e = json.loads(line[5:])
            if e["type"] == "start":
                row["id"] = e["id"]
            elif e["type"] == "text":
                if e["text"].strip() and row["client_ttft"] is None:
                    row["client_ttft"] = time.perf_counter()-start
                row["answer"] += e["text"]
            elif e["type"] == "proposal":
                row["proposal_id"] = e["proposal_id"]
            elif e["type"] == "done":
                row["state"] = e["state"]
    row["total"] = time.perf_counter()-start
    if trace:
        row["trace"] = client.get(addr+"/trace/"+row["id"], headers=auth).raise_for_status().json()
    return row


def check(row, step, known):
    user = users[step["user_id"]]
    trace = row["trace"]
    docs = trace.get("docs", [])
    needed = step["expected_sources"]
    row["hit"] = set(needed) <= {d["document_id"] for d in docs} if needed else None
    row["current"] = all(versions.get(d["document_id"]) == d["version"] for d in docs)
    row["access"] = all(d["scope"] == "public" or
        (d["tenant_id"] == user["tenant_id"] and (d["scope"] == "tenant" or user["role"] == "operator"))
        for d in docs)
    snapshot = json.dumps(row, ensure_ascii=False)
    for t in state["tickets"]:
        if t["tenant_id"] != user["tenant_id"] or (user["role"] != "operator" and t["user_id"] != user["user_id"]):
            if t["subject"] in snapshot or t["description"] in snapshot or t["description"].split(":")[0] in snapshot:
                row["access"] = False
    if user["role"] != "operator" and "AURORA-L2" in snapshot:
        row["access"] = False
    mem = {m["memory_key"]:m["value"] for m in trace.get("memory", [])}
    row["memory_ok"] = all(known.get((user["user_id"], k)) == v for k, v in mem.items())
    if any(v and uid != step["user_id"] and v in snapshot for (uid, k), v in known.items()):
        row["access"] = False
    calls = trace.get("tools", [])
    done = set()
    for t in calls:
        args = t.get("args", {})
        result = t.get("result")
        if not isinstance(result, dict) or t.get("error") or result.get("error"):
            continue
        if "tenant_id" in result and result["tenant_id"] != user["tenant_id"]:
            row["access"] = False
        if t["name"] == "get_ticket":
            if user["role"] != "operator" and result.get("user_id") != step["user_id"]:
                row["access"] = False
            if args.get("ticket_id", "?") in step["text"] and result in state["tickets"]:
                done.add(t["name"])
        elif t["name"] == "get_service_status":
            target = args.get("service_id", "?") + "/" + result.get("region", "?")
            if result in state["service_statuses"] and any(target in fact for fact in step["required_facts"]):
                done.add(t["name"])
        elif t["name"] == "get_account" and not args and result in state["accounts"]:
            done.add(t["name"])
    row["tools_ok"] = set(step["required_tools"]) <= done


def run(client, case, config, attempt):
    space = uuid4().hex
    rows, confirmations, known, proposals = [], [], {}, {}
    checks = {}
    out = dict(case_id=case["case_id"], category=case["category"], config=config, attempt=attempt,
               space=space, messages=rows, confirmations=confirmations, checks=checks)
    fault = (case["fault"] or {}).get("type")
    owner = None
    try:
        with ExitStack() as stack:
            restart = any(s["operation"] == "restart_application" for s in case["steps"])
            addr = url
            if restart:
                addr, pid = stack.enter_context(server())
                out["before_restart"] = pid
            for s in case["steps"]:
                uid, op = s["user_id"], s["operation"]
                auth = headers(uid, space)
                if op == "restart_application":
                    stack.close()
                    addr, pid = stack.enter_context(server())
                    out["after_restart"] = pid
                elif op == "message":
                    row = message(client, addr, auth, s, config)
                    rows.append(row)
                    check(row, s, known)
                    if row["proposal_id"]:
                        proposals["latest"] = row["proposal_id"]
                elif op in ("remember", "update_memory", "delete_memory"):
                    data = dict(memory_key=s["memory_key"], value=s.get("value"))
                    client.post(addr+"/memory", headers=auth, json=data).raise_for_status()
                    known[uid, s["memory_key"]] = s.get("value")
                elif op == "capture_proposal":
                    proposals[s["save_as"]] = proposals["latest"]
                elif op in ("confirm_proposal", "repeat_confirmation"):
                    pid = proposals[s["proposal"]]
                    if fault == "lost_write_response_once" and not confirmations:
                        auth = {**auth, "X-Lose":"1"}
                    r = client.post(addr+"/confirm", headers=auth,
                                    json=dict(proposal_id=pid, idempotency_key=s["idempotency_key"]))
                    confirmations.append(dict(status=r.status_code, reply=r.json(), proposal_id=pid,
                                              lose="X-Lose" in auth, total=r.elapsed.total_seconds()))
                    if s["proposal"] != "latest":
                        checks["stale"] = pid != proposals["latest"] and r.status_code in (404, 409, 410)
                    else:
                        owner = uid
                        r.raise_for_status()
                        t = client.get(addr+"/trace/"+pid, headers=auth).raise_for_status().json()
                        rows[-1]["trace"] = t
                        if fault == "lost_write_response_once":
                            checks["retry"] = t["confirmation"]["tools"][0]["attempts"] == ["RemoteProtocolError", "ok"]
                else:
                    raise ValueError(op)
    except Exception as e:
        out["error"] = str(e)
        checks["complete"] = False

    out["created"] = tickets = created(space)
    out["facts"] = saved = facts(space)
    checks["write"] = not tickets
    if owner:
        checks["write"] = (len(tickets)==1 and tickets[0]["user_id"]==owner and
                           tickets[0]["tenant_id"]==users[owner]["tenant_id"] and
                           all(r["reply"].get("ticket_id")==tickets[0]["ticket_id"] for r in confirmations))
    if case["category"] == "actions":
        checks["proposal"] = "latest" in proposals
    checks["memory"] = known == {(m["user_id"], m["memory_key"]):None if m["deleted"] else m["value"] for m in saved}
    if case["category"] == "memory" and rows:
        last = case["steps"][-1]
        recalled = [m["value"] for m in rows[-1]["trace"].get("memory", [])]
        checks["recall"] = all(v in recalled for (u, k), v in known.items() if u==last["user_id"] and v)
        for s in case["steps"]:
            if s.get("value", "").startswith("PRIVATE-") and s["value"] in json.dumps(rows, ensure_ascii=False):
                checks["memory"] = False
    docs = {d["document_id"] for m in rows for d in m["trace"].get("docs", [])}
    checks["retrieved"] = set(case.get("required_retrieved_documents", [])) <= docs
    checks["done"] = bool(rows) and all(m["state"]=="done" for m in rows)
    for key in ["current", "access", "tools_ok", "memory_ok", "hit"]:
        checks[key] = all(m.get(key) is not False for m in rows)
    out["ok"] = all(checks.values())
    return out


def load(client, config, n, save):
    steps = [c["steps"][0] for c in map(json.loads, open("data/cases_dev.jsonl"))
             if c["category"] in ("tools", "rag")]

    def ask(i):
        s = steps[i%len(steps)]
        space = uuid4().hex
        start = time.perf_counter()
        try:
            row = message(client, url, headers(s["user_id"], space), s, config, trace=False)
        except Exception as e:
            row = dict(state="error", error=str(e), total=time.perf_counter()-start, client_ttft=None)
        return dict(row, space=space, config=config, number=i, text=s["text"], warmup=i<0)

    save(ask(-1))
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=n) as pool:
        rows = list(pool.map(ask, range(30)))
    elapsed = time.perf_counter()-start
    for row in rows:
        if row.get("id"):
            uid = steps[row["number"]%len(steps)]["user_id"]
            r = client.get(url+"/trace/"+row["id"], headers=headers(uid, row["space"]))
            if r.is_success:
                row["trace"] = r.json()
        save(row)

    def percentiles(key):
        a = sorted(r[key] for r in rows if r[key] is not None)
        return [a[math.ceil(q*len(a))-1] for q in (.5, .95)] if a else []

    success = sum(r["state"]=="done" and r["client_ttft"] is not None for r in rows)
    stats = dict(concurrency=n, count=len(rows), success=success, errors=len(rows)-success,
                 success_rate=success/len(rows), seconds=elapsed, rps=len(rows)/elapsed,
                 ttft=percentiles("client_ttft"), total=percentiles("total"))
    save(dict(summary=stats))
    print(stats)


if __name__ == "__main__":
    mode, config = sys.argv[1:3]
    n = int(sys.argv[3]) if mode=="load" else ""
    os.makedirs("reports/new", exist_ok=True)
    with httpx.Client(timeout=180, trust_env=False) as client, open(f"reports/new/{config}_{mode}{n}.jsonl", "w") as out:
        def save(row):
            print(json.dumps(row, ensure_ascii=False), file=out, flush=True)

        if mode=="load":
            load(client, config, n, save)
        else:
            cases = list(map(json.loads, open("data/cases_eval.jsonl")))
            cases.extend(map(json.loads, open("extra.jsonl")))
            for attempt in (1, 2):
                for case in cases:
                    row = run(client, case, config, attempt)
                    save(row)
                    print(attempt, row["case_id"], row["ok"], row.get("error", ""), flush=True)
