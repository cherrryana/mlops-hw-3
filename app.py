import os
import json
import asyncio
import hashlib
from uuid import uuid4
from pathlib import Path
from typing import Literal, Annotated
import httpx
from psycopg.types.json import Jsonb
from fastapi import FastAPI, Depends, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import Field

import agent
import desk
import rag
from agent import clock, cfg
from common import get_user, db

app = FastAPI()
slots = asyncio.Semaphore(cfg["parallel"])
Key = Annotated[str, Field(min_length=1, max_length=100)]
version = hashlib.sha256(b"".join(Path(p).read_bytes() for p in
    ["app.py", "agent.py", "desk.py", "common.py", "rag.py", "settings.json", "data/service_state.json"])).hexdigest()[:12]


class Chat(desk.Empty):
    session: Key
    text: str = Field(min_length=1, max_length=1200, pattern=r"\S")
    idempotency_key: Key
    config: Literal["baseline", "candidate"] = "baseline"


class Fact(desk.Empty):
    memory_key: Key
    value: str | None = Field(max_length=250)


class Confirm(desk.Empty):
    proposal_id: Key
    idempotency_key: Key


@app.on_event("startup")
def init():
    with db() as c:
        c.execute("""create table if not exists chats(
            id text primary key, space text, owner text, session text, key text, input jsonb,
            state text, trace jsonb, started timestamptz default now(),
            unique(space,owner,key))""")
        c.execute("""create table if not exists confirmations(
            space text, owner text, key text, proposal text, trace jsonb,
            primary key(space,owner,key))""")


@app.middleware("http")
async def timer(request:Request, call_next):
    request.state.start = clock()
    return await call_next(request)


@app.get("/health")
async def health():
    checks = {}
    with db() as c:
        checks["chunks"] = c.execute("select count(*) as n from chunks where index_name='main'").fetchone()["n"]
        checks["vector"] = c.execute("select extversion from pg_extension where extname='vector'").fetchone()["extversion"]
    async with httpx.AsyncClient(timeout=3, trust_env=False) as client:
        for name, path in [("desk", agent.desk_url+"/health"), ("model", agent.model_url+"/models")]:
            try:
                auth = {"Authorization":"Bearer "+os.environ["MODEL_KEY"]} if name=="model" and os.getenv("MODEL_KEY") else {}
                checks[name] = (await client.get(path, headers=auth)).is_success
            except httpx.HTTPError:
                checks[name] = False
    return checks


def owner(user):
    return user["space"], user["user_id"]


@app.post("/memory")
def memory(body:Fact, user=Depends(get_user)):
    return rag.remember(user, body.memory_key, body.value)


@app.get("/trace/{rid}")
def trace(rid:str, user=Depends(get_user)):
    with db() as c:
        row = c.execute("select trace,state from chats where space=%s and owner=%s and id=%s",
                        owner(user)+(rid,)).fetchone()
        if not row:
            raise HTTPException(404)
        return row["trace"] | {"state":row["state"]}


@app.get("/traces")
def traces(user=Depends(get_user)):
    with db() as c:
        return c.execute("""select id,session,state,started,trace->'config' as config,
            trace->'total' as seconds from chats where space=%s and owner=%s
            order by started desc limit 50""", owner(user)).fetchall()


def lock(c, user, session):
    key = json.dumps(owner(user)+(session,))
    if not c.execute("select pg_try_advisory_lock(hashtextextended(%s,0)) as ok", (key,)).fetchone()["ok"]:
        raise HTTPException(409, "В чате уже есть запрос")


def draft(c, user, session):
    return c.execute("""select trace->'proposal' as data from chats where space=%s and owner=%s
        and session=%s and state='done' and trace ? 'proposal' order by started desc limit 1""",
        owner(user)+(session,)).fetchone()


@app.post("/confirm")
async def confirm(body:Confirm, user=Depends(get_user), x_lose:str=Header("")):
    with db() as c:
        args = owner(user)+(body.proposal_id,)
        row = c.execute("select session from chats where space=%s and owner=%s and id=%s", args).fetchone()
        if not row:
            raise HTTPException(404)
        lock(c, user, row["session"])
        p = draft(c, user, row["session"])
        if not p or p["data"]["proposal_id"] != body.proposal_id:
            raise HTTPException(409, "Черновик устарел")
        key = owner(user)+(body.idempotency_key,)
        c.execute("insert into confirmations values (%s,%s,%s,%s,null) on conflict do nothing", key+(body.proposal_id,))
        old = c.execute("select * from confirmations where space=%s and owner=%s and key=%s", key).fetchone()
        if old["proposal"] != body.proposal_id:
            raise HTTPException(409, "Этот ключ уже занят")
        if old["trace"]:
            return old["trace"]["tools"][-1]["result"]
        info = {"tools":[]}
        try:
            async with asyncio.timeout(cfg["timeout"]), httpx.AsyncClient(timeout=cfg["http_timeout"], trust_env=False) as client:
                ticket = await agent.call(client, user, info, "create_ticket", p["data"], True, x_lose)
        except TimeoutError:
            raise HTTPException(504, "Сервис поддержки не ответил вовремя")
        with c.transaction():
            c.execute("update confirmations set trace=%s where space=%s and owner=%s and key=%s", (Jsonb(info),)+key)
            c.execute("update chats set trace=trace || %s where id=%s", (Jsonb({"confirmation":info}), body.proposal_id))
        return ticket


def event(kind, **fields):
    return "data: "+json.dumps(dict(type=kind, **fields), ensure_ascii=False)+"\n\n"


def replay(t):
    yield event("start", id=t["id"], replay=True)
    if t["state"]=="done":
        yield event("text", text=t["answer"])
        if "proposal" in t:
            yield event("proposal", **t["proposal"])
    yield event("done", state=t["state"])


@app.post("/chat")
async def chat(body:Chat, request:Request, user=Depends(get_user)):
    start = request.state.start
    c = db()
    rid = uuid4().hex
    t = dict(id=rid, state="running", question=body.text, answer="", config=body.config, version=version,
             filters=[user["tenant_id"], user["role"], "current"], docs=[], memory=[], tools=[], model_calls=[], ttft=None)
    group = owner(user)+(body.session,)
    try:
        lock(c, user, body.session)
        c.execute("""update chats set state='cancelled', trace=trace || '{"state":"cancelled"}'
            where space=%s and owner=%s and session=%s and state='running'""", group)
        fresh = c.execute("""insert into chats(id,space,owner,session,key,input,state,trace)
            values (%s,%s,%s,%s,%s,%s,'running',%s) on conflict do nothing returning id""",
            (rid,)+group+(body.idempotency_key, Jsonb(body.model_dump()), Jsonb(t))).fetchone()
        if not fresh:
            old = c.execute("select * from chats where space=%s and owner=%s and key=%s",
                            owner(user)+(body.idempotency_key,)).fetchone()
            if old["input"] != body.model_dump():
                raise HTTPException(409, "Этот ключ уже занят")
            c.close()
            return StreamingResponse(replay(old["trace"]), media_type="text/event-stream")
    except BaseException:
        c.close()
        raise

    async def stream():
        t["state"] = "cancelled"
        try:
            yield event("start", id=rid)
            async with asyncio.timeout(cfg["timeout"]-(clock()-start)), slots, httpx.AsyncClient(
                    timeout=cfg["http_timeout"], trust_env=False) as client:
                before = clock()
                previous = draft(c, user, body.session)
                t["history"] = c.execute("""select trace->>'question' as question,trace->>'answer' as answer
                    from chats where space=%s and owner=%s and session=%s and state='done'
                    and trace->'memory'='[]' order by started desc limit 2""", group).fetchall()
                t["history_time"] = clock()-before
                before = clock()
                t["memory"] = await asyncio.to_thread(rag.recall, user, body.text)
                t["memory_time"] = clock()-before
                async for part in agent.answer(client, user, t, previous and previous["data"]):
                    if await request.is_disconnected():
                        return
                    if t["ttft"] is None and part.strip():
                        t["ttft"] = clock()-start
                    t["answer"] += part
                    yield event("text", text=part)
                if "proposal" in t:
                    yield event("proposal", **t["proposal"])
                t["state"] = "done"
        except (agent.Limit, TimeoutError) as e:
            t.update(state="limit", error=str(e) or "timeout")
        except Exception as e:
            t.update(state="error", error=e.detail if isinstance(e, HTTPException) else type(e).__name__)
        finally:
            t["total"] = clock()-start
            try:
                c.execute("update chats set trace=%s,state=%s where id=%s", (Jsonb(t), t["state"], rid))
            finally:
                c.close()
        yield event("done", state=t["state"], error=t.get("error"))
    return StreamingResponse(stream(), media_type="text/event-stream")
