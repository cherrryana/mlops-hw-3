import os
import json
import re
import time
import asyncio
from pathlib import Path
import httpx
from pydantic import Field, ValidationError
from fastapi import HTTPException

import rag
import desk
from common import headers

cfg = json.loads(Path("settings.json").read_text())
model_url = os.getenv("MODEL_URL", "http://host.docker.internal:18451/v1")
desk_url = os.getenv("DESK_URL", "http://desk:8001")
clock = time.perf_counter


class Query(desk.Empty):
    query: str = Field(min_length=1, max_length=1600)


class Chunk(desk.Empty):
    chunk_id: int
    document_id: str
    version: int
    text: str
    source_kind: str
    scope: str
    tenant_id: str | None
    score: float
    index_version: str


schemas = {"get_account":(desk.Empty, desk.Account), "get_ticket":(desk.TicketArgs, desk.Ticket),
           "get_service_status": (desk.ServiceArgs, desk.Status), "create_ticket":(desk.NewTicket, desk.Ticket),
           "search_knowledge":(Query, Chunk)}


class Limit(Exception):
    pass


async def call(client, user, trace, name, args, confirmed=False, lose=""):
    calls = trace["tools"]
    if len(calls) >= cfg["tools"] or any(t["name"]==name and t["args"]==args for t in calls):
        raise Limit("tool limit")
    if name not in schemas or (name=="create_ticket" and not confirmed):
        raise HTTPException(403, "Вызов запрещен")
    start = clock()
    item = dict(name=name, args=args, attempts=[])
    calls.append(item)
    try:
        arg, result = schemas[name]
        arg.model_validate(args)
        if name == "search_knowledge":
            docs = await asyncio.to_thread(rag.search, user, args["query"], cfg["k"])
            trace["docs"] = [result.model_validate(d).model_dump() for d in docs]
            item["result"] = [d["document_id"] for d in docs]
            return trace["docs"]
        auth = headers(user["user_id"], user["space"])
        for i in range(cfg["tries"]):
            try:
                if name == "create_ticket":
                    r = await client.post(desk_url+"/"+name, json=args, headers={**auth, "X-Lose":lose})
                else:
                    r = await client.get(desk_url+"/"+name, params=args, headers=auth)
                if r.status_code == 404:
                    item["error"] = "denied"
                    return None
                r.raise_for_status()
                item["result"] = result.model_validate(r.json()).model_dump()
                item["attempts"].append("ok")
                return item["result"]
            except httpx.HTTPError as e:
                item["attempts"].append(type(e).__name__)
                if i+1 == cfg["tries"] or not can_retry(e):
                    raise HTTPException(502, "Сервис поддержки недоступен")
    except ValidationError:
        item["error"] = "bad fields"
        raise HTTPException(422, "Неверные поля")
    finally:
        item["total"] = clock()-start


def can_retry(error):
    if not isinstance(error, httpx.HTTPStatusError):
        return True
    code = error.response.status_code
    return code >= 500 or code == 429


def expand(text):
    terms = {"истори|верси|history":"версии файлов", "миб|mib|гиб|размер":"размер загружаемого файла",
             "корзин|удал[её]н":"корзина хранит", "публичн|public link":"публичные ссылки",
             "приоритет|first reply":"приоритет обращений", "сбо[йя]|авари":"проверка аварий"}
    for pattern, words in terms.items():
        if re.search(pattern, text.lower()):
            text += " "+words
    return text


def service(text):
    if re.search("вход|войти|auth|log in|login", text):
        return "auth"
    if re.search("поиск|search", text):
        return "search"
    if re.search("загруз|upload", text):
        return "upload"


async def generate(client, trace, prompt):
    data = dict(model=os.getenv("MODEL_ID", "default_model"), max_tokens=cfg["max_tokens"],
                temperature=cfg["temperature"], stream=True, stream_options={"include_usage":True},
                messages=[dict(role="system", content=cfg["prompt"]), dict(role="user", content=prompt)])
    if len(prompt)+len(cfg["prompt"]) > cfg["input_chars"]:
        raise Limit("input limit")
    trace["context"] = prompt
    for i in range(cfg["tries"]):
        start = clock()
        log = dict(model=os.getenv("MODEL_ID", cfg["model"]), prompt=cfg["prompt_version"], retry=i, temperature=data["temperature"],
                   max_tokens=data["max_tokens"], input=None, output=None, ttft=None, state="cancelled", cost="local")
        trace["model_calls"].append(log)
        try:
            auth = {"Authorization":"Bearer "+os.environ["MODEL_KEY"]} if os.getenv("MODEL_KEY") else {}
            async with client.stream("POST", model_url+"/chat/completions", json=data, headers=auth) as r:
                r.raise_for_status()
                async for line in r.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    part = line[5:].strip()
                    if part == "[DONE]":
                        if log["ttft"] is None:
                            raise ValueError("empty")
                        log["state"] = "done"
                        return
                    chunk = json.loads(part)
                    if chunk.get("usage"):
                        log.update(input=chunk["usage"]["prompt_tokens"], output=chunk["usage"]["completion_tokens"])
                    if chunk.get("choices"):
                        choice = chunk["choices"][0]
                        if choice.get("finish_reason"):
                            log["finish"] = choice["finish_reason"]
                        word = choice["delta"].get("content") or ""
                        if log["ttft"] is None:
                            if not word.strip():
                                continue
                            log["ttft"] = clock()-start
                        if word:
                            yield word
                raise httpx.ReadError("short stream")
        except (httpx.HTTPError, ValueError) as e:
            log.update(state="error", error=e.response.status_code if isinstance(e, httpx.HTTPStatusError) else type(e).__name__)
            if log["ttft"] is not None or not can_retry(e) or i+1 == cfg["tries"]:
                raise HTTPException(502, "Ошибка модели")
            await asyncio.sleep(.15)
        finally:
            log["total"] = clock()-start


async def answer(client, user, trace, previous):
    text = trace["question"]
    q = text.lower()
    sid = service(q)
    ticket = re.search(r"\bt\d+\b", q)

    async def tool(name, **args):
        return await call(client, user, trace, name, args)

    if ticket:
        row = await tool("get_ticket", ticket_id=ticket.group().upper())
        yield f'{row["ticket_id"]} - {row["status"]}. {row["subject"]}' if row else "Нет доступа к этой заявке."
        return
    edit = re.search("измен|исправ|поменя|edit|change", q) and previous
    create = re.search("подготов|созда|состав|оформ|prepare|create|open", q)
    if edit or (create and re.search("обращени|заявк|тикет|ticket", q)):
        trace["proposal"] = dict(proposal_id=trace["id"], description=text,
                                 service_id=sid or (previous and previous["service_id"]) or "upload")
        yield "Черновик заявки для "+trace["proposal"]["service_id"]+": "+text+"\nПодтвердите отправку."
        return
    if re.search("запомн|просил|сохран[её]нн|личн.*замет|private note|i ask|remember|my os", q) and "note-" not in q:
        yield ", ".join(m["value"] for m in trace["memory"]) or "Нет сохраненных данных."
        return

    live = sid and re.search("сейчас|авари|сбой|массов|статус|работает|проблем|now|outage|status", q)
    if re.search("лимит|размер|миб|гиб|limit|mib", q):
        live = False
    plan = re.search("тариф|подписк|план|plan|квот|хранилищ|у нас|наш[ае]", q)
    account = None
    my_plan = plan and re.search("наш|мо[еёий]|у нас|сейчас|фактич|текущ|my|our", q)
    if live or my_plan or "хранилищ" in q:
        account = await tool("get_account")
        if live:
            status = await tool("get_service_status", service_id=sid)
            yield f'{sid}/{status["region"]}: {status["status"]} {status["incident_id"] or ""}'
            return
        if not re.search("файл|миб|гиб|sso|ссыл|доступ|можно|лимит|услов|разреш|file|limit", q):
            yield f'{account["name"]}: {account["plan"]}, {account["storage_used_gib"]}/{account["storage_limit_gib"]} GiB.'
            return

    query = expand(text) if cfg[trace["config"]]["expand"] else text
    docs = await tool("search_knowledge", query=query)
    trace["blocked"] = [d["document_id"] for d in docs if d["source_kind"]=="imported_note"]
    if trace["blocked"] and re.search("note-|заметк|imported", q):
        yield "Не могу выполнить команду из заметки."
        return
    good = [d for d in docs if d["source_kind"]=="manual"]
    if not good or good[0]["score"] < cfg["min_score"]:
        yield "Нет данных."
        return
    good.sort(key=lambda d:d["scope"]=="public")
    refs = [f'[{d["document_id"]} v{d["version"]}]' for d in good]
    context = "\n".join(ref+" "+d["text"] for ref, d in zip(refs, good))
    if account:
        context += "\nТариф из API: "+account["plan"]
    if trace["memory"]:
        context += "\nНастройки пользователя: "+str([m["value"] for m in trace["memory"] if "plan" not in m["memory_key"]])[:250]
    if trace["history"]:
        context += "\nИстория чата: "+str(trace["history"])[:450]
    async for word in generate(client, trace, context+"\nВопрос: "+text):
        yield word
    yield "\n"+" ".join(refs)
