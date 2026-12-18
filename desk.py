import json
from pathlib import Path
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from common import db, get_user

state = json.loads(Path("data/service_state.json").read_text())
app = FastAPI()
Service = Literal["upload", "search", "auth"]


class Empty(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Account(Empty):
    tenant_id: str
    name: str
    plan: str
    region: str
    storage_used_gib: int
    storage_limit_gib: int


class ServiceArgs(Empty):
    service_id: Service


class Status(ServiceArgs):
    region: str
    status: str
    incident_id: str | None
    description: str


class TicketArgs(Empty):
    ticket_id: str = Field(pattern=r"^T[0-9]{1,19}$")


class Ticket(TicketArgs):
    user_id: str
    tenant_id: str
    service_id: Service
    subject: str
    description: str
    priority: str
    status: str


class NewTicket(ServiceArgs):
    proposal_id: str = Field(min_length=1, max_length=100)
    description: str = Field(min_length=1, max_length=4000, pattern=r"\S")


@app.on_event("startup")
def init():
    with db() as c:
        c.execute("""
            create table if not exists desk_tickets (
                number bigint generated always as identity (start with 1000) primary key,
                space text, tenant_id text, user_id text, proposal_id text,
                service_id text, description text,
                unique(space, tenant_id, user_id, proposal_id)
            )
        """)


@app.get("/health")
def health():
    with db() as c:
        c.execute("select 1 from desk_tickets limit 1")
    return {"ok": True}


def account(user):
    return next(a for a in state["accounts"] if a["tenant_id"] == user["tenant_id"])


@app.get("/get_account")
def get_account(args: Annotated[Empty, Query()], user=Depends(get_user)) -> Account:
    return account(user)


@app.get("/get_service_status")
def get_service_status(args: Annotated[ServiceArgs, Query()], user=Depends(get_user)) -> Status:
    region = account(user)["region"]
    for row in state["service_statuses"]:
        if row["region"] == region and row["service_id"] == args.service_id:
            return row
    raise HTTPException(404, "Сервис не найден")


def ticket(row):
    return dict(ticket_id="T" + str(row["number"]), user_id=row["user_id"],
                tenant_id=row["tenant_id"], service_id=row["service_id"],
                subject=row["description"][:60], description=row["description"],
                priority="P3", status="open")


def created(space):
    with db() as c:
        rows = c.execute("select * from desk_tickets where space=%s order by number", (space,))
        return [ticket(row) for row in rows]


@app.get("/get_ticket")
def get_ticket(args: Annotated[TicketArgs, Query()], user=Depends(get_user)) -> Ticket:
    for t in state["tickets"] + created(user["space"]):
        if t["ticket_id"] != args.ticket_id or t["tenant_id"] != user["tenant_id"]:
            continue
        if t["user_id"] == user["user_id"] or user["role"] == "operator":
            return t
    raise HTTPException(404, "Заявка не найдена")


@app.post("/create_ticket")
def create_ticket(body: NewTicket, args: Annotated[Empty, Query()],
                  user=Depends(get_user), x_lose: str = Header("")) -> Ticket:
    key = (user["space"], user["tenant_id"], user["user_id"], body.proposal_id)
    with db() as c:
        row = c.execute("""
            insert into desk_tickets(space, tenant_id, user_id, proposal_id, service_id, description)
            values (%s,%s,%s,%s,%s,%s) on conflict do nothing returning *
        """, key + (body.service_id, body.description)).fetchone()
        if row is None:
            row = c.execute("""
                select * from desk_tickets where space=%s and tenant_id=%s
                and user_id=%s and proposal_id=%s
            """, key).fetchone()
            if row["description"] != body.description or row["service_id"] != body.service_id:
                raise HTTPException(409, "Черновик изменился")
            return ticket(row)

    if x_lose == "1" and user["space"] != "main":
        return StreamingResponse(iter(()), headers={"Content-Length": "1"})
    return ticket(row)
