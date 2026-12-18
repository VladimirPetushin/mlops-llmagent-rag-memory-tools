import hashlib
import json
import os
from contextlib import contextmanager
from hmac import compare_digest
from pathlib import Path
from typing import Literal
from uuid import uuid4

from fastapi import HTTPException, Request
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool
from pydantic import BaseModel, ConfigDict, Field


def read(path):
    return json.loads(Path(path).read_text(encoding="utf8"))


def dump(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True)


def digest(s):
    return hashlib.sha256(s.encode()).hexdigest()[:16]


cfg = read("config.json")
state = read("data/service_state.json")
files = ["agent.py", "common.py", "domain.py", "engine.py", "store.py", "schema.sql"]
version = digest("".join(Path(p).read_text() for p in files) + dump(cfg) + dump(state))
corpus = digest(Path("data/knowledge.jsonl").read_text())
pool = ThreadedConnectionPool(1, 16, host="db", user="postgres", password=os.environ["DB_PASSWORD"],
                              connect_timeout=3, options="-c statement_timeout=3000")


@contextmanager
def tx():
    conn = pool.getconn()
    try:
        with conn, conn.cursor(cursor_factory=RealDictCursor) as c:
            yield c
    finally:
        pool.putconn(conn)


def query(sql, *args):
    with tx() as c:
        c.execute(sql, args)
        return [dict(row) for row in c.fetchall()] if c.description else []


def uid():
    return uuid4().hex


def auth(r: Request):
    token = r.headers.get("authorization", "")
    for u in state["identities"]:
        if compare_digest(token.encode(), ("Bearer " + os.environ["TOKEN_" + u["user_id"].upper()]).encode()):
            return u
    raise HTTPException(401, "invalid bearer")


def lab(r):
    return compare_digest(r.headers.get("x-lab", "").encode(), os.environ["LAB_SECRET"].encode())


def space(r):
    return r.headers.get("x-space", "live") if lab(r) else "live"


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


Service = Literal["upload", "auth", "search"]


class Account(Strict):
    tenant_id: str
    name: str
    plan: str
    region: str
    storage_used_gib: int
    storage_limit_gib: int


class Status(Strict):
    service_id: Service
    region: str
    status: str
    incident_id: str | None
    description: str


class Draft(Strict):
    service_id: Service
    subject: str = Field(min_length=1, max_length=100)
    description: str = Field(min_length=1, max_length=1000)
    priority: Literal["P1", "P2", "P3"]


class Ticket(Draft):
    ticket_id: str
    user_id: str
    tenant_id: str
    status: str


class Lookup(Strict):
    ticket_id: str = Field(pattern=r"^T[0-9]{1,32}$")


class Check(Strict):
    service_id: Service


class Search(Strict):
    query: str = Field(min_length=1, max_length=1200)


class Create(Strict):
    proposal_id: str = Field(pattern="^[a-f0-9]{32}$")
    draft: Draft
