from fastapi import FastAPI, HTTPException, Request, Response

from common import Account, Check, Create, Lookup, Status, Ticket, auth, dump, lab, query, space, state, tx, uid

app = FastAPI()
query("""create table if not exists tickets(
 ns text, id text, owner text, proposal text, body jsonb,
 primary key(ns,id),unique(ns,owner,proposal))""")


def account(u):
    return next(x for x in state["accounts"] if x["tenant_id"] == u["tenant_id"])


@app.get("/health")
def health():
    return {"ok": bool(query("select 1"))}


@app.post("/get_account", response_model=Account)
def get_account(r: Request):
    return account(auth(r))


@app.post("/get_service_status", response_model=Status)
def status(r: Request, data: Check):
    region = account(auth(r))["region"]
    for s in state["service_statuses"]:
        if s["region"] == region and s["service_id"] == data.service_id:
            return s
    raise HTTPException(404)


@app.post("/get_ticket", response_model=Ticket)
def get_ticket(r: Request, data: Lookup):
    u = auth(r)
    rows = query("select body from tickets where ns=%s and id=%s", space(r), data.ticket_id)
    candidates = [x["body"] for x in rows] + state["tickets"]
    for t in candidates:
        if (
            t["ticket_id"] == data.ticket_id
            and t["tenant_id"] == u["tenant_id"]
            and (u["role"] == "operator" or t["user_id"] == u["user_id"])
        ):
            return t
    raise HTTPException(404, "нет доступа или обращение не найдено")


@app.post("/create_ticket", response_model=Ticket)
def create(r: Request, data: Create):
    u = auth(r)
    if not lab(r):
        raise HTTPException(403)
    key = (space(r), u["user_id"], data.proposal_id)
    ticket = Ticket(**data.draft.model_dump(), user_id=u["user_id"], tenant_id=u["tenant_id"],
                    ticket_id="T" + str(int(uid()[:16], 16)), status="open")
    with tx() as c:
        c.execute(
            "insert into tickets(ns,owner,proposal,id,body) values(%s,%s,%s,%s,%s) on conflict do nothing",
            (*key, ticket.ticket_id, dump(ticket.model_dump())),
        )
        inserted = c.rowcount
        c.execute("select body from tickets where ns=%s and owner=%s and proposal=%s", key)
        result = c.fetchone()["body"]
        if any(result[k] != v for k, v in data.draft.model_dump().items()):
            raise HTTPException(409)
    if inserted and r.headers.get("x-fault") == "lost_write_response_once":
        return Response(b"", headers={"content-length": "123"})
    return result
