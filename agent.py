import asyncio
import os
import re
from time import perf_counter as clock
from typing import Annotated

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from psycopg2.errors import UniqueViolation
from pydantic import Field

from common import Strict, auth, cfg, corpus, digest, dump, lab, query, space, tx, uid, version
from engine import DOMAIN, URL, Run, client, ms
from store import remember

app = FastAPI(title="NimbusDesk")
slots = asyncio.Semaphore(cfg["parallel"])
CONFIG = os.environ.get("CONFIG", "baseline")
assert CONFIG in ("baseline", "candidate")

Key = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]{1,80}$")]


class Ask(Strict):
    session: Key
    idempotency_key: Key
    text: str = Field(default="", max_length=1000)
    confirm: str = Field(default="", pattern="^([a-f0-9]{32})?$")


class Fact(Strict):
    key: Key
    value: str | None = Field(max_length=400)


@app.get("/health")
async def health():
    result = {"config": CONFIG, "version": version}
    try:
        result["chunks"] = query("select count(*) as n from kb_chunks where idx='main'")[0]["n"]
    except Exception:
        result["chunks"] = 0
    for name, url in [("domain", DOMAIN + "/health"), ("llm", URL + "/models")]:
        try:
            resp = await client.get(url, timeout=3)
            result[name] = resp.is_success and (
                name != "llm" or cfg["model"] in [m["id"] for m in resp.json()["data"]]
            )
        except Exception:
            result[name] = False
    return result


@app.put("/memory")
def memory(r: Request, data: Fact):
    stale = lab(r) and r.headers.get("x-fault") == "stale_vector_memory"
    return remember(space(r), auth(r)["user_id"], data.key, data.value, stale)


@app.get("/trace/{rid}")
def trace(r: Request, rid: str):
    sql = "select id,status,config,trace from requests where ns=%s and owner=%s and id=%s"
    rows = query(sql, space(r), auth(r)["user_id"], rid)
    if not rows:
        raise HTTPException(404)
    return rows[0]


@app.get("/history/{sid}")
def history(r: Request, sid: str):
    sql = "select question,answer,id from messages where ns=%s and owner=%s and sid=%s and active order by seq"
    return query(sql, space(r), auth(r)["user_id"], sid)


@app.get("/", response_class=HTMLResponse)
def viewer():
    return """<!doctype html><meta charset=utf-8><title>NimbusDesk</title>
    <style>body{font:18px system-ui;max-width:980px;margin:5% auto;color:#123}
    input,button{padding:10px;width:28%}pre{white-space:pre-wrap;background:#eef5fa;padding:14px}</style>
    <h1>NimbusDesk · Трассы</h1>
    <input id=key type=password placeholder="Токен"><input id=rid placeholder="ID запроса">
    <button onclick="show()">Показать этапы</button><pre id=out></pre>
    <script>async function show(){
    let res=await fetch('/trace/'+encodeURIComponent(rid.value),{headers:{Authorization:'Bearer '+key.value}});
    out.textContent=JSON.stringify(await res.json(),null,2)}</script>"""


def event(name, **body):
    return "event: " + name + "\ndata: " + dump({"event": name, **body}) + "\n\n"


def scrub(data):
    raw = dump(data)
    for k, v in os.environ.items():
        if k.startswith("TOKEN_") or k in ("LAB_SECRET", "DB_PASSWORD"):
            raw = raw.replace(v, "[redacted]")
    return re.sub(r"(?i)bearer [A-Za-z0-9._-]+", "Bearer [redacted]", raw)


def finish(tr):
    fields = ("id", "status", "proposal", "ticket", "error")
    return event("end", **{k: tr.get(k) for k in fields})


@app.post("/chat")
async def chat(r: Request, data: Ask):
    t = clock()
    if bool(data.text.strip()) == bool(data.confirm):
        raise HTTPException(422, "text xor confirm")
    u = auth(r)
    ns, owner = space(r), u["user_id"]
    key = (ns, owner, data.session)
    ik, fp = data.idempotency_key, digest(dump(data.model_dump()))
    rid = uid()
    try:
        with tx() as c:
            c.execute("insert into dialogs values(%s,%s,%s) on conflict do nothing", key)
            c.execute(
                """update requests set status='error' where ns=%s and owner=%s
                     and sid=%s and status='running' and created<now()-%s*interval '1 second'""",
                (*key, cfg["timeout"] + 5),
            )
            c.execute(
                """insert into requests(id,ns,owner,sid,ik,fingerprint,status,config)
                         values(%s,%s,%s,%s,%s,%s,'running',%s)""",
                (rid, *key, ik, fp, CONFIG),
            )
    except UniqueViolation:
        rows = query("select * from requests where ns=%s and owner=%s and ik=%s", ns, owner, ik)
        if not rows or rows[0]["fingerprint"] != fp or rows[0]["status"] != "done":
            raise HTTPException(409, "busy_or_key_conflict")
        old = rows[0]
        events = [event("start", id=old["id"], replay=True), event("text", text=old["answer"]), finish(old["trace"])]
        return StreamingResponse(iter(events), media_type="text/event-stream")

    tr = dict(id=rid, config=CONFIG, version=version, corpus=corpus, index=cfg["index"],
              llm=[], tools=[], ttft_ms=None)
    run = Run(tr, u, ns, data.session, r)

    async def stream():
        answer = ""
        status = "cancelled"
        try:
            yield event("start", id=rid, config=CONFIG)
            async with asyncio.timeout_at(asyncio.get_running_loop().time() + cfg["timeout"] - (clock() - t)):
                async with slots:
                    tr["admitted_ms"] = ms(t)
                    async for part in run.answer(data.text, data.confirm):
                        if tr["ttft_ms"] is None and part.strip():
                            tr["ttft_ms"] = ms(t)
                        answer += part
                        yield event("text", text=part)
                    status = "done"
        except HTTPException as e:
            tr["error"] = e.detail
            status = "rejected"
        except TimeoutError:
            status = "limit"
            tr["error"] = "deadline"
        except Exception as e:
            reason = str(e) if isinstance(e, RuntimeError) else type(e).__name__
            tr["error"] = reason
            status = "limit" if reason.endswith("_limit") else "error"
        finally:
            tr.update(status=status, stream_end_ms=ms(t), chars=len(answer))
            with tx() as c:
                if status == "done":
                    c.execute("insert into messages(id,ns,owner,sid,question,answer) values(%s,%s,%s,%s,%s,%s)",
                              (rid, *key, data.text or "confirm " + data.confirm, answer))
                tr["total_ms"] = ms(t)
                c.execute("update requests set status=%s,answer=%s,trace=%s where id=%s",
                          (status, answer if status == "done" else None, scrub(tr), rid))
        yield finish(tr)

    return StreamingResponse(stream(), media_type="text/event-stream", headers={"Cache-Control": "no-store"})
