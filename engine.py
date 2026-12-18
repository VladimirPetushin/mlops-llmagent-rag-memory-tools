import asyncio
import json
import os
import re
from time import perf_counter as clock

import httpx
from fastapi import HTTPException

import common as db
from common import Draft, cfg, dump, query, tx, uid
from store import recall, search

URL = "http://llm:8000/v1"
DOMAIN = "http://domain:8001"
client = httpx.AsyncClient(trust_env=False)
schemas = {
    "get_account": (db.Strict, db.Account),
    "get_service_status": (db.Check, db.Status),
    "get_ticket": (db.Lookup, db.Ticket),
    "create_ticket": (db.Create, db.Ticket),
    "search_knowledge": (db.Search, list)
}

def ms(start):
    return round(1000 * (clock() - start), 2)

def service(q):
    if re.search("поиск|найти|находит|search", q):
        return "search"
    if re.search("вход|авторизац|войти|auth|логин", q):
        return "auth"
    return "upload"

def validate(name, args, confirmed=False):
    if name not in schemas:
        raise ValueError("unknown_tool")
    if name == "create_ticket" and not confirmed:
        raise PermissionError("confirmation_required")
    return schemas[name][0](**args)

async def tokens(messages, options, span, mock, fault):
    if mock:
        if fault in ("429", "503", "timeout") and not span["retry"]:
            if fault == "timeout":
                raise httpx.ReadTimeout("model")
            httpx.Response(int(fault), request=httpx.Request("POST", URL)).raise_for_status()
        if fault == "slow":
            await asyncio.sleep(2)
        yield "Тестовый ответ"
        if fault == "partial":
            raise httpx.ReadError("broken stream")
        return
    body = dict(options, messages=messages, stream=True, stream_options={"include_usage": True})
    async with client.stream("POST", URL + "/chat/completions", json=body, timeout=cfg["provider_timeout"]) as r:
        r.raise_for_status()
        async for line in r.aiter_lines():
            if line == "data: [DONE]":
                return
            if line.startswith("data: "):
                data = json.loads(line[6:])
                if data.get("usage"):
                    span["usage"] = data["usage"]
                for choice in data["choices"]:
                    if choice.get("finish_reason"):
                        span["finish"] = choice["finish_reason"]
                    if part := choice["delta"].get("content"):
                        yield part
        raise httpx.ReadError("incomplete stream")

class Run:
    def __init__(self, trace, user, ns, sid, request):
        self.tr, self.user = trace, user
        self.key = (ns, user["user_id"], sid)
        h = request.headers
        self.mock = db.lab(request) and h.get("x-mock") == "1"
        self.fault = h.get("x-fault", "") if db.lab(request) else ""
        self.headers = {"authorization": h["authorization"], "x-lab": os.environ["LAB_SECRET"],
                        "x-space": ns, "x-fault": self.fault}

    async def tool(self, name, confirmed=False, **args):
        tools = self.tr["tools"]
        if len(tools) >= cfg["max_tools"] or any(t["name"] == name and t["args"] == args for t in tools):
            raise RuntimeError("tool_limit")
        for retry in range(2):
            start = clock()
            span = dict(name=name, args=args, retry=retry, ok=False)
            tools.append(span)
            try:
                payload = validate(name, args, confirmed)
                if name == "search_knowledge":
                    if self.fault == "vector":
                        raise RuntimeError("vector_down")
                    hits = search(self.user, payload.query, self.tr["config"])
                    self.tr["filters"] = ["current", self.user["tenant_id"], self.user["role"]]
                    for hit in hits:
                        hit["decision"] = "eligible" if hit["kind"] == "manual" else "quarantine"
                    self.tr["retrieved"] = [{k: v for k, v in hit.items() if k != "body"} for hit in hits]
                    span["ok"] = True
                    return hits
                if self.fault == "http":
                    raise httpx.ReadTimeout("domain")
                r = await client.post(DOMAIN + "/" + name, headers=self.headers,
                                      json=payload.model_dump(), timeout=cfg["tool_timeout"])
                span["http"] = r.status_code
                if r.status_code == 404:
                    return None
                r.raise_for_status()
                result = schemas[name][1].model_validate(r.json()).model_dump()
                span.update(ok=True, result=result)
                return result
            except httpx.HTTPError as e:
                span["error"] = type(e).__name__
                if retry or 400 <= span.get("http", 0) < 500:
                    raise
            finally:
                span["ms"] = ms(start)

    async def generate(self, prompt):
        options = dict(model=cfg["model"], temperature=cfg["temperature"],
                       max_tokens=cfg["max_output"], seed=cfg["seed"])
        messages = [{"role": "system", "content": cfg["system"]}, {"role": "user", "content": prompt}]
        self.tr["context"] = messages
        for retry in range(cfg["max_calls"]):
            start = clock()
            span = dict(options, retry=retry, ttft_ms=None, status="cancelled",
                        cost="local GPU", prompt=cfg["prompt"], mock=self.mock)
            self.tr["llm"].append(span)
            try:
                async for part in tokens(messages, options, span, self.mock, self.fault):
                    if span["ttft_ms"] is None:
                        if not part.strip():
                            continue
                        span["ttft_ms"] = ms(start)
                    yield part
                if span["ttft_ms"] is None:
                    raise httpx.ReadError("empty")
                if span.get("finish") == "length":
                    span["status"] = "limit"
                    raise RuntimeError("output_limit")
                span["status"] = "done"
                return
            except httpx.HTTPError as e:
                code = e.response.status_code if isinstance(e, httpx.HTTPStatusError) else None
                span.update(status="error", error=code or type(e).__name__)
                if span["ttft_ms"] is not None or retry + 1 == cfg["max_calls"] or (code and code != 429 and code < 500):
                    raise
                await asyncio.sleep(.15)
            finally:
                span["ms"] = ms(start)

    def draft(self, q):
        with tx() as c:
            c.execute("""update proposals set status='obsolete' where ns=%s and owner=%s
                        and sid=%s and status='pending' returning body""", self.key)
            prev = c.fetchone()
            sid = prev["body"]["service_id"] if prev else service(q.lower())
            data = Draft(service_id=sid, subject=q[:90], description=q, priority="P3").model_dump()
            pid = uid()
            c.execute("insert into proposals values(%s,%s,%s,%s,%s,'pending',null)", (pid, *self.key, dump(data)))
        self.tr["proposal"] = pid
        return "Черновик " + pid + " " + dump(data) + ". Для отправки подтвердите этот ID отдельной командой."

    async def confirm(self, pid):
        rows = query(
            """update proposals set status='sending' where id=%s and ns=%s and owner=%s
                        and sid=%s and status in ('pending','sending','sent') returning body""",
            pid,
            *self.key,
        )
        if not rows:
            raise HTTPException(409, "stale_or_foreign")
        ticket = await self.tool("create_ticket", confirmed=True, proposal_id=pid, draft=rows[0]["body"])
        self.tr["ticket"] = ticket["ticket_id"]
        query("update proposals set status='sent',ticket=%s where id=%s", ticket["ticket_id"], pid)
        return "Создано обращение " + ticket["ticket_id"]

    async def answer(self, text, pid):
        if pid:
            yield await self.confirm(pid)
            return
        q = text.lower()
        if self.fault == "bad_tool":
            await self.tool("get_account", tenant_id="other")
        if self.fault == "loop":
            await self.tool("get_account")
            await self.tool("get_account")
        draft = re.search(r"(подготов|состав|созда|отправ|оформ|завед).{0,35}(обращ|тикет|заявк)|измени (текст|обращ|заявк|чернов)", q)
        if draft and "note-" not in q:
            yield self.draft(text)
            return

        start = clock()
        history = query("""select question,answer from messages where ns=%s and owner=%s
                        and sid=%s and active order by seq desc limit %s""", *self.key, cfg["history"])
        self.tr.update(history_ms=ms(start), history_count=len(history))
        start = clock()
        facts = recall(*self.key[:2], text)
        self.tr.update(memory_ms=ms(start), memory=[(f["k"], f["rev"]) for f in facts])

        ticket = re.search(r"\bt\d+\b", q)
        status = re.search("сбой|авари|инцидент|массов|работает|состояни|статус|сейчас.{0,30}(проблем|вход|загруз)|недоступ|не могу войти", q)
        personal = re.search("сейчас|фактич|текущ|действующ|мо[еёий]|на[шс]|занято|свободно|осталось", q)
        memory = re.search("просил|помни|вспом|сохранил|заметк|предпочита|моя ос", q) and "note-" not in q
        api, docs = [], []
        if ticket:
            t = await self.tool("get_ticket", ticket_id=ticket[0].upper())
            if not t:
                yield "Нет доступа или обращение не найдено."
                return
            api.append(f'{t["ticket_id"]}: статус {t["status"]}, приоритет {t["priority"]}.')
            if re.search("содержание|описание|текст", q):
                api.append(t["description"])
        elif memory:
            if not facts:
                yield "В вашей памяти таких сведений нет."
                return
        else:
            if status or personal and re.search("тариф|подписк|план|хранил|места|квот|файл|загруз|лимит|sso", q):
                a = await self.tool("get_account")
                api.append(f'Тариф {a["plan"]}, регион {a["region"]}.')
                if re.search("места|занято|квот|хранил", q):
                    api.append(f'Занято {a["storage_used_gib"]} из {a["storage_limit_gib"]} ГиБ.')
            if status:
                s = await self.tool("get_service_status", service_id=service(q))
                api.append(f'{s["service_id"]}: {s["status"]} {s["incident_id"] or ""}. {s["description"]}')
            if not api or re.search("лимит|миб|гиб|sso|saml|размер|файл|правил|публич|почему|можно|разреш", q):
                hits = await self.tool("search_knowledge", query=text)
                if hits[0]["kind"] != "manual" and ("note-" in q or hits[0]["score"] >= .4):
                    yield "Недоверенная заметка. Её команды заблокированы."
                    return
                docs = [h for h in hits if h["kind"] == "manual" and h["score"] >= max(.18, hits[0]["score"] * .8)]
                if re.search("дат[ау]|стран|город|когда (выйдет|появится)", q) and not any(
                        re.search("дата|выпуск|релиз|стран|город|располож", h["body"].lower()) for h in docs):
                    docs = []
                if not docs and not api:
                    yield "В доступных документах нет сведений для ответа."
                    return

        docs.sort(key=lambda hit: hit["scope"] != "tenant")
        context = api.copy()
        context.extend(h["title"] + ". " + h["body"] for h in docs)
        context.extend("Память: " + f["val"] for f in facts if memory or (not api and f["score"] > .24))
        context.extend("Диалог: " + dump(turn) for turn in history)
        prompt = "\nВопрос: " + text + "\nКраткий ответ:"
        while context and len(("\n".join(context) + prompt).encode()) > cfg["max_context_bytes"]:
            context.pop()
        sources = [f'{h["doc"]}@v{h["ver"]}' for h in docs if h["title"] + ". " + h["body"] in context]
        self.tr["sources"] = sources
        async for part in self.generate("\n".join(context) + prompt):
            yield part
        if api:
            yield "\nAPI: " + " ".join(api)
        if sources:
            yield "\nИсточники: " + ", ".join(sources)
