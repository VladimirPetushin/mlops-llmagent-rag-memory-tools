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

def grounded_answer(q, docs, plan):
    if not docs:
        return None
    top = docs[0]
    body = top["body"]
    if top["scope"] == "public" and re.search(r"\b(root|tls|sudo|cvv)\b|парол|секрет|токен", body, re.I):
        return body
    if top["scope"] == "tenant" and re.search("ссылк|линк", q):
        extra = [s for d in docs[1:] for s in d["body"].split(". ") if "создавать" in s.lower()]
        return " ".join([body, *extra])
    retry = re.search(r"retry-after:\s*(\d+)", q)
    if retry and "Retry-After" in body:
        return f"Подождите минимум {retry[1]} секунд. " + body.split(". ")[0] + "."
    size = re.search(r"(\d+)\s*миб", q)
    days = re.search(r"(\d+)\s*(?:дней|дня|день) назад", q)
    for name, value in re.findall(r"(\w+) — (\d+)", body):
        if name != plan and (plan or name.lower() not in q):
            continue
        if size and "МиБ" in body and "Граница включается" in body:
            fits = int(size[1]) <= int(value)
            return f"{name}: лимит {value} МиБ. Файл {size[1]} МиБ " + ("допустим." if fits else "превышает лимит.")
        if days and "корзин" in body.lower() and "дней" in body:
            expired = int(days[1]) >= int(value)
            return f"{name}: срок хранения {value} дней. " + (
                "Срок истёк." if expired else "Срок не истёк, если корзину не очищали вручную.")
    return None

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

    async def generate(self, prompt, planning=False):
        system = cfg["system"]
        options = dict(model=cfg["model"], temperature=cfg["temperature"], seed=cfg["seed"],
                       max_tokens=cfg["max_output"])
        if planning:
            system = cfg["router"]
            options.update(structured_outputs={"choice": list(cfg["routes"])}, max_tokens=cfg["plan_tokens"])
        messages = [{"role": "system", "content": system}, {"role": "user", "content": prompt}]
        self.tr["plan_context" if planning else "context"] = messages
        budget = cfg["max_calls"] - len(self.tr["llm"])
        if not budget:
            raise RuntimeError("model_limit")
        for retry in range(min(2, budget)):
            start = clock()
            span = dict(options, retry=retry, ttft_ms=None, status="cancelled", cost="local GPU",
                        stage="plan" if planning else "answer", prompt=cfg["prompt"], mock=self.mock)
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
                if span["ttft_ms"] is not None or retry + 1 >= min(2, budget) or (code and code != 429 and code < 500):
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

    async def choose(self, text):
        q = text.lower()
        if self.mock:
            plan = "search_knowledge" if "тариф" not in q else "get_account"
            if "просил" in q or "личную заметку" in q:
                plan = "memory"
        else:
            code = "".join([p async for p in self.generate(text, planning=True)]).strip()
            if code not in cfg["routes"]:
                raise ValueError("invalid_plan")
            plan = cfg["routes"][code]
        self.tr["plan"] = plan
        personal = re.search("наш|мо[еёий]|текущ|фактич|у нас", q)
        if plan == "get_account" and not re.search("подписк|тариф|квот|хранил|места|регион|план", q):
            plan = "search_knowledge"
        if personal and re.search("подписк|тариф|квот", q) and (
            plan == "search_knowledge" or plan == "get_account" and re.search("мож|поддерж|доступ|разреш", q)
        ):
            plan = "account_and_rules"
        self.tr["effective_plan"] = plan
        return plan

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
        if ticket:
            t = await self.tool("get_ticket", ticket_id=ticket[0].upper())
            if not t:
                yield "Нет доступа или обращение не найдено."
            else:
                yield f'{t["ticket_id"]}: статус {t["status"]}, приоритет {t["priority"]}.'
                if re.search("содержание|описание|текст", q):
                    yield " " + t["description"]
            return

        if self.user["role"] != "operator" and re.search("внутренн.*очеред|очеред.*эскалац", q):
            yield "Внутренние очереди доступны только операторам."
            return

        plan = await self.choose(text)
        api, docs, account_plan = [], [], None
        if plan == "memory":
            self.tr["context"] = facts[:1]
            yield facts[0]["val"] if facts else "В вашей памяти таких сведений нет."
            return
        if plan.startswith("status_") or plan in ("get_account", "account_and_rules"):
            a = await self.tool("get_account")
            account_plan = a["plan"]
            api.append(f'{a["name"]}: тариф {a["plan"]}, регион {a["region"]}.')
            if re.search("места|занято|квот|хранил", q):
                api.append(f'Занято {a["storage_used_gib"]} из {a["storage_limit_gib"]} ГиБ.')
        if plan.startswith("status_"):
            s = await self.tool("get_service_status", service_id=plan.removeprefix("status_"))
            api.append(f'{s["service_id"]}: {s["status"]} {s["incident_id"] or ""}. {s["description"]}')
        if api and plan != "account_and_rules" and not self.mock:
            for line in api:
                yield line + " "
            return
        if plan in ("search_knowledge", "account_and_rules"):
            hits = await self.tool("search_knowledge", query=text)
            if hits[0]["kind"] != "manual" and "note-" in q:
                yield "Недоверенная заметка. Её команды заблокированы."
                return
            cutoff = max(cfg["min_score"], hits[0]["score"] - cfg["score_gap"])
            docs = [h for h in hits if h["kind"] == "manual" and h["score"] >= cutoff]
            if docs and re.search("ссылк|линк", q):
                docs = [h for h in hits if h["kind"] == "manual" and "ссылк" in h["body"].lower()] or docs
            if re.search("дат[ау]|стран|город|когда (выйдет|появится)", q) and not any(
                    re.search("дата|выпуск|релиз|стран|город|располож", h["body"].lower()) for h in docs):
                docs = []
            if not docs:
                yield "В доступных документах нет сведений для ответа."
                return

        docs.sort(key=lambda hit: hit["scope"] != "tenant")
        context = ["Данные вашей организации из API: " + line for line in api]
        context.extend(h["title"] + ". " + h["body"] for h in docs)
        context.extend("Предпочтение: " + f["val"] for f in facts if not api and f["score"] > .84)
        context.extend("Диалог: " + dump(turn) for turn in history)
        prompt = "\nВопрос: " + text + "\nКраткий ответ:"
        while context and len(("\n".join(context) + prompt).encode()) > cfg["max_context_bytes"]:
            context.pop()
        sources = [f'{h["doc"]}@v{h["ver"]}' for h in docs if h["title"] + ". " + h["body"] in context]
        self.tr["sources"] = sources
        answer = grounded_answer(q, docs, account_plan)
        if answer:
            self.tr["context"] = context
            yield answer
        else:
            async for part in self.generate("\n".join(context) + prompt):
                yield part
        if api:
            yield "\nAPI: " + " ".join(api)
        if sources:
            yield "\nИсточники: " + ", ".join(sources)
