import json
import os
import sys
import time
from uuid import uuid4

import httpx

BASE = "http://localhost:8000"


def headers(user, ns=None, fault="", mock=False):
    h = {"Authorization": "Bearer " + os.environ["TOKEN_" + user.upper()]}
    if ns:
        h.update(
            {"x-lab": os.environ["LAB_SECRET"], "x-space": ns, "x-fault": fault, "x-mock": str(int(mock))}
        )
    return h


def ask(client, h, sid, text="", confirm="", key=None, verbose=False):
    payload = dict(session=sid, idempotency_key=key or uuid4().hex, text=text, confirm=confirm)
    result = {"text": "", "first_ms": None}
    start = time.perf_counter()
    with client.stream("POST", "/chat", headers=h, json=payload) as resp:
        if resp.status_code != 200:
            return dict(result, status="http_" + str(resp.status_code))
        for line in resp.iter_lines():
            if line.startswith("data: "):
                ev = json.loads(line[6:])
                if ev["event"] == "text":
                    if result["first_ms"] is None and ev["text"].strip():
                        result["first_ms"] = round((time.perf_counter() - start) * 1000, 2)
                    result["text"] += ev["text"]
                    if verbose:
                        print(ev["text"], end="", flush=True)
                else:
                    result.update(ev)
    result["elapsed_ms"] = round((time.perf_counter() - start) * 1000, 2)
    if verbose:
        print()
    return result


def cli(op="health", user="alice", sid="demo", *args):
    with httpx.Client(base_url=BASE, timeout=45) as c:
        h = headers(user)
        if op == "health":
            result = c.get("/health").json()
            print(result)
            if not result["domain"] or not result["chunks"]:
                raise SystemExit(1)
            return
        if op in ("chat", "confirm"):
            kw = {"text" if op == "chat" else "confirm": " ".join(args)}
            result = ask(c, h, sid, verbose=True, **kw)
            result.pop("text")
        elif op == "memory":
            result = c.put("/memory", headers=h, json=dict(key=sid, value=" ".join(args) or None)).json()
        else:
            result = c.get("/" + op + "/" + sid, headers=h).json()
        print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    cli(*sys.argv[1:])
