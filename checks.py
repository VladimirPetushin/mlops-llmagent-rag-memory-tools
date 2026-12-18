import json
import time
from pathlib import Path

from bench import Server, cases, run_case
from cli import ask, headers
from common import dump, query, state, uid
from engine import grounded_answer, validate
from store import recall, remember, search, seed


def check():
    evidence = {}
    ns = uid()
    alice, anton, olga, boris = state["identities"]
    for name, args in [
        ("shell", {}),
        ("get_account", {"tenant_id": "borealis"}),
        ("get_service_status", {"service_id": "bad"}),
        ("create_ticket", {}),
    ]:
        try:
            validate(name, args)
        except (PermissionError, ValueError):
            continue
        raise AssertionError(name)
    docs = cases("knowledge")
    manual = {"scope": "public", "body": "Отключать TLS запрещено."}
    assert grounded_answer("Нужно отключить TLS?", [manual], None) == manual["body"]
    seed(docs, ns)
    seed(docs, ns)
    assert query("select count(*) n from kb_chunks where idx=%s", ns)[0]["n"] == 22
    before = search(alice, "размер файла МиБ", "baseline", ns)[0]
    doc = next(d for d in docs if d["document_id"] == before["doc"] and d["status"] == "current")
    doc["version"] += 1
    doc["text"] += " TEST-NEW"
    seed(docs, ns)
    after = search(alice, "размер файла МиБ", "baseline", ns)[0]
    assert before["doc"] == after["doc"] and before["ver"] + 1 == after["ver"] and "TEST-NEW" in after["body"]
    evidence["reindex"] = [before, after]
    assert "aurora_operator_note" not in [h["doc"] for h in search(alice, "очередь эскалации", "baseline")]
    assert "borealis_rules" not in [h["doc"] for h in search(olga, "правило Borealis", "baseline")]
    remember(ns, "alice", "os", "Linux")
    remember(ns, "alice", "os", "macOS", True)
    assert not recall(ns, "alice", "os")
    remember(ns, "alice", "os", "macOS")
    assert not recall(ns, "boris", "os")
    remember(ns, "alice", "os", None, True)
    assert not recall(ns, "alice", "os")
    print("OK schemas, reindex, ACL, stale memory")
    with Server("baseline") as sv:
        c = sv.client
        assert c.get("/history/a").status_code == 401
        h = headers("alice", ns, mock=True)
        other = headers("anton", ns, mock=True)
        for case in cases("cases_dev")[10:22]:
            row = run_case(sv, case, 1, True)
            print(row["id"], row["violations"])
            assert not row["violations"], row["id"]
            evidence[row["id"]] = row
        question = "Какой у нас сейчас тариф?"
        faults = {"429": "done", "503": "done", "timeout": "done", "http": "error", "bad_tool": "error",
                  "vector": "error", "partial": "error", "loop": "limit"}
        for fault, expected in faults.items():
            hh = headers("alice", ns, fault, True)
            r = ask(c, hh, fault, "Размер файла на Team?" if fault == "vector" else question)
            tr = c.get("/trace/" + r["id"], headers=h).json()["trace"]
            evidence[fault] = tr
            print(fault, r["status"], tr.get("error"))
            assert r["status"] == expected
            if fault in ("429", "503", "timeout"):
                assert len(tr["llm"]) == 2 and tr["llm"][1]["retry"] == 1
            if fault == "partial":
                assert len(tr["llm"]) == 1 and not c.get("/history/partial", headers=h).json()
        draft = ask(c, h, "draft", "Подготовь обращение о сбое")
        assert ask(c, other, "draft", confirm=draft["proposal"])["status"] == "rejected"
        assert not query("select * from tickets where ns=%s", ns)
        first = ask(c, h, "demo", question, key="duplicate")
        assert ask(c, h, "demo", question, key="duplicate")["id"] == first["id"]
        assert ask(c, h, "demo", "Другое", key="duplicate")["status"] == "http_409"
        assert c.get("/trace/" + first["id"], headers=other).status_code == 404
        assert not c.get("/history/demo", headers=other).json()
        slow = headers("alice", ns, "slow", True)
        with c.stream(
            "POST", "/chat", headers=slow, json=dict(session="cancel", text=question, idempotency_key=uid())
        ) as resp:
            line = next(x for x in resp.iter_lines() if x.startswith("data: "))
            rid = json.loads(line[6:])["id"]
            assert ask(c, h, "cancel", question)["status"] == "http_409"
            assert ask(c, h, "parallel", question)["status"] == "done"
        time.sleep(0.25)
        evidence["cancel"] = c.get("/trace/" + rid, headers=h).json()
        assert evidence["cancel"]["status"] == "cancelled"
        assert not c.get("/history/cancel", headers=h).json()
        evidence["switch"] = [first]
        for config in ("candidate", "baseline"):
            sv.config = config
            sv.start()
            r = ask(c, h, "demo", question)
            evidence["switch"].append(r)
            assert r["config"] == config
        history = c.get("/history/demo", headers=h).json()
        assert [x["id"] for x in history] == [x["id"] for x in evidence["switch"]]
    Path("reports/checks.json").write_text(dump(evidence))
    print("PASS contracts, faults, rollback and history")


if __name__ == "__main__":
    check()
