import csv
import json
from math import ceil
from pathlib import Path

reports = Path("reports")


def percentiles(values):
    xs = sorted(x for x in values if x is not None)
    return [xs[ceil(p * len(xs)) - 1] for p in (0.5, 0.95)] if xs else []


def stats(requests):
    traces = [r["trace"] for r in requests if "trace" in r]
    spans = [s for t in traces for s in t["llm"]]
    usage = [s["usage"] for s in spans if "usage" in s]
    return dict(
        requests=len(requests),
        errors=sum(r["status"] not in ("done", "rejected") for r in requests),
        retries=sum(any(s["retry"] for s in t["llm"] + t["tools"]) for t in traces),
        rejected=sum(r["status"] == "rejected" for r in requests),
        ttft=percentiles(r["first_ms"] for r in requests),
        latency=percentiles(r["elapsed_ms"] for r in requests),
        llm_ttft=percentiles(s["ttft_ms"] for s in spans),
        calls=len(spans),
        plans=sum(s["stage"] == "plan" for s in spans),
        input=sum(u["prompt_tokens"] for u in usage),
        output=sum(u["completion_tokens"] for u in usage),
    )


def evaluate(config):
    path = reports / f"eval-{config}.jsonl"
    rows = [json.loads(line) for line in path.read_text(encoding="utf8").splitlines()]
    steps = [s for r in rows for s in r["steps"] if "result" in s]
    hits = [s["hit"] for s in steps if "hit" in s]
    unique = {s["result"]["id"]: dict(s["result"], trace=s["trace"]) for s in steps}
    result = stats(list(unique.values()))
    result["attempts"] = len(rows)
    result["version"] = rows[0]["version"]
    result["top4"] = [sum(hits), len(hits)]
    result["replays"] = len(steps) - len(unique)
    result["checks"] = sum(not r["violations"] for r in rows)
    review = reports / "review.csv"
    if review.exists():
        with review.open(encoding="utf8") as f:
            grades = {g["ns"]: g for g in csv.DictReader(f)}
        if all(r["ns"] in grades for r in rows):
            for field in ("facts", "supported", "success"):
                result[field] = sum(int(grades[r["ns"]][field]) for r in rows)
            if result["success"]:
                tokens = result["input"] + result["output"]
                result["tokens_per_success"] = round(tokens / result["success"], 2)
    return result


scores = {name: evaluate(name) for name in ("baseline", "candidate")}
for name, score in scores.items():
    print(name, score)
    for file in sorted(reports.glob(f"load-{name}-*.json")):
        data = json.loads(file.read_text(encoding="utf8"))
        print(file.name, round(data["rps"], 2), stats(data["requests"]))

base, new = scores.values()
if all("success" in s for s in scores.values()):
    passed = (
        new["version"] == base["version"]
        and new["attempts"] == base["attempts"] == new["checks"]
        and new["success"] - base["success"] >= 0.02 * new["attempts"]
        and new["top4"][0] >= base["top4"][0]
        and not new["errors"]
        and new["latency"][1] <= 8000
        and (new["input"] + new["output"]) / new["requests"]
        <= 1.1 * (base["input"] + base["output"]) / base["requests"]
    )
    print("Quality gate:", "candidate" if passed else "baseline")
else:
    print("Missing grades for current attempts, see reports/review.csv")
