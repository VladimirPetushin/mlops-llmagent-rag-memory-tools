import hashlib
import json
import re
from pathlib import Path

from common import Strict, cfg, query, tx

groups = cfg["groups"]


def words(s):
    tokens = re.findall(r"note-\d+|\w+", s.lower())
    return {w if "-" in w else w[:6] for w in tokens if len(w) > 3 or w.isdigit()}


def embed(s):
    s = s.lower()
    v = [0] * 2048
    for i, pattern in enumerate(groups):
        if re.search(pattern, s):
            v[i] = 4
    for w in words(s):
        idx = 64 + int(hashlib.sha256(w.encode()).hexdigest()[:8], 16) % 1984
        v[idx] += 10 if w.startswith("note-") else 1
    v[-1] += 0.1
    return str(v)


ddl = Path("schema.sql").read_text()


def seed(docs=None, idx="main"):
    if docs is None:
        docs = [json.loads(x) for x in Path("data/knowledge.jsonl").read_text().splitlines()]
    with tx() as c:
        c.execute(ddl)
        c.execute("delete from chunks where idx=%s", (idx,))
        for d in docs:
            if d["status"] != "current":
                continue
            for i in range(0, len(d["text"]), cfg["chunk"]):
                body = d["text"][i : i + cfg["chunk"]]
                meta = (idx, d["document_id"], d["version"], i, d["scope"], d["tenant_id"])
                values = (*meta, d["source_kind"], d["title"], body, embed(d["title"] + " " + body))
                c.execute("insert into chunks values(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", values)
        if idx == "main":
            c.execute("lock table facts in share mode")
            c.execute("delete from vectors")
            c.execute("select * from facts where not deleted")
            for row in c.fetchall():
                index_fact(c, row)


class Hit(Strict):
    doc: str
    ver: int
    part: int
    scope: str
    title: str
    body: str
    kind: str
    score: float


def search(u, q, config, idx="main"):
    hits = query(
        """select doc,ver,part,scope,title,body,kind,1-(vec <=> %s::vector) as score
        from chunks where idx=%s and (scope='public' or (tenant=%s and
        (scope='tenant' or (scope='operator' and %s='operator')))) order by score desc,doc,part""",
        embed(q),
        idx,
        u["tenant_id"],
        u["role"],
    )
    if not hits:
        raise RuntimeError("empty_index")
    terms = words(q)
    for h in hits:
        overlap = terms & words(h["title"] + " " + h["body"])
        h["score"] = round(h["score"] + cfg[config]["lexical"] * len(overlap) / max(len(terms), 1), 5)
        Hit(**h)
    return sorted(hits, key=lambda h: -h["score"])[: cfg["top_k"]]


def index_fact(c, row):
    c.execute(
        """insert into vectors values(%s,%s,%s,%s,%s)
        on conflict(ns,owner,k) do update set rev=excluded.rev,vec=excluded.vec""",
        (row["ns"], row["owner"], row["k"], row["rev"], embed(row["k"] + " " + row["val"])),
    )


def remember(ns, owner, k, value, stale=False):
    with tx() as c:
        c.execute(
            """insert into facts values(%s,%s,%s,%s,1,%s) on conflict(ns,owner,k)
          do update set rev=facts.rev+1,val=excluded.val,deleted=excluded.deleted returning *""",
            (ns, owner, k, value, value is None),
        )
        row = dict(c.fetchone())
        if not stale:
            if value is None:
                c.execute("delete from vectors where ns=%s and owner=%s and k=%s", (ns, owner, k))
            else:
                index_fact(c, row)
        if row["rev"] > 1:
            c.execute("update messages set active=false where ns=%s and owner=%s", (ns, owner))
        return row


def recall(ns, owner, q):
    return query(
        """select k,val,rev,1-(vec <=> %s::vector) as score from vectors
        join facts using(ns,owner,k,rev) where ns=%s and owner=%s and not deleted
        order by score desc,k limit %s""",
        embed(q),
        ns,
        owner,
        cfg["memory"],
    )


if __name__ == "__main__":
    seed()
    print(query("select count(*) from chunks where idx='main'"))
