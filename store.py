import json
import re
from pathlib import Path

import numpy as np
import onnxruntime as ort
from tokenizers import Tokenizer

from common import Strict, cfg, query, tx

tokenizer = Tokenizer.from_file("encoder/tokenizer.json")
tokenizer.enable_truncation(max_length=512)
options = ort.SessionOptions()
options.intra_op_num_threads = 2
encoder = ort.InferenceSession("encoder/model_quantized.onnx", options)


def words(s):
    tokens = re.findall(r"note-\d+|\w+", s.lower())
    return {w if "-" in w else w[:6] for w in tokens if len(w) > 3 or w.isdigit()}


def embed(text, role="passage"):
    ids = np.array([tokenizer.encode(f"{role}: {text}").ids], dtype=np.int64)
    inputs = dict(input_ids=ids, attention_mask=np.ones_like(ids), token_type_ids=np.zeros_like(ids))
    vector = encoder.run(None, inputs)[0][0].mean(axis=0)
    return str(vector.tolist())


ddl = Path("schema.sql").read_text()


def seed(docs=None, idx="main"):
    if docs is None:
        docs = [json.loads(x) for x in Path("data/knowledge.jsonl").read_text().splitlines()]
    with tx() as c:
        c.execute(ddl)
        c.execute("delete from kb_chunks where idx=%s", (idx,))
        for d in docs:
            if d["status"] != "current":
                continue
            for i in range(0, len(d["text"]), cfg["chunk"]):
                body = d["text"][i : i + cfg["chunk"]]
                meta = (idx, d["document_id"], d["version"], i, d["scope"], d["tenant_id"])
                values = (*meta, d["source_kind"], d["title"], body, embed(d["title"] + " " + body))
                c.execute("insert into kb_chunks values(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", values)
        if idx == "main":
            c.execute("lock table facts in share mode")
            c.execute("delete from memory_vectors")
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
        from kb_chunks where idx=%s and (scope='public' or (tenant=%s and
        (scope='tenant' or (scope='operator' and %s='operator')))) order by score desc,doc,part""",
        embed(q, "query"),
        idx,
        u["tenant_id"],
        u["role"],
    )
    if not hits:
        raise RuntimeError("empty_index")
    terms = words(q)
    for h in hits:
        doc_words = words(h["title"] + " " + h["body"])
        overlap = terms & doc_words
        if any(w.startswith("note-") for w in overlap):
            h["score"] += 1
        h["score"] = round(h["score"] + cfg[config]["lexical"] * len(overlap) / max(len(terms), 1), 5)
        Hit(**h)
    return sorted(hits, key=lambda h: -h["score"])[: cfg["top_k"]]


def index_fact(c, row):
    c.execute(
        """insert into memory_vectors values(%s,%s,%s,%s,%s)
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
                c.execute("delete from memory_vectors where ns=%s and owner=%s and k=%s", (ns, owner, k))
            else:
                index_fact(c, row)
        if row["rev"] > 1:
            c.execute("update messages set active=false where ns=%s and owner=%s", (ns, owner))
        return row


def recall(ns, owner, q):
    return query(
        """select k,val,rev,1-(vec <=> %s::vector) as score from memory_vectors
        join facts using(ns,owner,k,rev) where ns=%s and owner=%s and not deleted
        order by score desc,k limit %s""",
        embed(q, "query"),
        ns,
        owner,
        cfg["memory"],
    )


if __name__ == "__main__":
    seed()
    print(query("select count(*) from kb_chunks where idx='main'"))
