import hashlib
import json
import re
import textwrap
from pathlib import Path
from zlib import crc32

from common import db


def embed(text, memory=False):
    words = re.findall(r"[^\W_]+", text.lower().replace("ё", "е"))
    vec = [0] * 1024
    for word in words:
        if len(word) < 2:
            continue
        token = " " + word + " "
        for i in range(len(token) - 2):
            vec[crc32(token[i:i+3].encode()) % 1024] += 1
        if any(c.isdigit() for c in word):
            vec[crc32(word.encode()) % 1024] += 5

    if memory:
        groups = [
            ("os", "ос", "platform", "систем", "платформ", "linux", "windows", "macos"),
            ("style", "format", "instruct", "формат", "стил", "ответ", "инструкц", "кратк"),
            ("note", "замет", "личн", "запис"),
            ("plan", "тариф", "подписк", "план"),
            ("language", "язык", "англ", "русск"),
        ]
        for i, group in enumerate(groups):
            if any(w.startswith(group) for w in words):
                vec[i] += 8
    if not any(vec):
        vec[-1] = 1
    return str(vec)


def add_vector(conn, row):
    vector = embed(row["memory_key"] + " " + row["value"], memory=True)
    conn.execute("insert into memory_vectors values (%s,%s,%s,%s,%s::vector)",
                 (row["space"], row["user_id"], row["memory_key"], row["version"], vector))


def seed(path="data/knowledge.jsonl", index_name="main"):
    data = Path(path).read_bytes()
    version = hashlib.sha256(data).hexdigest()[:12]
    docs = {}
    for line in data.splitlines():
        doc = json.loads(line)
        key = doc["document_id"]
        if doc["status"] == "current" and (key not in docs or docs[key]["version"] < doc["version"]):
            docs[key] = doc

    with db() as conn, conn.transaction():
        conn.execute("create extension if not exists vector")
        conn.execute("""create table if not exists chunks(
            index_name text, index_version text, document_id text, version int, chunk_id int,
            scope text, tenant_id text, source_kind text, text text, emb vector(1024),
            primary key(index_name,document_id,chunk_id))""")
        conn.execute("""create table if not exists memory(
            space text, user_id text, memory_key text, version int, value text, deleted boolean,
            primary key(space,user_id,memory_key))""")
        conn.execute("""create table if not exists memory_vectors(
            space text, user_id text, memory_key text, version int, emb vector(1024),
            primary key(space,user_id,memory_key,version))""")
        conn.execute("delete from chunks where index_name=%s", (index_name,))
        for key, doc in docs.items():
            for i, part in enumerate(textwrap.wrap(doc["text"], width=320)):
                conn.execute("""insert into chunks values
                    (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::vector)""",
                    (index_name, version, key, doc["version"], i, doc["scope"],
                     doc["tenant_id"], doc["source_kind"], part, embed(doc["title"] + " " + part)))

        if index_name == "main":
            conn.execute("lock table memory in share mode")
            conn.execute("delete from memory_vectors")
            for row in conn.execute("select * from memory where not deleted"):
                add_vector(conn, row)
    return version


def search(user, query, k, index_name="main"):
    with db() as conn:
        return conn.execute("""select document_id, version, chunk_id, text, source_kind,
            scope, tenant_id, index_version, 1 - (emb <=> %s::vector) as score
            from chunks where index_name=%s and (scope='public' or
              (tenant_id=%s and (scope='tenant' or (scope='operator' and %s='operator'))))
            order by score desc, document_id, chunk_id limit %s""",
            (embed(query), index_name, user["tenant_id"], user["role"], k)).fetchall()


def remember(user, key, value):
    with db() as conn, conn.transaction():
        row = conn.execute("""insert into memory values (%s,%s,%s,1,%s,%s)
            on conflict(space,user_id,memory_key) do update set
            version=memory.version+1, value=excluded.value, deleted=excluded.deleted
            returning *""", (user["space"], user["user_id"], key, value, value is None)).fetchone()
        if not row["deleted"]:
            add_vector(conn, row)
        return row


def recall(user, query):
    with db() as conn:
        return conn.execute("""select memory_key, value, version, 1 - (emb <=> %s::vector) as score
            from memory_vectors join memory using(space,user_id,memory_key,version)
            where space=%s and user_id=%s and not deleted
            order by score desc, memory_key limit 3""",
            (embed(query, memory=True), user["space"], user["user_id"])).fetchall()


def facts(space):
    with db() as conn:
        return conn.execute("""select user_id, memory_key, value, version, deleted
            from memory where space=%s order by user_id, memory_key""", (space,)).fetchall()
