import chdb
import csv
import json
import time

SESSION_PATH   = "./chdb_data"
EMBEDDINGS_CSV = "embeddings.csv"
EMBED_CSV      = "data_embed.csv"
BATCH_SIZE     = 1000

print("Setting up chDB session ...")
sess = chdb.session.Session(SESSION_PATH)

sess.query("CREATE DATABASE IF NOT EXISTS search")
sess.query("""
CREATE TABLE IF NOT EXISTS search.content_vectors (
    id            UInt64,
    username      String,
    display_name  String,
    content_title String,
    content_body  String,
    category      String,
    like_count    UInt32,
    view_count    UInt32,
    is_deleted    UInt8,
    created_at    String,
    embedding     Array(Float32)
) ENGINE = MergeTree()
ORDER BY id
""")

count = int(sess.query("SELECT count() FROM search.content_vectors").bytes().decode().strip())
if count > 0:
    print(f"Table already has {count:,} rows — skipping insert")
    sess.close()
    exit(0)

print("Loading content rows ...")
content = {}
with open(EMBED_CSV, "r", encoding="utf-8") as f:
    for row in csv.DictReader(f):
        content[row["id"]] = row

def esc(s):
    return s.replace("'", "").replace("\\", "")[:200]

print("Inserting rows into chDB ...")
batch = []
total = 0
start = time.time()

with open(EMBEDDINGS_CSV, "r", encoding="utf-8") as f:
    for row in csv.DictReader(f):
        rid = row["id"]
        if rid not in content:
            continue
        c   = content[rid]
        emb = json.loads(row["embedding"])
        emb_str = "[" + ",".join(f"{x:.6f}" for x in emb) + "]"
        batch.append(
            f"({rid},'{esc(c['username'])}','{esc(c['display_name'])}',"
            f"'{esc(c['content_title'])}','{esc(c['content_body'])}',"
            f"'{c['category']}',{c['like_count']},{c['view_count']},"
            f"{c['is_deleted']},'{c['created_at']}',{emb_str})"
        )
        if len(batch) >= BATCH_SIZE:
            sess.query(f"INSERT INTO search.content_vectors VALUES {','.join(batch)}")
            total += len(batch)
            batch = []
            if total % 10000 == 0:
                print(f"  {total:,} rows  ({time.time()-start:.0f}s)")

if batch:
    sess.query(f"INSERT INTO search.content_vectors VALUES {','.join(batch)}")
    total += len(batch)

print(f"Done — {total:,} rows inserted ({time.time()-start:.0f}s)")
count = sess.query("SELECT count() FROM search.content_vectors").bytes().decode().strip()
print(f"chDB session ready: {count} rows")
sess.close()
