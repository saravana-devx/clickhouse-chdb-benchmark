import chdb
import csv
import time

SESSION_PATH = "./chdb_data_ngram"
INPUT_CSV    = "data.csv"
BATCH_SIZE   = 5000

print("Setting up chDB MergeTree session ...")
sess = chdb.session.Session(SESSION_PATH)

sess.query("CREATE DATABASE IF NOT EXISTS search")
sess.query("""
CREATE TABLE IF NOT EXISTS search.content (
    id            UInt64,
    username      String,
    display_name  String,
    email         String,
    content_title String,
    content_body  String,
    category      String,
    like_count    UInt32,
    view_count    UInt32,
    comment_count UInt32,
    is_deleted    UInt8,
    created_at    String
) ENGINE = MergeTree()
ORDER BY (category, username, id)
""")

count = int(sess.query("SELECT count() FROM search.content").bytes().decode().strip())
if count > 0:
    print(f"Already has {count:,} rows — skipping")
    sess.close()
    exit(0)

def esc(s):
    return s.replace("'", "").replace("\\", "")[:300]

print(f"Loading {INPUT_CSV} into chDB MergeTree ...")
batch = []
total = 0
start = time.time()

with open(INPUT_CSV, "r", encoding="utf-8") as f:
    reader = csv.DictReader(f)
    for row in reader:
        batch.append(
            f"({row['id']},'{esc(row['username'])}','{esc(row['display_name'])}',"
            f"'{esc(row['email'])}','{esc(row['content_title'])}',"
            f"'{esc(row['content_body'])}','{row['category']}',"
            f"{row['like_count']},{row['view_count']},{row['comment_count']},"
            f"{row['is_deleted']},'{row['created_at']}')"
        )
        if len(batch) >= BATCH_SIZE:
            sess.query(f"INSERT INTO search.content VALUES {','.join(batch)}")
            total += len(batch)
            batch = []
            if total % 50000 == 0:
                print(f"  {total:,} / 1,000,000  ({time.time()-start:.0f}s)")

if batch:
    sess.query(f"INSERT INTO search.content VALUES {','.join(batch)}")
    total += len(batch)

print(f"Done — {total:,} rows inserted ({time.time()-start:.0f}s)")
count = sess.query("SELECT count() FROM search.content").bytes().decode().strip()
print(f"chDB session ready: {count} rows")
sess.close()
