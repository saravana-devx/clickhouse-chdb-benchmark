from fastembed import TextEmbedding
import csv
import json
import time

INPUT_CSV  = "data_embed.csv"
OUTPUT_CSV = "embeddings.csv"
BATCH_SIZE = 256
MODEL_NAME = "BAAI/bge-small-en-v1.5"

print(f"Loading model: {MODEL_NAME} (downloads ~133MB first time) ...")
model = TextEmbedding(model_name=MODEL_NAME)
print("Model ready.")

ids   = []
texts = []

print(f"Reading {INPUT_CSV} ...")
with open(INPUT_CSV, "r", encoding="utf-8") as f:
    for row in csv.DictReader(f):
        ids.append(row["id"])
        texts.append(f"{row['content_title']} {row['content_body']}")

print(f"Generating embeddings for {len(texts):,} rows ...")
start = time.time()

with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as out:
    writer = csv.writer(out)
    writer.writerow(["id", "embedding"])
    for i in range(0, len(texts), BATCH_SIZE):
        batch_ids   = ids[i : i + BATCH_SIZE]
        batch_texts = texts[i : i + BATCH_SIZE]
        embeddings  = list(model.embed(batch_texts))
        for eid, emb in zip(batch_ids, embeddings):
            writer.writerow([eid, json.dumps(emb.tolist())])
        done = min(i + BATCH_SIZE, len(texts))
        if done % 10000 == 0 or done == len(texts):
            elapsed = time.time() - start
            print(f"  {done:,} / {len(texts):,}  ({elapsed:.0f}s)")

print(f"Done — {OUTPUT_CSV} ready  ({time.time()-start:.0f}s total)")
