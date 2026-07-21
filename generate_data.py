from faker import Faker
import csv
import random
from datetime import datetime, timedelta

fake = Faker()
Faker.seed(42)
random.seed(42)

TOTAL_ROWS   = 1_000_000
EMBED_ROWS   = 100_000
OUTPUT_CSV   = "data.csv"
EMBED_CSV    = "data_embed.csv"

categories = [
    "technology","sports","music","travel","food","fashion",
    "gaming","finance","health","education","science","politics",
    "entertainment","art","business","lifestyle","photography",
    "automotive","pets","environment"
]

tech_words = [
    "golang","python","rust","kubernetes","docker","clickhouse",
    "postgresql","redis","rabbitmq","nginx","linux","ubuntu",
    "machine learning","deep learning","neural network","transformer",
    "embedding","vector database","data pipeline","stream processing",
    "microservices","api gateway","load balancer","cdn","cache",
    "distributed system","consensus algorithm","raft protocol",
    "columnar storage","parquet","arrow","duckdb","sqlite",
    "graph database","neo4j","mongodb","elasticsearch","opensearch",
    "devops","ci cd","github actions","terraform","ansible",
    "prometheus","grafana","jaeger","opentelemetry","service mesh",
]

verbs = [
    "building","optimizing","scaling","debugging","deploying",
    "designing","benchmarking","migrating","refactoring","monitoring",
    "securing","automating","integrating","analyzing","visualizing",
]

def rand_title():
    v = random.choice(verbs)
    t = random.choice(tech_words)
    t2 = random.choice(tech_words)
    templates = [
        f"{v} {t} with {t2}",
        f"how to {v} {t}",
        f"{t} vs {t2}: deep dive",
        f"intro to {t}",
        f"advanced {t} patterns",
        f"{v} {t} at scale",
        f"why {t} is better than {t2}",
        f"getting started with {t}",
        f"{t} internals explained",
        f"production {t} setup",
    ]
    return random.choice(templates)

def rand_body(title):
    sentences = [
        f"This post covers {title.lower()}.",
        fake.paragraph(nb_sentences=2),
        f"We explore {random.choice(tech_words)} and {random.choice(tech_words)}.",
        fake.sentence(),
    ]
    return " ".join(sentences)

def rand_date():
    base  = datetime(2023, 1, 1)
    delta = timedelta(days=random.randint(0, 730), seconds=random.randint(0, 86400))
    return (base + delta).strftime("%Y-%m-%d %H:%M:%S")

print(f"Generating {TOTAL_ROWS:,} rows → {OUTPUT_CSV} ...")

with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow([
        "id","username","display_name","email",
        "content_title","content_body","category",
        "like_count","view_count","comment_count",
        "is_deleted","created_at"
    ])
    for i in range(1, TOTAL_ROWS + 1):
        username     = fake.user_name()[:32]
        display_name = fake.name()[:64]
        email        = fake.email()
        title        = rand_title()
        body         = rand_body(title)
        w.writerow([
            i, username, display_name, email,
            title, body,
            random.choice(categories),
            random.randint(0, 50000),
            random.randint(0, 1000000),
            random.randint(0, 10000),
            1 if random.random() < 0.05 else 0,
            rand_date()
        ])
        if i % 100_000 == 0:
            print(f"  {i:,} / {TOTAL_ROWS:,}")

print(f"Done — {OUTPUT_CSV} ready")

print(f"\nGenerating embedding subset ({EMBED_ROWS:,} rows) → {EMBED_CSV} ...")
with open(OUTPUT_CSV, "r", encoding="utf-8") as fin, \
     open(EMBED_CSV,  "w", newline="", encoding="utf-8") as fout:
    reader = csv.DictReader(fin)
    writer = csv.DictWriter(fout, fieldnames=reader.fieldnames)
    writer.writeheader()
    for i, row in enumerate(reader):
        if i >= EMBED_ROWS:
            break
        writer.writerow(row)

print(f"Done — {EMBED_CSV} ready ({EMBED_ROWS:,} rows)")
