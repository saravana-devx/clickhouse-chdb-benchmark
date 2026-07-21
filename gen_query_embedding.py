from fastembed import TextEmbedding
import json

model = TextEmbedding(model_name="BAAI/bge-small-en-v1.5")
emb   = list(model.embed(["golang tutorial"]))[0]
print(json.dumps(emb.tolist()))
