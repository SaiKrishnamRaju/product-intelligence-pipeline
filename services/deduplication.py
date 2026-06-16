import os
from sqlalchemy import text
from sentence_transformers import SentenceTransformer
from dotenv import load_dotenv
from models.database import SessionLocal, Product, AuditLog

load_dotenv()

print("Loading embedding model...")
embedding_model = SentenceTransformer("all-MiniLM-L6-v2")
print("Embedding model ready.")


def get_embedding(text_input: str) -> list:
    embedding = embedding_model.encode(text_input, normalize_embeddings=True)
    return embedding.tolist()


def store_embedding(product_id: int, text_input: str):
    db = SessionLocal()
    try:
        embedding = get_embedding(text_input)
        embedding_str = "[" + ",".join(str(x) for x in embedding) + "]"
        db.execute(
            text("UPDATE products SET embedding = CAST(:emb AS vector) WHERE id = :id"),
            {"emb": embedding_str, "id": product_id}
        )
        db.commit()
        print(f"Stored real embedding for product {product_id}")
    finally:
        db.close()


def find_duplicates(product_id: int, threshold: float = 0.85) -> list:
    db = SessionLocal()
    try:
        product = db.query(Product).filter(Product.id == product_id).first()
        if not product or product.embedding is None:
            return []

        embedding_list = [float(x) for x in product.embedding]
        embedding_str = "[" + ",".join(str(x) for x in embedding_list) + "]"

        results = db.execute(
            text("""
                SELECT id, name, category, color,
                1 - (embedding <=> CAST(:emb AS vector)) as similarity
                FROM products
                WHERE id != :pid
                AND embedding IS NOT NULL
                AND 1 - (embedding <=> CAST(:emb AS vector)) > :threshold
                ORDER BY similarity DESC
                LIMIT 5
            """),
            {"emb": embedding_str, "pid": product_id, "threshold": threshold}
        ).fetchall()
        return results
    finally:
        db.close()


def run_deduplication():
    db = SessionLocal()
    try:
        db.execute(text("UPDATE products SET embedding = NULL, is_duplicate = 'no', duplicate_of_id = NULL"))
        db.commit()

        all_products = db.query(Product).all()
        print(f"Generating real embeddings for {len(all_products)} products...")

        for p in all_products:
            text_for_embedding = f"{p.name} {p.category} {p.color} {p.material} {p.raw_description}"
            store_embedding(p.id, text_for_embedding)

        all_products = db.query(Product).filter(Product.is_duplicate == "no").all()
        duplicates_found = 0

        for product in all_products:
            similar = find_duplicates(product.id, threshold=0.85)
            for row in similar:
                dup_id, dup_name, dup_cat, dup_color, similarity = row
                dup = db.query(Product).filter(Product.id == dup_id).first()
                if dup and dup.is_duplicate == "no":
                    dup.is_duplicate = "yes"
                    dup.duplicate_of_id = product.id
                    log = AuditLog(
                        product_id=dup_id,
                        action="DUPLICATE_FLAGGED",
                        detail=f"Semantic similarity {similarity:.2%} with product {product.id}"
                    )
                    db.add(log)
                    duplicates_found += 1
                    print(f"Duplicate: '{dup_name}' is {similarity:.2%} similar to '{product.name}'")

        db.commit()
        print(f"\nDeduplication complete. {duplicates_found} duplicates flagged.")
        return duplicates_found
    finally:
        db.close()


if __name__ == "__main__":
    run_deduplication()
    db = SessionLocal()
    try:
        print("\n--- Products after semantic deduplication ---")
        for p in db.query(Product).all():
            status = "DUPLICATE" if p.is_duplicate == "yes" else "ORIGINAL"
            suffix = f" -> duplicate of ID {p.duplicate_of_id}" if p.is_duplicate == "yes" else ""
            print(f"ID {p.id}: {p.name} [{status}]{suffix}")
    finally:
        db.close()