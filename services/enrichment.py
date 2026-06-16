import os
import json
from langchain_groq import ChatGroq
from langchain_core.prompts import ChatPromptTemplate
from langchain_core.output_parsers import StrOutputParser
from sqlalchemy import text
from dotenv import load_dotenv
from models.database import SessionLocal, Product, AuditLog

load_dotenv()

llm = ChatGroq(
    api_key=os.getenv("GROQ_API_KEY"),
    model="llama-3.3-70b-versatile",
    temperature=0.1
)

parser = StrOutputParser()


def enrich_product(raw_description: str, similar_products: list = None) -> dict:
    context = ""
    if similar_products:
        context = "\n\nExisting similar products already in catalog:\n"
        for p in similar_products:
            context += f"- {p['name']} | {p['category']} | {p['color']} | {p['material']}\n"
        context += "\nUse these as reference for consistent naming and categorization."

    prompt_template = ChatPromptTemplate.from_messages([
        ("system", "You are a product data analyst for an enterprise MDM system. Extract structured attributes from raw product descriptions. Return ONLY valid JSON, no explanation, no markdown."),
        ("human", """Extract attributes from this product description: "{raw_description}"
{context}
Return exactly this JSON structure:
{{
    "name": "clean product name",
    "category": "product category",
    "brand": "brand name or null",
    "weight_kg": number or null,
    "dimensions": "dimensions or null",
    "material": "material or null",
    "color": "color or null"
}}""")
    ])

    chain = prompt_template | llm | parser
    result = chain.invoke({
        "raw_description": raw_description,
        "context": context
    })

    text_result = result.strip()
    if text_result.startswith("```"):
        text_result = text_result.split("```")[1]
        if text_result.startswith("json"):
            text_result = text_result[4:]
    text_result = text_result.strip()
    return json.loads(text_result)


def get_similar_products(raw_description: str, db) -> list:
    try:
        from services.deduplication import get_embedding
        embedding = get_embedding(raw_description)
        embedding_str = "[" + ",".join(str(x) for x in embedding) + "]"

        results = db.execute(
            text("""
                SELECT id, name, category, color, material,
                1 - (embedding <=> CAST(:emb AS vector)) as similarity
                FROM products
                WHERE embedding IS NOT NULL
                AND 1 - (embedding <=> CAST(:emb AS vector)) > 0.7
                ORDER BY (embedding <=> CAST(:emb AS vector))
                LIMIT 3
            """),
            {"emb": embedding_str}
        ).fetchall()

        similar = []
        for row in results:
            similar.append({
                "id": row[0],
                "name": row[1],
                "category": row[2],
                "color": row[3],
                "material": row[4],
                "similarity": round(row[5], 3)
            })

        if similar:
            print(f"RAG: Found {len(similar)} similar products as context")
            for p in similar:
                print(f"  - {p['name']} ({p['similarity']*100:.1f}% similar)")

        return similar

    except Exception as e:
        print(f"RAG lookup skipped (no embeddings yet): {e}")
        return []


def enrich_and_save(raw_description: str) -> Product:
    db = SessionLocal()
    try:
        print(f"\nEnriching: {raw_description[:60]}...")

        similar_products = get_similar_products(raw_description, db)

        attributes = enrich_product(raw_description, similar_products)
        print(f"Extracted: {attributes}")

        product = Product(
            raw_description=raw_description,
            name=attributes.get("name"),
            category=attributes.get("category"),
            brand=attributes.get("brand"),
            weight_kg=attributes.get("weight_kg"),
            dimensions=attributes.get("dimensions"),
            material=attributes.get("material"),
            color=attributes.get("color"),
        )
        db.add(product)
        db.commit()
        db.refresh(product)

        rag_context = f"with {len(similar_products)} similar catalog items as RAG context" if similar_products else "no RAG context (first product of this type)"

        log = AuditLog(
            product_id=product.id,
            action="ENRICHED",
            detail=f"LangChain RAG pipeline enriched product — {rag_context}"
        )
        db.add(log)
        db.commit()
        return product

    except Exception as e:
        db.rollback()
        print(f"Error: {e}")
        raise
    finally:
        db.close()


if __name__ == "__main__":
    print("=== Test 1: First product (no RAG context) ===")
    db = SessionLocal()
    try:
        enrich_and_save("Nike Air Max 270 mens running shoes size 10 black white sole")
        p = db.query(Product).order_by(Product.id.desc()).first()
        print(f"Saved: ID {p.id} | {p.name} | {p.category} | {p.color}")
    finally:
        db.close()

    print("\n=== Test 2: Similar product (RAG context active) ===")
    db = SessionLocal()
    try:
        enrich_and_save("Nike Air Max 270 running shoe men sz10 blk/wht")
        p = db.query(Product).order_by(Product.id.desc()).first()
        print(f"Saved: ID {p.id} | {p.name} | {p.category} | {p.color}")
    finally:
        db.close()