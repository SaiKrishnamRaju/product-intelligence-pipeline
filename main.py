import os
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from dotenv import load_dotenv
from models.database import SessionLocal, Product, AuditLog, PipelineRun
from services.enrichment import enrich_and_save
from services.deduplication import run_deduplication
from datetime import datetime

load_dotenv()

app = FastAPI(
    title="Enterprise Product Intelligence Pipeline",
    description="AI-powered MDM pipeline — LLM enrichment + semantic deduplication",
    version="1.0.0"
)


class EnrichRequest(BaseModel):
    raw_description: str


@app.get("/")
def root():
    return {
        "project": "Enterprise Product Intelligence Pipeline",
        "status": "running",
        "endpoints": ["/enrich", "/deduplicate", "/products", "/audit-log", "/stats"]
    }


@app.post("/enrich")
def enrich(request: EnrichRequest):
    try:
        product = enrich_and_save(request.raw_description)
        db = SessionLocal()
        try:
            p = db.query(Product).order_by(Product.id.desc()).first()
            return {
                "status": "success",
                "product_id": p.id,
                "name": p.name,
                "category": p.category,
                "brand": p.brand,
                "color": p.color,
                "material": p.material,
                "weight_kg": p.weight_kg,
                "raw_description": p.raw_description
            }
        finally:
            db.close()
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/deduplicate")
def deduplicate():
    try:
        duplicates_found = run_deduplication()
        return {
            "status": "success",
            "duplicates_found": duplicates_found
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/products")
def get_products(skip: int = 0, limit: int = 20):
    db = SessionLocal()
    try:
        products = db.query(Product).offset(skip).limit(limit).all()
        return [
            {
                "id": p.id,
                "name": p.name,
                "category": p.category,
                "color": p.color,
                "material": p.material,
                "weight_kg": p.weight_kg,
                "is_duplicate": p.is_duplicate,
                "duplicate_of_id": p.duplicate_of_id
            }
            for p in products
        ]
    finally:
        db.close()


@app.get("/products/{product_id}")
def get_product(product_id: int):
    db = SessionLocal()
    try:
        p = db.query(Product).filter(Product.id == product_id).first()
        if not p:
            raise HTTPException(status_code=404, detail="Product not found")
        return {
            "id": p.id,
            "name": p.name,
            "category": p.category,
            "brand": p.brand,
            "color": p.color,
            "material": p.material,
            "weight_kg": p.weight_kg,
            "dimensions": p.dimensions,
            "is_duplicate": p.is_duplicate,
            "duplicate_of_id": p.duplicate_of_id,
            "raw_description": p.raw_description,
            "created_at": str(p.created_at)
        }
    finally:
        db.close()


@app.get("/audit-log")
def get_audit_log(limit: int = 50):
    db = SessionLocal()
    try:
        logs = db.query(AuditLog).order_by(
            AuditLog.logged_at.desc()
        ).limit(limit).all()
        return [
            {
                "id": log.id,
                "product_id": log.product_id,
                "action": log.action,
                "detail": log.detail,
                "logged_at": str(log.logged_at)
            }
            for log in logs
        ]
    finally:
        db.close()


@app.get("/stats")
def get_stats():
    db = SessionLocal()
    try:
        total = db.query(Product).count()
        duplicates = db.query(Product).filter(
            Product.is_duplicate == "yes"
        ).count()
        originals = total - duplicates
        audit_count = db.query(AuditLog).count()
        return {
            "total_products": total,
            "original_products": originals,
            "duplicates_flagged": duplicates,
            "audit_log_entries": audit_count,
            "duplicate_rate": f"{(duplicates/total*100):.1f}%" if total > 0 else "0%"
        }
    finally:
        db.close()