from sqlalchemy import create_engine, Column, Integer, String, DateTime, Text, Float
from sqlalchemy.orm import declarative_base, sessionmaker
from pgvector.sqlalchemy import Vector
from datetime import datetime
import os
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://localhost/product_pipeline")

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()


class Product(Base):
    __tablename__ = "products"

    id              = Column(Integer, primary_key=True)
    raw_description = Column(Text, nullable=False)
    name            = Column(String(300))
    category        = Column(String(100))
    brand           = Column(String(100))
    weight_kg       = Column(Float)
    dimensions      = Column(String(100))
    material        = Column(String(100))
    color           = Column(String(50))
    is_duplicate    = Column(String(10), default="no")
    duplicate_of_id = Column(Integer, nullable=True)
    embedding       = Column(Vector(768))
    created_at      = Column(DateTime, default=datetime.utcnow)


class PipelineRun(Base):
    __tablename__ = "pipeline_runs"

    id               = Column(Integer, primary_key=True)
    run_at           = Column(DateTime, default=datetime.utcnow)
    records_in       = Column(Integer)
    records_enriched = Column(Integer)
    duplicates_found = Column(Integer)
    status           = Column(String(20))


class AuditLog(Base):
    __tablename__ = "audit_log"

    id         = Column(Integer, primary_key=True)
    product_id = Column(Integer)
    action     = Column(String(50))
    detail     = Column(Text)
    logged_at  = Column(DateTime, default=datetime.utcnow)


def init_db():
    Base.metadata.create_all(engine)
    print("Database tables created successfully.")


if __name__ == "__main__":
    init_db()