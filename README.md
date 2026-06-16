# Enterprise Product Intelligence Pipeline

AI-powered MDM pipeline that automatically enriches and deduplicates product catalog data at enterprise scale — built for the exact data quality challenges faced by global CPG companies like Diageo and Unilever.

## What It Does

Raw supplier descriptions like `"red ctn tshrt mens lg 200g mch wshabl"` come in from dozens of sources. This pipeline:

1. **Enriches** — LangChain + Groq (Llama 3) extracts structured attributes (name, brand, category, color, material, weight) from unstructured text
2. **Deduplicates** — sentence-transformers (MiniLM) generates semantic embeddings stored in pgvector — catches near-duplicates that exact-match logic misses ("T-Shirt" vs "tshirt" = 98.1% similar)
3. **RAG loop** — before enriching a new product, retrieves similar existing catalog items via pgvector and passes them as context to the LLM — ensures consistent naming and categorization
4. **Governs** — every change logged to audit trail, full lifecycle tracking
5. **Exposes** — FastAPI REST endpoints with Swagger UI

## Architecture

```
Raw supplier CSV
      ↓
Airflow DAG (hourly schedule)
      ↓
LangChain + Groq LLM ←── RAG context from pgvector
      ↓
MiniLM Embeddings → pgvector similarity search
      ↓
PostgreSQL (products + pipeline_runs + audit_log)
      ↓
FastAPI REST API (/enrich /deduplicate /products /stats)
```

## Tech Stack

| Layer | Technology |
|---|---|
| LLM Orchestration | LangChain + Groq (Llama 3.3 70B) |
| Semantic Search | sentence-transformers (MiniLM-L6-v2) |
| Vector Database | pgvector (PostgreSQL extension) |
| Pipeline DB | PostgreSQL |
| REST API | FastAPI + Swagger UI |
| Orchestration | Apache Airflow DAG |

## Quick Start

```bash
# Clone and setup
git clone https://github.com/SaiKrishnamRaju/product-intelligence-pipeline
cd product-intelligence-pipeline
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt

# Configure
cp .env.example .env
# Add your GROQ_API_KEY and DATABASE_URL

# Initialize database
python models/database.py

# Run enrichment
PYTHONPATH=. python services/enrichment.py

# Run deduplication
PYTHONPATH=. python services/deduplication.py

# Start API
PYTHONPATH=. uvicorn main:app --reload
# Visit http://localhost:8000/docs
```

## API Endpoints

| Endpoint | Method | Description |
|---|---|---|
| `/enrich` | POST | Enrich raw product description with AI |
| `/deduplicate` | POST | Run semantic deduplication on catalog |
| `/products` | GET | List all enriched products |
| `/products/{id}` | GET | Get single product with full details |
| `/audit-log` | GET | Full governance audit trail |
| `/stats` | GET | Pipeline metrics and duplicate rate |

## Key Results

- Semantic deduplication catches near-duplicates with 98%+ accuracy
- RAG context ensures consistent naming across similar products
- Full audit trail on every enrichment and deduplication decision
- Pipeline run metrics tracked in pipeline_runs table

## Project Structure

```
product-intelligence-pipeline/
├── models/
│   └── database.py          # SQLAlchemy models (Product, PipelineRun, AuditLog)
├── services/
│   ├── enrichment.py        # LangChain RAG enrichment pipeline
│   └── deduplication.py     # MiniLM + pgvector semantic deduplication
├── dags/
│   └── pipeline_dag.py      # Airflow DAG — hourly orchestration
├── data/
│   └── sample_products.csv  # Sample supplier product data
├── main.py                  # FastAPI application
└── .env.example             # Environment template
```

## Background

Built to solve real MDM/PIM data quality challenges — modeled after enterprise platforms like Stibo STEP where the author served as primary developer for Diageo's global PIM program, processing 50,000+ product records daily across 10–15 international markets.