from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

default_args = {
    "owner": "sai",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

dag = DAG(
    "product_intelligence_pipeline",
    default_args=default_args,
    description="AI-powered MDM pipeline — LLM enrichment + semantic deduplication",
    schedule_interval="@hourly",
    catchup=False,
    tags=["mdm", "ai", "langchain", "pgvector"],
)


def load_raw_products(**context):
    import pandas as pd
    from models.database import SessionLocal, Product, PipelineRun

    db = SessionLocal()
    try:
        df = pd.read_csv("data/sample_products.csv")
        run = PipelineRun(
            records_in=len(df),
            records_enriched=0,
            duplicates_found=0,
            status="RUNNING"
        )
        db.add(run)
        db.commit()
        db.refresh(run)

        context["task_instance"].xcom_push(
            key="run_id", value=run.id
        )
        context["task_instance"].xcom_push(
            key="descriptions",
            value=df["raw_description"].tolist()
        )
        print(f"Loaded {len(df)} raw products. Pipeline run ID: {run.id}")
        return len(df)
    finally:
        db.close()


def enrich_products(**context):
    from services.enrichment import enrich_and_save
    from models.database import SessionLocal, PipelineRun

    descriptions = context["task_instance"].xcom_pull(
        key="descriptions", task_ids="load_raw_products"
    )
    run_id = context["task_instance"].xcom_pull(
        key="run_id", task_ids="load_raw_products"
    )

    enriched_count = 0
    for desc in descriptions:
        try:
            enrich_and_save(desc)
            enriched_count += 1
        except Exception as e:
            print(f"Failed to enrich: {desc[:50]}... Error: {e}")

    db = SessionLocal()
    try:
        run = db.query(PipelineRun).filter(PipelineRun.id == run_id).first()
        if run:
            run.records_enriched = enriched_count
            db.commit()
    finally:
        db.close()

    print(f"Enriched {enriched_count}/{len(descriptions)} products")
    return enriched_count


def deduplicate_products(**context):
    from services.deduplication import run_deduplication
    from models.database import SessionLocal, PipelineRun

    run_id = context["task_instance"].xcom_pull(
        key="run_id", task_ids="load_raw_products"
    )

    duplicates_found = run_deduplication()

    db = SessionLocal()
    try:
        run = db.query(PipelineRun).filter(PipelineRun.id == run_id).first()
        if run:
            run.duplicates_found = duplicates_found
            run.status = "SUCCESS"
            db.commit()
    finally:
        db.close()

    print(f"Deduplication complete. {duplicates_found} duplicates flagged.")
    return duplicates_found


def log_pipeline_summary(**context):
    from models.database import SessionLocal, Product, AuditLog, PipelineRun

    run_id = context["task_instance"].xcom_pull(
        key="run_id", task_ids="load_raw_products"
    )

    db = SessionLocal()
    try:
        run = db.query(PipelineRun).filter(PipelineRun.id == run_id).first()
        total = db.query(Product).count()
        duplicates = db.query(Product).filter(
            Product.is_duplicate == "yes"
        ).count()
        audit_entries = db.query(AuditLog).count()

        log = AuditLog(
            product_id=0,
            action="PIPELINE_COMPLETE",
            detail=(
                f"Run {run_id} complete. "
                f"Total products: {total}, "
                f"Duplicates: {duplicates}, "
                f"Audit entries: {audit_entries}"
            )
        )
        db.add(log)
        db.commit()

        print(f"""
Pipeline Run {run_id} Summary:
- Records processed: {run.records_in if run else 'N/A'}
- Records enriched:  {run.records_enriched if run else 'N/A'}
- Duplicates found:  {run.duplicates_found if run else 'N/A'}
- Total in catalog:  {total}
- Audit log entries: {audit_entries}
- Status: SUCCESS
        """)
    finally:
        db.close()


with dag:
    t1 = PythonOperator(
        task_id="load_raw_products",
        python_callable=load_raw_products,
        provide_context=True,
    )

    t2 = PythonOperator(
        task_id="enrich_products",
        python_callable=enrich_products,
        provide_context=True,
    )

    t3 = PythonOperator(
        task_id="deduplicate_products",
        python_callable=deduplicate_products,
        provide_context=True,
    )

    t4 = PythonOperator(
        task_id="log_pipeline_summary",
        python_callable=log_pipeline_summary,
        provide_context=True,
    )

    t1 >> t2 >> t3 >> t4