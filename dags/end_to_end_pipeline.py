"""
End-to-end Airflow DAG orchestrating the complete ELT pipeline:
1. Bronze (Raw Ingestion):
   - dbt seed: Ingest company and sector CSVs (raw_companies, raw_sectors)
   - Python: Ingest EMTA revenue and employee count data (raw_emta_data)
2. Silver (Transformation / Staging & Intermediate):
   - dbt run staging_models (views in public_staging)
   - dbt run intermediate_models (views in public_staging)
3. Gold (Analytical Dimensional Model / Marts):
   - dbt run mart_models (tables in public_dwh: star schema)
4. Quality & Governance:
   - dbt test (runs schema and data tests)
"""
from __future__ import annotations
 
import pendulum
from datetime import timedelta
 
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
 
CONN_ID = "project_db"
 
DBT_PROJECT_DIR = "/dbt"
DBT_PROFILES_DIR = "/dbt"
DBT_FLAGS = f"--no-use-colors --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR}"
 
# DAG IDs of the ingestion DAGs (the DAG ID, not the file name)
EMTA_DAG_ID = "ingest_raw_emta_data"
PROCUREMENT_DAG_ID = "ingest_raw_procurements_contract_data"
 
# Raw tables created by `dbt seed`
SEED_TABLES = ("public_raw.raw_companies", "public_raw.raw_sectors")
 
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(seconds=15),
}
 
 
def choose_company_seed_path(**context):
    """
    Decide whether the company/sector seed has to be (re)loaded.
    Load it if the user asked for it or if one of the seed tables does not exist yet
    (fresh database), otherwise skip it to save time.
    """
    if context["params"]["reload_company_seeds"]:
        print("reload_company_seeds=True, running dbt seed")
        return "dbt_seed"
 
    pg = PostgresHook(postgres_conn_id=CONN_ID)
    for table in SEED_TABLES:
        exists = pg.get_first("SELECT to_regclass(%s) IS NOT NULL;", parameters=(table,))[0]
        if not exists:
            print(f"{table} does not exist yet, running dbt seed")
            return "dbt_seed"
 
    print("Seed tables already exist, skipping dbt seed")
    return "skip_seed"
 
 
with DAG(
    dag_id="end_to_end_pipeline",
    description="Full pipeline: dbt deps + ingestion (Bronze) -> dbt staging (Silver) -> dbt marts (Gold) -> dbt test",
    schedule=None,  # trigger manually (see README for scheduling it daily)
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "run_tests": Param(True, type="boolean", description="Whether to execute dbt tests after building the marts"),
        "full_refresh": Param(False, type="boolean", description="Whether to run the mart models with --full-refresh"),
        "reload_company_seeds": Param(
            False,
            type="boolean",
            description="Force dbt seed of raw_companies / raw_sectors (always done automatically if the tables are missing)",
        ),
    },
    tags=["dbt", "ingest", "transform", "bronze", "silver", "gold", "quality"],
) as dag:
 
    start = EmptyOperator(task_id="start")
 
    # -------------------------------------------------------------
    # 1. BRONZE: dbt dependencies, seeds and raw ingestion
    # -------------------------------------------------------------
    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"dbt deps {DBT_FLAGS}",
        doc_md="Installs the dbt packages listed in packages.yml (replaces the former manual `dbt deps` step).",
    )
 
    choose_seed_path = BranchPythonOperator(
        task_id="choose_company_seed_path",
        python_callable=choose_company_seed_path,
    )
 
    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=f"dbt seed {DBT_FLAGS}",
        doc_md="Loads dbt_project/seeds/ (raw_companies, raw_sectors) into the `public_raw` schema.",
    )
 
    skip_seed = EmptyOperator(task_id="skip_seed")
 
    company_seed_done = EmptyOperator(
        task_id="company_seed_done",
        # One of the two branches is always skipped, so only require that nothing failed
        trigger_rule="none_failed_min_one_success",
    )
 
    # Retries are 0 here: the triggered DAGs retry their own tasks, and re-triggering
    # a whole ingestion DAG on top of that would only repeat the work.
    ingest_emta = TriggerDagRunOperator(
        task_id="ingest_emta",
        trigger_dag_id=EMTA_DAG_ID,
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=True,
        retries=0,
        doc_md="Triggers the EMTA ingestion DAG (public_raw.raw_emta_data) and waits for it to finish.",
    )
 
    ingest_procurements = TriggerDagRunOperator(
        task_id="ingest_procurements",
        trigger_dag_id=PROCUREMENT_DAG_ID,
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=True,
        retries=0,
        doc_md="Triggers the RHR procurement ingestion DAG (public_raw.raw_procurements_data) and waits for it to finish.",
    )
 
    # Join point: transformation starts only when ALL raw data is loaded
    bronze_done = EmptyOperator(task_id="bronze_done")
 
    # -------------------------------------------------------------
    # 2. SILVER: staging & intermediate models (dbt)
    # -------------------------------------------------------------
    dbt_staging = BashOperator(
        task_id="silver_dbt_staging_models",
        bash_command=f"dbt run {DBT_FLAGS} --selector staging_models",
        doc_md="Creates staging views in public_staging (stg_companies, stg_emta, stg_sectors, stg_procurements).",
    )
 
    dbt_intermediate = BashOperator(
        task_id="silver_dbt_intermediate_models",
        bash_command=f"dbt run {DBT_FLAGS} --selector intermediate_models",
        doc_md="Creates intermediate models (int_company_sector_history).",
    )
 
    # -------------------------------------------------------------
    # 3. GOLD: dimensional star schema marts (dbt)
    # -------------------------------------------------------------
    dbt_marts = BashOperator(
        task_id="gold_dbt_mart_models",
        bash_command=(
            f"dbt run {DBT_FLAGS} --selector mart_models "
            "{% if params.full_refresh %}--full-refresh{% endif %}"
        ),
        doc_md="Builds fact and dimension tables in public_dwh.",
    )
 
    # -------------------------------------------------------------
    # 4. DATA QUALITY: dbt tests
    # -------------------------------------------------------------
    dbt_test = BashOperator(
        task_id="quality_dbt_tests",
        bash_command=(
            "{% if params.run_tests %}"
            f"dbt test {DBT_FLAGS}"
            "{% else %}"
            "echo 'Skipping dbt tests as run_tests is False'"
            "{% endif %}"
        ),
        doc_md="Runs all dbt data tests to validate the integrity of the gold layer.",
    )
 
    # -------------------------------------------------------------
    # Dependencies
    # -------------------------------------------------------------
    start >> [dbt_deps, ingest_emta, ingest_procurements]
 
    dbt_deps >> choose_seed_path >> [dbt_seed, skip_seed] >> company_seed_done
 
    [company_seed_done, ingest_emta, ingest_procurements] >> bronze_done
 
    bronze_done >> dbt_staging >> dbt_intermediate >> dbt_marts >> dbt_test
