# Data engineering project of group17

This project explores the relationships of revenue 
and employee count across different companies and 
sectors in Estonia. As well as how the companies in 
different sectors take advantage of Estonia's state 
procurement environment.

## Components
The project involves following components:
1. Containerization of the whole project into Docker containers
2. PostgreSQL database for storing data
3. Apache Airflow for data pipleline orchestration
4. dbt for data transformations and checks
5. Superset for visualizing data in the final phase

## Data used for this project
Data used for this project is public data taken from:
1. Estonian business registry's open data for existing companies and their sector info
    1. Source - https://avaandmed.ariregister.rik.ee/et/avaandmete-allalaadimine
2. EMTA (Eesti Maksu- ja Tolliamet) for company revenue and employee count
    1. Source - https://emta.ee/eraklient/amet-uudised-ja-kontakt/uudised-pressiinfo-statistika/statistika-ja-avaandmed
3. Estonian state procurement registry for completed procurement contracts:
   1. Source - https://riigihanked.riik.ee/rhr-web/#/open-data

### Data from Estonian business registry's open data portal
The data for company and sector information is large (> 4Gb) JSON file so in order
to use it in our project we have parsed it separately with script `parse_ettevotja_rekvisiidid.py` 
and turned it into CSV files `raw_companies.csv` and `raw_sectors.csv` that can be
found in `dbt_project/seeds/` folder.

## How to run
You run the project by issuing following commands:
```
cp .env_template .env   # copy environment defaults (edit as needed)
docker compose build    # build needed images
docker compose up -d    # start all services in the background
```

Wait for everything to start up. After all the services show as up 
by docker Airflow web UI will take a bit more time on first start 
since it is waiting for airflow-init to run its commands in the 
background (migrates metadata database and creates admin user).

**NB!** One time task:
On first run you also need to download and install package deps to dbt docker for dbt pipeline actions to work via Airfow.
```
docker compose exec dbt dbt deps   # download and install deps
```

For stopping the services:
```
docker compose down
```

For stopping the services and removing the containers:
```
docker compose down -v
```

If you need to make completely clean start then before startup you 
need to remove following folders that were created as part of the 
startup process:
```
logs/                   # created by airflow-webserver
pgdata_airflow/         # created by airflow-db (remove if you want clean airflow-db)
pgdata_project/         # created by project-db (postgreSQL) (remove if you want clean project-db)
dbt_project/target/     # created by dbt
dbt_project/logs/       # created by dbt
```

## Access
Below the default credentials are used. Use whatever credentials you have set
in your `.env` file.

| Service    | URL / connection                    | Credentials                 |
|------------|-------------------------------------|-----------------------------|
| dbt        | `docker compose exec dbt dbt <cmd>` | —                           |
| Airflow UI | http://localhost:8080                | airflow / airflow           |
| pgAdmin    | http://localhost:5051                | admin@example.com / admin   |
| project-db | host `localhost`, port `5434`       | project_user / project_pass |
| airflow-db | host `localhost`, port `5435`       | airflow / airflow           |

## Connecting to project-db via pgAdmin
To create connection to project-db instance using pgAdmin interface (or any other db management interface) use 
following details (default credentials are used as an example, use whatever credentials you have set in your `.env` file):
```
host: project-db
port: 5432
database: project_db
username: project_user
password: project_pass
```

## PostgreSQL
Run in docker container named `project-db`.
In file `scripts/create_tables.sql` commands for creating schema(s) and table(s) needed
for some of the Airflow ingestion scripts to work.

## Airflow
Orchestrates data pipelines (ingestion, transformation etc.).

### DAGs set up in Airflow
* `ingest_raw_company_sector.py` - takes the `raw_companies.csv` and `raw_sectors.csv` 
files from folder `dbt_project/seeds/` and turns them into raw tables (raw_companies 
and raw_sectors, respectively) in public_raw schema using dbt
  * No schedule configured for now, trigger manually
* `ingest_raw_emta_data.py` - queries EMTA open data site to query relevant CSV files 
and turns the data into raw_emta_data table in public_raw schema
  * Configured schedule to run once per day (at 00:00)
* `ingest_raw_procurement_contracts.py` (DAG id `ingest_raw_procurements_contract_data`) - queries
monthly contract award notices (XML) from the procurement registry's open data API starting from 2023-06
and upserts them into raw_procurements_data table in public_raw schema, one row per contract per winning company
  * Configured schedule to run once per day (at 00:00)
  * If the table was created with an older structure, recreate it before running the DAG
    (`CASCADE` also drops the dbt staging view built on it, `dbt run` creates the view again):
    1) `docker compose exec project-db psql -c "DROP TABLE IF EXISTS public_raw.raw_procurements_data CASCADE;"`
    2) `docker compose exec project-db psql -f /docker-entrypoint-initdb.d/01_create_tables.sql`

## Analytical queries (business questions)

The five business questions are answered in [`02_demo_queries.sql`](02_demo_queries.sql), written
against the gold star schema in `public_dwh` (real SQL version of `02_demo_queries_pseudocode.sql`).

| # | Business question | Core measure |
|---|-------------------|--------------|
| Q1 | Which sectors and fields depend the most on public procurement? | awarded procurement amount / declared turnover, per year |
| Q2 | Where is turnover rising while employees fall (efficiency gain), and where the opposite (efficiency loss)? | quarter-over-quarter change in revenue and employees, like-for-like per company |
| Q3 | Are procurements won by companies with no employees or no prior activity? | share of contract value won by "anomalous" winners |
| Q4 | To what extent are won procurements EU co-funded? | EU-funded share of contracts and of contract value |
| Q5 | Can recently established companies win procurements? | contracts signed < 12 months after registration |

### Sector vs. field
Every query groups by both:
* *sector* = EMTAK section from EMTA data (`dim_sector.sector_name`, e.g. `INFO JA SIDE`)
* *field* = detailed EMTAK activity from the business registry (`dim_field.field_name`)

Both are linked to companies through `dim_company.sector_id` and `dim_company.field_id`.

### How to run
You can run via DB management tool/iterface you are using or you can run directly via command line as shown below.

When in Linux shell:
```
docker compose exec -T project-db psql < queries/02_demo_queries.sql
```

When in Windows powershell:
```
cmd /c "docker compose exec -T project-db psql < .\queries\02_demo_queries.sql"
```

* Save the output to a file: add `> results.txt` to the end of the command.
* Save the output as CSV: use `psql --csv` and `> results.csv`.

### Interpretation notes
* Q1: a contract's full value counts in its signing year, so the rate can exceed 100 % for multi-year
  contracts. Procurement data starts in 2023-06, so 2023 is understated.
* Q2: averages per reported quarter keep the partial current year comparable with full years.
* Q3: a win is flagged if the winner had 0 employees in the award quarter (a missing EMTA record counts
  as 0), or had no quarter with revenue > 0 before it. EMTA data starts in 2022, so "no prior activity"
  only looks back to 2022. Flags are a risk signal to look into, not proof of wrongdoing.
* Q4: contracts where the EU flag was not reported are counted in `funding_not_reported`.
* Sector `Teadmata` (unknown) means the company has no EMTA data.
* Q1, Q3, Q4 and Q5 show the top 25 rows. Remove `LIMIT 25` to see all rows.
