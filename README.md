# Movies Pipeline — Airflow (Docker Compose)

Lightweight Apache Airflow project that runs ETL DAGs for a movies pipeline (TMDB). Containerized using Docker Compose with Postgres, pgAdmin and Metabase.

Quick contents
- dags/ — your DAGs
- docker-compose.yml — local dev stack
- postgres/init.sql — DB init (if present)
- .env (not tracked) — runtime secrets (create from `.env.example`)
- .gitignore — excludes .env and runtime artifacts

Prerequisites
- Docker & Docker Compose (Desktop)
- Windows PowerShell or Command Prompt
- TMDB API credentials (TMDB API key / read token)

Create your .env
- Copy the template `.env.example` to `.env` in the project root.
- Fill values (do NOT commit `.env`).

Run locally (Windows)
1. Open PowerShell in the project root.
2. Start services:
   docker compose up --build -d
3. Monitor init and logs:
   docker compose logs -f airflow-init
   docker compose ps

Services (defaults)
- Airflow API Server: http://localhost:8080
- pgAdmin: http://localhost:5050
- Metabase: http://localhost:3000
Log in using credentials you set in `.env`.

Verify Postgres connection in Airflow
1. Open Airflow UI → Admin → Connections.
2. Confirm a connection with Conn Id `postgres` (or create one).
   - Conn Type: Postgres
   - Host: postgres
   - Schema: (POSTGRES_DB)
   - Login: (POSTGRES_USER)
   - Password: (POSTGRES_PASSWORD)
   - Port: 5432

Trigger DAG
1. In Airflow UI find your movies DAG.
2. Trigger manually via UI → monitor task logs.

Inspect DB
- Via pgAdmin (connect to host `postgres`, port 5432).
- Or use psql inside container:
  docker compose exec postgres psql -U <POSTGRES_USER> -d <POSTGRES_DB>
  SELECT * FROM <your_table> LIMIT 10;

Common troubleshooting
- Airflow init hangs: check airflow-init logs.
- DB connection errors: confirm `.env` values and container health (docker compose ps).
- Permission issues on mounted folders: set AIRFLOW_UID in `.env` or run init as root (compose uses root for init).
- API errors: confirm TMDB keys and rate limits.

Cleanup
- Stop and remove containers + volumes:
  docker compose down -v

Contributing
- Create issues/PRs. Add `.env.example` only (no secrets). Keep `.env` in `.gitignore`.

# Copy to .env and fill values (DO NOT commit .env)

# Airflow web / security
AIRFLOW__API_AUTH__JWT_SECRET=
AIRFLOW__CORE__FERNET_KEY=
AIRFLOW__WEBSERVER__SECRET_KEY=

# Airflow user created on init
AIRFLOW_USER=
AIRFLOW_PASSWORD=

# Postgres (used by Airflow and DAGs)
POSTGRES_USER=
POSTGRES_PASSWORD=
POSTGRES_DB=

# pgAdmin
PGADMIN_DEFAULT_EMAIL=
PGADMIN_DEFAULT_PASSWORD=

# Project / container options (optional)
AIRFLOW_PROJ_DIR=.
AIRFLOW_UID=

# Python packages to install in container (optional)
_PIP_ADDITIONAL_REQUIREMENTS=

# TMDB API (movies pipeline)
TMDB_API_KEY=
TMDB_API_READ_TOKEN=
