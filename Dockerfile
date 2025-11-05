# Start from the official Airflow image
FROM apache/airflow:3.0.0-python3.11

# Switch to the root user temporarily to ensure permissions for installing packages
USER root
RUN apt-get update && apt-get install -y --no-install-recommends build-essential && apt-get clean
# Copy .env into the container
COPY .env /opt/airflow/.env

# Switch back to the standard airflow user
USER airflow

RUN pip install --no-cache-dir requests pendulum apache-airflow-providers-postgres psycopg2-binary dotenv requests

# Switch back to the standard airflow user
USER airflow