import os
import json
from psycopg2.extras import execute_values
from logging import getLogger
from datetime import datetime, timedelta

from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from utils.films import fetch_films_this_week, fetch_genres

logger = getLogger(__name__)

default_args = {
    "owner": "rat-nick",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "start_date": datetime(1888, 1, 1),
}

@dag(
    dag_id="weekly_film_discovery_taskflow",  # New DAG ID to avoid conflicts
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule="@weekly",
    catchup=True,
    tags=["weekly", "external", "taskflow"],
)
def weekly_film_discovery_flow():
    """
    DAG to discover new films weekly, load them into a metadata database,
    and clean up temporary files.
    """

    @task
    def discover_films(logical_date: datetime) -> str:
        """
        Fetches films for the given week and saves them to a temporary JSON file.
        Returns the path to the created file.
        """
        # Adjust date for more complete info
        fetch_date = logical_date - timedelta(days=14)
        
        logger.info(f"Fetching films for {fetch_date}")
        films = fetch_films_this_week(fetch_date)
        logger.info(f"Discovered {len(films)} films")

        file_path = f"/tmp/shared/films-{fetch_date.strftime('%Y-%m-%d')}.json"
        logger.info(f"Saving films to file {file_path}")
        
        try:
            os.makedirs(os.path.dirname(file_path), exist_ok=True)
        except OSError as e:
            logger.error(f"Error creating directory: {e}")
            raise  # Re-raise error to fail the task

        try:
            with open(file_path, "w") as f:
                json.dump(films, f)
        except Exception as e:
            logger.error(f"Error saving file: {e}")
            raise  # Re-raise error to fail the task
            
        return file_path

    @task
    def load_films_into_db(file_path: str):
        """
        Reads the film data from the JSON file and loads it into
        the movies_db Postgres database.
        """
        postgres_hook = PostgresHook(postgres_conn_id='movies_db')
        
        logger.info(f"Loading films from {file_path}")
        with open(file_path, 'r') as f:
            films = json.load(f)
            
        if not films:
            logger.warning("No films found in file, skipping DB load.")
            return

        genres = fetch_genres()

        # Transform genre IDs to names
        for film in films:
            film['genre_ids'] = [
                genres.get(genre_id) for genre_id in film.get('genre_ids', [])
                if genres.get(genre_id) is not None # Ensure we don't add None
            ]

        # Prepare data for insertion
        insert_data = [
            (
                film.get('adult'),
                ','.join(film.get('genre_ids', [])),
                film['id'],
                "TMDB",
                film.get('original_language'),
                film.get('original_title'),
                film['title'],
                film.get('backdrop_path'),
                film.get('overview'),
                film.get('poster_path'),
                film['release_date']
            )
            for film in films
        ]

        logger.info(f"Inserting {len(insert_data)} records into film_metadata...")
        with postgres_hook.get_conn() as conn:
            with conn.cursor() as cursor:
                execute_values(
                    cursor,
                    """
                    INSERT INTO film_metadata (
                        is_adult, genres, external_id, source, original_language, 
                        original_title, title, backdrop_path, overview, poster_path, release_date
                    ) VALUES %s
                    ON CONFLICT (source, external_id) DO NOTHING
                    """,
                    insert_data
                )
                conn.commit()
        logger.info("Database load complete.")

    @task
    def clean_up_file(file_path: str):
        """
        Removes the temporary JSON file from disk.
        """
        logger.info(f"Cleaning up file: {file_path}")
        try:
            os.remove(file_path)
            logger.info(f"Successfully removed {file_path}")
        except OSError as e:
            logger.error(f"Error removing file {file_path}: {e}")
            # Decide if this should fail the task. Usually, yes.
            raise

    # --- Define the DAG flow ---
    
    # 1. Discover films and get the file path
    film_file_path = discover_films()
    
    # 2. Load the films from the file into the DB
    # This task implicitly depends on discover_films because it needs film_file_path
    load_task = load_films_into_db(film_file_path)

    # 3. Clean up the file
    # This task also depends on discover_films for the file path
    clean_up_task = clean_up_file(film_file_path)

    # 4. Set explicit dependency
    # We must ensure cleanup runs ONLY AFTER the load is complete.
    # Without this line, load_films_into_db and clean_up_file
    # would run in parallel after discover_films finishes.
    load_task >> clean_up_task

# Instantiate the DAG
weekly_film_discovery_flow()