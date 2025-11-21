import os
import psycopg2
from psycopg2 import sql
from dotenv import load_dotenv
import logging
import time

# --- Configuration ---
# Load environment variables from the .env file
# Note: The user specified an unusual path for .env, so we'll try to load from there.
# Common practice is to have .env directly in the project root.
dotenv_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env', '.env')
if not os.path.exists(dotenv_path):
    dotenv_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env') # Fallback to project root .env
load_dotenv(dotenv_path=dotenv_path)


DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER") 
DB_PASSWORD = os.getenv("DB_PASSWORD")

# Directories for logging
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOGS_DIR = os.path.join(BASE_DIR, "logs")
os.makedirs(LOGS_DIR, exist_ok=True)

# --- Logging Setup ---
log_file = os.path.join(LOGS_DIR, "setup_database.log")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[ 
        logging.FileHandler(log_file),
        logging.StreamHandler()
    ]
)  
# this test
def create_database_and_tables():
    """
    Connects to PostgreSQL, creates the database if it doesn't exist,
    enables PostGIS, and creates the necessary tables.
    """
    # Connect to PostgreSQL without specifying a database to create the target database
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            user=DB_USER,
            password=DB_PASSWORD,
            dbname="postgres" # Connect to default 'postgres' database
        )
        conn.autocommit = True
        cur = conn.cursor()

        # Create the target database if it doesn't exist
        logging.info(f"Attempting to create database '{DB_NAME}' if it does not exist.")
        try:
            cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(DB_NAME)))
            logging.info(f"Database '{DB_NAME}' created successfully.")
        except psycopg2.errors.DuplicateDatabase:
            logging.info(f"Database '{DB_NAME}' already exists.")
        except Exception as e:
            logging.error(f"Error creating database '{DB_NAME}': {e}")
            return False
        finally:
            cur.close()
            conn.close()

    except Exception as e:
        logging.error(f"Error connecting to PostgreSQL to create database: {e}")
        return False

    # Connect to the newly created/existing database to set up tables
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            user=DB_USER,
            password=DB_PASSWORD,
            dbname=DB_NAME
        )
        conn.autocommit = True
        cur = conn.cursor()

        # Enable PostGIS extension
        logging.info("Enabling PostGIS extension.")
        cur.execute("CREATE EXTENSION IF NOT EXISTS postgis;")
        logging.info("PostGIS extension enabled (or already existed).")

        # Create 'fields' table
        logging.info("Creating 'fields' table.")
        cur.execute("DROP TABLE IF EXISTS fields CASCADE;")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS fields (
                id SERIAL PRIMARY KEY,
                eosda_field_id VARCHAR(255) UNIQUE NOT NULL,
                name VARCHAR(255),
                geometry GEOMETRY(Polygon, 4326) NOT NULL,
                latitude REAL,
                longitude REAL,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
            );
        """)
        logging.info("'fields' table created (or already existed).")

        # Create 'satellite_images' table
        logging.info("Creating 'satellite_images' table.")
        cur.execute("DROP TABLE IF EXISTS satellite_images CASCADE;")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS satellite_images (
                id SERIAL PRIMARY KEY,
                field_id INTEGER NOT NULL REFERENCES fields(id),
                image_date DATE NOT NULL,
                ndvi_image TEXT,
                ndre_image TEXT,
                msavi_image TEXT,
                reci_image TEXT,
                ndvi_value REAL,
                ndre_value REAL,
                msavi_value REAL,
                reci_value REAL,
                eosda_reference VARCHAR(255),
                downloaded_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (field_id, image_date)
            );
        """)
        logging.info("'satellite_images' table created (or already existed).")

        # Create 'weather_data' table
        logging.info("Creating 'weather_data' table.")
        cur.execute("DROP TABLE IF EXISTS weather_data CASCADE;")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS weather_data (
                id SERIAL PRIMARY KEY,
                field_id INTEGER NOT NULL REFERENCES fields(id),
                datetime TIMESTAMP WITH TIME ZONE NOT NULL,
                min_temperature_celsius REAL,
                max_temperature_celsius REAL,
                precipitation_mm REAL,
                soil_moisture_percent REAL,
                wind_speed_mps REAL,
                humidity_percent REAL,
                cloud_cover_percent REAL,
                UNIQUE (field_id, datetime)
            );
        """)
        logging.info("'weather_data' table created (or already existed).")

        cur.close()
        conn.close()
        logging.info("Database setup complete.")
        return True

    except psycopg2.Error as e:
        logging.error(f"Database error during table creation: {e}")
        return False
    except Exception as e:
        logging.error(f"An unexpected error occurred during database setup: {e}")
        return False

if __name__ == "__main__":
    # Check if DB credentials are set
    if not all([DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD]):
        logging.error("Database credentials are not fully set in the .env file. Please check .env.example.")
    else:
        logging.info("Starting database setup process...")
        success = create_database_and_tables()
        if success:
            logging.info("Database and tables are ready.")
        else:
            logging.error("Database setup failed.")

    logging.info("Please ensure you have installed 'psycopg2-binary' (`pip install psycopg2-binary`) and PostGIS is enabled in your PostgreSQL server.")
