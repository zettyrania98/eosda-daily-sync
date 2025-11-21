
import os
import psycopg2
import sys
import argparse
from dotenv import load_dotenv

# --- Configuration ---
dotenv_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env', '.env')
if not os.path.exists(dotenv_path):
    dotenv_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env')
load_dotenv(dotenv_path=dotenv_path)

DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

def get_db_connection():
    """Establishes a connection to the PostgreSQL database."""
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD
        )
        return conn
    except psycopg2.Error as e:
        print(f"Error connecting to database: {e}")
        return None

def view_latest_index_image(field_id, index_name):
    """
    Fetches the latest image for a given field_id and index_name from the database,
    saves it as a temporary file, and opens it.
    """
    conn = None
    cur = None
    
    # Map index names to database columns
    index_to_column = {
        "NDVI": "ndvi_image",
        "NDRE": "ndre_image",
        "MSAVI": "msavi_image",
        "RECI": "reci_image"
    }
    
    if index_name.upper() not in index_to_column:
        print(f"Error: Invalid index name '{index_name}'. Please choose from NDVI, NDRE, MSAVI, RECI.")
        return

    image_column = index_to_column[index_name.upper()]

    try:
        conn = get_db_connection()
        if not conn:
            return

        cur = conn.cursor()

        cur.execute("SELECT id FROM fields WHERE eosda_field_id = %s;", (field_id,))
        internal_id_record = cur.fetchone()
        
        if not internal_id_record:
            print(f"Error: Field with EOSDA Field ID '{field_id}' not found in the 'fields' table.")
            return

        internal_field_id = internal_id_record[0]

        # Use psycopg2.sql to safely format the column name in the query
        query = psycopg2.sql.SQL(
            """
            SELECT {image_column}, image_date
            FROM satellite_images
            WHERE field_id = %s
            ORDER BY image_date DESC
            LIMIT 1;
            """
        ).format(image_column=psycopg2.sql.Identifier(image_column))
        
        cur.execute(query, (internal_field_id,))
        
        record = cur.fetchone()

        if not record or not record[0]:
            print(f"No '{index_name}' image found for field ID {field_id}.")
            return

        image_data, image_date = record
        
        temp_image_path = f"temp_{index_name.lower()}_image.png"
        with open(temp_image_path, "wb") as f:
            f.write(image_data)
        
        print(f"Image for index {index_name.upper()} from {image_date} saved to {temp_image_path}")

        try:
            os.startfile(temp_image_path)
            print(f"Opening {temp_image_path}...")
        except AttributeError:
            import subprocess
            opener = "open" if sys.platform == "darwin" else "xdg-open"
            subprocess.call([opener, temp_image_path])
            print(f"Opening {temp_image_path}...")

    except psycopg2.Error as e:
        print(f"Database error: {e}")
    except Exception as e:
        print(f"An unexpected error occurred: {e}")
    finally:
        if cur: cur.close()
        if conn: conn.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="View the latest satellite index image for a given field.")
    parser.add_argument("field_id", type=str, help="The EOSDA Field ID (e.g., '10423998').")
    parser.add_argument("index_name", type=str, choices=["NDVI", "NDRE", "MSAVI", "RECI"], help="The vegetation index to view (NDVI, NDRE, MSAVI, RECI).")
    
    args = parser.parse_args()
    
    if not all([DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD]):
        print("Database credentials are not fully set in the .env file.")
    else:
        view_latest_index_image(args.field_id, args.index_name)
