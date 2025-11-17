
import os
import time
import logging
import requests
import json
from dotenv import load_dotenv
from datetime import datetime
import psycopg2
from psycopg2 import sql
from shapely.geometry import mapping, shape
from shapely.wkb import dumps, loads 

# --- Configuration ---
# Load environment variables from the .env file
dotenv_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env', '.env')
if not os.path.exists(dotenv_path):
    dotenv_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env') # Fallback to project root .env
load_dotenv(dotenv_path=dotenv_path)

API_KEY = os.getenv("EOSDA_API_KEY")
API_BASE_URL = "https://api-connect.eos.com" # Stays the same, specific endpoints will be added
RATE_LIMIT = 10 # requests per minute
MINUTE_IN_SECONDS = 60

# Database Credentials
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

# Directories
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data")
IMAGES_DIR = os.path.join(DATA_DIR, "images")
LOGS_DIR = os.path.join(BASE_DIR, "logs")

# Ensure directories exist
os.makedirs(IMAGES_DIR, exist_ok=True)
os.makedirs(LOGS_DIR, exist_ok=True)

# --- Logging Setup ---
log_file = os.path.join(LOGS_DIR, "eosda_downloader.log")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s - %(funcName)s", # Added function name for better debugging
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler()
    ]
)

# --- Database Functions ---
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
        logging.error(f"Error connecting to database: {e}")
        return None

def get_field_info(eosda_field_id):
    """
    Retrieves field information from the local database or EOSDA API.
    If not in DB, fetches from API and stores it.
    Returns (internal_field_id, geometry_geojson)
    """
    conn = None # Initialize connection variable
    cur = None # Initialize cursor variable

    try:
        conn = get_db_connection()
        if not conn:
            return None, None
        cur = conn.cursor()

        # 1. Try to get field from local DB
        cur.execute(
            "SELECT id, ST_AsGeoJSON(geometry) FROM fields WHERE eosda_field_id = %s;",
            (eosda_field_id,)
        )
        db_result = cur.fetchone()

        if db_result:
            internal_field_id, geometry_geojson = db_result
            logging.info(f"Field {eosda_field_id} found in local DB. Internal ID: {internal_field_id}")
            return internal_field_id, json.loads(geometry_geojson)
        else:
            logging.info(f"Field {eosda_field_id} not found in local DB. Fetching from EOSDA API.")
            
            # Use the correct Field Management API endpoint
            url = f"{API_BASE_URL}/field-management/{eosda_field_id}" 
            headers = {
                'x-api-key': API_KEY,
                'Content-Type': 'application/json'
            }
            
            response = requests.get(url, headers=headers)
            response.raise_for_status()
            field_data = response.json()
            
            field_name = field_data.get('name', f"Field {eosda_field_id}")
            field_geometry_geojson = field_data.get('geometry')

            if not field_geometry_geojson:
                logging.error(f"No geometry found for field {eosda_field_id} from EOSDA API.")
                return None, None

            # FIX 1: GeoJSON insertion to resolve 'Invalid endian flag' error
            # Convert GeoJSON dict to a JSON string for PostGIS
            geometry_geojson_str = json.dumps(field_geometry_geojson)

            # 3. Insert into local DB using ST_GeomFromGeoJSON
            cur.execute(
                sql.SQL("INSERT INTO fields (eosda_field_id, name, geometry) VALUES ({eosda_id}, {name}, ST_GeomFromGeoJSON({geometry})) RETURNING id;").format(
                    eosda_id=sql.Literal(eosda_field_id),
                    name=sql.Literal(field_name),
                    geometry=sql.Literal(geometry_geojson_str)
                )
            )

            internal_field_id = cur.fetchone()[0]
            conn.commit() # Commit before logging success
            
            logging.info(f"Field {eosda_field_id} inserted into local DB. Internal ID: {internal_field_id}")
            return internal_field_id, field_geometry_geojson

    except requests.exceptions.RequestException as e:
        logging.error(f"Error fetching field info from EOSDA API for {eosda_field_id}: {e}")
        if conn: conn.rollback()
        return None, None
    except psycopg2.Error as e:
        logging.error(f"Database error in get_field_info for {eosda_field_id}: {e}")
        if conn: conn.rollback()
        return None, None
    except Exception as e:
        # Catches unexpected errors, including scope errors if not initialized
        logging.error(f"An unexpected error occurred in get_field_info for {eosda_field_id}: {e}")
        if conn: conn.rollback()
        return None, None
    finally:
        # Proper cursor closing logic
        if cur: cur.close()
        if conn: conn.close()

# --- Helper Functions (No changes needed, included for completeness) ---

def wait_for_rate_limit():
    """Rate limiting helper"""
    time.sleep(MINUTE_IN_SECONDS / RATE_LIMIT)

# --- UPDATED SCENE SEARCH FUNCTION WITH RETRY LOGIC ---
def search_available_scenes(eosda_field_id, date_start, date_end, sensors=["sentinel2"]):
    """
    Search for available satellite scenes for a field using the high-resolution search endpoint.
    Includes retries for initial API rejection due to rate limiting or server issues.
    """
    logging.info(f"Searching scenes for field {eosda_field_id} from {date_start} to {date_end}")
    
    url = f"{API_BASE_URL}/scene-search/for-field/{eosda_field_id}" 
    headers = {
        'x-api-key': API_KEY,
        'Content-Type': 'application/json'
    }
    
    request_payload = {
        "params": {
            "date_start": date_start,
            "date_end": date_end,
            "max_cloud_cover_in_aoi": 100, # MAXIMIZE SCENE DISCOVERY FOR RELIABILITY
            "data_source": sensors
        }
    }
    
    max_search_retries = 3
    
    for attempt in range(max_search_retries):
        try:
            # 1. Attempt the initial POST request
            response = requests.post(url, headers=headers, json=request_payload)
            response.raise_for_status()
            scenes = response.json()

            # Check for a 'pending' status (Step 1 of documentation)
            if scenes.get('status') == 'pending' and scenes.get('request_id'):
                request_id = scenes.get('request_id')
                logging.info(f"Scene search request pending. Request ID: {request_id}. Waiting for results...")
                
                # --- Step 2: Get results (Existing wait loop) ---
                max_check_attempts = 10
                for check_attempt in range(max_check_attempts):
                    time.sleep(2) # Wait a bit before checking
                    get_url = f"{API_BASE_URL}/scene-search/for-field/{eosda_field_id}/{request_id}"
                    get_response = requests.get(get_url, headers={'x-api-key': API_KEY})
                    get_response.raise_for_status()
                    result_data = get_response.json()
                    
                    if result_data.get('status') == 'success':
                        results = result_data.get('result', [])
                        logging.info(f"Found {len(results)} scenes")
                        return results
                    
                    if result_data.get('status') in ['failed', 'error']:
                        logging.error(f"Scene search request failed: {result_data}")
                        return []

                logging.error("Scene search request timed out.")
                return []
            
            # If API returns results directly (non-standard but possible)
            results = scenes if isinstance(scenes, list) else scenes.get('result', [])
            if results:
                logging.info(f"Found {len(results)} scenes (Direct response)")
                return results

            # If the response is not pending, not direct results, and didn't raise an error, 
            # it might be a soft failure (empty list due to server side rejection), so we retry.
            logging.warning(f"Attempt {attempt + 1}/{max_search_retries}: Scene search returned empty result. Retrying in 5 seconds...")
            time.sleep(5)
            
        except requests.exceptions.RequestException as e:
            # This handles 4xx or 5xx HTTP errors
            logging.error(f"Attempt {attempt + 1}/{max_search_retries}: Error searching scenes: {e}. Retrying in 5 seconds...")
            time.sleep(5)
            
        except Exception as e:
            # Catches JSON decoding or other unexpected errors
            logging.error(f"An unexpected error occurred during scene search attempt {attempt + 1}: {e}")
            time.sleep(5)
            
    logging.error("Scene search failed after all retries.")
    return []

def create_bandmath_task(view_id, field_geometry, index_name, band_math_formula):
    """
    Create a task to calculate a vegetation index using the Bandmath API.
    """
    logging.info(f"Creating bandmath task for {index_name} with view_id: {view_id}")
    
    url = f"{API_BASE_URL}/api/gdw/api?api_key={API_KEY}"
    headers = {
        'Content-Type': 'application/json'
    }
    
    payload = {
        "type": "bandmath",
        "params": {
            "view_id": view_id,
            "geometry": field_geometry,
            "bm_type": band_math_formula,
            "name_alias": index_name,
            "reference": f"ref_{view_id}_{index_name}_{int(time.time())}"
        }
    }
    
    try:
        response = requests.post(url, headers=headers, json=payload)
        response.raise_for_status()
        task_data = response.json()
        task_id = task_data.get('task_id')
        logging.info(f"Task created successfully: {task_id}")
        return task_id
    except requests.exceptions.RequestException as e:
        logging.error(f"Error creating bandmath task: {e}")
        return None

def check_task_status(task_id):
    """
    Check the status of a download task
    """
    url = f"{API_BASE_URL}/api/gdw/api/{task_id}?api_key={API_KEY}"
    headers = {
        'x-api-key': API_KEY
    }
    
    try:
        response = requests.get(url, headers=headers)
        response.raise_for_status()
        
        content_type = response.headers.get('Content-Type', '')

        
        if 'binary/octet-stream' in content_type:
            return response.content
        
        if response.text:
            return response.json()
        return None
    except requests.exceptions.RequestException as e:
        logging.error(f"Error checking task status: {e}")
        return None
    except json.JSONDecodeError as e:
        logging.error(f"Error decoding JSON from task status response: {e}")
        return None

def download_bandmath_result(internal_field_id, eosda_field_id, index_type, date, task_id):
    """
    Wait for bandmath task to complete, download the resulting .tiff image, and record in DB.
    """
    logging.info(f"Waiting for task {task_id} to complete for {index_type} image...")
    
    max_attempts = 60 # Maximum 5 minutes (60 * 5 seconds)
    attempt = 0
    
    while attempt < max_attempts:
        task_status = check_task_status(task_id)
        
        if not task_status:
            logging.error("Failed to get task status")
            return False
        
        if isinstance(task_status, bytes):
            # This is the image data
            conn = get_db_connection()
            if conn:
                cur = conn.cursor()
                try:
                    cur.execute(
                        """
                        INSERT INTO satellite_images (field_id, index_type, image_date, eosda_reference, image_data)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (field_id, index_type, image_date) DO UPDATE
                        SET image_data = EXCLUDED.image_data, downloaded_at = CURRENT_TIMESTAMP;
                        """,
                        (internal_field_id, index_type, date, task_id, task_status)
                    )
                    conn.commit()
                    logging.info(f"Image data for {eosda_field_id}_{index_type}_{date} recorded in DB.")
                    return True
                except psycopg2.Error as e:
                    logging.error(f"Database error recording image data: {e}")
                    if conn: conn.rollback()
                    return False
                finally:
                    if cur: cur.close()
                    if conn: conn.close()
            return False


        status = task_status.get('status')
        
        if status == 'Finished':
            image_url = task_status.get('data') 
            
            if image_url and isinstance(image_url, str) and image_url.startswith('http'):
                conn = None
                cur = None
                try:
                    img_response = requests.get(image_url, stream=True)
                    img_response.raise_for_status()

                    # Instead of saving to file, get the content and store in DB
                    image_content = img_response.content
                    
                    conn = get_db_connection()
                    if conn:
                        cur = conn.cursor()
                        cur.execute(
                            """
                            INSERT INTO satellite_images (field_id, index_type, image_date, eosda_reference, image_data)
                            VALUES (%s, %s, %s, %s, %s)
                            ON CONFLICT (field_id, index_type, image_date) DO UPDATE
                            SET image_data = EXCLUDED.image_data, downloaded_at = CURRENT_TIMESTAMP;
                            """,
                            (internal_field_id, index_type, date, task_id, image_content)
                        )
                        conn.commit()
                        logging.info(f"Image data for {eosda_field_id}_{index_type}_{date} recorded in DB.")
                    
                    return True
                except requests.exceptions.RequestException as e:
                    logging.error(f"Error downloading image from URL {image_url}: {e}")
                    if conn: conn.rollback()
                    return False
                except psycopg2.Error as e:
                    logging.error(f"Database error recording image metadata: {e}")
                    if conn: conn.rollback()
                    return False
                except Exception as e:
                    logging.error(f"An unexpected error occurred during image download/save: {e}")
                    if conn: conn.rollback()
                    return False
                finally:
                    # Proper cursor and connection cleanup
                    if cur: cur.close()
                    if conn: conn.close()
            else:
                logging.error("No valid image URL in completed task data")
                return False
        
        # FIX: Check for explicit failure states before continuing the loop
        elif status in ['Failed', 'Error', 'Canceled']:
            logging.error(f"Task explicitly failed with status: {status}")
            return False
        
        # If the status is not Finished, Failed, Error, or Canceled, it must still be running/pending.
        # We continue the loop and increment the attempt count.
        elif status in ['created', 'started']:
            logging.info(f"Task {task_id} is still {status}. Attempt {attempt + 1}/{max_attempts}.")
            attempt += 1
            time.sleep(5)
            # The loop continues to the next iteration here
        
        else:
            # Catch any unknown status after running through known states
            logging.error(f"Task failed due to unknown status: {status}")
            return False
    
    logging.error("Task timed out")
    return False

def get_weather_data(internal_field_id, eosda_field_id, date_start, date_end):
    """
    Retrieve weather and environmental data for a field and store in DB.
    """
    logging.info(f"Fetching weather data for field {eosda_field_id} from {date_start} to {date_end}")
    
    # FIX 3: Corrected API path based on documentation: /weather/historical-high-accuracy/{field_id}
    url = f"{API_BASE_URL}/weather/historical-high-accuracy/{eosda_field_id}" 
    headers = {
        'x-api-key': API_KEY,
        'Content-Type': 'application/json'
    }
    
    # Updated payload structure to match documentation example for historical weather
    payload = {
        "params": {
            "date_start": date_start,
            "date_end": date_end,
            # We remove the custom "parameters" list as historical-high-accuracy returns fixed metrics
        }
    }
    
    conn = None
    cur = None # Initialize cursor
    try:
        response = requests.post(url, headers=headers, json=payload)
        response.raise_for_status()
        weather_data_response = response.json()
        
        # The historical-high-accuracy endpoint returns a list of daily records
        weather_records = weather_data_response if isinstance(weather_data_response, list) else []

        if not weather_records:
            logging.warning(f"No historical weather data found for field {eosda_field_id} in the specified range.")
            return False

        conn = get_db_connection()
        if not conn: return False
        cur = conn.cursor()
        
        # NOTE: The documentation shows daily data with min/max, not hourly with all parameters.
        # We will map the returned fields (rainfall, temperature_min, temperature_max, date) to your schema.
        
        for record in weather_records:
            record_date_str = record.get('date')
            if not record_date_str:
                logging.warning(f"Skipping weather record due to missing date: {record}")
                continue
            
            try:
                # We use the date from the API, and assume 00:00:00 time for daily record insertion
                record_datetime = datetime.fromisoformat(record_date_str + 'T00:00:00+00:00') 
            except ValueError:
                logging.warning(f"Could not parse date '{record_date_str}'. Skipping record.")
                continue

            # Map the historical-high-accuracy API response fields to your DB schema
            temperature_min = record.get('temperature_min')
            temperature_max = record.get('temperature_max')
            # precipitation is returned as 'rainfall'
            precipitation = record.get('rainfall') 
            
            # Use max temperature for the main temperature field and precipitation for the precipitation field.
            
            cur.execute(
                """
                INSERT INTO weather_data (field_id, datetime, temperature_celsius, precipitation_mm)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (field_id, datetime) DO UPDATE
                SET temperature_celsius = EXCLUDED.temperature_celsius,
                    precipitation_mm = EXCLUDED.precipitation_mm;
                """,
                # We use temperature_max for the main temperature column
                (internal_field_id, record_datetime, temperature_max, precipitation)
            )
        
        # All inserts are done, now commit once
        try:
            conn.commit() 
            logging.info(f"Successfully inserted/updated {len(weather_records)} weather records (daily max temp/rainfall) for field {eosda_field_id} into DB.")
            return True
        except psycopg2.Error as commit_err:
            logging.error(f"FATAL DB COMMIT ERROR for {eosda_field_id}: {commit_err}")
            if conn: conn.rollback()
            return False
            
    except requests.exceptions.RequestException as e:
        logging.error(f"Error fetching weather data from EOSDA API for {eosda_field_id}: {e}")
        if conn: conn.rollback()
        return False
    except psycopg2.Error as e:
        # This catches errors during the cur.execute loop (e.g., data type mismatch)
        logging.error(f"Database error inserting weather data for {eosda_field_id}: {e}")
        if conn: conn.rollback()
        return False
    except Exception as e:
        logging.error(f"An unexpected error occurred in get_weather_data for {eosda_field_id}: {e}")
        if conn: conn.rollback()
        return False
    finally:
        # Proper cursor and connection cleanup
        if cur: cur.close()
        if conn: conn.close()

def process_field(eosda_field_id, start_date, date_end):
    """
    Process a single field: download images and weather data.
    """
    logging.info(f"\n{'='*50}")
    logging.info(f"Processing Field ID: {eosda_field_id}")
    logging.info(f"{'='*50}\n")

    # --- Index Formulas for Sentinel-2 ---
    BAND_MATH_FORMULAS = {
        "NDVI": "(B08-B04)/(B08+B04)",
        "NDRE": "(B08-B05)/(B08+B05)",
        "MSAVI": "(2 * B08 + 1 - sqrt((2 * B08 + 1)^2 - 8 * (B08 - B04))) / 2",
        "RECI": "(B08 / B05) - 1"
    }
    
    # Get field information (from DB or API, then stored in DB)
    internal_field_id, field_geometry = get_field_info(eosda_field_id)
    if internal_field_id is None or field_geometry is None:
        logging.error(f"Could not get field info or geometry for {eosda_field_id}, skipping...")
        return
    
    # Search for available scenes (Now with retry logic)
    scenes = search_available_scenes(eosda_field_id, start_date, date_end, sensors=["sentinel2"])
    
    if not scenes:
        logging.warning(f"No scenes found for field {eosda_field_id}")
    else:
        # --- Download Images ---
        for scene in scenes[:3]: # Process up to 3 most recent scenes
            view_id = scene.get('view_id')
            date = scene.get('date')
            cloud = scene.get('cloud', 100)
            
            # Application-side filtering (since API filter is now set to 100)
            if cloud > 30:
                logging.info(f"Skipping scene from {date} due to high cloud coverage: {cloud}%")
                continue
            
            logging.info(f"Processing scene from {date} (cloud: {cloud}%) with view_id: {view_id}")
            
            for index_name, formula in BAND_MATH_FORMULAS.items():
                wait_for_rate_limit()
                task_id = create_bandmath_task(view_id, field_geometry, index_name, formula)
                
                if task_id:
                    download_bandmath_result(internal_field_id, eosda_field_id, index_name, date, task_id)
                    wait_for_rate_limit()

    # --- Download Weather Data ---
    get_weather_data(internal_field_id, eosda_field_id, start_date, date_end)
    wait_for_rate_limit()

def main(field_ids, start_date, date_end): # <-- CRITICAL FIX: The parameter is 'date_end'
    """
    Main function to process multiple fields
    """
    if not API_KEY or API_KEY == "your_api_key_here":
        logging.error("API key not found. Please set EOSDA_API_KEY in your .env file.")
        return
    
    # Check DB credentials
    if not all([DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD]):
        logging.error("Database credentials are not fully set in the .env file. Please check .env.example.")
        return

    logging.info(f"Starting download process for {len(field_ids)} fields")
    logging.info(f"Date range: {start_date} to {date_end}") # <-- CRITICAL FIX: The local variable is 'date_end'
    
    for field_id in field_ids:
        try:
            process_field(field_id, start_date, date_end) # <-- CRITICAL FIX: Pass the local variable 'date_end'
        except Exception as e:
            logging.error(f"Error processing field {field_id}: {e}")
            continue
    
    logging.info("\n" + "="*50)
    logging.info("Download process completed!")
    logging.info("="*50)

if __name__ == "__main__":
    # --- Field IDs   ---
    FIELD_IDS = [
        "10423998", # Mada Plot C
        #"10762847",  # Mada Plot A
        #"10762844",  # Mada Plot B (lot 2355-besar)
        # Add more field IDs as needed
    ]
    
    # Date range (format: YYYY-MM-DD)
    START_DATE = "2024-01-01"
    END_DATE = "2024-01-31"
    
    main(FIELD_IDS, START_DATE, END_DATE) # <-- CRITICAL FIX: Call the function with the constant 'END_DATE'