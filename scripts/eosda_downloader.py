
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
import io
import rasterio
import numpy as np
from PIL import Image
import matplotlib.cm as cm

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

            # Calculate centroid
            geom_shape = shape(field_geometry_geojson)
            centroid = geom_shape.centroid
            latitude = centroid.y
            longitude = centroid.x

            # Insert into local DB
            cur.execute(
                """
                INSERT INTO fields (eosda_field_id, name, geometry, latitude, longitude) 
                VALUES (%s, %s, ST_GeomFromGeoJSON(%s), %s, %s)
                ON CONFLICT (eosda_field_id) DO UPDATE
                SET name = EXCLUDED.name,
                    geometry = EXCLUDED.geometry,
                    latitude = EXCLUDED.latitude,
                    longitude = EXCLUDED.longitude
                RETURNING id;
                """,
                (eosda_field_id, field_name, json.dumps(field_geometry_geojson), latitude, longitude)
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
    Check the status of a download task with retries for network errors.
    """
    url = f"{API_BASE_URL}/api/gdw/api/{task_id}?api_key={API_KEY}"
    headers = {'x-api-key': API_KEY}
    
    max_retries = 3
    for attempt in range(max_retries):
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
            logging.warning(f"Network error checking task {task_id} (attempt {attempt + 1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                time.sleep(5) # Wait before retrying
            else:
                logging.error(f"Failed to check task status for {task_id} after {max_retries} attempts.")
                return None
        except json.JSONDecodeError as e:
            logging.error(f"Error decoding JSON from task status response for {task_id}: {e}")
            return None

from PIL import Image
import matplotlib.cm as cm

def convert_tiff_to_png(tiff_data):
    """
    Converts TIFF data to a PNG image with a colormap.
    """
    try:
        with io.BytesIO(tiff_data) as data:
            with rasterio.open(data) as src:
                # Read the first band and handle NoData values
                nodata_value = src.nodata
                band = src.read(1).astype(float)
                if nodata_value is not None:
                    band[band == nodata_value] = np.nan

                # Normalize the data to 0-1 range for colormapping
                if np.nanmin(band) < np.nanmax(band):
                    band_normalized = (band - np.nanmin(band)) / (np.nanmax(band) - np.nanmin(band))
                else:
                    band_normalized = np.zeros_like(band)

                # Apply a colormap (e.g., viridis)
                colored_band = cm.viridis(band_normalized)[:, :, :3] * 255
                colored_band = colored_band.astype(np.uint8)

                # Create an image from the colored band
                img = Image.fromarray(colored_band)

                # Convert to PNG in-memory
                png_buffer = io.BytesIO()
                img.save(png_buffer, format="PNG")
                return png_buffer.getvalue()
    except Exception as e:
        logging.error(f"Failed to convert TIFF to PNG: {e}")
        return None

def process_bandmath_result(task_id):
    """
    Waits for a bandmath task to complete, gets the TIFF data, calculates the mean value,
    and returns both the mean value and the raw TIFF data.
    """
    logging.info(f"Waiting for task {task_id} to complete and process result...")
    
    max_attempts = 60
    attempt = 0
    
    while attempt < max_attempts:
        wait_for_rate_limit() # Add rate limiting to the check loop
        task_status = check_task_status(task_id)
        
        if not task_status:
            logging.error("Failed to get task status")
            return None, None

        image_data = None
        if isinstance(task_status, bytes):
            image_data = task_status
        elif task_status.get('status') == 'Finished':
            image_url = task_status.get('data')
            if image_url and isinstance(image_url, str) and image_url.startswith('http'):
                max_retries = 3
                for attempt in range(max_retries):
                    try:
                        img_response = requests.get(image_url, stream=True)
                        img_response.raise_for_status()
                        image_data = img_response.content
                        break # Success
                    except requests.exceptions.RequestException as e:
                        logging.warning(f"Error downloading image from {image_url} (attempt {attempt + 1}/{max_retries}): {e}")
                        if attempt < max_retries - 1:
                            time.sleep(5)
                        else:
                            logging.error(f"Failed to download image from {image_url} after {max_retries} attempts.")
                            return None, None
            else:
                logging.error("No valid image URL in completed task data")
                return None, None
        elif task_status.get('status') in ['Failed', 'Error', 'Canceled']:
            logging.error(f"Task explicitly failed with status: {task_status.get('status')}")
            return None, None
        elif task_status.get('status') in ['created', 'started']:
            logging.info(f"Task {task_id} is still {task_status.get('status')}. Attempt {attempt + 1}/{max_attempts}.")
            attempt += 1
            time.sleep(5)
            continue
        else:
            logging.error(f"Task failed due to unknown status: {task_status}")
            return None, None

        if image_data:
            try:
                with io.BytesIO(image_data) as data:
                    with rasterio.open(data) as src:
                        nodata_value = src.nodata
                        band1 = src.read(1).astype(float)
                        if nodata_value is not None:
                            band1[band1 == nodata_value] = np.nan
                        band1[np.isinf(band1)] = np.nan
                        
                        mean_value = np.nanmean(band1)
                        logging.info(f"Calculated mean value for task {task_id}: {mean_value}")
                        return float(mean_value), image_data
            except Exception as e:
                logging.error(f"Failed to process image data for task {task_id}: {e}")
                return None, None
    
    logging.error(f"Task {task_id} timed out.")
    return None, None

def store_satellite_data(internal_field_id, image_date, eosda_reference, index_values, png_images):
    """
    Saves PNG images to disk and inserts or updates a record in the satellite_images table 
    with all vegetation index values and their corresponding image file paths.
    """
    logging.info(f"Storing satellite data and image paths for field {internal_field_id} on {image_date}.")
    
    # Sanitize the eosda_reference to make it a valid filename component
    safe_eosda_reference = eosda_reference.replace('/', '_')

    image_paths = {}
    for index_name, png_data in png_images.items():
        if png_data:
            # Create a unique filename
            file_name = f"{image_date}_{safe_eosda_reference}_{index_name}.png"
            file_path = os.path.join(IMAGES_DIR, file_name)
            
            try:
                with open(file_path, "wb") as f:
                    f.write(png_data)
                # Store the relative path for the database
                image_paths[index_name] = os.path.join("images", file_name).replace("\\", "/")
                logging.info(f"Successfully saved {index_name} image to {file_path}")
            except IOError as e:
                logging.error(f"Failed to save {index_name} image to {file_path}: {e}")
                image_paths[index_name] = None
        else:
            image_paths[index_name] = None

    conn = None
    cur = None
    try:
        conn = get_db_connection()
        if not conn:
            return False
        
        cur = conn.cursor()
        
        cur.execute(
            """
            INSERT INTO satellite_images (
                field_id, image_date, eosda_reference, 
                ndvi_value, ndre_value, msavi_value, reci_value,
                ndvi_image, ndre_image, msavi_image, reci_image
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (field_id, image_date) DO UPDATE
            SET eosda_reference = EXCLUDED.eosda_reference,
                ndvi_value = EXCLUDED.ndvi_value,
                ndre_value = EXCLUDED.ndre_value,
                msavi_value = EXCLUDED.msavi_value,
                reci_value = EXCLUDED.reci_value,
                ndvi_image = EXCLUDED.ndvi_image,
                ndre_image = EXCLUDED.ndre_image,
                msavi_image = EXCLUDED.msavi_image,
                reci_image = EXCLUDED.reci_image,
                downloaded_at = CURRENT_TIMESTAMP;
            """,
            (
                internal_field_id,
                image_date,
                eosda_reference,
                index_values.get("NDVI"),
                index_values.get("NDRE"),
                index_values.get("MSAVI"),
                index_values.get("RECI"),
                image_paths.get("NDVI"),
                image_paths.get("NDRE"),
                image_paths.get("MSAVI"),
                image_paths.get("RECI")
            )
        )
        
        conn.commit()
        logging.info(f"Successfully stored satellite data and image paths for field {internal_field_id} on {image_date}.")
        return True
    except psycopg2.Error as e:
        logging.error(f"Database error in store_satellite_data: {e}")
        if conn: conn.rollback()
        return False
    except Exception as e:
        logging.error(f"An unexpected error occurred in store_satellite_data: {e}")
        if conn: conn.rollback()
        return False
    finally:
        if cur: cur.close()
        if conn: conn.close()

def get_weather_data(internal_field_id, eosda_field_id, field_geometry, date_start, date_end):
    """
    Retrieve weather and environmental data for a field and store in DB.
    This function now uses the /weather/forecast-history endpoint to get more detailed hourly data.
    """
    logging.info(f"Fetching detailed historical weather data for field {eosda_field_id} from {date_start} to {date_end}")
    
    # Use the /weather/forecast-history endpoint which explicitly takes geometry
    url = f"{API_BASE_URL}/weather/forecast-history?api_key={API_KEY}" 
    headers = {
        'Content-Type': 'application/json'
    }
    
    payload = {
        "start_date": date_start,
        "end_date": date_end,
        "geometry": field_geometry # Pass geometry as a dictionary
    }
    
    conn = None
    cur = None
    try:
        response = requests.post(url, headers=headers, json=payload)
        response.raise_for_status()
        weather_data_response = response.json()
        
        # This endpoint returns a list of hourly records
        weather_records = weather_data_response if isinstance(weather_data_response, list) else []

        if not weather_records:
            logging.warning(f"No historical weather data found for field {eosda_field_id} in the specified range.")
            return False

        conn = get_db_connection()
        if not conn: return False
        cur = conn.cursor()
        
        insert_count = 0
        for record in weather_records:
            logging.info(f"Processing weather record: {record}")
            # The datetime is in the 'date' field for daily data
            record_date_str = record.get('date')
            if not record_date_str:
                logging.warning(f"Skipping weather record due to missing 'date': {record}")
                continue
            
            try:
                # Parse the date string directly
                record_datetime = datetime.fromisoformat(record_date_str)
            except (ValueError, TypeError):
                logging.warning(f"Could not parse date '{record_date_str}'. Skipping record.")
                continue

            # Map the API response fields to the DB schema defensively
            temperature_min = record.get('temperature_min')
            temperature_max = record.get('temperature_max')
            
            # Check for precipitation or rainfall
            precipitation = record.get('precipitation', record.get('rainfall'))

            # Check for nested wind speed or top-level wind_speed
            wind = record.get('wind')
            if isinstance(wind, dict):
                wind_speed = wind.get('speed')
            else:
                wind_speed = record.get('wind_speed')

            humidity = record.get('humidity')
            if humidity is None:
                logging.warning(f"Humidity not found in weather record. Vapour pressure: {record.get('vapour_pressure')}")

            cloud_cover = record.get('cloudiness')
            if cloud_cover is None:
                logging.warning("Cloudiness not found in weather record.")
            
            cur.execute(
                """
                INSERT INTO weather_data (
                    field_id, datetime, min_temperature_celsius, max_temperature_celsius, 
                    precipitation_mm, wind_speed_mps, humidity_percent, cloud_cover_percent
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (field_id, datetime) DO UPDATE
                SET min_temperature_celsius = EXCLUDED.min_temperature_celsius,
                    max_temperature_celsius = EXCLUDED.max_temperature_celsius,
                    precipitation_mm = EXCLUDED.precipitation_mm,
                    wind_speed_mps = EXCLUDED.wind_speed_mps,
                    humidity_percent = EXCLUDED.humidity_percent,
                    cloud_cover_percent = EXCLUDED.cloud_cover_percent;
                """,
                (
                    internal_field_id, record_datetime, temperature_min, temperature_max, 
                    precipitation, wind_speed, humidity, cloud_cover
                )
            )
            insert_count += 1
        
        conn.commit() 
        logging.info(f"Successfully inserted/updated {insert_count} hourly weather records for field {eosda_field_id} into DB.")
        return True
            
    except requests.exceptions.RequestException as e:
        logging.error(f"Error fetching weather data from EOSDA API for {eosda_field_id}: {e}")
        if conn: conn.rollback()
        return False
    except psycopg2.Error as e:
        logging.error(f"Database error inserting weather data for {eosda_field_id}: {e}")
        if conn: conn.rollback()
        return False
    except Exception as e:
        logging.error(f"An unexpected error occurred in get_weather_data for {eosda_field_id}: {e}")
        if conn: conn.rollback()
        return False
    finally:
        if cur: cur.close()
        if conn: conn.close()

def process_field(eosda_field_id, start_date, date_end):
    """
    Process a single field: calculate and store vegetation index values, PNG images, and weather data.
    """
    logging.info(f"\n{'='*50}")
    logging.info(f"Processing Field ID: {eosda_field_id}")
    logging.info(f"{'='*50}\n")

    BAND_MATH_FORMULAS = {
        "NDVI": "(B08-B04)/(B08+B04)",
        "NDRE": "(B08-B05)/(B08+B05)",
        "MSAVI": "(2 * B08 + 1 - sqrt((2 * B08 + 1)**2 - 8 * (B08 - B04))) / 2",
        "RECI": "(B08 / B05) - 1"
    }
    
    internal_field_id, field_geometry = get_field_info(eosda_field_id)
    if internal_field_id is None or field_geometry is None:
        logging.error(f"Could not get field info for {eosda_field_id}, skipping...")
        return
    
    scenes = search_available_scenes(eosda_field_id, start_date, date_end, sensors=["sentinel2"])
    
    if not scenes:
        logging.warning(f"No scenes found for field {eosda_field_id}")
    else:
        for scene in scenes[:3]:
            view_id = scene.get('view_id')
            date = scene.get('date')
            cloud = scene.get('cloud', 100)
            
            if cloud > 30:
                logging.info(f"Skipping scene from {date} due to high cloud coverage: {cloud}%")
                continue
            
            logging.info(f"Processing scene from {date} (cloud: {cloud}%) with view_id: {view_id}")
            
            index_values = {}
            tiff_data_map = {}
            
            for index_name, formula in BAND_MATH_FORMULAS.items():
                wait_for_rate_limit()
                task_id = create_bandmath_task(view_id, field_geometry, index_name, formula)
                
                if task_id:
                    value, tiff_data = process_bandmath_result(task_id)
                    if value is not None:
                        index_values[index_name] = value
                    if tiff_data is not None:
                        tiff_data_map[index_name] = tiff_data
                    wait_for_rate_limit()

            png_images = {}
            for index_name, tiff_data in tiff_data_map.items():
                png_data = convert_tiff_to_png(tiff_data)
                if png_data:
                    png_images[index_name] = png_data
                    logging.info(f"Successfully converted {index_name} TIFF to PNG.")

            if index_values and png_images:
                store_satellite_data(internal_field_id, date, view_id, index_values, png_images)

    get_weather_data(internal_field_id, eosda_field_id, field_geometry, start_date, date_end)
    wait_for_rate_limit()

def verify_data(eosda_field_id):
    """
    Connects to the database and verifies that the data has been inserted correctly.
    """
    logging.info(f"--- Verifying data for field {eosda_field_id} ---")
    
    conn = None
    cur = None
    try:
        conn = get_db_connection()
        if not conn:
            logging.error("Failed to connect to the database for verification.")
            return

        cur = conn.cursor()

        # Verify fields table
        cur.execute("SELECT id, latitude, longitude FROM fields WHERE eosda_field_id = %s;", (eosda_field_id,))
        field_record = cur.fetchone()
        if field_record:
            logging.info(f"Verification - Field Record: {field_record}")
        else:
            logging.warning(f"Verification - Field {eosda_field_id} not found in fields table.")

        # Verify satellite_images table
        if field_record:
            field_id = field_record[0]
            cur.execute("""
                SELECT image_date, ndvi_value, ndre_value, msavi_value, reci_value, 
                       ndvi_image, ndre_image, msavi_image, reci_image 
                FROM satellite_images 
                WHERE field_id = %s;
            """, (field_id,))
            image_records = cur.fetchall()
            if image_records:
                logging.info(f"Verification - Found {len(image_records)} satellite image records.")
                for record in image_records:
                    logging.info(
                        f"Verification - Satellite Image Record: Date={record[0]}, NDVI={record[1]}, NDRE={record[2]}, "
                        f"MSAVI={record[3]}, RECI={record[4]}, NDVI_img_path='{record[5]}', NDRE_img_path='{record[6]}', "
                        f"MSAVI_img_path='{record[7]}', RECI_img_path='{record[8]}'"
                    )
            else:
                logging.warning(f"Verification - No satellite image records found for field_id {field_id}.")

        # Verify weather_data table
        if field_record:
            field_id = field_record[0]
            cur.execute("SELECT datetime, min_temperature_celsius, max_temperature_celsius, precipitation_mm, wind_speed_mps, humidity_percent, cloud_cover_percent FROM weather_data WHERE field_id = %s LIMIT 5;", (field_id,))
            weather_records = cur.fetchall()
            if weather_records:
                logging.info(f"Verification - Found {len(weather_records)} weather data records (showing up to 5).")
                for record in weather_records:
                    logging.info(f"Verification - Weather Data Record: {record}")
            else:
                logging.warning(f"Verification - No weather data records found for field_id {field_id}.")

    except psycopg2.Error as e:
        logging.error(f"Database error during verification: {e}")
    except Exception as e:
        logging.error(f"An unexpected error occurred during verification: {e}")
    finally:
        if cur: cur.close()
        if conn: conn.close()
        logging.info("--- Verification complete ---")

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

    # Verify the data for each field
    for field_id in field_ids:
        verify_data(field_id)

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