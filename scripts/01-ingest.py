import os
import requests
from minio import Minio

# --- CONFIGURATION START ---
# Since we are inside the Docker network, we can talk to "minio" directly.
MINIO_CONF = {
    "endpoint": "minio:9000",   # Points to the other container
    "access_key": "minioadmin",
    "secret_key": "minioadmin",
    "secure": False
}

BUCKET_NAME = "datalake"
FILE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
FILE_NAME = "yellow_tripdata_2024-01.parquet"
# --- CONFIGURATION END ---

def main():
    print("--- Starting Ingestion ---")
    
    # 1. Initialize MinIO Client
    client = Minio(**MINIO_CONF)
    
    # 2. Create Bucket
    try:
        if not client.bucket_exists(BUCKET_NAME):
            client.make_bucket(BUCKET_NAME)
            print(f"Created bucket: {BUCKET_NAME}")
        else:
            print(f"Bucket '{BUCKET_NAME}' already exists.")
            
    except Exception as e:
        print(f"\nCRITICAL ERROR: Could not connect to MinIO.")
        print(f"Details: {e}")
        print("Troubleshooting: Run 'docker ps' in another terminal to check if minio is running.\n")
        return # Stop execution if MinIO is down
    
    # 3. Download File
    print(f"Downloading {FILE_NAME}...")
    try:
        response = requests.get(FILE_URL)
        with open(FILE_NAME, 'wb') as f:
            f.write(response.content)
    except Exception as e:
        print(f"Error downloading file: {e}")
        return

    # 4. Upload to MinIO
    print("Uploading to MinIO...")
    try:
        # Check size to ensure download worked
        file_size = os.path.getsize(FILE_NAME)
        print(f"File size: {file_size / (1024*1024):.2f} MB")
        
        client.fput_object(BUCKET_NAME, f"raw/{FILE_NAME}", FILE_NAME)
        print("Success! Uploaded to MinIO.")
    except Exception as e:
        print(f"Error uploading: {e}")
    
    # 5. Clean up
    if os.path.exists(FILE_NAME):
        os.remove(FILE_NAME)
    print("--- Ingestion Complete! ---")

if __name__ == "__main__":
    main()