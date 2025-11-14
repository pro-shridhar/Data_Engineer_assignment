import requests
from zipfile import ZipFile, BadZipFile
from concurrent.futures import ThreadPoolExecutor
import os
import io


download_uris = [
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2018_Q4.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q1.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q2.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q3.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q4.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2020_Q1.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2220_Q1.zip",
]


def download_images():
    with ThreadPoolExecutor(max_workers=5) as executor:
        executor.map(download_image, download_uris)


def download_image(url):

    os.makedirs('downloads', exist_ok=True)

    response = requests.get(url, stream=True)

    try:
        with ZipFile(io.BytesIO(response.content)) as zip_file:
            for file_info in zip_file.infolist():
                filename = file_info.filename

                # Skip __MACOSX folder and dot-underscore files
                if filename.startswith("__MACOSX") or filename.startswith("._"):
                    continue

                # Only extract CSV files
                if filename.endswith(".csv"):
                    zip_file.extract(file_info, 'downloads')
                    
    except BadZipFile:
        print(f"Skipping {url}: not a valid ZIP file")


download_images()