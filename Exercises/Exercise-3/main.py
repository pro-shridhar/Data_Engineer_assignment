import gzip
import io
import os

import requests


def read_gz(key, url):
     
    zip_file = requests.get(url+key)
    zip_file.raise_for_status()
    zip_bytes = io.BytesIO(zip_file.content)

    with gzip.open(zip_bytes, 'rb') as file:
        content = file.read()
    
    os.makedirs('gzip_file', exist_ok=True)
    folder_path = os.path.join(os.getcwd(), 'gzip_file/wet.paths')

    with open(folder_path, 'wb') as file:
        file.write(content)

    with open(folder_path, 'r') as file:
        first_line = file.readline()
    
    return first_line.strip()


def commen_carl(base_url, url):
    response = requests.get(base_url+url)
    response.raise_for_status()

    file_bytes = io.BytesIO(response.content)
    
    with gzip.open(file_bytes, 'rt') as file:
        for line in file:
            print(line.strip()) 


def main():

    key = "crawl-data/CC-MAIN-2022-05/wet.paths.gz"
    base_url = "https://data.commoncrawl.org/"
    url = read_gz(key, base_url)
    commen_carl(base_url, url)


if __name__ == "__main__":
    main()
