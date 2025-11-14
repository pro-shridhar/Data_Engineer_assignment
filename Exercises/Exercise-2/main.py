import requests
import os
import pandas as pd
from bs4 import BeautifulSoup


def find_data():

    table = pd.read_csv("csv_data/html_data.csv")
    max_temp = table['HourlyDryBulbTemperature'].max()
    print(max_temp)


def stor_data():

    url = 'https://www.ncei.noaa.gov/data/local-climatological-data/access/2021/'
    data = requests.get(url)

    if data.status_code != 200:
        print(f"Failed to download {url} (status {data.status_code})")

    soup = BeautifulSoup(data.text, 'html.parser')
       
    os.makedirs('csv_data', exist_ok=True)
    
    rows = soup.find_all("tr")

    for row in rows[1:]:  # skip header row
        cols = row.find_all("td")
        if len(cols) >= 2:
            if len(cols) >= 2:
                last_modified = cols[1].text.strip()
                if last_modified == "2024-01-19 15:45":
                    url = url+cols[0].text
                    data = requests.get(url, stream=True)
                    with open('csv_data/html_data.csv', 'wb') as file:
                        file.write(data.content)
                    break


def main():
    # stor_data()
    find_data()


if __name__ == "__main__":
    main()
