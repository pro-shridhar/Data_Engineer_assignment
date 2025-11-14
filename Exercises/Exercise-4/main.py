import json
import os
import glob
import csv


def flatten_json(nested_json):
    flattened_json = {}

    def flatten(x, name=''):
        if isinstance(x, dict):
            for a in x:
                flatten(x[a], name + a + '_')
        elif isinstance(x, list):
            for i, item in enumerate(x):
                flatten(item, name + str(i) + '_')
        else:
            flattened_json[name[:-1]] = x

    flatten(nested_json)
    return flattened_json


def find_file(directory):
    json_files = glob.glob("**/*.json", recursive=True)
    
    os.makedirs('json_to_csv', exist_ok=True)
    for file in json_files:
        with open(file, 'r') as json_data:
            data = flatten_json(json.load(json_data))
            name = file.split('/')[1].split('.')[0]+'.csv'
            
            with open(f'json_to_csv/{name}', 'w', newline="") as csvfile:
                writer = csv.DictWriter(csvfile, data.keys())
                writer.writeheader()
                writer.writerow(data)  # Write all the data rows


def main():
    dir = 'data'
    find_file(dir)


if __name__ == "__main__":
    main()
