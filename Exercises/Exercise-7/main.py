from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from zipfile import ZipFile
import os

os.makedirs('reports', exist_ok=True)


"""5. Create a column called `primary_key` that is `hash`
of columns that make a record umique
in this dataset."""


def primary_key(df):

    windows = Window.orderBy('serial_number')

    row_df = df.withColumn('New_ID', F.row_number().over(windows))
    result = row_df.withColumn('unique_hash', F.hash('New_ID'))

    # existing_columns = [col_name for col_name in result.columns if col_name != "New_ID"]
    # ordered_columns = ["New_ID"] + existing_columns
    
    result.write.csv(f"reports/hash_as_primary_key", header=True, mode="overwrite", )
    return result


"""4. Inspect a column called `capacity_bytes`. Create a secondary
DataFrame that relates `capacity_bytes` to the `model` column,
create "buckets" / "rankings" for those models with the most
capacity to the least. Bring back that data as a column
called `storage_ranking` into the main dataset."""


def rank_on_capacity(df):

    windowSpec = Window.partitionBy("brand").orderBy(F.desc("capacity_bytes"))

    ranked_df = df.filter(F.col("brand").isNotNull()).withColumn("Ranking", F.dense_rank().over(windowSpec))
   
    ranked_df.write.csv(f"reports/rank_on_capacity", header=True, mode="overwrite")
    return ranked_df


"""3. Add a new column called `brand`. It will be based on the column `model`. If the
column `model` has a space ... aka ` ` in it, split on that `space`. The value
   found before the space ` ` will be considered the `brand`. If there is no
   space to split on, fill in a value called `unknown` for the `brand`."""


def creating_brand(df):
    
    df = df.withColumn("brand",
    F.when(F.size(F.split(F.col("model"), " ")) > 1,
        F.split(F.col("model"), " ").getItem(0)
    ).otherwise("unknown"))

    df.write.csv(f"reports/add_file_brand", header=True, mode="overwrite")
    return df


"""2. Pull the `date` located inside the string of the `source_file` column. Final data-type must be 
`date` or `timestamp`, not a `string`. Call the new column `file_date`."""


def creating_file_date(df):

    df = df.withColumn("file_date",
    F.to_timestamp(F.regexp_extract("source_file", r"(\d{4}-\d{2}-\d{2})", 1), "yyyy-MM-dd"))

    df.write.csv(f"reports/add_file_date", header=True, mode="overwrite")
    return df


# 1. Add the file name as a column to the DataFrame and call it `source_file`.
def add_file_name(df):

    zip_file = './data'

    for lst_file in os.listdir(zip_file):

        with ZipFile(zip_file+"/"+lst_file, 'r') as z:

            file_info_list = z.infolist()
            file = file_info_list[0].filename

            df = df.withColumn('source_file', F.lit(file))

            df.write.csv(f"reports/add_file_name", header=True, mode="overwrite")
            return df


def operation(spark):

    zip_file = './data'

    for lst_file in os.listdir(zip_file):

        with ZipFile(zip_file+"/"+lst_file, 'r') as z:

            file_info_list = z.infolist()
            file = file_info_list[0].filename

            data = z.read(file).decode("utf-8", errors="ignore")
            rows = [row for row in data.split("\n") if row.strip() != ""]
            rdd = spark.sparkContext.parallelize(rows)
            df = spark.read.csv(rdd, header=True, inferSchema=True)

            return df


def main():
    spark = SparkSession.builder.appName("Exercise7")\
    .enableHiveSupport()\
    .getOrCreate()

    df = operation(spark)
    name_df = add_file_name(df)
    date_df = creating_file_date(name_df)
    brand_df = creating_brand(date_df)
    rank_df = rank_on_capacity(brand_df)
    primary_key(rank_df)


if __name__ == "__main__":
    main()
