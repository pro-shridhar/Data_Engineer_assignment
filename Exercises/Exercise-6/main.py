from pyspark.sql import SparkSession
from zipfile import ZipFile
import os
from pyspark.sql.functions import date_format, col, avg, unix_timestamp, year
from pyspark.sql.functions import row_number, count, to_date, max
from pyspark.sql.window import Window
from datetime import datetime, timedelta


os.makedirs('reports', exist_ok=True)


# 6. What is the top 10 ages of those that take the longest trips, and shortest?
def longest_and_sortest(df):

    df = df.filter((col("birthyear").isNotNull()))

    df = df.withColumn("age", year(col("start_time")) - col("birthyear"))

    sorted_df = df.orderBy(col("tripduration").desc())

    top10 = sorted_df.limit(10)
    bottom10 = sorted_df.orderBy(col("tripduration").asc()).limit(10)

    result = top10.union(bottom10)

    result.coalesce(1).write.csv(f"reports/top10_ages", header=True, mode="overwrite")
    return result


# Do `Male`s or `Female`s take longer trips on average?
def longer_trips_on_average(df):

    result = df.groupBy("gender").agg(avg('tripduration').alias("averege"))

    result = result.fillna("not_define")

    result.write.csv(f"reports/longer_trips_on_average", header=True, mode="overwrite")
    return result


#  What were the top 3 trip stations each day for the last two weeks?
def last_three_week(df):

    df = df.withColumn("date", to_date("start_time"))

    max_date = df.select(max('date').alias('max_date')).first()[0]
    two_weeks_before = max_date-timedelta(weeks=2)

    filter_data = df.filter((col("date") > two_weeks_before) & (col("date") <= max_date)) \
                .groupBy("date", "from_station_name") \
                .count()

    window = Window.partitionBy("Date").orderBy(col("count").desc())

    result = filter_data.withColumn("rank", row_number().over(window)) \
                .filter(col("rank") <= 3) \
                .orderBy("date", "rank")

    result.write.csv(f"reports/top3_trip_stations_last_2_week", header=True, mode="overwrite")
    return result


# 3. What was the most popular starting trip station for each month?
def popular_station(df):
    new_df = df.withColumn('month', date_format('start_time', "yyyy-MM"))
    g_df = new_df.groupBy('month', 'from_station_name').agg(count("*").alias("count"))

    window = Window.partitionBy("month").orderBy(col("count").desc())

    result = g_df.withColumn("rank", row_number().over(window)) \
                .filter(col("rank") == 1) \
                .orderBy("month", "rank")

    result.write.csv(f"reports/popular_starting_trip_station_for_each_month", header=True, mode="overwrite")
    return result


# How many trips were taken each day?
def trips_per_day(df):

    new_df = df.withColumn('day',date_format('start_time', "yyyy-MM-dd"))
    g_df = new_df.groupBy('day').agg(count("*").alias("trips_per_day"))

    g_df.write.csv(f"reports/trip_per_day", header=True, mode="overwrite")
    return g_df



# What is the `average` trip duration per day?
def duration_average(df):

    new_df = df.withColumn('day',date_format('started_at', "yyyy-MM-dd"))
    new_df = new_df.withColumn('duration', unix_timestamp("ended_at") - unix_timestamp("started_at"))
    # -date_format('ended_at', "%H:%M:%S")
    aveg = new_df.groupBy('day').agg(avg("duration").cast('long').alias('avg_duration'))

    file_name = 'average trip duration per day'.split()
    aveg.coalesce(10).write.csv(f"reports/{'_'.join(file_name)}", header=True, mode="overwrite")

    return aveg


def operation(spark):

    zip_file = './data'

    df_lst = []
    for lst_file in os.listdir(zip_file):

        with ZipFile(zip_file+"/"+lst_file, 'r') as z:

            file_info_list = z.infolist()
            file = file_info_list[0].filename

            data = z.read(file).decode("utf-8", errors="ignore")
            rows = [row for row in data.split("\n") if row.strip() != ""]
            rdd = spark.sparkContext.parallelize(rows)
            df = spark.read.csv(rdd, header=True, inferSchema=True)

            df_lst.append(df)
    return df_lst


def main():
    spark = SparkSession.builder.appName("Exercise6").enableHiveSupport().getOrCreate()
    lst_df = operation(spark)

    duration_average(lst_df[0])
    trips_per_day(lst_df[1])
    popular_station(lst_df[1])
    last_three_week(lst_df[1])
    longer_trips_on_average(lst_df[1])
    longest_and_sortest(lst_df[1])


if __name__ == "__main__":
    main()
