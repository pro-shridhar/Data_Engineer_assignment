import polars as pl


"""3. Calculate the following analytics/problems.
 - Convert all data types to the correct ones.
 - Count the number bike rides per day.
 - Calculate the average, max, and minimum number of rides per week of the dataset.
 - For each day, calculate how many rides that day is above or below the same day last week."""


# 3.4For each day, calculate how many rides that day is above or below the same day last week.
def calculate_per_day():

    q = (pl.scan_csv("./data/202306-divvy-tripdata.csv",
                     infer_schema=True, 
                     schema_overrides={'end_station_id':pl.Utf8}, 
                     try_parse_dates=True))
    
    week_day = (
        q.with_columns(pl.col("started_at").dt.date().alias("date"))
    )
    
    ride_count = (
        week_day.group_by("date")
        .agg(pl.count("ride_id").alias("rides"))
    )

    ride_diff = (
        ride_count.join(
            ride_count.select([
                (pl.col("date") + pl.duration(days=7)).alias("date"),
                pl.col("rides").alias("rides_last_week")
            ]),
            on="date",
            how="left"
        )
        .with_columns(
            pl.when(pl.col("rides") > pl.col("rides_last_week"))
            .then(pl.lit("higher"))
            .when(pl.col("rides") < pl.col("rides_last_week"))
            .then(pl.lit("lower"))
            .otherwise(pl.lit("same"))
            .alias("trend_vs_last_week")
        )
        )

    return ride_diff.collect()
        

# 3.3.Calculate the average, max, and minimum number of rides per week of the dataset.
def calculate():

    q = (pl.scan_csv("./data/202306-divvy-tripdata.csv",
                     infer_schema=True, 
                     schema_overrides={'end_station_id':pl.Utf8}, 
                     try_parse_dates=True))
    
    weekly_counts = (
        q.with_columns(pl.col("started_at").dt.week().alias("week"))
        .group_by("week")
        .agg(pl.count("ride_id").alias("count")))

    summary = (
        weekly_counts.select([
            pl.mean("count").alias("mean_count"),
            pl.max("count").alias("max_count"),
            pl.min("count").alias("min_count"),
        ]))

    return summary.collect()


# 3.2.Count the number bike rides per day.
def count_bike():
    
    q = (pl.scan_csv("./data/202306-divvy-tripdata.csv",
                     infer_schema=True, 
                     schema_overrides={'end_station_id':pl.Utf8}, 
                     try_parse_dates=True))
         
    ans2 = (
        q.with_columns(pl.col("started_at").dt.day().alias('day'))
        .group_by(pl.col('day')).agg(pl.count('ride_id').alias('count')))

    return ans2.collect()


#  3.1.Convert all data types to the correct ones.
def calculation():
   
    q = (pl.scan_csv("./data/202306-divvy-tripdata.csv",
                     infer_schema=True, 
                     schema_overrides={'end_station_id':pl.Utf8}, 
                     try_parse_dates=True))

    return q.collect()


# 1. Read the provided `CSV` file into a lazy Dataframe.
def read_by_polers():

    q = pl.scan_csv("./data/202306-divvy-tripdata.csv", schema_overrides={'end_station_id':pl.Utf8})


def main():

    # read_by_polers()
    # calculation()
    # count_bike()
    # calculate()
    calculate_per_day()


if __name__ == "__main__":
    main()

# /home/developer/Python_work/docker_image/data-engineering-practice/Exercises/Exercise-9/data/202306-divvy-tripdata.csv