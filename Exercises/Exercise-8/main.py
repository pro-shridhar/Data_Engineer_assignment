import duckdb as dd
import pandas as pd


"""3. Calculate the following analytics.
 - Count the number of electric cars per city.
 - Find the top 3 most popular electric vehicles.
 - Find the most popular electric vehicle in each postal code.
 - Count the number of electric cars by model year. Write out the answer as parquet files partitioned by year."""


def thrid_task(con):
    
    query1 = 'select City, count(*) from Electric_Vehicle_Population_Data group by City'

    query2 = """select Model, count(*) as model_count from
    Electric_Vehicle_Population_Data group by Model order by count(*) desc limit(3)"""

    query3 = """
    with rank_code(p_code, ev_model, model_count, rank_count) as 
    (select "Postal Code", Model, count(*) as model_count, 
    rank() over(partition by "Postal Code" order by model_count desc) as rank_count
    from
    Electric_Vehicle_Population_Data 
    group by "Postal Code", Model 
    order by count(*) desc)
    select p_code, ev_model, model_count, rank_count 
    from rank_code where rank_count = 1
    """

    query4 = """
    select Model, "Model Year", count(*)
    from
    Electric_Vehicle_Population_Data
    group by Model, "Model Year" order by count(*) desc
    """

    result = con.sql(query4)

    con.register("result_view", result)

    con.execute("""
        COPY result_view
        TO 'year_by_count'
        (FORMAT PARQUET, PARTITION_BY ("Model Year"), OVERWRITE_OR_IGNORE);
    """)
    con.unregister("result_view")

    # result = con.sql(query3)
    print(result)


"""2. Read the provided `CSV` file into the table you created."""


def csv_to_table(df, con):

    con.register("temp_df", df)
    con.execute(
        """
        INSERT INTO Electric_Vehicle_Population_Data 
        SELECT * FROM temp_df
    """
    )
    con.unregister("temp_df")

    result = con.execute("select * from Electric_Vehicle_Population_Data").fetchdf()
    
    return result


"""1. create a DuckDB Table including DDL and correct data types that will hold the data in this CSV file.
 - inspect data types and make DDL that makes sense. Don't just `String` everything."""


def map_mysql_types(df, default_varchar_len=100):
    dtype_map = {}

    for col, dtype in df.dtypes.items():
        if pd.api.types.is_integer_dtype(dtype):
            dtype_map[col] = "INT64"
        elif pd.api.types.is_float_dtype(dtype):
            dtype_map[col] = "FLOAT"
        elif pd.api.types.is_bool_dtype(dtype):
            dtype_map[col] = "BOOLEAN"
        elif pd.api.types.is_datetime64_any_dtype(dtype):
            dtype_map[col] = "TIMESTAMP"
        elif pd.api.types.is_datetime64_any_dtype(dtype):
            dtype_map[col] = "BIGINTEGER"
        elif pd.api.types.is_object_dtype(dtype):

            max_len = df[col].astype(str).map(len).max()
            if pd.isna(max_len) or max_len == 0:
                max_len = default_varchar_len
            elif max_len > default_varchar_len:
                max_len = default_varchar_len
            dtype_map[col] = f"VARCHAR({int(max_len)})"
        else:
            dtype_map[col] = "VARCHAR(100)"
    return dtype_map


def read_store(con):

    df = pd.read_csv("data/Electric_Vehicle_Population_Data.csv")

    dtype_map = map_mysql_types(df)

    column_defs = ", ".join([f'"{col}" {dtype}' for col, dtype in dtype_map.items()])

    create_sql = f"""
    CREATE OR REPLACE TABLE Electric_Vehicle_Population_Data (
        {column_defs}
    );
    """

    con.execute(create_sql)

    return df


def main():
    con = dd.connect("my_database.db")
    df = read_store(con)
    csv_to_table(df, con)
    thrid_task(con)
    con.close()


if __name__ == "__main__":
    main()
