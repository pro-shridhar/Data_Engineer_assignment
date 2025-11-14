import pytest
from pyspark.sql import SparkSession
from main import creating_brand, rank_on_capacity, primary_key


@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder
        .appName("pytest-pyspark")
        .master("local[*]")
        .getOrCreate()
    )
    yield spark
    spark.stop()


def assert_df_equality(df1, df2):
    assert df1.collect() == df2.collect()


def test_creating_brand(spark):
   
    data = [("Seagate IronWolf",), ("WD Blue",), ("Samsung",)]
    df = spark.createDataFrame(data, ["model"])

    result_df = creating_brand(df)

    result = result_df.select("brand").rdd.flatMap(lambda x: x).collect()

    assert result == ["Seagate", "WD", "unknown"]


def test_rank_on_capacity(spark):
    
    data = [("A", 100), ("A", 200), ("B", 300)]
    df = spark.createDataFrame(data, ["brand", "capacity_bytes"])
    ranked_df = rank_on_capacity(df)
    
    expected = [("A", 200, 1), ("A", 100, 2), ("B", 300, 1)]
    expected_df = spark.createDataFrame(expected, ["brand", "capacity_bytes", "Ranking"])
    
    assert_df_equality(
        ranked_df.select("brand", "capacity_bytes", "Ranking"),
        expected_df
    )


def test_primary_key(spark):

    data = [(2,),(44,),(66,),]
    df = spark.createDataFrame(data, ["serial_number"])
    ranked_df = primary_key(df)

    expected = [(2, 1, -559580957), (44, 2, 1765031574), (66, 3, -1823081949)]
    expected_df = spark.createDataFrame(expected, ["serial_number", "New_ID", "unique_hash"])

    assert_df_equality(
        ranked_df.select("serial_number", "New_ID", "unique_hash"),
        expected_df
    )
