# Runs one query with Spark
# Usage: python run_spark.py scan 1
# Queries: scan, group, join, sort

import datetime
import os
import sys
import time

# Uing this environment's configs, not the regular ones
os.environ.pop("SPARK_HOME", None)
os.environ.pop("SPARK_CONF_DIR", None)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

query_name = sys.argv[1]
scale = sys.argv[2]

lineitem_file = "data/scale_" + scale + "/lineitem.parquet"
orders_file = "data/scale_" + scale + "/orders.parquet"
sorted_file = "data/sorted_spark.parquet"

start_date = datetime.date(1994, 1, 1)
end_date = datetime.date(1995, 1, 1)

# local[*] means: run on this machine and use all its cores
spark = (
    SparkSession.builder
    .master("local[*]")
    .config("spark.driver.memory", "16g")
    .config("spark.local.dir", "data/spark_temp")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


# Total discount given in 1994 on small orders
def scan_query():
    lineitem = spark.read.parquet(lineitem_file)
    rows = (
        lineitem
        .filter(F.col("l_shipdate") >= start_date)
        .filter(F.col("l_shipdate") < end_date)
        .filter(F.col("l_quantity") < 24)
        .agg(F.sum(F.col("l_extendedprice") * F.col("l_discount")))
        .collect()
    )
    return [rows[0][0]]


# Total quantity of every order, then the biggest one
def group_query():
    lineitem = spark.read.parquet(lineitem_file)
    rows = (
        lineitem
        .groupBy("l_orderkey")
        .agg(F.sum("l_quantity").alias("total_quantity"))
        .agg(F.max("total_quantity"))
        .collect()
    )
    return [rows[0][0]]


# Total price for each order priority
def join_query():
    lineitem = spark.read.parquet(lineitem_file)
    orders = spark.read.parquet(orders_file)
    rows = (
        lineitem.join(orders, lineitem["l_orderkey"] == orders["o_orderkey"])
        .groupBy("o_orderpriority")
        .agg(F.sum("l_extendedprice").alias("total_price"))
        .orderBy("o_orderpriority")
        .collect()
    )
    return [row["total_price"] for row in rows]


# Sort the whole lineitem table and save it
def sort_query():
    lineitem = spark.read.parquet(lineitem_file)
    (
        lineitem
        .orderBy("l_extendedprice", "l_orderkey")
        .write.mode("overwrite")
        .option("compression", "snappy")
        .parquet(sorted_file)
    )
    return []


all_queries = {
    "scan": scan_query,
    "group": group_query,
    "join": join_query,
    "sort": sort_query,
}
query_function = all_queries[query_name]

# The first run is the warm-up, the second run is the one we report
start_time = time.perf_counter()
query_function()
warmup_seconds = time.perf_counter() - start_time

start_time = time.perf_counter()
answer = query_function()
query_seconds = time.perf_counter() - start_time

print("warmup_seconds", round(warmup_seconds, 3))
print("query_seconds", round(query_seconds, 3))
print("answer", [round(float(number), 2) for number in answer])

spark.stop()