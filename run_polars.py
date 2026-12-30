# Runs one query with Polars
# Usage: python run_polars.py scan 1
# Queries: scan, group, join, sort

import datetime
import os
import sys
import time

# Use up to 16 GB of memory, then start using the disk
os.environ["POLARS_OOC_MEMORY_BUDGET_MB"] = "16000"

import polars as pl

query_name = sys.argv[1]
scale = sys.argv[2]

lineitem_file = "data/scale_" + scale + "/lineitem.parquet"
orders_file = "data/scale_" + scale + "/orders.parquet"
sorted_file = "data/sorted_polars.parquet"

start_date = datetime.date(1994, 1, 1)
end_date = datetime.date(1995, 1, 1)


# Total discount given in 1994 on small orders
def scan_query():
    result = (
        pl.scan_parquet(lineitem_file)
        .filter(
            pl.col("l_shipdate") >= start_date,
            pl.col("l_shipdate") < end_date,
            pl.col("l_quantity") < 24,
        )
        .select((pl.col("l_extendedprice") * pl.col("l_discount")).sum())
        .collect()
    )
    return [result.item()]


# Total quantity of every order, then the biggest one
def group_query():
    result = (
        pl.scan_parquet(lineitem_file)
        .group_by("l_orderkey")
        .agg(pl.col("l_quantity").sum())
        .select(pl.col("l_quantity").max())
        .collect()
    )
    return [result.item()]


# Total price for each order priority
def join_query():
    lineitem = pl.scan_parquet(lineitem_file)
    orders = pl.scan_parquet(orders_file)
    result = (
        lineitem.join(orders, left_on="l_orderkey", right_on="o_orderkey")
        .group_by("o_orderpriority")
        .agg(pl.col("l_extendedprice").sum())
        .sort("o_orderpriority")
        .collect()
    )
    return result["l_extendedprice"].to_list()


# Sort the whole lineitem table and save it
def sort_query():
    (
        pl.scan_parquet(lineitem_file)
        .sort("l_extendedprice", "l_orderkey")
        .sink_parquet(sorted_file, compression="snappy")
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