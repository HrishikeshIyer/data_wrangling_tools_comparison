# Runs one query with pandas
# Usage: python run_pandas.py scan 1
# Queries: scan, group, join, sort
# The CLI args are used to select which query and scale to run

import datetime
import sys
import time

import pandas as pd

query_name = sys.argv[1]
scale = sys.argv[2]

lineitem_file = "data/scale_" + scale + "/lineitem.parquet"
orders_file = "data/scale_" + scale + "/orders.parquet"
sorted_file = "data/sorted_pandas.parquet"

start_date = datetime.date(1994, 1, 1)
end_date = datetime.date(1995, 1, 1)


# Total discount given in 1994 on small orders
def scan_query():
    lineitem = pd.read_parquet(
        lineitem_file,
        columns=["l_extendedprice", "l_discount"],
        filters=[
            ("l_shipdate", ">=", start_date),
            ("l_shipdate", "<", end_date),
            ("l_quantity", "<", 24),
        ],
    )
    total = (lineitem["l_extendedprice"] * lineitem["l_discount"]).sum()
    return [total]


# Total quantity of every order, then the biggest one
def group_query():
    lineitem = pd.read_parquet(lineitem_file, columns=["l_orderkey", "l_quantity"])
    quantity_per_order = lineitem.groupby("l_orderkey")["l_quantity"].sum()
    return [quantity_per_order.max()]


# Total price for each order priority
def join_query():
    lineitem = pd.read_parquet(lineitem_file, columns=["l_orderkey", "l_extendedprice"])
    orders = pd.read_parquet(orders_file, columns=["o_orderkey", "o_orderpriority"])
    joined = lineitem.merge(orders, left_on="l_orderkey", right_on="o_orderkey")
    price_per_priority = joined.groupby("o_orderpriority")["l_extendedprice"].sum()
    return list(price_per_priority.sort_index())


# Sort the whole lineitem table and save it
def sort_query():
    lineitem = pd.read_parquet(lineitem_file)
    lineitem = lineitem.sort_values(["l_extendedprice", "l_orderkey"])
    lineitem.to_parquet(sorted_file, index=False)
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