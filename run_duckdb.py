# Runs one query with DuckDB
# Usage: python run_duckdb.py scan 1
# Queries: scan, group, join, sort

import sys
import time

import duckdb

query_name = sys.argv[1]
scale = sys.argv[2]

lineitem_file = "data/scale_" + scale + "/lineitem.parquet"
orders_file = "data/scale_" + scale + "/orders.parquet"
sorted_file = "data/sorted_duckdb.parquet"

# Use up to 16 GB of memory, then start using the disk
duckdb.sql("SET memory_limit = '16GB'")
duckdb.sql("SET temp_directory = 'data/duckdb_temp'")


# Total discount given in 1994 on small orders
def scan_query():
    rows = duckdb.sql(f"""
        SELECT sum(l_extendedprice * l_discount)
        FROM '{lineitem_file}'
        WHERE l_shipdate >= DATE '1994-01-01'
          AND l_shipdate < DATE '1995-01-01'
          AND l_quantity < 24
    """).fetchall()
    return [rows[0][0]]


# Total quantity of every order, then the biggest one
def group_query():
    rows = duckdb.sql(f"""
        SELECT max(total_quantity)
        FROM (
            SELECT l_orderkey, sum(l_quantity) AS total_quantity
            FROM '{lineitem_file}'
            GROUP BY l_orderkey
        )
    """).fetchall()
    return [rows[0][0]]


# Total price for each order priority
def join_query():
    rows = duckdb.sql(f"""
        SELECT o_orderpriority, sum(l_extendedprice) AS total_price
        FROM '{lineitem_file}'
        JOIN '{orders_file}' ON l_orderkey = o_orderkey
        GROUP BY o_orderpriority
        ORDER BY o_orderpriority
    """).fetchall()
    return [row[1] for row in rows]


# Sort the whole lineitem table and save it
def sort_query():
    duckdb.sql(f"""
        COPY (
            SELECT * FROM '{lineitem_file}'
            ORDER BY l_extendedprice, l_orderkey
        ) TO '{sorted_file}' (FORMAT parquet)
    """)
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