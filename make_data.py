# Creates the test data: lineitem.parquet and orders.parquet
# Usage: python make_data.py 1
# The number is the scale: 1, 10 or 30
# Scale 1 corresponds to 1GB of data
# We fetch only 2 tables from TPC-H, keep only some columns, and delete the raw files to save space

import os
import shutil
import subprocess
import sys

import duckdb

scale = sys.argv[1] # Getting the scale from the CLI arg
raw_folder = "data/raw_" + scale
data_folder = "data/scale_" + scale

os.makedirs(raw_folder, exist_ok=True)
os.makedirs(data_folder, exist_ok=True)

# Step 1: generate the TPC-H tables
print("Generating data for scale", scale)
subprocess.run([
    "tpchgen-cli", "parquet",
    "--scale-factor", scale,
    "--tables", "lineitem,orders",
    "--output-dir", raw_folder,
    "--overwrite", "--quiet",
], check=True)

# Step 2: keep only the columns we need, and turn decimals into doubles
print("Writing lineitem")
duckdb.sql(f"""
    COPY (
        SELECT
            l_orderkey,
            l_partkey,
            l_quantity::DOUBLE AS l_quantity,
            l_extendedprice::DOUBLE AS l_extendedprice,
            l_discount::DOUBLE AS l_discount,
            l_returnflag,
            l_linestatus,
            l_shipdate
        FROM '{raw_folder}/lineitem.parquet'
    ) TO '{data_folder}/lineitem.parquet' (FORMAT parquet, ROW_GROUP_SIZE 1000000)
""")

print("Writing orders")
duckdb.sql(f"""
    COPY (
        SELECT
            o_orderkey,
            o_custkey,
            o_totalprice::DOUBLE AS o_totalprice,
            o_orderdate,
            o_orderpriority
        FROM '{raw_folder}/orders.parquet'
    ) TO '{data_folder}/orders.parquet' (FORMAT parquet, ROW_GROUP_SIZE 1000000)
""")

# Step 3: delete the raw files and print what we made
shutil.rmtree(raw_folder)

for table_name in ["lineitem", "orders"]:
    file_name = data_folder + "/" + table_name + ".parquet"
    row_count = duckdb.sql(f"SELECT count(*) FROM '{file_name}'").fetchall()[0][0]
    size_in_mb = round(os.path.getsize(file_name) / 1000000)
    print(table_name, "rows:", row_count, "size:", size_in_mb, "MB")