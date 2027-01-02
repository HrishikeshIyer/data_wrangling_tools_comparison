# pandas vs Polars vs DuckDB vs Spark

A small experiment: four tools, the same four queries, three data sizes, two machines.

While each test ran, I also recorded memory, disk use and how busy every CPU thread was.

**Blog post:** coming on [stoicheia](https://blog.stoicheia.workers.dev)

![Query time by data size on the Azure VM](charts/azure_time.png)

## Results

Median seconds at the biggest size (180 million rows), on an Azure VM with 8 threads and 32 GB of memory:

| Query | pandas | Polars | DuckDB | Spark (one machine) |
|---|---|---|---|---|
| scan | 1.97 | 0.70 | **0.62** | 2.36 |
| group | 6.44 | 2.39 | **2.01** | 15.05 |
| join | 15.09 | 4.15 | **3.59** | 34.71 |
| sort | out of memory | 78.31 | **30.28** | 129.20 |

- Polars and DuckDB are close, except when sorting.
- On the group and the join, pandas was slow because it left most threads idle. Spark was slow because it did far more work.
- pandas could group 180 million rows, but ran out of memory sorting them.

Spark is built for clusters. Here it ran on one machine, so this does not show what it can do on a cluster.

## The queries

| Query | What it does |
|---|---|
| scan | Filters the rows and adds up one number |
| group | Total quantity for every order, then the biggest one |
| join | Matches `lineitem` with `orders`, then totals the price per priority |
| sort | Sorts the whole `lineitem` table and saves it |

## The data

Two tables from TPC-H, `lineitem` and `orders`, made by `make_data.py`. The data is not in this repo.

| Scale | Rows in `lineitem` | Parquet files, both tables |
|---|---|---|
| 1 | 6 million | 0.1 GB |
| 10 | 60 million | 1.2 GB |
| 30 | 180 million | 3.6 GB |

## What's in the repo

| File | What it does |
|---|---|
| `make_data.py` | Creates the Parquet files |
| `run_pandas.py`, `run_polars.py`, `run_duckdb.py`, `run_spark.py` | The four queries, one file per tool |
| `run_all.py` | Runs every test in random order and saves the results |
| `xps_analysis.ipynb`, `azure_vm_analysis.ipynb` | Turn the results into charts |
| `charts/` | All the charts |
| `results/` | All the raw results |

Inside `results/`, `xps` is my laptop and `azure` is the VM:

| File | What's inside |
|---|---|
| `xps.csv`, `azure.csv` | One row per test: time, peak memory, outcome and answer |
| `xps_timeline.csv`, `azure_timeline.csv` | Memory, disk and thread use, every half a second |
| `xps_cores.txt`, `azure_cores.txt` | A map of the processor, from `lscpu -e` |
| `azure_info.txt`, `azure_vm_proof.txt` | Details of the VM |

In the timeline files, `core_0`, `core_1` and so on are **threads**, not physical cores. They match the `CPU` column in the cores files.

## Run it yourself

You need Linux with systemd, Java (I used 25) and [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/HrishikeshIyer/data_wrangling_tools_comparison.git
cd data_wrangling_tools_comparison
uv venv --python 3.13
source .venv/bin/activate
uv pip install -r requirements.txt
```

Try one query on the smallest size:

```bash
python make_data.py 1
python run_polars.py group 1
```

Run everything on the smallest size (48 tests):

```bash
python run_all.py my_machine 1
```

Run the full set (144 tests, just over an hour on my machines):

```bash
python make_data.py 10
python make_data.py 30
python run_all.py my_machine 1 10 30
```

If it stops halfway, run the same command again and it carries on.

**To make the charts,** open `xps_analysis.ipynb`, set `machine_name = "my_machine"` and run all the cells. It needs results for all three sizes.

**Before the full run**

- The limits are set for a machine with 32 GB of memory. With less, lower `memory_cap` in `run_all.py`, and the 16 GB limits in the Polars, DuckDB and Spark scripts.
- Close other programs, and stop the laptop from going to sleep.

## How it was measured

- Every test ran 3 times, in random order, each in a fresh process. The results are medians.
- Each test runs its query twice, and only the second run is timed.
- No test could use more than 22 GB. Polars, DuckDB and Spark were set to 16 GB each. pandas has no such setting.
- Answers were compared across the tools. For the sort, only the number of rows was checked.
- The files were already cached in memory, so this does not test disk speed.

On Azure there were two small differences: `time_limit_seconds` was 1200 instead of 600, and `POLARS_OOC_SPILL_DIR` pointed to the VM's faster disk.

## Machines

| | Azure VM | Laptop |
|---|---|---|
| Model | `Standard_D8ds_v4` | Dell XPS 13 |
| Processor | Intel Xeon Platinum 8272CL | Intel Core i7-1250U |
| Cores and threads | 4 cores, 8 threads | 10 cores (2 fast, 8 slow), 12 threads |
| Memory | 32 GB | 32 GB |

**Versions:** pandas 3.1.2, Polars 2.2.0, DuckDB 2.0.1, Spark 4.2.0, Python 3.13, Java 25

These results are derived from TPC-H and are not official TPC results.
