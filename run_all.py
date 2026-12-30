# Runs every tool, query and scale, and saves the results to a CSV
# Usage: python run_all.py xps 1 10 30
# If it stops halfway, run the same command again and it will carry on

import csv
import os
import random
import shutil
import subprocess
import sys
import time

import duckdb
import psutil

machine_name = sys.argv[1]
all_scales = sys.argv[2:]

all_tools = ["pandas", "polars", "duckdb", "spark"]
all_queries = ["scan", "group", "join", "sort"]
number_of_repeats = 3
memory_cap = "22G"
time_limit_seconds = 600
rest_seconds = 5

results_file = "results/" + machine_name + ".csv"
timeline_file = "results/" + machine_name + "_timeline.csv"
output_file = "last_output.txt"
column_names = [
    "tool", "query", "scale", "repeat", "warmup_seconds", "query_seconds",
    "peak_memory_mb", "outcome", "answer", "error",
]
timeline_column_names = [
    "tool", "query", "scale", "repeat", "seconds", "cpu_percent", "memory_mb",
    "disk_read_mb", "disk_written_mb",
]
# Add one column per core: core_0, core_1, core_2 ...
for core_number in range(psutil.cpu_count()):
    timeline_column_names.append("core_" + str(core_number))


# Sort saves a file instead of printing an answer, so we delete the old one first
def delete_sorted_file(tool):
    sorted_file = "data/sorted_" + tool + ".parquet"
    if os.path.isdir(sorted_file):
        shutil.rmtree(sorted_file)
    elif os.path.exists(sorted_file):
        os.remove(sorted_file)


# The answer for sort is the number of rows in the saved file
def count_sorted_rows(tool):
    sorted_file = "data/sorted_" + tool + ".parquet"
    if os.path.isdir(sorted_file):
        sorted_file = sorted_file + "/*.parquet"
    return duckdb.sql(f"SELECT count(*) FROM '{sorted_file}'").fetchall()[0][0]


def run_one_test(tool, query, scale):
    delete_sorted_file(tool)

    # systemd-run stops the test if it goes over the memory cap
    command = [
        "systemd-run", "--user", "--scope", "--quiet",
        "-p", "MemoryMax=" + memory_cap, "-p", "MemorySwapMax=0",
        sys.executable, "run_" + tool + ".py", query, scale,
    ]
    result = {"outcome": "finished"}
    peak_memory_mb = 0
    timeline = []
    last_snapshot_time = 0
    disk_at_start = psutil.disk_io_counters()
    psutil.cpu_percent(percpu=True)

    with open(output_file, "w") as output:
        start_time = time.time()
        process = subprocess.Popen(command, stdout=output, stderr=output)
        main_process = psutil.Process(process.pid)

        # Check the memory every 0.05 seconds until the test ends
        while process.poll() is None:
            total_memory = 0
            try:
                child_processes = main_process.children(recursive=True)
                for one_process in [main_process] + child_processes:
                    total_memory += one_process.memory_info().rss
            except psutil.NoSuchProcess:
                pass
            peak_memory_mb = max(peak_memory_mb, total_memory / 1024 / 1024)

            # Save a snapshot of the whole machine every 0.5 seconds
            if time.time() - last_snapshot_time >= 0.5:
                last_snapshot_time = time.time()
                disk_now = psutil.disk_io_counters()
                percent_per_core = psutil.cpu_percent(percpu=True)
                snapshot = {
                    "seconds": round(time.time() - start_time, 1),
                    "cpu_percent": round(sum(percent_per_core) / len(percent_per_core), 1),
                    "memory_mb": round(total_memory / 1024 / 1024),
                    "disk_read_mb": round((disk_now.read_bytes - disk_at_start.read_bytes) / 1000000),
                    "disk_written_mb": round((disk_now.write_bytes - disk_at_start.write_bytes) / 1000000),
                }
                for core_number, core_percent in enumerate(percent_per_core):
                    snapshot["core_" + str(core_number)] = core_percent
                timeline.append(snapshot)

            if time.time() - start_time > time_limit_seconds:
                result["outcome"] = "timed_out"
                for one_process in child_processes:
                    one_process.kill()
                process.kill()
            time.sleep(0.05)

    result["peak_memory_mb"] = round(peak_memory_mb)

    with open(output_file, errors="replace") as output:
        output_text = output.read()

    # The test scripts print lines like: query_seconds 1.23
    for line in output_text.splitlines():
        for name in ["warmup_seconds", "query_seconds", "answer"]:
            if line.startswith(name + " "):
                result[name] = line[len(name) + 1:]

    if result["outcome"] == "finished" and process.returncode != 0:
        result["outcome"] = "failed"
        # -9 and -15 mean the test was killed from outside
        small_text = output_text.lower().replace(" ", "")
        if process.returncode in [-9, -15] or "outofmemory" in small_text or "memoryerror" in small_text:
            result["outcome"] = "out_of_memory"
        result["error"] = (output_text.strip().splitlines() or ["killed"])[-1][:200]

    if result["outcome"] == "finished" and query == "sort":
        result["answer"] = "[" + str(count_sorted_rows(tool)) + "]"

    return result, timeline


# Find the tests that are already in the results file
finished_tests = []
if os.path.exists(results_file):
    with open(results_file) as file:
        for row in csv.DictReader(file):
            finished_tests.append((row["tool"], row["query"], row["scale"], row["repeat"]))
else:
    with open(results_file, "w", newline="") as file:
        csv.DictWriter(file, column_names).writeheader()
    with open(timeline_file, "w", newline="") as file:
        csv.DictWriter(file, timeline_column_names).writeheader()

# Make a list of all the tests, in random order
tests_to_run = []
for scale in all_scales:
    for repeat in range(1, number_of_repeats + 1):
        for tool in all_tools:
            for query in all_queries:
                test = (tool, query, scale, str(repeat))
                if test not in finished_tests:
                    tests_to_run.append(test)
random.shuffle(tests_to_run)

for test_number, test in enumerate(tests_to_run, start=1):
    tool, query, scale, repeat = test
    result, timeline = run_one_test(tool, query, scale)
    test_details = {"tool": tool, "query": query, "scale": scale, "repeat": repeat}
    result.update(test_details)

    with open(timeline_file, "a", newline="") as file:
        for snapshot in timeline:
            snapshot.update(test_details)
            csv.DictWriter(file, timeline_column_names).writerow(snapshot)

    with open(results_file, "a", newline="") as file:
        csv.DictWriter(file, column_names).writerow(result)

    print(
        f"{test_number}/{len(tests_to_run)}", tool, query, "scale", scale,
        result["outcome"], result.get("query_seconds", "-"), "seconds,",
        result["peak_memory_mb"], "MB", flush=True,
    )
    time.sleep(rest_seconds)

# Check that all the tools got the same answers (tiny rounding differences are fine)
first_answers = {}
wrong_answers = 0
with open(results_file) as file:
    for row in csv.DictReader(file):
        if row["outcome"] != "finished":
            continue
        numbers = [float(number) for number in row["answer"].strip("[]").split(",")]
        expected_numbers = first_answers.setdefault((row["query"], row["scale"]), numbers)
        same = len(numbers) == len(expected_numbers)
        for number, expected_number in zip(numbers, expected_numbers):
            if abs(number - expected_number) > abs(expected_number) * 0.00000001:
                same = False
        if not same:
            wrong_answers += 1
            print("DIFFERENT ANSWER:", row["tool"], row["query"], row["scale"], row["answer"])

print("Done. Different answers:", wrong_answers)