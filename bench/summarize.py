# Turns bench/reproduce.sh's CSVs into the README's table: per table and operation, jitmaint's slowest warm run
# against Spark's fastest (the report's rule), and the cost of one run at the given hourly prices.
#   summarize.py <results dir> [--gpu-price USD/h] [--cpu-price USD/h] [--spark-dir DIR]
# --spark-dir: Spark's results from another instance (the CPU instance of similar price); default: the same dir.
import argparse
import csv
import glob
import os

p = argparse.ArgumentParser()
p.add_argument("dir")
p.add_argument("--gpu-price", type=float, default=3.187)   # g6e.4xlarge, eu-north-1 on-demand, Dec 2026
p.add_argument("--cpu-price", type=float, default=None)    # default: the GPU instance's (Spark on the same host)
p.add_argument("--spark-dir", default=None)
a = p.parse_args()
cpu_price = a.cpu_price if a.cpu_price is not None else a.gpu_price


def runs(directory, pattern):
    out = {}
    for path in glob.glob(os.path.join(directory, pattern)):
        with open(path) as f:   # the CSV lines among the JVM's and Spark's log lines
            lines = [line for line in f if line.startswith("table,engine,") or line.startswith("ss_")]
            for r in csv.DictReader(lines):
                if r.get("warmup") == "no" and r.get("engine") in ("gpu", "spark"):   # not the CPU twin
                    out.setdefault((r["table"], r["operation"]), []).append(float(r["ms"]) / 1000)
    return out


gpu = runs(a.dir, "gpu-*.csv")
spark = runs(a.spark_dir or a.dir, "spark-*.csv")
pairs = [("sorted", "sorted", "sorted compaction"), ("convert", "rewrite", "equality deletes removed")]
print(f"| Table | Operation | jitmaint (s) | Spark (s) | Faster | Cost per run, jitmaint vs Spark |")
print("|---|---|---|---|---|---|")
for table in ("ss_pos", "ss_dv", "ss_eq"):
    for gop, sop, label in pairs:
        g, s = gpu.get((table, gop)), spark.get((table, sop))
        if not g or not s:
            continue
        gs, ss = max(g), min(s)
        gc, sc = gs * a.gpu_price / 36, ss * cpu_price / 36   # cents
        print(f"| {table} | {label} | {min(g):.1f}-{gs:.1f} | {ss:.1f}-{max(s):.1f} | {ss / gs:.1f}x "
              f"| {gc:.2f} vs {sc:.2f} cents ({sc / gc:.1f}x cheaper) |")
