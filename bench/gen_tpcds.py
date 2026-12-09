# TPC-DS store_sales as Parquet from DuckDB's dsdgen (decimals stay decimals): the generator of the AWS results' data.
#   gen_tpcds.py <scale factor> <out dir>          writes <out dir>/store_sales/store_sales.parquet
# SF100 needs about 30 GB of memory (DUCKDB_MEMORY, default 40GB) and spills to <out dir>/../duckdb-tmp; it takes
# 1-3 hours on 16 vCPUs.
import os
import shutil
import sys
import time

import duckdb

sf, out = int(sys.argv[1]), sys.argv[2]
tmp = os.path.join(os.path.dirname(os.path.abspath(out)), "duckdb-tmp")
os.makedirs(tmp, exist_ok=True)
con = duckdb.connect(os.path.join(tmp, f"tpcds{sf}.duckdb"))
ext = os.environ.get("DUCKDB_EXTENSIONS")
if ext:
    con.execute(f"SET extension_directory='{ext}'")
con.execute(f"SET memory_limit='{os.environ.get('DUCKDB_MEMORY', '40GB')}'; SET temp_directory='{tmp}'")
con.execute("LOAD tpcds")
t = time.time()
con.execute(f"CALL dsdgen(sf={sf})")
print(f"dsdgen sf={sf}: {time.time() - t:.0f} s", flush=True)
os.makedirs(f"{out}/store_sales", exist_ok=True)
con.execute(f"COPY store_sales TO '{out}/store_sales/store_sales.parquet' "
            "(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)")
print("store_sales", con.execute("SELECT count(*) FROM store_sales").fetchone()[0], "rows", flush=True)
con.close()
shutil.rmtree(tmp, ignore_errors=True)
