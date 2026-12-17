"""Download Gaia DR4 epoch photometry for the nb 02 crossmatch (resumable).

One parquet per source: /home/shrra-ung/share/gaia_dr4_epoch/<source_id>.parquet
(nb 02 reads it from there: GAIA_LC_DIR)
Already-downloaded sources are skipped, so just rerun after an interruption.

Run (RSP terminal, after `setup lsst_distrib`):
    nohup python download_gaia_epoch.py > /home/shrra-ung/share/gaia_dr4_epoch/download.log 2>&1 &
"""
import os
import re
import sys
import time

import pandas as pd
from astroquery.gaia import Gaia

XM_CACHE = sys.argv[1] if len(sys.argv) > 1 else "/home/shrra-ung/share/dp2_palermo_cache/data/gaia_dr4_xm_power0.5_amp0.1.parquet"
OUT = "/home/shrra-ung/share/gaia_dr4_epoch"
BATCH = 10
MAX_TRIES = 5

os.makedirs(OUT, exist_ok=True)
xm = pd.read_parquet(XM_CACHE).sort_values('sep').drop_duplicates('oid')   # nearest Gaia source, as in nb 02
ids = [int(s) for s in xm['source_id'].unique()]
todo = [s for s in ids if not os.path.exists(f"{OUT}/{s}.parquet")]
print(f"{len(ids)} sources, {len(ids) - len(todo)} already done, {len(todo)} to go", flush=True)

t_start = time.time()
done = 0
for i in range(0, len(todo), BATCH):
    batch = todo[i:i + BATCH]
    for attempt in range(1, MAX_TRIES + 1):
        try:
            dl = Gaia.load_data(ids=batch, data_release='Gaia DR4', retrieval_type='EPOCH_PHOTOMETRY',
                                format='votable', data_structure='DATAMODEL_STANDARD', verbose=False)
            break
        except Exception as e:
            print(f"  batch {i // BATCH}: attempt {attempt} failed: {str(e)[:200]!r}", flush=True)
            time.sleep(60 * attempt)
    else:
        print(f"  batch {i // BATCH}: giving up on {batch}", flush=True)
        continue

    got = set()
    for key, tables in dl.items():
        sid = int(re.search(r'(\d{10,})', key).group(1))
        df = tables[0].to_table().to_pandas()
        df.to_parquet(f"{OUT}/{sid}.parquet")
        got.add(sid)
    missing = set(batch) - got
    if missing:
        print(f"  no epoch photometry for {sorted(missing)}", flush=True)
        for sid in missing:   # empty marker so reruns skip it
            pd.DataFrame().to_parquet(f"{OUT}/{sid}.parquet")
    done += len(batch)
    el = time.time() - t_start
    print(f"{done}/{len(todo)} done, {el / 60:.0f} min elapsed, ~{el / done * (len(todo) - done) / 3600:.1f} h left",
          flush=True)

print("finished", flush=True)
