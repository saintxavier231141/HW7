import csv
import json
from pathlib import Path
import pyarrow.parquet as pq
from storage import catalog, windows_location

silver = catalog.load_table("silver.php")
bronze = catalog.load_table("bronze.vacancies")
jobs = silver.scan(selected_fields=("source","id","published","name")).to_arrow().to_pylist()
jobs.sort(key=lambda r: (r["published"],r["id"]), reverse=True)
keys = {(r["source"],str(r["id"])) for r in jobs}
texts = {}
for task in bronze.scan().plan_files():
    path = windows_location(task.file.file_path)[2]
    for block in pq.ParquetFile(path).iter_batches(batch_size=2048,columns=["source","vacancy_id","description"]):
        for row in block.to_pylist():
            key = row["source"],row["vacancy_id"]
            if key in keys:
                assert key not in texts
                texts[key] = row["description"]
assert len(texts) == len(keys) == len(jobs)
seen = set()
batch = []
for i,r in enumerate(jobs,1):
    desc = texts[r["source"],str(r["id"])]
    if desc in seen:
        continue
    seen.add(desc)
    if len(batch)<150:
        batch.append(dict(vacancy_id=r["id"],name=r["name"],description=desc))
        r["position"] = i
        r["length"] = len(desc)
assert len(batch)==150
Path("batch.json").write_text(json.dumps(batch,ensure_ascii=False),encoding="utf-8")
with open("selection.csv","w",encoding="utf-8",newline="") as f:
    writer=csv.writer(f)
    writer.writerow(["vacancy_id","published","source_position","characters"])
    for r in jobs:
        if "position" in r:
            writer.writerow([r["id"],r["published"],r["position"],r["length"]])
print("silver",len(jobs),"distinct_descriptions",len(seen),"selected",len(batch))
print("first",batch[0]["vacancy_id"],"last",batch[-1]["vacancy_id"])
print("bronze_snapshot",bronze.current_snapshot().snapshot_id,"silver_snapshot",silver.current_snapshot().snapshot_id)
