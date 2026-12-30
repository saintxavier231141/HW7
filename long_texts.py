import csv
import json
from time import perf_counter
from backend import work_format, MODES


def split_mode(text):
    modes = {work_format(text[i:i+1000]) for i in range(0,len(text),950)}
    return next((m for m,_ in MODES if m in modes), "не указано")


def timed(fn,text):
    value = fn(text)
    start = perf_counter()
    for _ in range(50):
        fn(text)
    return value, (perf_counter()-start)*1000/50


data = json.load(open("batch.json",encoding="utf-8"))
full = parts = changes = 0
with open("long_texts.csv","w",encoding="utf-8",newline="") as f:
    w = csv.writer(f)
    w.writerow(["vacancy_id","chars","whole","chunks","whole_ms","chunks_ms"])
    for row in sorted(data,key=lambda r: -len(r["description"]))[:20]:
        text = row["name"]+" "+row["description"]
        a,x = timed(work_format,text)
        b,y = timed(split_mode,text)
        full += x
        parts += y
        changes += a!=b
        w.writerow([row["vacancy_id"],len(row["description"]),a,b,x,y])
print("n=20 repeats=50 changed=",changes,"whole_ms=",full/20,"chunks_ms=",parts/20,"ratio=",parts/full)
