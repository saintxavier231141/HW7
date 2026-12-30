import csv
import json
from collections import Counter
from datetime import datetime
from pathlib import Path
from common import TABLE
from storage import catalog


def events(name):
    lines = Path(f"logs/{name}.log").read_text(encoding="utf-8").splitlines()
    return [s.split() for s in lines if s[:2]=="20" and len(s.split())>=3]


def check(row,schema):
    assert set(row)==set(schema["required"])
    for k,v in row.items():
        field = schema["properties"][k]
        assert type(v) is (int if field["type"]=="integer" else str)
        if "enum" in field:
            assert v in field["enum"]
        if field.get("format")=="date-time":
            assert datetime.fromisoformat(v).tzinfo is not None


def seconds(a,b):
    return (datetime.fromisoformat(b)-datetime.fromisoformat(a)).total_seconds()


batch = json.loads(Path("batch.json").read_text(encoding="utf-8"))
ids = [r["vacancy_id"] for r in batch]
sent = events("producer")
first,second = events("before"),events("after")
rows = catalog.load_table(TABLE).scan().to_arrow()
answer_schema = json.loads(Path("schemas/answers.json").read_text(encoding="utf-8-sig"))
request_schema = json.loads(Path("schemas/vacancies.json").read_text(encoding="utf-8-sig"))
assert rows.column_names==answer_schema["required"]
answers = sorted(rows.to_pylist(),key=lambda r:r["answered_at"])
for record,log in zip(batch,sent,strict=True):
    check(dict(record,sent_at=log[0]),request_schema)
for answer in answers:
    check(answer,answer_schema)
received = [r["vacancy_id"] for r in answers]
assert len(ids)==len(set(ids))==150
assert [int(s[2]) for s in sent]==ids
assert [int(s[3]) for s in first+second]==ids
assert [int(s[1]) for s in first+second]==list(range(len(ids)))
assert [int(s[2]) for s in first+second]==list(range(len(ids)))
diff = dict(sent=len(ids),rows=len(answers),distinct=len(set(received)),
            missing=sorted(set(ids)-set(received)),extra=sorted(set(received)-set(ids)),
            duplicates=[i for i,n in Counter(received).items() if n>1],
            last_before=int(first[-1][1]),first_after=int(second[0][1]),
            grades=dict(Counter(r["grade"] for r in answers)),
            modes=dict(Counter(r["work_format"] for r in answers)),
            full_seconds=seconds(sent[0][0],events("sink")[-1][0]),
            first_seconds=seconds(first[0][0],first[-1][0]),
            second_seconds=seconds(second[0][0],second[-1][0]))
print(json.dumps(diff,ensure_ascii=False,indent=2))
assert sorted(received)==sorted(ids)
with open("answers.csv","w",encoding="utf-8",newline="") as stream:
    writer=csv.DictWriter(stream,fieldnames=rows.column_names)
    writer.writeheader()
    writer.writerows(answers)
Path("logs/check.json").write_text(json.dumps(diff,ensure_ascii=False,indent=2),encoding="utf-8")
