import json
from common import now, sender, send

client = sender()
for row in json.load(open("batch.json",encoding="utf-8")):
    row = {k:row[k] for k in ("vacancy_id","name","description")}
    row["sent_at"] = now()
    offset = send(client,"vacancies",row)
    print(row["sent_at"],offset,row["vacancy_id"])
