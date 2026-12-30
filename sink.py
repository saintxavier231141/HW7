import json
import pyarrow as pa
from common import TABLE, reader, now
from storage import catalog

schema = pa.schema({"vacancy_id":pa.int64(),"grade":pa.string(),"work_format":pa.string(),
                    "model":pa.string(),"answered_at":pa.string()})
catalog.create_namespace_if_not_exists("stream")
table = catalog.create_table_if_not_exists(TABLE,schema=schema)
seen = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
source = reader("php-sink")
source.subscribe(["answers"])
print(now(),"ready",len(seen),flush=True)
batch = {}
try:
    while len(seen) < 150:
        msg = source.poll(1)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(msg.error())
        row = json.loads(msg.value())
        assert set(row) == set(schema.names)
        if row["vacancy_id"] not in seen:
            batch[row["vacancy_id"]] = row
        if len(batch)>=5 or len(seen)+len(batch)==150:
            table.append(pa.Table.from_pylist(list(batch.values()),schema=schema))
            seen.update(batch)
            batch.clear()
            source.commit(message=msg,asynchronous=False)
            print(now(),msg.offset(),len(seen),table.current_snapshot().snapshot_id,flush=True)
finally:
    source.close()
