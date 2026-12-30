import json
from datetime import datetime, timezone
from confluent_kafka import Producer, Consumer

HOST = "127.0.0.1:19092"
GROUP = "php-decision"
TABLE = "stream.answers"


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def sender():
    return Producer({"bootstrap.servers":HOST,"enable.idempotence":True,"linger.ms":0})


def send(client,topic,row):
    result = []
    client.produce(topic,key=str(row["vacancy_id"]),value=json.dumps(row,ensure_ascii=False).encode(),
                   on_delivery=lambda err,msg: result.append((err,msg.offset())))
    if client.flush(30) or not result or result[0][0]:
        raise RuntimeError(result)
    return result[0][1]


def reader(group):
    return Consumer({"bootstrap.servers":HOST,"group.id":group,"auto.offset.reset":"earliest",
                     "enable.auto.commit":False,"enable.auto.offset.store":False,"session.timeout.ms":10000})

