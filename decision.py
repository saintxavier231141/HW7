import json
import urllib.request
from common import now, reader, sender, send, GROUP

source = reader(GROUP)
target = sender()
source.subscribe(["vacancies"])
try:
    while True:
        msg = source.poll(1)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(msg.error())
        row = json.loads(msg.value())
        req = urllib.request.Request("http://127.0.0.1:18707",data=msg.value(),
                                     headers={"Content-Type":"application/json"})
        with urllib.request.urlopen(req,timeout=30) as reply:
            answer = json.load(reply)
        answer = {"vacancy_id":row["vacancy_id"],**answer,"answered_at":now()}
        offset = send(target,"answers",answer)
        source.commit(message=msg,asynchronous=False)
        print(now(),msg.offset(),offset,row["vacancy_id"],answer["grade"],answer["work_format"],flush=True)
        if msg.offset() == 149:
            break
finally:
    source.close()
