import csv
import json
import subprocess
import sys
import time
import socket
from pathlib import Path
from confluent_kafka import TopicPartition
from common import now, reader, GROUP

logs = Path("logs")
children = []


def launch(name, label=None):
    with (logs / ((label or name)+".log")).open("wb") as file:
        proc = subprocess.Popen([sys.executable,"-u",name+".py"],stdout=file,stderr=subprocess.STDOUT)
    children.append(proc)
    print(now(),name,"pid",proc.pid,flush=True)
    return proc


def entries(name):
    lines = (logs/(name+".log")).read_text(encoding="utf-8",errors="replace").splitlines()
    return [s.split() for s in lines if s[:2]=="20" and len(s.split())>=3]


def wait_ready(proc):
    for _ in range(240):
        if proc.poll() is not None:
            raise RuntimeError("sink.log")
        if entries("sink"):
            return
        time.sleep(1)
    raise TimeoutError()


def sample(phase):
    end = observer.get_watermark_offsets(part,timeout=12)[1]
    pos = max(0,observer.committed([part],timeout=12)[0].offset)
    count = int(entries("sink")[-1][2])
    writer.writerow([now(),phase,end,pos,end-pos,count,end-count])
    metrics.flush()
    print(now(),phase,"offset",pos,"lag",end-pos,"iceberg",count,flush=True)


def cli(label):
    with (logs/("group-"+label+".log")).open("wb") as output:
        p = subprocess.Popen(["docker","exec","hw7-kafka","kafka-consumer-groups",
            "--bootstrap-server","broker:29092","--describe","--group",GROUP],stdout=output,stderr=subprocess.STDOUT)
        return p


observer = reader(GROUP)
part = TopicPartition("vacancies",0)
metrics = open(logs/"metrics.csv","w",encoding="utf8",newline="")
writer = csv.writer(metrics)
writer.writerow(["utc","stage","end","committed","lag","iceberg","remaining"])
try:
    for topic in ("vacancies","answers"):
        assert observer.get_watermark_offsets(TopicPartition(topic,0),timeout=30)[1]==0,topic
    server = launch("backend")
    sink = launch("sink")
    wait_ready(sink)
    assert int(entries("sink")[0][2])==0
    with socket.create_connection(("127.0.0.1",18707),timeout=5):
        pass
    producer = launch("producer")
    assert producer.wait(timeout=240)==0
    assert len(entries("producer"))==150
    sample("loaded")
    started = time.monotonic()
    proc = launch("decision","before")
    next_sample = started+12
    while len(entries("before")) < 75:
        assert proc.poll() is None and sink.poll() is None
        if time.monotonic() > next_sample and len(entries("before")) < 70:
            sample("run1")
            next_sample = time.monotonic()+15
        time.sleep(.04)
    proc.kill()
    proc.wait()
    stopped = time.monotonic()
    print(now(),"forced stop",proc.returncode,"processed",len(entries("before")),flush=True)
    sample("stop")
    for sec in (20,60,115):
        time.sleep(max(0,stopped+sec-time.monotonic()))
        sample("paused")
        if sec==20:
            cli("paused")
    time.sleep(max(0,stopped+120-time.monotonic()))
    restarted = time.monotonic()
    proc = launch("decision","after")
    while proc.poll() is None:
        sample("run2")
        try:
            proc.wait(timeout=12)
        except subprocess.TimeoutExpired:
            pass
    finished = time.monotonic()
    assert proc.returncode==0
    assert sink.wait(timeout=240)==0
    sample("done")
    active = stopped-started+finished-restarted
    summary = dict(pause_s=restarted-stopped,active_s=active,wall_s=finished-started,
                   rate=9000/active,rate_with_pause=9000/(finished-started))
    print(summary)
    (logs/"timing.json").write_text(json.dumps(summary,indent=2))
    cli("done").wait(timeout=90)
finally:
    for child in children:
        if child.poll() is None:
            child.kill()
            child.wait()
    observer.close()
    metrics.close()
