"""Zero-data-loss audit.

Vergelijkt drie bronnen:
  1. acked.txt  : volgnummers die de producer als succesvol bevestigd (ack) kreeg
  2. message log: het volledige topic, opnieuw gelezen vanaf offset 0
  3. sink.txt   : wat de consumer-pipeline daadwerkelijk heeft verwerkt (doelopslag)

Silent data loss = bevestigd door de broker, maar niet (meer) aanwezig in de log.
"""
import argparse
import json
import os
import time
from collections import Counter

from confluent_kafka import Consumer, TopicPartition

from common import BOOTSTRAP, write_json


def read_log(topic):
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"verify-{time.time_ns()}",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    md = c.list_topics(topic, timeout=10).topics[topic]
    tps, ends = [], {}
    for p in md.partitions:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        ends[p] = hi
        tps.append(TopicPartition(topic, p, lo))
    c.assign(tps)
    seqs = []
    done = {p for p, hi in ends.items() if hi == 0}
    idle = 0
    while len(done) < len(ends) and idle < 50:
        msgs = c.consume(1000, timeout=0.2)
        if not msgs:
            idle += 1
            continue
        idle = 0
        for m in msgs:
            if m.error():
                continue
            seqs.append(json.loads(m.value())["seq"])
            if m.offset() + 1 >= ends[m.partition()]:
                done.add(m.partition())
    c.close()
    return seqs


def read_seqs(path):
    out = []
    if os.path.exists(path):
        with open(path) as f:
            for line in f:
                parts = line.strip().split(",")
                if len(parts) >= 2 and parts[1].isdigit():
                    out.append(int(parts[1]))
    return out


def gaps(seqset, upto):
    return [s for s in range(1, upto + 1) if s not in seqset]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", required=True)
    ap.add_argument("--dir", required=True)
    ap.add_argument("--sinks", nargs="*", default=[])
    a = ap.parse_args()

    acked = read_seqs(os.path.join(a.dir, "acked.txt"))
    acked_set = set(acked)
    log = read_log(a.topic)
    log_cnt = Counter(log)
    log_set = set(log_cnt)
    sink = []
    for s in a.sinks:
        sink += read_seqs(s)
    sink_cnt = Counter(sink)
    sink_set = set(sink_cnt)

    lost = sorted(acked_set - log_set)
    max_acked = max(acked) if acked else 0
    res = {
        "acked": len(acked_set),
        "max_acked_seq": max_acked,
        "log_records": len(log),
        "log_unique": len(log_set),
        "log_duplicates": sum(c - 1 for c in log_cnt.values() if c > 1),
        "silent_data_loss": len(lost),
        "lost_seqs_sample": lost[:50],
        "log_seq_gaps": len(gaps(log_set, max_acked)),
        "unacked_but_in_log": len(log_set - acked_set),
        "sink_records": len(sink),
        "sink_missing_acked": len(acked_set - sink_set) if a.sinks else None,
        "sink_duplicates": sum(c - 1 for c in sink_cnt.values() if c > 1) if a.sinks else None,
    }
    write_json(os.path.join(a.dir, "verify.json"), res)
    print(json.dumps(res))


if __name__ == "__main__":
    main()
