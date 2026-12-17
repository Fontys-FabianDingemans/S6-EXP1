"""Monitor: consumer lag per partitie (log_end_offset - committed offset) en
partition-leaderschap (voor failover-tijd), elke --interval seconden naar CSV."""
import argparse
import os
import time

from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from common import BOOTSTRAP


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", required=True)
    ap.add_argument("--group", default="")
    ap.add_argument("--duration", type=float, default=120)
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "socket.timeout.ms": 3000})

    md = admin.list_topics(a.topic, timeout=10)
    parts = sorted(md.topics[a.topic].partitions)
    lag_f = open(os.path.join(a.out, "lag_ts.csv"), "w", buffering=1)
    lag_f.write("t_epoch,lag_total," + ",".join(f"lag_p{p}" for p in parts) + "\n")
    lead_f = open(os.path.join(a.out, "leaders.csv"), "w", buffering=1)
    lead_f.write("t_epoch,partition,leader,isr\n")
    last_leader = {}

    # Fouten niet stil inslikken: een gat in lag_ts.csv moet te herleiden zijn.
    err_f = open(os.path.join(a.out, "monitor_errors.log"), "w", buffering=1)

    def log_err(what, e):
        err_f.write(f"{time.time():.3f} {what}: {type(e).__name__}: {e}\n")

    # Elke future krijgt een timeout: zonder timeout kan één hangend admin-request de monitor
    # voorgoed stilzetten (BP-01 run 2 op Redpanda: na 15 s geen samples meer).
    FUT_TIMEOUT = 5

    t0 = time.monotonic()
    while time.monotonic() - t0 < a.duration:
        ts = time.time()
        # leaderschap
        try:
            md = admin.list_topics(a.topic, timeout=2)
            for p, pm in md.topics[a.topic].partitions.items():
                key = (pm.leader, tuple(sorted(pm.isrs)))
                if last_leader.get(p) != key:
                    lead_f.write(f"{ts:.3f},{p},{pm.leader},{'|'.join(map(str, sorted(pm.isrs)))}\n")
                    last_leader[p] = key
        except Exception as e:
            log_err("leaders", e)
        # lag
        if a.group:
            try:
                tps = [TopicPartition(a.topic, p) for p in parts]
                fut = admin.list_offsets({tp: OffsetSpec.latest() for tp in tps}, request_timeout=2)
                end = {tp.partition: f.result(timeout=FUT_TIMEOUT).offset for tp, f in fut.items()}
                g = admin.list_consumer_group_offsets(
                    [ConsumerGroupTopicPartitions(a.group, tps)], request_timeout=2)
                committed = {}
                for _, f in g.items():
                    for tp in f.result(timeout=FUT_TIMEOUT).topic_partitions:
                        committed[tp.partition] = tp.offset if tp.offset >= 0 else 0
                lags = [max(0, end[p] - committed.get(p, 0)) for p in parts]
                lag_f.write(f"{ts:.3f},{sum(lags)}," + ",".join(map(str, lags)) + "\n")
            except Exception as e:
                log_err("lag", e)
        time.sleep(max(0.0, a.interval - (time.time() - ts)))


if __name__ == "__main__":
    main()
