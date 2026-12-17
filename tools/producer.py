"""Load generator / producer.

Produceert financiële events met een vast tempo (of zo snel mogelijk bij --rate 0),
meet de acknowledgment-latency per bericht (produce() -> delivery report) en logt
alle succesvol bevestigde volgnummers (voor de zero-data-loss audit).
"""
import argparse
import os
import time

from confluent_kafka import Producer

from common import BOOTSTRAP, cpu_seconds, make_event, now_ns, percentiles, write_json


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", required=True)
    ap.add_argument("--rate", type=float, default=1000, help="events/s, 0 = onbegrensd")
    ap.add_argument("--duration", type=float, default=30)
    ap.add_argument("--acks", default="all")
    ap.add_argument("--linger", type=float, default=0)
    ap.add_argument("--idempotence", action="store_true")
    ap.add_argument("--pad", type=int, default=0, help="extra payload bytes")
    ap.add_argument("--stream", default="s1")
    ap.add_argument("--out", required=True)
    ap.add_argument("--warmup", type=float, default=3.0, help="latencies eerste N s negeren")
    ap.add_argument("--ack-log", action="store_true", help="schrijf bevestigde seqs naar acked.txt")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)

    conf = {
        "bootstrap.servers": BOOTSTRAP,
        "acks": a.acks,
        "linger.ms": a.linger,
        "enable.idempotence": a.idempotence,
        "message.timeout.ms": 120000,
        "queue.buffering.max.messages": 1000000,
        "statistics.interval.ms": 0,
    }
    p = Producer(conf)

    send_ts = {}
    lat_ms = []
    per_sec = {}  # sec -> [acked, errors, [lat]]
    state = {"acked": 0, "errors": 0}
    ack_f = open(os.path.join(a.out, "acked.txt"), "w", buffering=1 << 20) if a.ack_log else None
    t0 = time.monotonic()

    def on_delivery(err, msg):
        seq = int(msg.key())
        ts = send_ts.pop(seq, None)
        sec = int(time.monotonic() - t0)
        bucket = per_sec.setdefault(sec, [0, 0, []])
        if err is not None:
            state["errors"] += 1
            bucket[1] += 1
            return
        state["acked"] += 1
        bucket[0] += 1
        if ts is not None:
            l = (now_ns() - ts) / 1e6
            if time.monotonic() - t0 >= a.warmup:
                lat_ms.append(l)
            bucket[2].append(l)
        if ack_f:
            ack_f.write(f"{msg.partition()},{seq},{msg.offset()}\n")

    cpu0 = cpu_seconds()
    seq = 0
    end = t0 + a.duration
    while True:
        now = time.monotonic()
        if now >= end:
            break
        target = int((now - t0) * a.rate) if a.rate > 0 else seq + 500
        while seq < target:
            seq += 1
            payload = make_event(seq, a.stream, a.pad)
            send_ts[seq] = now_ns()
            while True:
                try:
                    p.produce(a.topic, key=str(seq).encode(), value=payload, on_delivery=on_delivery)
                    break
                except BufferError:
                    p.poll(0.01)
        p.poll(0.0005 if a.rate > 0 else 0)
    produce_elapsed = time.monotonic() - t0
    remaining = p.flush(150)
    total_elapsed = time.monotonic() - t0
    cpu = cpu_seconds() - cpu0
    if ack_f:
        ack_f.close()

    timeline = []
    for s in sorted(per_sec):
        acked, errs, l = per_sec[s]
        pc = percentiles(l) if l else {}
        timeline.append({"sec": s, "acked": acked, "errors": errs,
                         "p50": pc.get("p50"), "p99": pc.get("p99"), "max": pc.get("max")})

    write_json(os.path.join(a.out, "producer.json"), {
        "config": vars(a),
        "sent": seq,
        "acked": state["acked"],
        "errors": state["errors"],
        "unflushed": remaining,
        "produce_elapsed_s": produce_elapsed,
        "total_elapsed_s": total_elapsed,
        "throughput_eps": state["acked"] / produce_elapsed if produce_elapsed else 0,
        "producer_cpu_s": cpu,
        "cpu_ms_per_1k_msgs": 1e6 * cpu / max(1, state["acked"]),
        "ack_latency_ms": percentiles(lat_ms),
        "timeline": timeline,
    })
    print(f"producer done sent={seq} acked={state['acked']} errors={state['errors']} "
          f"p99={percentiles(lat_ms).get('p99')}")


if __name__ == "__main__":
    main()
