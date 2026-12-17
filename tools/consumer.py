"""Consumer-architectuur (deelvraag 2).

Modi:
  bounded   : 1-op-1 mapping partitie -> worker thread, begrensde queue per partitie,
              reactieve backpressure via consumer.pause()/resume() (high/low watermark).
  unbounded : 1-op-1 mapping partitie -> worker thread, ONbegrensde queue, continu pollen
              (geen flow control) -> anti-pattern.
  sync      : één thread, verwerkt elke batch inline in de poll-loop (naïef ontwerp).

Downstream vertraging wordt gesimuleerd met --delay-ms per batch van --batch berichten.
Offsets worden handmatig gecommit en alleen voor berichten die volledig verwerkt zijn
(at-least-once). Verwerkte volgnummers gaan naar een 'sink' bestand (doelopslag) voor de
zero-data-loss audit.
"""
import argparse
import os
import queue
import threading
import time

from confluent_kafka import Consumer, KafkaError, TopicPartition

WARMUP = 3.0

from common import BOOTSTRAP, now_ns, parse_event, percentiles, rss_mb, write_json


class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.processed = 0
        self.bad_checksum = 0
        self.lat = []          # alle e2e latencies (ms)
        self.lat_window = []   # latencies sinds laatste sample

    warmup_until = None  # latencies tijdens opwarmfase niet meetellen

    def add(self, n, lats, bad):
        with self.lock:
            self.processed += n
            self.bad_checksum += bad
            if Stats.warmup_until is None:
                Stats.warmup_until = time.monotonic() + WARMUP
            if time.monotonic() >= Stats.warmup_until:
                self.lat.extend(lats)
            self.lat_window.extend(lats)

    def take_window(self):
        with self.lock:
            w, self.lat_window = self.lat_window, []
            return w


class Sink:
    """Doelopslag: append-only bestand met (partition, seq, offset)."""
    def __init__(self, path):
        self.f = open(path, "a") if path else None
        self.lock = threading.Lock()

    def write(self, rows):
        if not self.f:
            return
        with self.lock:
            self.f.write("".join(f"{p},{s},{o}\n" for p, s, o in rows))
            self.f.flush()


class PartitionWorker(threading.Thread):
    def __init__(self, tp, args, sink, stats, bounded):
        super().__init__(daemon=True)
        self.tp = tp
        self.a = args
        self.sink = sink
        self.stats = stats
        self.q = queue.Queue()  # grootte wordt bewaakt via pause/resume (bounded modus)
        self.bounded = bounded
        self.processed_offset = None  # volgende te committen offset
        self.stop_evt = threading.Event()

    def run(self):
        while not self.stop_evt.is_set():
            try:
                first = self.q.get(timeout=0.1)
            except queue.Empty:
                continue
            batch = [first]
            while len(batch) < self.a.batch:
                try:
                    batch.append(self.q.get_nowait())
                except queue.Empty:
                    break
            handle(batch, self.a, self.sink, self.stats)
            self.processed_offset = batch[-1].offset() + 1


def handle(batch, a, sink, stats):
    rows, lats, bad = [], [], 0
    evs = []
    for m in batch:
        ev = parse_event(m.value())
        if not ev["checksum_ok"]:
            bad += 1
        evs.append(ev)
        rows.append((m.partition(), ev["seq"], m.offset()))
    if a.delay_ms:
        time.sleep(a.delay_ms / 1000.0)  # gesimuleerde trage downstream service
    sink.write(rows)
    t = now_ns()
    lats = [(t - ev["ts"]) / 1e6 for ev in evs]
    stats.add(len(batch), lats, bad)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", required=True)
    ap.add_argument("--group", required=True)
    ap.add_argument("--mode", choices=["bounded", "unbounded", "sync"], default="bounded")
    ap.add_argument("--delay-ms", type=float, default=0)
    ap.add_argument("--batch", type=int, default=20)
    ap.add_argument("--high", type=int, default=2000, help="pause bij queue >= high (bounded)")
    ap.add_argument("--low", type=int, default=500, help="resume bij queue <= low (bounded)")
    ap.add_argument("--max-duration", type=float, default=120)
    ap.add_argument("--idle-exit", type=float, default=0, help="stop na N s zonder berichten")
    ap.add_argument("--done-file", default=None,
                    help="idle-exit pas toestaan als dit bestand bestaat (producer klaar)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--sink", action="store_true")
    ap.add_argument("--warmup", type=float, default=3.0)
    a = ap.parse_args()
    global WARMUP
    WARMUP = a.warmup
    os.makedirs(a.out, exist_ok=True)

    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": a.group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "queued.max.messages.kbytes": 16384,
        "session.timeout.ms": 10000,
        "max.poll.interval.ms": 30000,
    })
    sink = Sink(os.path.join(a.out, "sink.txt") if a.sink else None)
    stats = Stats()
    workers = {}
    paused = set()
    counters = {"assign": 0, "revoke": 0, "pause_events": 0, "resume_events": 0, "errors": 0}
    sync_committed = {}

    def commit_processed():
        offs = []
        if a.mode == "sync":
            offs = [TopicPartition(a.topic, p, o) for p, o in sync_committed.items()]
        else:
            for p, w in workers.items():
                if w.processed_offset is not None:
                    offs.append(TopicPartition(a.topic, p, w.processed_offset))
        if offs:
            try:
                c.commit(offsets=offs, asynchronous=False)
            except Exception:
                counters["errors"] += 1

    def on_assign(cons, parts):
        counters["assign"] += 1
        if a.mode != "sync":
            for tp in parts:
                if tp.partition not in workers:
                    w = PartitionWorker(tp, a, sink, stats, a.mode == "bounded")
                    workers[tp.partition] = w
                    w.start()

    def on_revoke(cons, parts):
        counters["revoke"] += 1
        commit_processed()
        for tp in parts:
            w = workers.pop(tp.partition, None)
            if w:
                w.stop_evt.set()
            paused.discard(tp.partition)

    c.subscribe([a.topic], on_assign=on_assign, on_revoke=on_revoke)

    ts_f = open(os.path.join(a.out, "consumer_ts.csv"), "w", buffering=1)
    ts_f.write("t,rss_mb,queued,processed,paused,assign,e2e_p99_ms\n")
    t0 = time.monotonic()
    last_sample = t0
    last_commit = t0
    last_msg = None

    def caught_up():
        """True als voor elke toegewezen partitie de positie gelijk is aan het einde van de log."""
        try:
            assigned = c.assignment()
            if not assigned:
                return False
            for tp in c.position(assigned):
                _, hi = c.get_watermark_offsets(TopicPartition(tp.topic, tp.partition), timeout=2, cached=False)
                if tp.offset < 0 and hi > 0 or tp.offset >= 0 and tp.offset < hi:
                    return False
            return True
        except Exception:
            return False

    last_drain_check = t0
    try:
        while True:
            now = time.monotonic()
            if now - t0 > a.max_duration:
                break
            if a.done_file:
                # Leeglezen tot het einde van de log: pas stoppen als de producer klaar is, er een paar
                # seconden niets binnenkwam en de consumer op elke partitie de log-end-offset bereikt heeft.
                # Een vaste idle-timeout stopte te vroeg tijdens failover of leader-verschuivingen.
                if os.path.exists(a.done_file) and last_msg and now - last_msg > 3 and \
                        now - last_drain_check > 2 and all(w.q.qsize() == 0 for w in workers.values()):
                    last_drain_check = now
                    if caught_up():
                        break
            elif a.idle_exit and last_msg and now - last_msg > a.idle_exit and \
                    all(w.q.qsize() == 0 for w in workers.values()):
                break

            # poll() keert terug zodra er 1 bericht is; daarna niet-blokkerend bijlezen
            first = c.poll(0.1)
            msgs = [first] + c.consume(num_messages=499, timeout=0) if first is not None else []
            good = []
            for m in msgs:
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        counters["errors"] += 1
                    continue
                good.append(m)
            if good:
                last_msg = time.monotonic()

            if a.mode == "sync":
                # naïef: inline verwerken per partitie-batch, poll-loop blokkeert
                byp = {}
                for m in good:
                    byp.setdefault(m.partition(), []).append(m)
                for p, ms in byp.items():
                    for i in range(0, len(ms), a.batch):
                        chunk = ms[i:i + a.batch]
                        handle(chunk, a, sink, stats)
                        sync_committed[p] = chunk[-1].offset() + 1
            else:
                for m in good:
                    w = workers.get(m.partition())
                    if w is not None:
                        w.q.put(m)
                if a.mode == "bounded":
                    # reactieve backpressure: dynamische poll-throttling per partitie
                    to_pause, to_resume = [], []
                    for p, w in workers.items():
                        qs = w.q.qsize()
                        if p not in paused and qs >= a.high:
                            to_pause.append(TopicPartition(a.topic, p))
                        elif p in paused and qs <= a.low:
                            to_resume.append(TopicPartition(a.topic, p))
                    if to_pause:
                        c.pause(to_pause)
                        paused.update(tp.partition for tp in to_pause)
                        counters["pause_events"] += len(to_pause)
                    if to_resume:
                        # positie terugzetten is niet nodig: berichten van een
                        # gepauzeerde partitie die al in de queue zaten blijven geldig.
                        c.resume(to_resume)
                        paused.difference_update(tp.partition for tp in to_resume)
                        counters["resume_events"] += len(to_resume)

            now = time.monotonic()
            if now - last_commit >= 1.0:
                commit_processed()
                last_commit = now
            if now - last_sample >= 1.0:
                w_lat = stats.take_window()
                p99 = percentiles(w_lat)["p99"] if w_lat else ""
                queued = sum(w.q.qsize() for w in workers.values())
                ts_f.write(f"{now - t0:.1f},{rss_mb():.1f},{queued},{stats.processed},"
                           f"{len(paused)},{counters['assign']},{p99}\n")
                last_sample = now
    finally:
        commit_processed()
        for w in workers.values():
            w.stop_evt.set()
        c.close()
        elapsed = time.monotonic() - t0
        write_json(os.path.join(a.out, "consumer.json"), {
            "config": vars(a),
            "processed": stats.processed,
            "bad_checksum": stats.bad_checksum,
            "elapsed_s": elapsed,
            "throughput_eps": stats.processed / elapsed if elapsed else 0,
            "e2e_latency_ms": percentiles(stats.lat),
            "max_rss_mb": rss_mb(),
            "counters": counters,
        })
        print(f"consumer done processed={stats.processed} counters={counters}")


if __name__ == "__main__":
    main()
