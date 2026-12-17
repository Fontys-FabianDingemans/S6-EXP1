# -*- coding: utf-8 -*-
"""Hoofdstuk 'Vergelijking storage engines: Kafka vs. Redpanda'.

Wordt alleen in het document opgenomen als results_compare/compare.json bestaat
(dus nadat de Redpanda-tests gedraaid hebben en compare_engines.py is uitgevoerd).
"""
import json
import os

from doc_text import f, n0

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CMP = os.environ.get("COMPARE_DIR", os.path.join(ROOT, "results_compare"))
CONFIGS = ["BM-01", "BM-02", "BM-03a", "BM-03b"]
LBL = {"BM-01": "acks=1, linger=0", "BM-02": "acks=all, linger=0",
       "BM-03a": "acks=all, linger=5 ms", "BM-03b": "acks=all, linger=10 ms"}


def available():
    return os.path.exists(os.path.join(CMP, "compare.json"))


def _ratio_text(k, r):
    if not k or not r:
        return "–"
    if r < k:
        return f"Redpanda {f(k / r, 1)}× lager"
    if r > k:
        return f"Kafka {f(r / k, 1)}× lager"
    return "gelijk"


def write_compare(doc, H, n="6", top=True):
    table, figure, para, bullets = H["table"], H["figure"], H["para"], H["bullets"]
    with open(os.path.join(CMP, "compare.json")) as fh:
        C = json.load(fh)
    fig = lambda n: os.path.join(CMP, "figures", n)  # noqa: E731

    if top:
        doc.add_heading(f"{n}. Vergelijking storage engines: Apache Kafka vs. Redpanda", 1)
    para(doc, "Het theoretisch kader (§2.1 van het onderzoeksplan) noemt Redpanda als C++-alternatief zonder "
              "JVM en garbage collection, en de risicotabel noemt 'direct benchmarken tegen een C++ engine' als "
              "maatregel tegen GC-pauzes. Daarom is dezelfde testmatrix ook op een 3-node Redpanda-cluster "
              "uitgevoerd, met identieke tools, payload, CPU-verdeling en belasting.")
    doc.add_heading(f"{n}.1 Verschillen in opzet", 2)
    table(doc, ["Aspect", "Apache Kafka 3.9.1", "Redpanda v24.2.7"], [
        ["Implementatie", "Java (JVM), page cache van het OS", "C++ (Seastar), thread-per-core, eigen geheugen- en I/O-beheer"],
        ["Replicatie", "ISR-model; acks=all wacht op alle replica's in de ISR (min. min.insync.replicas)",
         "Raft per partitie; acks=all wacht op een meerderheid (2 van 3)"],
        ["Schrijven naar schijf", "Geen fsync per bericht (page cache), durability via replicatie",
         "acks=all: fsync vóór de ack (standaardinstelling); acks=1: geen fsync-wachttijd"],
        ["min.insync.replicas", "Per topic instelbaar (CH-01: 1, overige: 2)", "Niet van toepassing; quorum is altijd de meerderheid"],
        ["Leaderverkiezing", "Controller fenced broker na broker.session.timeout.ms (9 s)", "Raft-verkiezing binnen de partitiegroep"],
        ["Resources", "Heap 1 GB, cores 0-3 / 4-7 / 8-11", "--smp 4 --memory 4G (1 GB per core), zelfde cores"],
        ["CPU-meting", "Werkelijke belasting", "Seastar pollt actief; docker stats kan daardoor ook zonder last hoog zijn"],
    ], widths=[3.2, 6.9, 6.9])

    d3 = C["dv3"]
    doc.add_heading(f"{n}.2 Benchmark & durability impact (DV3 / RP-2)", 2)
    rows = []
    for r in d3["rates"]:
        key = f"rate{r}"
        for t in CONFIGS:
            k = d3["ack_p99"][key][t]["Kafka"]
            rp = d3["ack_p99"][key][t]["Redpanda"]
            ke = d3["e2e_p99"][key][t]["Kafka"]
            re_ = d3["e2e_p99"][key][t]["Redpanda"]
            rows.append([n0(r), LBL[t], f(k, 2), f(rp, 2), _ratio_text(k, rp), f(ke, 2), f(re_, 2)])
    table(doc, ["ev/s", "Configuratie", "Ack P99 Kafka", "Ack P99 Redpanda", "Verschil",
                "E2E P99 Kafka", "E2E P99 Redpanda"], rows, widths=[1.4, 3.4, 2.1, 2.3, 3.3, 2.1, 2.4], font=8)
    figure(doc, fig("cmp_dv3_ack_p99.png"), f"Figuur {n}.1 – Ack-latency P99, Kafka vs. Redpanda (mediaan van 3 runs).")
    figure(doc, fig("cmp_dv3_e2e_p99.png"), f"Figuur {n}.2 – End-to-end latency P99, Kafka vs. Redpanda.")
    rows = [[LBL[t], n0(d3["max_throughput"][t]["Kafka"]), n0(d3["max_throughput"][t]["Redpanda"])] for t in CONFIGS]
    table(doc, ["Configuratie", "Max throughput Kafka (ev/s)", "Max throughput Redpanda (ev/s)"], rows, widths=[5, 5, 5])
    figure(doc, fig("cmp_dv3_cpu.png"), f"Figuur {n}.3 – CPU-belasting van de brokers (let op: Seastar pollt actief).")

    # meerkosten acks=all per engine
    bl = []
    for r in d3["rates"]:
        key = f"rate{r}"
        parts = []
        for eng in ("Kafka", "Redpanda"):
            a1 = d3["ack_p99"][key]["BM-01"][eng]; a2 = d3["ack_p99"][key]["BM-02"][eng]
            a3 = d3["ack_p99"][key]["BM-03a"][eng]
            parts.append(f"{eng}: acks=1 → acks=all {f(a1, 2)} → {f(a2, 2)} ms, met linger=5 ms {f(a3, 2)} ms")
        bl.append((f"{n0(r)} ev/s – ", "; ".join(parts) + "."))
    para(doc, "Meerkosten van acks=all en het effect van micro-batching per engine (ack P99, mediaan):")
    bullets(doc, bl)

    ch = C["chaos"]
    doc.add_heading(f"{n}.3 Resilience & chaos engineering (DV4 / RP-3)", 2)
    rows = []
    for t, lbl in (("CH-01", "leader-kill, acks=1"), ("CH-02", "leader-kill, acks=all"),
                   ("CH-03", "consumer-kill"), ("CH-04", "OOM-kill + herstel")):
        for eng in ("Kafka", "Redpanda"):
            x = (ch.get(t) or {}).get(eng)
            if not x:
                continue
            rows.append([f"{t} ({lbl})", eng, x["runs"], x["silent_data_loss"], x["log_duplicates"],
                         x["sink_missing"], n0(x["sink_duplicates"]),
                         f(x["stall_s_median"], 1) if x["stall_s_median"] is not None else "–"])
    table(doc, ["Test", "Engine", "Runs", "Silent loss", "Dupl. log", "Ontbreekt sink", "Dupl. sink",
                "Stilstand (s, mediaan)"], rows, widths=[4, 1.8, 1.1, 1.6, 1.6, 2, 1.8, 2.6], font=8,
          highlight=lambda ri, c, v: c == 3 and v not in (0, "0"))
    figure(doc, fig("cmp_chaos_stall.png"), f"Figuur {n}.4 – Producer-stilstand bij een SIGKILL op de partition leader.",
           width_cm=13)

    bp = C["bp"]
    doc.add_heading(f"{n}.4 Consumer-architectuur (DV2 / RP-4)", 2)
    rows = []
    for t in ("BP-00", "BP-01", "BP-02"):
        for eng in ("Kafka", "Redpanda"):
            x = (bp.get(t) or {}).get(eng)
            if x:
                rows.append([t, eng, f"{x['oom']} / {x['runs']}", n0(x["max_rss_mb"]), n0(x["processing_rate_eps"])])
    table(doc, ["Test", "Engine", "OOM-kills", "Max RSS (MB)", "Verwerkt (ev/s)"], rows, widths=[2.5, 2.5, 2.5, 3, 3])
    para(doc, "De consumer-architectuur draait in beide gevallen in dezelfde container met dezelfde client "
              "(librdkafka). Verschillen tussen de engines zijn hier dus alleen te verwachten in de "
              "ophaalsnelheid van de broker, niet in het geheugengedrag van de consumer zelf.")
    doc.add_heading(f"{n}.5 Conclusie engine-vergelijking", 2)
    para(doc, "[In te vullen na bestudering van de resultaten: welke engine heeft de laagste en stabielste "
              "P99, hoe verhouden de meerkosten van acks=all zich (fsync bij Redpanda vs. alleen replicatie bij "
              "Kafka), en hoe snel is de failover via Raft vergeleken met de 9 s sessie-timeout van Kafka?]")
