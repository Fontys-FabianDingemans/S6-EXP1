# -*- coding: utf-8 -*-
"""Data-gedreven secties: discussie DV2, DV3, DV4, synthese."""
import os

from doc_text import f, n0

T3 = ["BM-01", "BM-02", "BM-03a", "BM-03b"]
LBL3 = {"BM-01": "acks=1, linger=0", "BM-02": "acks=all, linger=0",
        "BM-03a": "acks=all, linger=5 ms", "BM-03b": "acks=all, linger=10 ms"}


def g(S3, t, key, metric, stat="median"):
    try:
        return S3["tests"][t][key][metric][stat]
    except (KeyError, TypeError):
        return None


def rng(S3, t, key, metric, d=2):
    a = S3["tests"].get(t, {}).get(key, {}).get(metric)
    if not a:
        return "–"
    return f"{f(a['median'], d)} ({f(a['min'], d)}–{f(a['max'], d)})"


# ====================================================================== DV2 discussie
def dv2_discussion(doc, S, H):
    para, bullets, table = H["para"], H["bullets"], H["table"]
    bp = S["bp"]

    def avg(t, k):
        v = [r[k] for r in bp.get(t, []) if r.get(k) is not None]
        return sum(v) / len(v) if v else None

    oom01 = sum(1 for r in bp.get("BP-01", []) if r["oom_killed"])
    oom02 = sum(1 for r in bp.get("BP-02", []) if r["oom_killed"])
    n01, n02 = len(bp.get("BP-01", [])), len(bp.get("BP-02", []))
    para(doc, "Waarnemingen:", bold_prefix="")
    bullets(doc, [
        ("BP-01 (onbegrensd): ", f"in {oom01} van {n01} runs door de OOM-killer gestopt na gemiddeld "
         f"{n0(avg('BP-01', 'survived_s'))} s. Het geheugen groeit lineair met het verschil tussen "
         "ophaal- en verwerkingssnelheid: de poll-loop haalt alles op wat de broker levert en zet het in de queue."),
        ("BP-02 (begrensd + pause/resume): ", f"{oom02} van {n02} runs OOM; maximaal "
         f"{n0(avg('BP-02', 'max_rss_mb'))} MB RSS en hoogstens {n0(avg('BP-02', 'max_queued'))} berichten in het "
         f"geheugen. De partities worden gemiddeld {n0(avg('BP-02', 'pause_events'))}× gepauzeerd: de "
         "achterstand blijft in de broker (veilig, op schijf, gerepliceerd) in plaats van in het RAM."),
        ("Verwerkingssnelheid: ", f"BP-02 verwerkt {n0(avg('BP-02', 'processing_rate_eps'))} ev/s, vrijwel gelijk "
         f"aan de theoretische capaciteit van 6 × 400 = 2.400 ev/s. BP-00 haalt slechts "
         f"{n0(avg('BP-00', 'processing_rate_eps'))} ev/s: alle partities wachten op één thread. "
         "De 1-op-1 mapping levert dus ~6× meer doorvoer bij dezelfde downstream-vertraging."),
        ("Consumer lag: ", "groeit in alle varianten, omdat de downstream service structureel trager is dan de "
         "instroom. Bij BP-01 en BP-02 is de lag (op basis van gecommitte offsets) nagenoeg gelijk: de "
         "onbegrensde variant verwerkt niet sneller, hij houdt alleen méér onverwerkte data in het geheugen. "
         "Lag is dus geen goede indicator voor geheugendruk – de lag ziet er bij BP-01 'gezond' uit tot het "
         "moment van de OOM-kill."),
        ("Rebalances: ", "geen enkele rebalance in BP-00 en BP-02 (BP-01 werd gekild vóór het einde). De "
         "poll-loop blijft in alle varianten ruim binnen max.poll.interval.ms (30 s), omdat de inline batch "
         "bij BP-00 slechts ~1,25 s duurt. Rebalance storms ontstaan pas als één poll-iteratie langer duurt "
         "dan max.poll.interval.ms; dat is in deze opzet niet bereikt."),
    ])

    doc.add_heading("2.7 Root cause analysis: waarom crasht BP-01?", 2)
    table(doc, ["Waarom?", "Antwoord"], [
        ["1. Waarom is de consumer gestopt?", "De Linux OOM-killer stopte het proces (OOMKilled=true, exit 137) bij het bereiken van 256 MB."],
        ["2. Waarom liep het geheugen vol?", "De in-memory queue groeide zonder limiet tot honderdduizenden berichten."],
        ["3. Waarom groeide de queue?", "De poll-loop bleef data ophalen (6.000 ev/s), terwijl de workers maar 2.400 ev/s konden verwerken."],
        ["4. Waarom bleef de poll-loop ophalen?", "Er was geen terugkoppeling van de vulgraad van de buffer naar de fetch: geen backpressure."],
        ["5. Waarom ontbrak die terugkoppeling?", "Fetchen en verwerken waren ontkoppeld (goed tegen rebalances), maar zonder begrenzing "
                                                 "verschuift het probleem van 'blokkerende poll' naar 'onbegrensd geheugen'."],
    ], widths=[5, 12])
    para(doc, "Grondoorzaak: ontkoppeling zonder flow control. De oplossing is niet trager pollen, maar de "
              "fetch per partitie pauzeren zodra de buffer vol is (BP-02).")

    doc.add_heading("2.8 Gap analysis", 2)
    table(doc, ["Aspect", "Huidige situatie (prototype)", "Gewenst / vervolgstap"], [
        ["Parallelisme", "Max. 1 worker per partitie → capaciteit begrensd door aantal partities",
         "Meer partities, of key-based parallelisme binnen een partitie (Parallel Consumer)."],
        ["Lag blijft groeien", "Backpressure beschermt de consumer, maar lost een structureel capaciteitstekort niet op",
         "Autoscaling van consumers op basis van lag, of upstream throttling (rate limiting bij de producer)."],
        ["Geheugenbudget", "Begrensd in aantal berichten, niet in bytes",
         "Limiet in bytes (variabele payload-grootte) + librdkafka-prefetch meerekenen."],
        ["Monitoring", "Lag alleen", "Ook queue-vulgraad en pause-status als metric/alert (lag verbergt geheugendruk)."],
    ], widths=[3, 6.5, 7.5])

    doc.add_heading("2.9 Conclusie deelvraag 2", 2)
    para(doc, f"De hypothese wordt grotendeels bevestigd. Een 1-op-1 mapping tussen partities en worker threads "
              f"met begrensde queues en pause/resume-throttling voorkwam in alle runs een OOM-kill (max. "
              f"{n0(avg('BP-02', 'max_rss_mb'))} MB tegen een limiet van 256 MB), terwijl dezelfde architectuur "
              f"zonder begrenzing in {oom01} van {n01} runs door de OOM-killer werd gestopt. De prijs is, zoals "
              f"voorspeld, een stijgende consumer lag: de achterstand wordt verplaatst naar de broker, waar zij "
              f"veilig is. Het deel over rebalance storms is niet bevestigd en ook niet weerlegd: in geen "
              f"enkele variant trad een rebalance op, omdat de vertraging per poll-iteratie onder "
              f"max.poll.interval.ms bleef.")
    para(doc, "Ontwerprichtlijn: één poll-thread die nooit blokkeert, één worker per partitie, een begrensde "
              "buffer per partitie met high/low watermark en pause()/resume(), en handmatige commits van "
              "uitsluitend volledig verwerkte offsets.", bold_prefix="Antwoord: ")


# ====================================================================== DV3
def dv3_section(doc, S, fig, H):
    para, bullets, table, figure = H["para"], H["bullets"], H["table"], H["figure"]
    S3 = S["dv3"]
    rates = S3["rates"]
    doc.add_heading("3. Deelvraag 3 – Benchmark & durability impact", 1)
    para(doc, "Wat is de impact van verschillende acknowledgment-niveaus (acks=1, acks=all met "
              "min.insync.replicas) en producer micro-batching configuraties op de end-to-end P99 "
              "tail-latency en throughput onder pieklast?", bold_prefix="Vraag: ")
    para(doc, "De configuratie acks=all verhoogt de P99-latency door synchrone replicatie ten opzichte van "
              "acks=1, maar deze vertraging kan voor minimaal 30% worden opgevangen via gerichte "
              "micro-batching met behoud van zero-data-loss.", bold_prefix="Hypothese: ")
    doc.add_heading("3.1 Methode (Lab: component test, system test, data analytics)", 2)
    bullets(doc, [
        "Vier producer-configuraties (BM-01, BM-02, BM-03a, BM-03b), topic met RF=3 en min.insync.replicas=2.",
        "Drie vaste belastingsniveaus: 1.000 ev/s (normaal), 5.000 ev/s (verhoogd) en 20.000 ev/s (piek); "
        "elk 30 s, 3 herhalingen. Plus een onbegrensde run (20 s) voor de maximale throughput.",
        "Metrics: ack-latency P50/P99/P99.9 (producer), end-to-end P99 (consumer, zonder downstream-vertraging), "
        "behaalde throughput, CPU van de brokers.",
        "Afgeleide maat '% P99-herstel' = (P99_BM-02 − P99_BM-03) / (P99_BM-02 − P99_BM-01) × 100%. "
        "100% betekent dat micro-batching de volledige meerkosten van acks=all opheft; > 100% dat acks=all "
        "+ batching zelfs sneller is dan acks=1 zonder batching; < 0% dat batching het juist erger maakt.",
    ])
    doc.add_heading("3.2 Resultaten", 2)
    for r in rates:
        key = f"rate{r}"
        rows = []
        for t in T3:
            rows.append([f"{t} ({LBL3[t]})", rng(S3, t, key, "ack_p50"), rng(S3, t, key, "ack_p99"),
                         rng(S3, t, key, "ack_p999"), rng(S3, t, key, "e2e_p99"),
                         n0(g(S3, t, key, "throughput")), n0(g(S3, t, key, "broker_cpu_pct"))])
        para(doc, f"Belasting {n0(r)} events/s – mediaan van 3 runs (min–max), latency in ms", bold_prefix="")
        table(doc, ["Configuratie", "Ack P50", "Ack P99", "Ack P99.9", "E2E P99", "Throughput (ev/s)",
                    "CPU brokers (%)"], rows, widths=[4.2, 2.3, 2.4, 2.4, 2.4, 1.8, 1.6], font=8)
    figure(doc, fig("dv3_ack_p99.png"), "Figuur 3.1 – P99 acknowledgment-latency per configuratie en belasting.")
    figure(doc, fig("dv3_e2e_p99.png"), "Figuur 3.2 – P99 end-to-end latency (producer → consumer verwerkt).")
    figure(doc, fig("dv3_broker_cpu.png"), "Figuur 3.3 – Gemiddelde CPU-belasting van de drie brokers samen.")
    rows = []
    for t in T3:
        a = S3["tests"].get(t, {}).get("max", {}).get("throughput")
        rows.append([f"{t} ({LBL3[t]})", n0(a["median"]) if a else "–",
                     f"{n0(a['min'])}–{n0(a['max'])}" if a else "–"])
    table(doc, ["Configuratie", "Max throughput (ev/s, mediaan)", "Spreiding"], rows, widths=[6, 4, 4])
    figure(doc, fig("dv3_max_throughput.png"), "Figuur 3.4 – Maximale producer-throughput bij onbegrensd tempo.", width_cm=13)

    doc.add_heading("3.3 Micro-batching: % P99-herstel", 2)
    rows = []
    for r in rates:
        rec = S3["recovery"].get(f"rate{r}", {})
        for t3 in ("BM-03a", "BM-03b"):
            x = rec.get(t3)
            if not x:
                continue
            pct = lambda v: (f(v, 0) + " %") if v is not None else "n.v.t.*"  # noqa: E731
            rows.append([n0(r), t3 + " (" + LBL3[t3] + ")", f(x["durability_overhead_ack_p99_ms"], 2),
                         f(x["bm03_minus_bm02_ack_p99_ms"], 2),
                         pct(x["ack_p99_recovery_pct"]), pct(x["e2e_p99_recovery_pct"])])
    table(doc, ["Belasting (ev/s)", "Configuratie", "Meerkosten acks=all t.o.v. acks=1 (ack P99, ms)",
                "Verschil t.o.v. BM-02 (ack P99, ms)", "% herstel ack P99", "% herstel e2e P99"], rows,
          widths=[2, 4.2, 3.2, 3, 2.3, 2.3],
          highlight=lambda ri, c, v: c >= 3 and isinstance(v, str) and v.endswith("%") and
          not v.startswith("-") and v != "–" and float(v.split()[0].replace(".", "").replace(",", ".")) >= 30)
    para(doc, "* n.v.t.: de meerkosten van acks=all zijn bij deze belasting kleiner dan 0,25 ms; een "
              "percentage herstel is dan niet zinvol (deling door bijna nul). Groen = hypothesegrens van 30% gehaald.")

    from doc_results_text import dv3_discussion
    dv3_discussion(doc, S, H)


# ====================================================================== DV4
def dv4_section(doc, S, fig, H):
    from doc_results_text import dv4_text
    dv4_text(doc, S, fig, H)


def synthese(doc, S, H):
    from doc_results_text import synthese_text
    synthese_text(doc, S, H)
