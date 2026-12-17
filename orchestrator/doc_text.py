# -*- coding: utf-8 -*-
"""Inhoud van het documentatie-document (deelvraag 2, 3 en 4)."""
import os


def f(x, d=1):
    if x is None:
        return "–"
    s = f"{x:,.{d}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


def n0(x):
    return f(x, 0)


def write_all(doc, S, FIG, H):
    table, figure, para, bullets, code = H["table"], H["figure"], H["para"], H["bullets"], H["code"]
    dv3, bp, ch = S["dv3"], S["bp"], S["chaos"]
    fig = lambda name: os.path.join(FIG, name)  # noqa: E731

    # ------------------------------------------------------------------ titel
    doc.add_heading("Uitwerking deelvragen 2, 3 en 4", 0)
    para(doc, "Validatie van Zero-Data-Loss en Backpressure Strategieën in een High-Throughput "
              "Event Streaming Pipeline onder Gesimuleerde Verkeerspieken")
    para(doc, "Fabian Dingemans – Fontys ICT S6", bold_prefix="Auteur: ")
    para(doc, "08-11-2026", bold_prefix="Datum: ")
    para(doc, "1 (aanvulling op Onderzoek.docx versie 1)", bold_prefix="Versie: ")

    doc.add_heading("Leeswijzer", 1)
    para(doc, "Dit document is een zelfstandige aanvulling op het onderzoeksplan (Onderzoek.docx). Het plan "
              "zelf is niet aangepast. Hier worden deelvraag 2 (pipeline design), deelvraag 3 (benchmark & "
              "durability impact) en deelvraag 4 (resilience & chaos engineering) uitgewerkt: de gebruikte "
              "onderzoeksmethoden, de gebouwde testopstelling, de meetresultaten, de evaluatie van elke "
              "hypothese en een conclusie per deelvraag. De teksten in hoofdstuk 2 t/m 5 kunnen direct "
              "overgenomen worden in paragraaf 8.2 t/m 8.4 en hoofdstuk 9 van het onderzoeksplan.")
    para(doc, "Verwerkte feedback (checkpoint 1 Sander, gesprek Patric 02-10-2026):", bold_prefix="")
    bullets(doc, [
        "De eis van 10.000 events/s is losgelaten. De tests draaien op meerdere, vaste belastingsniveaus "
        "(100 t/m 20.000 events/s) zodat het gedrag als functie van de belasting zichtbaar wordt in plaats "
        "van op één willekeurig getal.",
        "Deelvraag 3 meet nu expliciet de latency tussen de verschillende acknowledgment-methodes "
        "(acks=1 vs. acks=all) en het effect van micro-batching daarop.",
        "De faalscenario's van deelvraag 4 zijn ook bij een lage belasting van 100 events/s uitgevoerd "
        "(naast 3.000 events/s), zoals voorgesteld.",
        "Elk experiment is klein en concreet gehouden: één probleem, één meetbare uitkomst (Sander).",
    ])

    # ------------------------------------------------------------------ 1 opstelling
    doc.add_heading("1. Testopstelling (gemeenschappelijk voor DV2–DV4)", 1)
    doc.add_heading("1.1 Architectuur", 2)
    para(doc, "De volledige opstelling staat in de map Project/ en is met één commando reproduceerbaar "
              "(zie bijlage A). Alle componenten draaien in Docker op één host; om het risico "
              "'hardware bottleneck op de test-host' te beperken krijgt elke broker eigen, vastgepinde "
              "CPU-cores en draaien load generator en consumers op aparte cores.")
    code(doc,
         "  ┌────────────────┐   acks / linger    ┌──────────────── Kafka-cluster (KRaft) ───────────────┐\n"
         "  │ producer.py    │ ─────────────────► │ kafka1 (cores 0-3)  kafka2 (4-7)  kafka3 (8-11)      │\n"
         "  │ load generator │  seq + timestamp   │ topic: 6 partities, replication factor 3             │\n"
         "  │ (cores 12-23)  │ ◄── ack-latency ── │ min.insync.replicas per test (1 of 2)                │\n"
         "  └──────┬─────────┘                    └──────────────────────┬───────────────────────────────┘\n"
         "         │ acked.txt                                           │ fetch\n"
         "         ▼                                                     ▼\n"
         "  ┌──────────────┐   vergelijkt   ┌──────────────┐     ┌────────────────────────────┐\n"
         "  │ verify.py    │ ◄───────────── │ sink.txt     │ ◄── │ consumer.py (cores 12-23)  │\n"
         "  │ audit (gaps) │ ◄── log read ──│ (doelopslag) │     │ bounded/unbounded/sync     │\n"
         "  └──────────────┘                └──────────────┘     └────────────────────────────┘\n"
         "  monitor.py: consumer lag + partition-leaderschap   |   docker stats: CPU/RAM brokers")
    from system_info import write_system_section
    write_system_section(doc, H, 2, "1.2 Testsysteem (hardware en software)")
    doc.add_heading("1.3 Componenten van de opstelling", 2)
    table(doc, ["Component", "Keuze", "Onderbouwing"], [
        ["Message log", "Apache Kafka 3.9.1, 3 nodes, KRaft (broker+controller)",
         "De-facto standaard (zie theoretisch kader); KRaft = geen ZooKeeper, realistische moderne opzet."],
        ["Client", "confluent-kafka-python 2.6.1 (librdkafka 2.6)",
         "Productiewaardige C-client; dezelfde librdkafka-configuratie als in Go/.NET/C-clients."],
        ["Payload", "Financieel event in JSON: uuid, ts (ns), customer_id, amount, CRC32-checksum, stream, seq",
         "Conform §4.1; seq is strikt oplopend per stream voor de gap-audit; checksum detecteert corruptie."],
        ["Topic", "6 partities, RF=3, unclean.leader.election=false", "Realistische spreiding over 3 brokers."],
        ["Orchestratie", "run_experiments.py (host) stuurt docker run / kill / start aan",
         "Volledig geautomatiseerd en hervatbaar: identieke runs, geen handwerk."],
    ], widths=[3, 6, 8])
    doc.add_heading("1.4 Meetmethode", 2)
    bullets(doc, [
        ("Ack-latency: ", "tijd tussen produce() en het delivery report van de broker, per bericht gemeten "
                         "in de producer. Dit is de directe 'kosten' van een acknowledgment-niveau."),
        ("End-to-end latency: ", "ns-timestamp in de payload bij aanmaken; de consumer berekent het verschil "
                                "na volledige verwerking. Producer en consumer draaien op dezelfde host-klok."),
        ("Percentielen: ", "P50/P99/P99.9 over alle berichten van een run; de eerste 3 s (opwarmen, "
                          "connecties, metadata) worden niet meegeteld. Elke configuratie is 3× herhaald; "
                          "gerapporteerd wordt de mediaan van de runs met de spreiding (min–max)."),
        ("Consumer lag: ", "log_end_offset − committed offset per partitie, elke seconde via de AdminClient."),
        ("Geheugen: ", "RSS van het consumer-proces (/proc/self/status) elke seconde; OOM-kill via "
                      "docker inspect (State.OOMKilled) met een harde container-limiet van 256 MB."),
        ("Zero-data-loss audit: ", "verify.py vergelijkt (1) alle volgnummers waarvoor de producer een "
                                  "succesvolle ack kreeg, (2) het volledige topic opnieuw gelezen vanaf offset 0 "
                                  "en (3) de sink van de consumer. 'Silent data loss' = wel ge-ackt maar niet in "
                                  "de log. Daarnaast worden gaten in de reeks en duplicaten geteld."),
        ("Failover-tijd: ", "tijd tussen de SIGKILL (Docker FinishedAt) en het moment dat de metadata een "
                           "nieuwe leader toont voor alle partities van de gekilde broker (monitor, 250 ms)."),
    ])
    doc.add_heading("1.5 Afwijkingen ten opzichte van het onderzoeksplan", 2)
    table(doc, ["Onderdeel plan", "Uitvoering", "Reden"], [
        ["10k events/s als doel", "100 / 1.000 / 5.000 / 6.000 / 20.000 ev/s + onbegrensd", "Feedback Patric & Sander."],
        ["CH-01 'acks=all' bij 'lage durability'", "CH-01 = acks=1 + min.insync.replicas=1",
         "De tabel was intern tegenstrijdig; lage durability vereist acks=1 om het verschil met CH-02 te kunnen meten."],
        ["BP-01 / BP-02", "Aangevuld met BP-00 (naïeve single-thread consumer)",
         "Nodig om de '1-op-1 mapping partitie↔thread' uit de hypothese tegen een alternatief te toetsen."],
        ["Alleen broker-crash", "Extra CH-03 (consumer SIGKILL) en CH-04 (OOM-kill + herstel + audit)",
         "DV4 vraagt ook naar OOM-killing en silent data loss aan consumer-zijde."],
        ["Grafana-dashboards", "CSV/JSON-tijdreeksen + matplotlib-grafieken", "Minder infrastructuur, zelfde meetdata; ruwe data in results/."],
    ], widths=[4, 5.5, 7.5])

    write_dv2(doc, S, fig, H)
    write_dv3(doc, S, fig, H)
    write_dv4(doc, S, fig, H)
    write_synthese(doc, S, H)
    write_sources(doc, H)
    write_appendix(doc, H)


# ====================================================================== DV2
def write_dv2(doc, S, fig, H):
    table, figure, para, bullets, code = H["table"], H["figure"], H["para"], H["bullets"], H["code"]
    bp = S["bp"]
    doc.add_heading("2. Deelvraag 2 – Pipeline design (consumer-architectuur)", 1)
    para(doc, "Hoe moet de consumer-architectuur worden ingericht om een geserialiseerde payloadstroom zonder "
              "buffer-overflows of consumer lag-explosies aan te kunnen?", bold_prefix="Vraag: ")
    para(doc, "Een 1-op-1 mapping tussen partities en worker threads met begrensde queues en dynamische "
              "poll-throttling voorkomt OOM-crashes en rebalance storms bij downstream vertraging, ten koste "
              "van een gecontroleerde stijging in consumer lag.", bold_prefix="Hypothese: ")
    doc.add_heading("2.1 Aanpak (ICT Research Methods)", 2)
    table(doc, ["Strategie", "Methode", "Toepassing in dit onderzoek"], [
        ["Library", "Literature study / Available product analysis",
         "Kafka-documentatie, KIP-62, librdkafka-configuratie, Confluent Parallel Consumer, Reactive Streams."],
        ["Library", "Best, good & bad practices / Community research",
         "Bekende patronen (pause/resume, per-partition workers) en anti-patronen (onbegrensde buffers, "
         "blokkerende verwerking in de poll-loop)."],
        ["Workshop", "Decomposition", "Consumer opgedeeld in deelfuncties (§2.3)."],
        ["Workshop", "Brainstorm + Multi-criteria decision making", "Vier alternatieven gewogen op vijf criteria (§2.4)."],
        ["Workshop", "Prototyping", "Drie varianten geïmplementeerd in consumer.py (§2.5)."],
        ["Lab", "Component test (BP-00/01/02)", "Varianten onder Scenario A gemeten (§2.6)."],
        ["Workshop", "Root cause analysis + Gap analysis", "Oorzaak OOM (§2.7) en resterende gaten (§2.8)."],
    ], widths=[2.5, 5, 9.5])

    doc.add_heading("2.2 Literatuur en best practices", 2)
    bullets(doc, [
        ("Eén consumer-instantie is niet thread-safe. ", "Kafka-clients schrijven voor dat poll()/commit() vanuit "
         "één thread gebeuren. Parallelle verwerking moet daarom achter de poll-loop plaatsvinden "
         "(hand-off naar workers), niet door meerdere threads die dezelfde consumer aanroepen [1][6]."),
        ("max.poll.interval.ms bewaakt de voortgang. ", "Sinds KIP-62 loopt de heartbeat in een achtergrond-thread, "
         "maar als de applicatie langer dan max.poll.interval.ms niet pollt, wordt de consumer uit de groep "
         "gezet en volgt een rebalance. Trage verwerking ín de poll-loop is dus de klassieke oorzaak van "
         "rebalance storms [2]."),
        ("pause()/resume() is het ingebouwde backpressure-mechanisme. ", "Een gepauzeerde partitie wordt niet "
         "meer gefetcht, terwijl de consumer wel blijft pollen (en dus lid blijft van de groep) [1][4]."),
        ("Volgorde is alleen per partitie gegarandeerd. ", "Eén worker per partitie behoudt die volgorde "
         "zonder extra coördinatie; een gedeelde thread-pool verliest haar [1][5]."),
        ("Interne client-buffers zijn ook geheugen. ", "librdkafka prefetcht per partitie tot "
         "queued.max.messages.kbytes (standaard 64 MB) [4]; dit moet meegerekend worden in een geheugenbudget."),
        ("Backpressure moet stroomopwaarts propageren. ", "Reactive Streams definieert dit als 'demand': de "
         "ontvanger bepaalt hoeveel hij aankan, nooit de zender [8]. Bij Kafka is de broker de buffer: "
         "data blijft veilig in de log, de consumer haalt alleen op wat hij kan verwerken [7]."),
        ("Bad practice: ", "auto-commit met asynchrone verwerking (offset gecommit vóór verwerking → "
         "dataverlies bij crash), en onbegrensde in-memory queues (OOM)."),
    ])

    doc.add_heading("2.3 Decompositie van de consumer", 2)
    table(doc, ["Deelfunctie", "Verantwoordelijkheid", "Ontwerpbeslissing"], [
        ["Fetch / poll-loop", "Berichten ophalen, lidmaatschap van de groep behouden",
         "Eén thread; mag nooit blokkeren op downstream werk (anders rebalance)."],
        ["Dispatch", "Bericht naar de juiste verwerker sturen", "Op partitienummer → behoud van volgorde."],
        ["Buffer", "Ontkoppelen van fetch-snelheid en verwerkingssnelheid", "Per partitie een queue met high/low watermark."],
        ["Flow control", "Fetch afremmen als buffers vollopen", "pause() bij ≥ high (2.000), resume() bij ≤ low (500)."],
        ["Verwerking", "Deserialiseren, checksum, downstream-call", "Worker thread per partitie, batches van 20."],
        ["Offset-beheer", "Voortgang vastleggen", "Handmatig, alleen volledig verwerkte offsets (at-least-once)."],
        ["Rebalance-afhandeling", "Partities netjes overdragen", "on_revoke: commit verwerkte offsets, stop workers."],
    ], widths=[3.2, 6, 7.8])

    doc.add_heading("2.4 Alternatieven en multi-criteria afweging", 2)
    para(doc, "In een brainstorm zijn vier consumer-architecturen opgesteld. Ze zijn gewogen op vijf criteria; "
              "de scores (1–5) voor geheugen en throughput zijn na de metingen in §2.6 gecontroleerd en waar "
              "nodig bijgesteld.")
    alts = [
        ["A. Single-thread, inline verwerking (BP-00)", 5, 1, 5, 3, 5],
        ["B. Worker per partitie, onbegrensde queue (BP-01)", 1, 4, 5, 4, 4],
        ["C. Worker per partitie, begrensde queue + pause/resume (BP-02)", 5, 4, 5, 5, 3],
        ["D. Gedeelde thread-pool (key-based, bv. Parallel Consumer)", 4, 5, 3, 4, 2],
    ]
    w = [0.30, 0.25, 0.15, 0.15, 0.15]
    rows = []
    for a in alts:
        score = sum(x * y for x, y in zip(a[1:], w))
        rows.append(a + [f"{score:.2f}".replace(".", ",")])
    table(doc, ["Alternatief", "Geheugen-veiligheid (30%)", "Throughput (25%)", "Volgorde (15%)",
                "Rebalance-stabiliteit (15%)", "Eenvoud (15%)", "Gewogen"], rows,
          widths=[5.5, 2, 2, 1.8, 2, 1.7, 1.6], highlight=lambda r, c, v: r == 2 and c == 6)
    para(doc, "Alternatief C scoort het hoogst en is als prototype uitgewerkt. D is een sterke kandidaat als "
              "de throughput per partitie de bottleneck wordt (meer parallelisme dan partities), maar valt in "
              "dit onderzoek af vanwege complexiteit en het loslaten van strikte partitievolgorde.")

    doc.add_heading("2.5 Prototype", 2)
    para(doc, "Het prototype staat in Project/tools/consumer.py. De drie varianten delen dezelfde code; alleen "
              "de mode verschilt, zodat de metingen het effect van het ontwerp isoleren. Kern van de begrensde variant:")
    code(doc,
         "msgs = poll()                                   # één poll-thread, blokkeert nooit lang\n"
         "for m in msgs: workers[m.partition].queue.put(m) # 1-op-1 partitie -> worker thread\n"
         "for p, w in workers:                            # dynamische poll-throttling\n"
         "    if p not paused and w.queue.size >= HIGH:  consumer.pause(p)\n"
         "    if p paused     and w.queue.size <= LOW:   consumer.resume(p)\n"
         "every 1s: commit(offset van laatst VOLLEDIG verwerkte bericht per partitie)\n"
         "worker:  batch = queue.take(20); process(batch); sleep(delay); processed_offset = last+1")

    doc.add_heading("2.6 Resultaten (BP-00, BP-01, BP-02 – Scenario A)", 2)
    para(doc, "Opzet: producer 6.000 events/s met 1 KB payload gedurende 120 s; downstream vertraging van "
              "+50 ms per batch van 20 berichten (= maximaal 400 ev/s per partitie-worker, 2.400 ev/s voor "
              "6 partities). De consumer kan de stroom dus bewust níet bijhouden. Container-limiet 256 MB. "
              "Twee herhalingen per variant.")
    rows = []
    for t, lbl in (("BP-00", "sync"), ("BP-01", "unbounded"), ("BP-02", "bounded + pause/resume")):
        for r in bp.get(t, []):
            rows.append([f"{t} ({lbl})", r["rep"], "JA" if r["oom_killed"] else "nee", n0(r["survived_s"]),
                         n0(r["max_rss_mb"]), n0(r["max_queued"]), n0(r["processing_rate_eps"]),
                         n0(r["max_lag"]), r["rebalances"] if r["rebalances"] is not None else "– (gekild)",
                         r["pause_events"] if r["pause_events"] is not None else "–"])
    table(doc, ["Test", "Run", "OOM-kill", "Overleefd (s)", "Max RSS (MB)", "Max in-memory berichten",
                "Verwerkt (ev/s)", "Max lag", "Rebalances", "Pause-events"], rows,
          widths=[3.4, 0.9, 1.3, 1.5, 1.5, 2, 1.6, 1.7, 1.6, 1.5],
          highlight=lambda r, c, v: c == 2 and v == "JA")
    figure(doc, fig("bp_rss_lag.png"), "Figuur 2.1 – Geheugengebruik (links) en consumer lag (rechts) per "
                                        "consumer-architectuur onder Scenario A (run 1).")
    figure(doc, fig("bp_queued.png"), "Figuur 2.2 – Aantal berichten dat in de consumer in het geheugen staat "
                                       "(symlog-schaal).", width_cm=13)
    from doc_results import dv2_discussion
    dv2_discussion(doc, S, H)


def write_dv3(doc, S, fig, H):
    from doc_results import dv3_section
    dv3_section(doc, S, fig, H)


def write_dv4(doc, S, fig, H):
    from doc_results import dv4_section
    dv4_section(doc, S, fig, H)


def write_synthese(doc, S, H):
    from doc_results import synthese
    synthese(doc, S, H)


def write_sources(doc, H):
    para = H["para"]
    doc.add_heading("Bronnen", 1)
    src = [
        "[1] Apache Software Foundation. (2025). Apache Kafka Documentation – Design, Consumer & Producer "
        "configs. https://kafka.apache.org/documentation/",
        "[2] Apache Kafka. KIP-62: Allow consumer to send heartbeats from a background thread. "
        "https://cwiki.apache.org/confluence/display/KAFKA/KIP-62%3A+Allow+consumer+to+send+heartbeats+from+a+background+thread",
        "[3] Apache Kafka. KIP-101: Alter Replication Protocol to use Leader Epoch rather than High Watermark "
        "for Truncation. https://cwiki.apache.org/confluence/display/KAFKA/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation",
        "[4] Confluent. librdkafka – CONFIGURATION.md. https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md",
        "[5] Confluent. Parallel Consumer for Apache Kafka. https://github.com/confluentinc/parallel-consumer",
        "[6] Confluent. confluent-kafka-python documentation. "
        "https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html",
        "[7] Kleppmann, M. (2017). Designing Data-Intensive Applications, hfst. 11 'Stream Processing'. O'Reilly.",
        "[8] Reactive Streams. Specification for the JVM. https://www.reactive-streams.org/",
        "[9] Basiri, A. et al. (2016). Chaos Engineering. IEEE Software, 33(3), 35–41.",
        "[10] Principles of Chaos Engineering. https://principlesofchaos.org/",
        "[11] Docker. Resource constraints (memory, OOM). https://docs.docker.com/engine/containers/resource_constraints/",
        "[12] Tene, G. (2015). How NOT to Measure Latency (coordinated omission). Strange Loop / QCon.",
        "[13] HBO-i. ICT Research Methods. https://ictresearchmethods.nl/",
        "[14] Kreps, J., Narkhede, N., & Rao, J. (2011). Kafka: a Distributed Messaging System for Log "
        "Processing. NetDB Workshop.",
    ]
    for s in src:
        p = para(doc, s)
        for r in p.runs:
            r.font.size = H["Pt"](9)


def write_appendix(doc, H):
    para, code = H["para"], H["code"]
    doc.add_heading("Bijlage A – Reproduceren", 1)
    para(doc, "Alle code, configuratie en ruwe meetdata staan in de map Project/ (zie ook Project/README.md).")
    code(doc,
         "cd Project\n"
         "docker compose up -d                                 # 3-node Kafka-cluster\n"
         "python orchestrator/run_experiments.py all          # DV3 + BP + chaos (~80 min)\n"
         "python orchestrator/run_experiments.py oom          # CH-04 OOM-herstel (~8 min)\n"
         "python orchestrator/analyze.py                      # results/summary.json + figuren\n"
         "python orchestrator/build_doc.py                    # dit document\n"
         "docker compose down")
    doc.add_heading("Bijlage B – Mappenstructuur resultaten", 1)
    code(doc,
         "results/dv3/<BM-xx>/rate<N>_rep<R>/   producer.json, consumer.json, docker_stats.csv\n"
         "results/dv3/<BM-xx>/max_rep<R>/       producer.json (onbegrensde throughput)\n"
         "results/bp/<BP-xx>/rep<R>/            consumer_ts.csv (RSS, queue), lag_ts.csv, result.json (OOM)\n"
         "results/chaos/<CH-xx>/rate<N>_rep<R>/ acked.txt, sink.txt, leaders.csv, verify.json, events.json\n"
         "results/figures/*.png                 alle grafieken uit dit document\n"
         "results/summary.json                  geaggregeerde cijfers")
