# -*- coding: utf-8 -*-
"""Genereert 'Onderzoek Redpanda.docx': een zelfstandig onderzoeksplan (en, zodra de tests gedraaid
hebben, de resultaten) voor de vergelijking van Redpanda met de Kafka-baseline uit DV2-DV4.

  python orchestrator/build_redpanda_doc.py
Resultaatsecties worden automatisch gevuld als results_compare/compare.json bestaat; anders staan er
placeholders met de commando's om de tests uit te voeren.
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from docx.shared import Pt  # noqa: E402

from doc_text import f, n0  # noqa: E402
from docx_helpers import bullets, code, figure, new_document, para, table  # noqa: E402
from system_info import write_system_section  # noqa: E402
import doc_compare  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.environ.get("RP_DOC_OUT", os.path.join(os.path.dirname(ROOT), "Onderzoek Redpanda.docx"))
H = dict(table=table, figure=figure, para=para, bullets=bullets, code=code, Pt=Pt)


def kafka_baseline():
    p = os.path.join(ROOT, "results", "summary.json")
    if not os.path.exists(p):
        return None
    with open(p) as fh:
        S = json.load(fh)
    t = S["dv3"]["tests"]
    g = lambda c, k: t[c][k]["ack_p99"]["median"]  # noqa: E731
    stall = [r["max_ack_latency_ms"] / 1000 for x in ("CH-01", "CH-02") for r in S["chaos"].get(x, [])]
    return {"p99": {k: {c: g(c, k) for c in ("BM-01", "BM-02", "BM-03a", "BM-03b")}
                    for k in ("rate1000", "rate5000", "rate20000")},
            "stall_min": min(stall), "stall_max": max(stall),
            "bp01_oom": sum(1 for r in S["bp"].get("BP-01", []) if r["oom_killed"]),
            "bp02_rss": max(r["max_rss_mb"] for r in S["bp"].get("BP-02", []))}


def placeholder(doc, what):
    p = para(doc, f"[Nog niet uitgevoerd – {what}. Deze sectie wordt automatisch gevuld na het draaien van "
                  "de Redpanda-tests (zie §5.4) en het opnieuw genereren van dit document.]")
    for r in p.runs:
        r.italic = True


def main():
    doc = new_document()
    K = kafka_baseline()
    have = doc_compare.available()

    # ------------------------------------------------------------------ titel
    doc.add_heading("Onderzoeksplan: Redpanda als Storage Engine", 0)
    para(doc, "Vergelijking van durability, tail-latency en resilience van Redpanda (C++, Raft) met Apache "
              "Kafka (JVM, ISR) in een event streaming pipeline onder gesimuleerde verkeerspieken")
    para(doc, "Fabian Dingemans – Fontys ICT S6", bold_prefix="Auteur: ")
    para(doc, "08-11-2026", bold_prefix="Datum: ")
    para(doc, "1 – " + ("plan + resultaten" if have else "plan (tests nog niet uitgevoerd)"), bold_prefix="Versie: ")
    para(doc, "Vervolgonderzoek op 'Onderzoek.docx' (hoofdonderzoek) en 'Uitwerking deelvragen 2-4.docx' "
              "(Kafka-resultaten). Dit document staat op zichzelf; de Kafka-metingen dienen als baseline.",
         bold_prefix="Relatie: ")

    # ------------------------------------------------------------------ 1
    doc.add_heading("1. Inleiding & probleemcontext", 1)
    doc.add_heading("1.1 Aanleiding", 2)
    para(doc, "In het hoofdonderzoek is de pipeline volledig op Apache Kafka gebouwd en gemeten. Het "
              "theoretisch kader (§2.1) beschrijft echter vier storage engines, en de risicotabel noemt "
              "'direct benchmarken tegen een C++ engine' als maatregel tegen JVM garbage-collection-pauzes. "
              "Dit onderzoek voert die vergelijking uit voor Redpanda: de enige van de vier alternatieven "
              "die, net als Kafka, lokaal op schijf draait en daardoor op dezelfde hardware eerlijk te "
              "vergelijken is. WarpStream en AutoMQ zijn gebouwd op cloud-objectopslag en vallen buiten scope.")
    doc.add_heading("1.2 Probleemstelling", 2)
    para(doc, "De ontwerprichtlijnen uit het hoofdonderzoek (acks=all + min.insync.replicas=2, linger ≈ 5 ms, "
              "begrensde consumer-buffers) zijn gemeten op Kafka. Het is niet bekend of ze ook gelden voor een "
              "engine met een fundamenteel andere architectuur. Drie verschillen kunnen de uitkomsten veranderen:")
    bullets(doc, [
        ("Schrijven naar schijf: ", "Kafka bevestigt een bericht zodra het in de page cache van de replica's "
         "staat; Redpanda wacht bij acks=all standaard op een fsync. De durability-kosten (DV3) kunnen dus "
         "groter zijn."),
        ("Replicatieprotocol: ", "Kafka gebruikt het ISR-model met een controller die een gecrashte broker "
         "pas na de sessie-timeout (9 s) fenced; Redpanda gebruikt Raft per partitie met een eigen "
         "leaderverkiezing. De failover-tijd (DV4) kan daardoor anders zijn."),
        ("Uitvoeringsmodel: ", "Redpanda draait zonder JVM en garbage collector, met één thread per core "
         "(Seastar). Tail-latency onder pieklast kan daardoor stabieler zijn."),
    ])
    if K:
        para(doc, f"Kafka-baseline uit het hoofdonderzoek: ack P99 bij 1.000 ev/s {f(K['p99']['rate1000']['BM-01'], 2)} ms "
                  f"(acks=1) vs. {f(K['p99']['rate1000']['BM-02'], 2)} ms (acks=all); bij 20.000 ev/s zonder batching "
                  f"{n0(K['p99']['rate20000']['BM-02'])} ms en met linger=5 ms {f(K['p99']['rate20000']['BM-03a'], 1)} ms. "
                  f"Producer-stilstand bij een leader-crash {f(K['stall_min'], 1)}–{f(K['stall_max'], 1)} s; "
                  "geen silent data loss.", bold_prefix="")
    doc.add_heading("1.3 Doelstelling (SMART)", 2)
    para(doc, "Binnen de resterende onderzoeksperiode van dit semester wordt dezelfde, geautomatiseerde testmatrix "
              "uit het hoofdonderzoek uitgevoerd op een 3-node Redpanda-cluster op identieke hardware en met "
              "identieke tools. Per deelvraag wordt kwantitatief vastgesteld of de Kafka-richtlijnen voor "
              "zero-data-loss en minimale P99-latency ook voor Redpanda gelden, en waar de engines meetbaar "
              "verschillen (latency, throughput, failover-tijd, dataverlies).")

    # ------------------------------------------------------------------ 2
    doc.add_heading("2. Theoretisch kader", 1)
    doc.add_heading("2.1 Architectuur van Redpanda", 2)
    bullets(doc, [
        ("Seastar thread-per-core: ", "elke CPU-core krijgt één thread met eigen geheugen en eigen partities "
         "(shared-nothing). Communicatie tussen cores gaat via berichten in plaats van locks [R2]."),
        ("Eigen I/O-pad: ", "Redpanda schrijft met direct I/O en beheert zijn eigen cache, in plaats van te "
         "vertrouwen op de page cache van het besturingssysteem zoals Kafka [R1]."),
        ("Raft per partitie: ", "elke partitie is een Raft-groep. Een write is 'committed' als een meerderheid "
         "van de replica's hem heeft opgeslagen; bij uitval van de leader kiest de groep zelf een nieuwe "
         "leader na het verlopen van een verkiezingstimeout [R1][R3]."),
        ("Kafka-API-compatibel: ", "clients (librdkafka) en tools werken zonder aanpassingen, waardoor alleen de "
         "engine verandert en alle andere variabelen gelijk blijven [R1]."),
    ])
    doc.add_heading("2.2 Durability-semantiek vergeleken", 2)
    table(doc, ["Instelling", "Apache Kafka", "Redpanda"], [
        ["acks=1", "Leader schrijft naar page cache en bevestigt", "Leader bevestigt zonder op fsync of replicatie te wachten"],
        ["acks=all", "Alle ISR-replica's hebben het bericht (page cache), minimaal min.insync.replicas",
         "Meerderheid van de Raft-groep heeft het bericht én standaard een fsync uitgevoerd [R1]"],
        ["min.insync.replicas", "Instelbaar per topic", "Geen equivalent: het quorum is altijd de meerderheid (2 van 3)"],
        ["Gecrashte leader", "Controller fenced broker na broker.session.timeout.ms (standaard 9 s)",
         "Raft-verkiezing na het verlopen van de verkiezingstimeout (standaard enkele seconden of minder) [R1]"],
        ["Unclean leader election", "Instelbaar (uit)", "Niet van toepassing in Raft"],
    ], widths=[3.2, 6.9, 6.9])
    para(doc, "Onafhankelijk onderzoek (Jepsen, 2022) vond in een vroege Redpanda-versie problemen met "
              "durability en consistentie die daarna zijn opgelost [R4]. Dit onderstreept dat garanties "
              "empirisch geverifieerd moeten worden in plaats van aangenomen; precies wat de zero-data-loss "
              "audit in dit onderzoek doet.")

    # ------------------------------------------------------------------ 3
    doc.add_heading("3. Onderzoeksvragen & hypotheses", 1)
    doc.add_heading("3.1 Hoofdvraag", 2)
    para(doc, "In hoeverre veranderen de trade-offs tussen durability, P99-latency, throughput en resilience "
              "die in het hoofdonderzoek voor Apache Kafka zijn gemeten, wanneer dezelfde pipeline op Redpanda "
              "draait, en gelden de daaruit afgeleide ontwerprichtlijnen voor beide engines?")
    doc.add_heading("3.2 Deelvragen en hypotheses", 2)
    dvs = [
        ("RP-1 (theorie & architectuur)",
         "Welke architectuurverschillen tussen Redpanda en Kafka (Raft vs. ISR, fsync-gedrag, thread-per-core "
         "vs. JVM) zijn naar verwachting van invloed op durability, latency en failover?",
         "Het fsync-gedrag bij acks=all en de Raft-leaderverkiezing zijn de twee verschillen met de grootste "
         "meetbare impact; thread-per-core heeft vooral invloed op de stabiliteit van de tail-latency.",
         "Library: Literature study, Available product analysis, Best good and bad practices."),
        ("RP-2 (benchmark & durability impact, spiegel van DV3)",
         "Wat is op Redpanda de impact van acks=1 vs. acks=all en van producer micro-batching op de P99 "
         "tail-latency en throughput, vergeleken met Kafka?",
         "Bij lage belasting zijn de meerkosten van acks=all op Redpanda hoger dan op Kafka door de fsync per "
         "batch; bij pieklast zonder batching is de P99 van Redpanda lager en stabieler dan die van Kafka. "
         "Micro-batching (linger ≈ 5 ms) vangt op beide engines minimaal 30% van de meerkosten op bij pieklast.",
         "Lab: Component test, System test, Data analytics."),
        ("RP-3 (resilience & chaos engineering, spiegel van DV4)",
         "Hoe reageert Redpanda op een SIGKILL van de partition leader en op een gecrashte of OOM-gekilde "
         "consumer: hoe lang is de onderbreking en treedt er silent data loss op?",
         "Door Raft is de producer-stilstand bij een leader-crash korter dan bij Kafka (< 5 s tegen 9–14 s). "
         "Met acks=all treedt geen silent data loss op; aan consumer-kant is het gedrag gelijk aan Kafka "
         "(0 verlies, wel duplicaten).",
         "Lab: System test, Data analytics. Workshop: Root cause analysis."),
        ("RP-4 (consumer-architectuur, spiegel van DV2)",
         "Is het gedrag van de consumer-architecturen (sync, onbegrensd, begrensd + pause/resume) onder een "
         "trage downstream service onafhankelijk van de storage engine?",
         "Ja: de OOM-kills van de onbegrensde consumer en het begrensde geheugen van de begrensde consumer "
         "treden op beide engines identiek op, omdat ze door de client en niet door de broker bepaald worden.",
         "Lab: Component test. Workshop: Gap analysis."),
    ]
    for title, q, h, m in dvs:
        para(doc, title, bold_prefix="")
        doc.paragraphs[-1].runs[0].bold = True
        para(doc, q, bold_prefix="Vraag: ")
        para(doc, h, bold_prefix="Hypothese: ")
        para(doc, m, bold_prefix="Onderzoeksmethode: ")

    # ------------------------------------------------------------------ 4
    doc.add_heading("4. Architectuur, testmatrix & meetplan", 1)
    doc.add_heading("4.1 Testopstelling", 2)
    para(doc, "De opstelling is gelijk aan die van het hoofdonderzoek, met uitzondering van het cluster. "
              "Daardoor is de storage engine de enige onafhankelijke variabele.")
    table(doc, ["Onderdeel", "Kafka (baseline)", "Redpanda (dit onderzoek)"], [
        ["Cluster", "3× apache/kafka:3.9.1, KRaft", "3× redpandadata/redpanda:v24.2.7"],
        ["Compose-bestand", "Project/docker-compose.yml", "Project/docker-compose.redpanda.yml"],
        ["CPU per broker", "cores 0-3 / 4-7 / 8-11", "identiek, --smp 4"],
        ["Geheugen per broker", "JVM-heap 1 GB", "--memory 4G = 1 GB per core (minimum in production mode; Seastar beheert zelf geheugen en cache)"],
        ["Topic", "6 partities, RF=3", "identiek"],
        ["Tools", "streambench-image (producer, consumer, monitor, verify)", "identiek, ongewijzigd"],
        ["Resultaten", "Project/results/", "Project/results_redpanda/"],
        ["Bewust niet gebruikt", "–", "--mode dev-container (zet fsync uit, niet representatief)"],
    ], widths=[3.5, 6.5, 7])
    write_system_section(doc, H, 2, "4.2 Testsysteem")
    doc.add_heading("4.3 Testmatrix", 2)
    para(doc, "Identiek aan het hoofdonderzoek, zodat elke Redpanda-run een Kafka-tegenhanger heeft:")
    table(doc, ["Test", "Deelvraag", "Producer", "Consumer", "Storing", "Belasting / herhalingen"], [
        ["BM-01", "RP-2", "acks=1, linger=0", "bounded", "–", "1k / 5k / 20k ev/s + max, 3×"],
        ["BM-02", "RP-2", "acks=all, linger=0", "bounded", "–", "idem"],
        ["BM-03a/b", "RP-2", "acks=all, linger=5 / 10 ms", "bounded", "–", "idem"],
        ["BP-00/01/02", "RP-4", "acks=all, linger=5, 1 KB", "sync / unbounded / bounded", "+50 ms per batch", "6k ev/s, 2×"],
        ["CH-01", "RP-3", "acks=1", "bounded", "SIGKILL leader partitie 0", "100 / 3k ev/s, 3×"],
        ["CH-02", "RP-3", "acks=all, idempotent", "bounded", "SIGKILL leader partitie 0", "100 / 3k ev/s, 3×"],
        ["CH-03", "RP-3", "acks=all, idempotent", "bounded", "SIGKILL consumer", "100 / 3k ev/s, 2×"],
        ["CH-04", "RP-3", "acks=all, idempotent", "unbounded → bounded", "OOM-kill + herstel", "6k ev/s, 2×"],
    ], widths=[2, 1.6, 3.6, 3.3, 3.3, 3.2], font=8)
    doc.add_heading("4.4 Meetmetrics", 2)
    bullets(doc, [
        "Ack-latency P50/P99/P99.9 per bericht (producer) en end-to-end P99 (consumer).",
        "Throughput (behaald tempo en maximum bij onbegrensd tempo).",
        "Zero-data-loss audit: ge-ackte volgnummers vs. herlezen log vs. sink (silent loss, gaten, duplicaten).",
        "Producer-stilstand (hoogste ack-latency) en leaderwissel-tijd bij een SIGKILL.",
        "Consumer RSS, OOM-kills, consumer lag.",
        "Broker-CPU via docker stats (met de kanttekening uit §6).",
    ])

    doc.add_heading("4.5 Bevindingen tijdens het opzetten (healthcheck)", 2)
    para(doc, "Bij het opzetten van het cluster is, zonder tests uit te voeren, gecontroleerd of Redpanda in een "
              "representatieve configuratie draait. Dat leverde vier bevindingen op die al relevant zijn voor "
              "de onderzoeksvragen:")
    table(doc, ["#", "Bevinding", "Gevolg / maatregel"], [
        ["1", "Het officiële Docker-image staat standaard in developer_mode. rpk start Redpanda dan met "
              "--unsafe-bypass-fsync=true en --overprovisioned (zichtbaar in de opstartregel van het proces).",
         "Zonder ingrijpen zou Redpanda nooit fsyncen en zou elke durability-vergelijking met Kafka onjuist zijn. "
         "Vóór het starten wordt 'rpk redpanda mode production' uitgevoerd; de opstartregel bevat daarna geen "
         "fsync-bypass meer en write_caching_default=false."],
        ["2", "Seastar reserveert per core asynchronous-I/O-slots; 3 nodes × 4 cores overschreden fs.aio-max-nr "
              "(65.536) van de Docker Desktop-VM: de derde node startte niet ('Could not setup Async I/O').",
         "Opgelost met --max-networking-io-control-blocks=1000 (standaard 10.000), zonder de kernel-instelling "
         "van de VM te wijzigen. Bevestigt het risico uit hoofdstuk 6."],
        ["3", "In production mode eist Redpanda minimaal 1 GB geheugen per core ('Memory below recommended').",
         "--memory=4G per node (4 cores). Redpanda gebruikt daarmee meer vast geheugen dan Kafka (heap 1 GB), "
         "maar heeft geen page cache van het OS nodig."],
        ["4", "Redpanda accepteert min.insync.replicas bij het aanmaken van een topic zonder foutmelding, maar slaat "
              "de instelling niet op (niet zichtbaar in de topic-config).",
         "Bevestigt dat het Raft-quorum altijd de meerderheid is. CH-01 en CH-02 verschillen op Redpanda dus "
         "alleen in acks en idempotence. admin.py controleert dit nu bij elk topic en meldt 'GENEGEERD'."],
    ], widths=[0.7, 8, 8.3], font=8.5)
    para(doc, "Daarnaast toont de topic-config van Redpanda flush.ms=100 en flush.bytes=262144: bij acks=1 wordt "
              "data periodiek (per 100 ms of 256 KiB) naar schijf geschreven, bij acks=all vóór de bevestiging.")

    # ------------------------------------------------------------------ 5
    doc.add_heading("5. Resultaten", 1)
    if have:
        doc_compare.write_compare(doc, H, n="5", top=False)
    else:
        for sec, what in (("5.1 Resultaten RP-2: benchmark & durability impact", "testruns BM-01 t/m BM-03b"),
                          ("5.2 Resultaten RP-3: resilience & chaos engineering", "testruns CH-01 t/m CH-04"),
                          ("5.3 Resultaten RP-4: consumer-architectuur", "testruns BP-00 t/m BP-02")):
            doc.add_heading(sec, 2)
            placeholder(doc, what)
        doc.add_heading("5.4 Uitvoeren", 2)
        para(doc, "De opstelling staat klaar. Eerst het Kafka-cluster stoppen (beide clusters gebruiken dezelfde "
                  "cores en hetzelfde netwerk), dan:")
        code(doc,
             "cd Project\n"
             "python orchestrator/run_experiments.py up  --engine redpanda   # cluster starten + healthcheck\n"
             "python orchestrator/run_experiments.py all --engine redpanda   # volledige matrix (~90 min)\n"
             "RESULTS_DIR=results_redpanda python orchestrator/analyze.py    # Git Bash\n"
             "python orchestrator/compare_engines.py                         # Kafka vs. Redpanda\n"
             "python orchestrator/build_redpanda_doc.py                      # dit document, met resultaten\n"
             "python orchestrator/run_experiments.py down --engine redpanda")

    # ------------------------------------------------------------------ 6
    doc.add_heading("6. Risico-inventarisatie & beheersing", 1)
    table(doc, ["Risico", "Kans", "Impact", "Mitigatie"], [
        ["Seastar pollt actief: docker stats toont hoge CPU, ook zonder belasting", "Hoog", "Middel",
         "CPU-cijfers niet 1-op-1 vergelijken; een idle-meting als referentie meenemen."],
        ["Redpanda verwacht een getunede Linux-host (XFS, aio-limieten); Docker Desktop/WSL2 is dat niet", "Middel", "Hoog",
         "--check=false; afwijkingen documenteren; resultaten relatief (t.o.v. Kafka op dezelfde host) interpreteren."],
        ["Asynchronous I/O-limiet (fs.aio-max-nr) in de WSL2-VM te laag (opgetreden, zie §4.5)", "Opgetreden", "Hoog",
         "--max-networking-io-control-blocks=1000; healthcheck bij elke start van het cluster."],
        ["Standaardimage draait zonder fsync (developer_mode, opgetreden, zie §4.5)", "Opgetreden", "Hoog",
         "'rpk redpanda mode production' vóór het starten; opstartregel controleren op --unsafe-bypass-fsync."],
        ["fsync op een virtuele schijf gedraagt zich anders dan op bare metal", "Middel", "Middel",
         "Als beperking vermelden; herhalen op fysieke servers als vervolgstap."],
        ["Verschil in geheugenbudget (JVM-heap 1 GB + page cache vs. Seastar 4 GB)", "Middel", "Laag",
         "Expliciet vermelden; Seastar reserveert geheugen voor zijn eigen cache die Kafka in de page cache heeft."],
    ], widths=[6, 1.4, 1.5, 8.1])

    # ------------------------------------------------------------------ 7
    doc.add_heading("7. Synthese en conclusie", 1)
    if have:
        para(doc, "[In te vullen na bestudering van de resultaten in hoofdstuk 5: beantwoording per deelvraag, "
                  "evaluatie van de hypotheses en de vraag of de ontwerprichtlijnen uit het hoofdonderzoek "
                  "engine-onafhankelijk zijn.]")
    else:
        placeholder(doc, "conclusies volgen uit de resultaten")

    # ------------------------------------------------------------------ 8
    doc.add_heading("8. Eindproducten", 1)
    bullets(doc, [
        "Project/docker-compose.redpanda.yml en de engine-onafhankelijke orchestrator (--engine redpanda).",
        "Ruwe meetdata in Project/results_redpanda/ en de vergelijking in Project/results_compare/.",
        "Dit onderzoeksdocument met trade-off-tabellen per engine.",
    ])

    doc.add_heading("Bronnen", 1)
    for s in [
        "[R1] Redpanda Data. Redpanda Documentation – Architecture, Data durability en Kafka compatibility. https://docs.redpanda.com/",
        "[R2] ScyllaDB. Seastar – high-performance server application framework. https://seastar.io/",
        "[R3] Ongaro, D., & Ousterhout, J. (2014). In Search of an Understandable Consensus Algorithm (Raft). "
        "USENIX Annual Technical Conference.",
        "[R4] Kingsbury, K. (2022). Jepsen: Redpanda 21.10.1. https://jepsen.io/analyses/redpanda-21.10.1",
        "[R5] Apache Software Foundation. Apache Kafka Documentation. https://kafka.apache.org/documentation/",
        "[R6] Dingemans, F. (2026). Uitwerking deelvragen 2, 3 en 4 (Kafka-baseline). Fontys ICT S6.",
    ]:
        p = para(doc, s)
        for r in p.runs:
            r.font.size = Pt(9)

    doc.save(OUT)
    print("geschreven:", OUT, "(met resultaten)" if have else "(plan, zonder resultaten)")


if __name__ == "__main__":
    main()
