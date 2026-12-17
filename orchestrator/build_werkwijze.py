# -*- coding: utf-8 -*-
"""Genereert 'Werkwijze en uitvoering.docx': een volledig verslag van alle stappen,
commando's, ontwerpkeuzes en opgeloste problemen bij de uitwerking van DV2-DV4."""
import glob
import json
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from docx.shared import Pt  # noqa: E402

from docx_helpers import bullets, code, new_document, para, table  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(ROOT, "results")
OUT = os.path.join(os.path.dirname(ROOT), "Werkwijze en uitvoering (DV2-4).docx")


def run_stats():
    stamps, count = [], {}
    for m in glob.glob(os.path.join(RES, "**", "meta.json"), recursive=True):
        with open(m) as f:
            j = json.load(f)
        stamps.append(j["timestamp"])
        suite = os.path.relpath(m, RES).split(os.sep)[0]
        count[suite] = count.get(suite, 0) + 1
    stamps.sort()
    return count, (stamps[0][:16].replace("T", " ") if stamps else "–"), (stamps[-1][:16].replace("T", " ") if stamps else "–")


def main():
    doc = new_document()
    count, first, last = run_stats()

    doc.add_heading("Werkwijze en uitvoering – deelvragen 2, 3 en 4", 0)
    para(doc, "Volledig verslag van alle stappen, commando's, ontwerpkeuzes en problemen bij het uitwerken van "
              "deelvraag 2, 3 en 4 van het onderzoek 'Validatie van Zero-Data-Loss en Backpressure "
              "Strategieën in een High-Throughput Event Streaming Pipeline'.")
    para(doc, "08-11-2026", bold_prefix="Datum: ")
    para(doc, "Uitwerking deelvragen 2-4.docx bevat de inhoudelijke resultaten en conclusies. Dit document "
              "beschrijft hoe die tot stand zijn gekomen, zodat elke stap te controleren en te herhalen is.",
         bold_prefix="Relatie met andere documenten: ")

    # --------------------------------------------------------------- 0 overzicht
    doc.add_heading("0. Overzicht van de stappen", 1)
    table(doc, ["#", "Stap", "Resultaat"], [
        ["1", "Onderzoeksplan en feedback lezen en analyseren", "Scope en randvoorwaarden voor DV2–DV4"],
        ["2", "Ontwikkelomgeving controleren en voorbereiden", "Docker draait, Python-libraries geïnstalleerd, images gedownload"],
        ["3", "Testopstelling ontwerpen", "Architectuur + testmatrix (incl. afwijkingen)"],
        ["4", "Code schrijven (Project/)", "docker-compose.yml, 6 tools, orchestrator, analyse"],
        ["5", "Smoke-test en debuggen", "4 problemen gevonden en opgelost"],
        ["6", "Volledige testmatrix draaien", f"{sum(count.values())} runs ({first} – {last})"],
        ["7", "Extra test CH-04 (OOM + herstel)", "Audit op dataverlies na OOM-kill"],
        ["8", "Analyse en grafieken", "results/summary.json + results/figures/*.png"],
        ["9", "Documenten genereren", "Uitwerking deelvragen 2-4.docx + dit document"],
    ], widths=[0.8, 7, 9])
    para(doc, "Belangrijke randvoorwaarde: het originele document Onderzoek.docx is op geen enkel moment "
              "geopend om te schrijven. Het is alleen gelezen (uitgepakt in het geheugen); alle output staat "
              "in nieuwe bestanden.", bold_prefix="Let op: ")

    # --------------------------------------------------------------- 1
    doc.add_heading("1. Analyse van het onderzoeksplan en de feedback", 1)
    para(doc, "Eerst is de inhoud van de map IE bekeken en zijn de bronbestanden gelezen:")
    code(doc, 'cd "C:/Users/mail/School/Fontys/S6/IE"\nls -la\nls -la Project')
    para(doc, "Een .docx-bestand is een zip-archief met XML. De tekst is read-only uitgelezen met een kort "
              "Python-script (er wordt niets teruggeschreven):")
    code(doc,
         "python -c \"\nimport zipfile,re\n"
         "z=zipfile.ZipFile('Onderzoek.docx'); x=z.read('word/document.xml').decode('utf8')\n"
         "for p in re.findall(r'<w:p[ >].*?</w:p>',x,re.S):\n"
         "    st=re.search(r'<w:pStyle w:val=\\\"([^\\\"]+)\\\"',p)\n"
         "    t=''.join(re.findall(r'<w:t[^>]*>([^<]*)</w:t>',p))\n"
         "    if t.strip(): print(('['+st.group(1)+'] ' if st else '')+t)\"\n"
         "cat \"Feedback Patric 02-10-26.txt\"")
    para(doc, "Daarnaast is de screenshot 'Feedpulse 02-10-26.png' bekeken. Conclusies uit deze analyse:")
    bullets(doc, [
        "DV2 (consumer-architectuur), DV3 (acks & micro-batching) en DV4 (chaos) vragen om een werkend "
        "prototype en metingen; DV1 was al theoretisch uitgewerkt.",
        "Feedback Patric: 10k events/s loslaten; DV3 moet de latency tussen acks-niveaus meten; faalscenario's "
        "mogen ook op 100 events/s; DV4 hoeft niet aangepast te worden.",
        "Feedback Sander: experiment klein en concreet houden, bewijzen dat een concreet probleem opgelost wordt.",
        "Testmatrix (§4.3 van het plan) en scenario A/B (§5) vormen het uitgangspunt.",
        "Gevonden inconsistentie: CH-01 heet 'resilientie bij lage durability' maar staat op acks=all. "
        "Uitgevoerd als acks=1 + min.insync.replicas=1.",
    ])

    # --------------------------------------------------------------- 2
    doc.add_heading("2. Ontwikkelomgeving voorbereiden", 1)
    para(doc, "Controle van beschikbare tools (Git Bash op Windows 11):")
    code(doc,
         "docker version --format '{{.Server.Version}}'   # gaf fout: Docker Desktop draaide nog niet\n"
         "docker compose version                           # v2.40.2-desktop.1\n"
         "python --version                                 # Python 3.10.6\n"
         "java -version                                    # 21.0.4 (niet nodig, Kafka draait in Docker)")
    para(doc, "Docker Desktop gestart (PowerShell) en het totale RAM gecontroleerd (31,8 GB):")
    code(doc,
         'Start-Process "C:\\Program Files\\Docker\\Docker\\Docker Desktop.exe"\n'
         "(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory/1GB")
    para(doc, "Python-libraries op de host (voor analyse en documentgeneratie) en wachten tot Docker klaar is:")
    code(doc,
         "python -m pip install confluent-kafka python-docx matplotlib numpy\n"
         "for i in $(seq 1 30); do docker info >/dev/null 2>&1 && echo up && break; sleep 4; done")
    para(doc, "Hardware- en softwaregegevens van het testsysteem opgevraagd (voor §2.1):")
    code(doc,
         "# PowerShell\n"
         "Get-CimInstance Win32_Processor        # CPU-model, cores, threads\n"
         "Get-CimInstance Win32_PhysicalMemory   # RAM-modules\n"
         "Get-CimInstance Win32_OperatingSystem  # Windows-versie\n"
         "Get-CimInstance Win32_ComputerSystem   # fabrikant/model\n"
         "Get-PhysicalDisk                       # SSD-type en bus\n"
         "wsl --version                          # WSL- en kernelversie\n"
         "# Bash\n"
         "docker version; docker info\n"
         "docker exec kafka1 bash -c 'java -version; df -h /var/lib/kafka/data'\n"
         "docker run --rm streambench python -c \"import confluent_kafka as c; print(c.version(), c.libversion())\"")
    from system_info import write_system_section
    write_system_section(doc, dict(table=table, para=para, bullets=bullets), 2, "2.1 Testsysteem")
    para(doc, "Resources van de Docker-VM en images downloaden:")
    code(doc,
         "docker info --format 'NCPU={{.NCPU}} Mem={{.MemTotal}} Kernel={{.KernelVersion}}'\n"
         "#   NCPU=24  Mem=16 GB  Kernel=6.18.54.1-microsoft-standard-WSL2\n"
         "docker pull apache/kafka:3.9.1\n"
         "docker pull python:3.12-slim")

    # --------------------------------------------------------------- 3
    doc.add_heading("3. Ontwerp van de testopstelling", 1)
    table(doc, ["Beslissing", "Gekozen", "Waarom"], [
        ["Streaming engine", "Apache Kafka 3.9.1 (KRaft)", "Referentie-implementatie uit het theoretisch kader; officieel image."],
        ["Clustergrootte", "3 nodes, elk broker + controller", "Conform §4.1; minimum voor RF=3 en min.insync.replicas=2."],
        ["Client-taal", "Python + confluent-kafka (librdkafka)", "Snel te ontwikkelen; de netwerk/batching-logica zit in librdkafka (C), "
                                                                 "dus de acks/linger-instellingen gedragen zich als in productie."],
        ["Waar draaien tools", "In containers op hetzelfde Docker-netwerk", "Geen port-forwarding van Windows in het meetpad; zelfde klok voor e2e-latency."],
        ["CPU-isolatie", "kafka1: 0-3, kafka2: 4-7, kafka3: 8-11, tools: 12-23", "Mitigatie risico 'hardware bottleneck op test-host'."],
        ["OOM zichtbaar maken", "--memory 256m op de consumer-container", "Linux OOM-killer grijpt dan echt in; meetbaar via docker inspect."],
        ["Data-integriteit", "volgnummer per stream + CRC32-checksum", "Gaten, duplicaten en corruptie zijn exact te tellen."],
        ["Herhaalbaarheid", "Alles via run_experiments.py; runs hervatbaar", "Elke run identiek; een afgebroken matrix gaat verder waar hij was."],
    ], widths=[3.2, 5.3, 8.5])

    # --------------------------------------------------------------- 4
    doc.add_heading("4. Gebouwde bestanden", 1)
    table(doc, ["Bestand", "Functie", "Belangrijkste details"], [
        ["docker-compose.yml", "3-node Kafka-cluster",
         "KRaft-quorum 1@kafka1,2@kafka2,3@kafka3; interne listener :19092, externe localhost:9092/9192/9292; "
         "default RF=3, min.insync.replicas=2, unclean leader election uit, heap 1 GB, cpuset per broker."],
        ["tools/Dockerfile", "Image 'streambench'", "python:3.12-slim + confluent-kafka 2.6.1; bevat alle tools."],
        ["tools/common.py", "Gedeelde code", "make_event()/parse_event() (financieel event + seq + checksum), percentielen, RSS-meting."],
        ["tools/producer.py", "Load generator",
         "Vast tempo (of onbegrensd), parameters acks/linger/idempotence/payload; meet ack-latency per bericht; "
         "acked.txt met alle bevestigde volgnummers; per-seconde tijdlijn."],
        ["tools/consumer.py", "Consumer-prototype (DV2)",
         "Modes bounded (worker per partitie + pause/resume), unbounded, sync; handmatige commits van verwerkte offsets; "
         "sink.txt als doelopslag; consumer_ts.csv met RSS/queue/latency per seconde."],
        ["tools/monitor.py", "Lag & leader-monitor", "Consumer lag per partitie (AdminClient list_offsets + group offsets) en leader/ISR-wijzigingen (250 ms)."],
        ["tools/verify.py", "Zero-data-loss audit", "Vergelijkt acked.txt, het herlezen topic en sink.txt: silent loss, gaten, duplicaten."],
        ["tools/admin.py", "Topicbeheer", "Topic aanmaken met min.insync.replicas, wachten tot ISR volledig is; leader opvragen."],
        ["orchestrator/run_experiments.py", "Testmatrix uitvoeren", "Suites dv3, bp, chaos, oom; start/stopt containers, voert SIGKILLs uit."],
        ["orchestrator/analyze.py", "Analyse", "Aggregatie (mediaan/min/max over herhalingen), failover-tijd, grafieken."],
        ["orchestrator/build_doc.py (+ doc_text.py, doc_results.py, docx_helpers.py)", "Documentgeneratie",
         "Bouwt 'Uitwerking deelvragen 2-4.docx' rechtstreeks uit summary.json, zodat cijfers niet overgetypt worden."],
        ["orchestrator/build_werkwijze.py", "Dit document", "–"],
        ["README.md", "Handleiding project", "Structuur, commando's, testmatrix."],
    ], widths=[4.2, 3.3, 9.5])
    doc.add_heading("4.1 Cluster starten en image bouwen", 2)
    code(doc,
         'cd "C:/Users/mail/School/Fontys/S6/IE/Project"\n'
         "docker compose up -d\n"
         "python orchestrator/run_experiments.py build      # = docker build -q -t streambench tools/\n"
         "docker ps --format '{{.Names}} {{.Status}}'\n"
         "docker logs kafka1 2>&1 | grep -iE \"error|Kafka Server started\"")

    # --------------------------------------------------------------- 5
    doc.add_heading("5. Smoke-test en opgeloste problemen", 1)
    para(doc, "Voor de echte metingen is een verkorte versie van alle suites gedraaid (korte duur, 1 herhaling, "
              "output naar results_smoke/):")
    code(doc, "python orchestrator/run_experiments.py all --quick")
    table(doc, ["#", "Probleem", "Oorzaak", "Oplossing"], [
        ["1", "Producer crashte met 'Unknown topic' direct na het opnieuw aanmaken van topic 'bench'.",
         "Race condition: topic verwijderen + direct opnieuw aanmaken met dezelfde naam; de client zag nog "
         "de verwijder-metadata.",
         "Elke run krijgt een uniek topic (bv. bench-1794160325714); het vorige topic wordt pas daarna opgeruimd."],
        ["2", "End-to-end latency P50 was ~52 ms terwijl de ack-latency < 1 ms was.",
         "consumer.consume(500, timeout=0.1) wacht tot er 500 berichten zijn óf 100 ms verstreken is: kunstmatige batching-vertraging.",
         "poll(0.1) (keert terug bij het eerste bericht) gevolgd door een niet-blokkerende consume(499, timeout=0)."],
        ["3", "Eén run had een P99 van 934 ms door de eerste berichten.",
         "Opstarteffecten: connecties opbouwen, metadata ophalen.",
         "Opwarmperiode van 3 s die niet meetelt in de percentielen (producer en consumer)."],
        ["4", "Losse uitschieters (één stall van ~450 ms in een verder rustige run) domineren de P99.",
         "Incidentele hapering van de testomgeving (WSL2-VM / Python-proces), geen eigenschap van de configuratie.",
         "Elke configuratie 3× herhaald; rapportage met mediaan en min–max in plaats van gemiddelde."],
        ["5", "Grafiek van chaos-tijdlijn trok lijnen door seconden zonder acks heen.",
         "Seconden zonder enige ack ontbraken in de tijdlijn.",
         "Ontbrekende seconden expliciet als 0 acks opgenomen."],
    ], widths=[0.7, 4.5, 5.5, 6.3])
    para(doc, "De smoke-test bevestigde daarna dat alle meetketens werken: backpressure-metingen (RSS, lag), "
              "leader-failover (~8,4 s), zero-data-loss audit (0 verloren) en de consumer-kill (0 verloren, "
              "602 duplicaten = verwacht at-least-once-gedrag).")

    # --------------------------------------------------------------- 6
    doc.add_heading("6. Volledige testmatrix", 1)
    code(doc, "python orchestrator/run_experiments.py all 2>&1 | grep -v \"^%\" > results_run.log")
    para(doc, f"Uitgevoerde runs per suite: " + ", ".join(f"{k}: {v}" for k, v in sorted(count.items())) +
         f". Eerste run gestart {first}, laatste {last}.")
    doc.add_heading("6.1 Wat de orchestrator per DV3-run doet (BM-01 … BM-03b)", 2)
    bullets(doc, [
        "Controleren dat alle 3 brokers draaien (docker inspect / docker start).",
        "Nieuw topic: 6 partities, RF=3, min.insync.replicas=2 (admin.py create).",
        "Consumer-container starten (bounded, zonder vertraging, stopt na 5 s zonder berichten).",
        "6 s wachten tot de consumer zijn partities heeft gekregen.",
        "docker stats-sampler starten voor CPU/RAM van de brokers.",
        "Producer-container 30 s laten draaien met het gevraagde tempo, acks en linger.",
        "Wachten op de consumer, resultaten (producer.json, consumer.json, docker_stats.csv) staan in results/dv3/.",
    ])
    code(doc,
         "# voorbeeld van één producer-aanroep zoals de orchestrator die uitvoert\n"
         "docker run --rm --network streamnet --cpuset-cpus 12-23 -v <Project>/results:/results streambench \\\n"
         "  python producer.py --topic bench-<id> --rate 5000 --duration 30 --acks all --linger 5 \\\n"
         "  --out /results/dv3/BM-03a/rate5000_rep1")
    para(doc, "Volgorde: herhaling → tempo → configuratie, zodat langzame drift van de omgeving over alle "
              "configuraties gelijk verdeeld wordt. Daarna per configuratie 3× een onbegrensde run van 20 s "
              "voor de maximale throughput.")
    doc.add_heading("6.2 Wat de orchestrator per BP-run doet (BP-00 / 01 / 02)", 2)
    bullets(doc, [
        "Nieuw topic 'bp' (6 partities).",
        "Consumer-container met --memory 256m --memory-swap 256m, mode sync/unbounded/bounded, "
        "--delay-ms 50 --batch 20 (Scenario A).",
        "monitor.py voor lag.",
        "Producer 120 s op 6.000 ev/s met 1 KB extra payload, acks=all, linger=5.",
        "docker wait + docker inspect → OOMKilled en exit code in result.json.",
    ])
    code(doc,
         "docker run -d --name cons-bp --network streamnet --cpuset-cpus 12-23 --memory 256m --memory-swap 256m \\\n"
         "  -v <Project>/results:/results streambench python consumer.py --topic bp-<id> --group g-... \\\n"
         "  --mode unbounded --delay-ms 50 --batch 20 --out /results/bp/BP-01/rep1\n"
         "docker inspect cons-bp     # State.OOMKilled")
    doc.add_heading("6.3 Wat de orchestrator per chaos-run doet (CH-01 / 02 / 03)", 2)
    bullets(doc, [
        "Nieuw topic met min.insync.replicas = 1 (CH-01) of 2 (CH-02/03).",
        "Consumer (bounded, schrijft sink.txt) en monitor (250 ms) starten.",
        "Producer 60 s op 100 of 3.000 ev/s met --ack-log (acked.txt); CH-02/03 met idempotence.",
        "Na 20 s: leader van partitie 0 opvragen en die broker hard stoppen (CH-01/02) of de consumer "
        "hard stoppen (CH-03).",
        "Na 40 s: broker herstarten (CH-01/02) / na 5 s een nieuwe consumer in dezelfde groep (CH-03).",
        "Wachten tot alles klaar is, 15 s wachten zodat de herstarte broker bijloopt (log truncation).",
        "verify.py: acked.txt vs. herlezen topic vs. sink.txt → verify.json.",
    ])
    code(doc,
         "docker run --rm --network streamnet streambench python admin.py leader chaos-<id> 0   # bv. 2\n"
         "docker kill --signal SIGKILL kafka2\n"
         "docker inspect kafka2        # State.FinishedAt = moment van de kill\n"
         "docker start kafka2\n"
         "docker run --rm --network streamnet -v <Project>/results:/results streambench \\\n"
         "  python verify.py --topic chaos-<id> --dir /results/chaos/CH-02/rate3000_rep1 \\\n"
         "  --sinks /results/chaos/CH-02/rate3000_rep1/sink.txt")

    # --------------------------------------------------------------- 7
    doc.add_heading("7. Extra test CH-04: OOM-kill, herstel en audit", 1)
    para(doc, "Tijdens het draaien van de matrix bleek dat de BP-runs wel laten zien dát een onbegrensde "
              "consumer door de OOM-killer gestopt wordt, maar niet aantonen of daarbij data verloren gaat "
              "(de vraag van DV4). Daarom is een extra suite toegevoegd die na de OOM-kill een herstel-consumer "
              "(bounded, zonder vertraging, zelfde consumer group) start en daarna de volledige audit draait.")
    code(doc, "python orchestrator/run_experiments.py oom")

    # --------------------------------------------------------------- 8
    doc.add_heading("8. Analyse", 1)
    code(doc, "python orchestrator/analyze.py")
    bullets(doc, [
        "Leest alle producer.json / consumer.json / *.csv / verify.json uit results/.",
        "DV3: per configuratie en tempo de mediaan, min en max over 3 herhalingen van ack-latency P50/P99/P99.9, "
        "e2e-latency, throughput en broker-CPU; berekent het '% P99-herstel' van micro-batching: "
        "(P99_BM02 − P99_BM03) / (P99_BM02 − P99_BM01) × 100%.",
        "BP: max RSS, OOM, max lag, verwerkingssnelheid in de laatste 60 s, rebalances, pause-events.",
        "Chaos: failover-tijd uit leaders.csv t.o.v. het kill-moment, silent data loss, gaten, duplicaten, max ack-latency.",
        "Schrijft results/summary.json en de grafieken in results/figures/.",
    ])

    # --------------------------------------------------------------- 9
    doc.add_heading("9. Documenten genereren", 1)
    code(doc, "python orchestrator/build_doc.py         # -> IE/Uitwerking deelvragen 2-4.docx\n"
              "python orchestrator/build_werkwijze.py   # -> IE/Werkwijze en uitvoering (DV2-4).docx")
    para(doc, "Beide documenten worden gegenereerd met python-docx uit de meetdata, zodat getallen in tabellen "
              "altijd overeenkomen met de ruwe resultaten. Na een nieuwe meting zijn ze met dezelfde commando's opnieuw te maken.")

    # --------------------------------------------------------------- 10
    doc.add_heading("10. Volledige configuratie", 1)
    table(doc, ["Instelling", "Waarde", "Waar"], [
        ["Kafka image", "apache/kafka:3.9.1", "docker-compose.yml"],
        ["Broker heap", "-Xms1g -Xmx1g", "docker-compose.yml"],
        ["default RF / min.insync.replicas", "3 / 2 (per test overschreven op topicniveau)", "docker-compose.yml / admin.py"],
        ["unclean.leader.election.enable", "false", "docker-compose.yml"],
        ["Partities per topic", "6", "run_experiments.py"],
        ["Producer message.timeout.ms", "120000", "producer.py"],
        ["Producer queue.buffering.max.messages", "1.000.000", "producer.py"],
        ["Consumer enable.auto.commit", "false (handmatig, alleen verwerkte offsets)", "consumer.py"],
        ["Consumer queued.max.messages.kbytes", "16384 (16 MB prefetch)", "consumer.py"],
        ["Consumer session.timeout.ms / max.poll.interval.ms", "10000 / 30000", "consumer.py"],
        ["Bounded: high / low watermark", "2.000 / 500 berichten per partitie (DV3: 20.000 / 5.000)", "run_experiments.py"],
        ["Scenario A", "+50 ms per batch van 20; producer 6.000 ev/s; 1 KB payload; 256 MB limiet", "run_experiments.py"],
        ["Scenario B", "SIGKILL leader partitie 0 op t=20 s, herstart t=40 s, 100 en 3.000 ev/s", "run_experiments.py"],
        ["DV3-tempo's", "1.000, 5.000, 20.000 ev/s (30 s) + onbegrensd (20 s), 3 herhalingen", "run_experiments.py"],
        ["Opwarmperiode", "3 s niet meegeteld in latency-percentielen", "producer.py / consumer.py"],
    ], widths=[6, 7, 4])

    # --------------------------------------------------------------- 11
    doc.add_heading("11. Beperkingen van de uitvoering", 1)
    bullets(doc, [
        "Alles draait op één fysieke machine (Docker Desktop/WSL2). Netwerk-latency tussen brokers is daardoor "
        "veel lager dan tussen echte servers; het verschil tussen acks=1 en acks=all zal in een echt netwerk groter zijn.",
        "Een SIGKILL stopt alleen het proces; de page cache van de VM blijft bestaan. Een volledige stroomuitval "
        "(waarbij niet-ge-fsyncte data verdwijnt) is niet gesimuleerd.",
        "De producer is een open-loop load generator met een vast tempo. Als hij achterloopt worden berichten "
        "later verstuurd en meet de ack-latency de wachttijd vóór produce() niet mee (coordinated omission [Tene]). "
        "Bij de gebruikte tempo's liep de producer niet achter (behaalde throughput = doeltempo).",
        "Python-consumers hebben een hogere overhead per bericht dan Java/Go-clients; absolute verwerkingssnelheden "
        "zijn daarom niet één-op-één over te zetten, de relatieve verschillen tussen ontwerpen wel.",
        "Kafka is de enige onderzochte engine; Redpanda/WarpStream/AutoMQ uit het theoretisch kader zijn niet gebenchmarkt.",
    ])

    # --------------------------------------------------------------- 12
    doc.add_heading("12. Opruimen", 1)
    code(doc, "docker compose down          # cluster stoppen en containers verwijderen\n"
              "docker image rm streambench  # optioneel: tool-image verwijderen")

    # --------------------------------------------------------------- 13
    doc.add_heading("13. Voorbereiding tweede engine: Redpanda", 1)
    para(doc, "Naar aanleiding van de vraag of het onderzoek ook andere storage engines omvat (het theoretisch "
              "kader noemt Kafka, Redpanda, WarpStream en AutoMQ) is de opstelling geschikt gemaakt voor Redpanda. "
              "WarpStream en AutoMQ draaien op cloud-objectopslag en zijn niet eerlijk op deze machine te vergelijken. "
              "De Redpanda-tests zijn op verzoek nog NIET uitgevoerd; alleen het cluster is opgezet en gecontroleerd. "
              "Er is een apart onderzoeksdocument gemaakt: 'Onderzoek Redpanda.docx'.")
    doc.add_heading("13.1 Gemaakte en aangepaste bestanden", 2)
    table(doc, ["Bestand", "Wijziging"], [
        ["docker-compose.redpanda.yml", "Nieuw: 3-node Redpanda v24.2.7, zelfde cpusets als Kafka, eigen poorten (29092/29192/29292)."],
        ["orchestrator/run_experiments.py", "Optie --engine kafka|redpanda; commando's up/down met healthcheck; BOOTSTRAP wordt "
                                            "aan elke tool-container meegegeven; leader → container via hostnaam (Redpanda "
                                            "nummert nodes 0-2, Kafka 1-3); resultaten naar results_redpanda/; weigert te "
                                            "starten als het andere cluster nog draait."],
        ["tools/admin.py", "Nieuwe commando's leaderhost en brokers; controleert na het aanmaken of "
                           "min.insync.replicas echt is opgeslagen."],
        ["orchestrator/compare_engines.py", "Nieuw: vergelijkt results/ en results_redpanda/ → results_compare/ (json + grafieken)."],
        ["orchestrator/doc_compare.py", "Nieuw: vergelijkingshoofdstuk (tabellen/figuren uit compare.json)."],
        ["orchestrator/build_redpanda_doc.py", "Nieuw: genereert 'Onderzoek Redpanda.docx' (plan; resultaten zodra beschikbaar)."],
    ], widths=[5, 12])
    doc.add_heading("13.2 Healthcheck en gevonden problemen", 2)
    code(doc,
         "docker pull docker.redpanda.com/redpandadata/redpanda:v24.2.7\n"
         "python orchestrator/run_experiments.py down --engine kafka\n"
         "python orchestrator/run_experiments.py up --engine redpanda\n"
         "docker logs rp2 | grep -iE \"error|aio\"                    # oorzaak crash rp2\n"
         "docker logs rp1 | grep /opt/redpanda/bin/redpanda           # werkelijke opstartflags\n"
         "docker exec rp1 rpk cluster config get write_caching_default\n"
         "docker exec rp1 rpk cluster health\n"
         "docker run --rm --network streamnet -e BOOTSTRAP=rp1:19092,rp2:19092,rp3:19092 streambench \\\n"
         "  python admin.py create hc 6 3 2                          # topic + min.insync.replicas-controle\n"
         "docker exec rp1 rpk topic describe hc -c                    # min.insync.replicas ontbreekt\n"
         "python orchestrator/run_experiments.py down --engine redpanda")
    table(doc, ["#", "Probleem", "Oorzaak", "Oplossing"], [
        ["1", "Node rp2 stopte direct na het starten.",
         "'Could not setup Async I/O': 3 nodes × 4 Seastar-cores vroegen meer AIO-slots dan fs.aio-max-nr (65.536) van de VM.",
         "--max-networking-io-control-blocks=1000 in plaats van de kernel-instelling van de VM te wijzigen."],
        ["2", "Opstartregel bevatte --unsafe-bypass-fsync=true --overprovisioned.",
         "Het image staat standaard in developer_mode; rpk voegt die vlaggen dan zelf toe.",
         "Entrypoint: 'rpk redpanda mode production' vóór 'rpk redpanda start'."],
        ["3", "Na production mode: 'Memory below recommended'.", "Production mode eist ≥ 1 GB per core.",
         "--memory=4G per node."],
        ["4", "min.insync.replicas leek geaccepteerd, maar stond niet in de topic-config.",
         "Redpanda negeert de instelling: het Raft-quorum is altijd de meerderheid.",
         "admin.py verifieert de instelling en meldt 'GENEGEERD'; vastgelegd in het onderzoeksdocument."],
        ["5", "Na de admin.py-aanpassing gaf Kafka 'Unknown topic' bij het opvragen van de config.",
         "De config werd direct na het aanmaken opgevraagd, voordat alle brokers het topic kenden.",
         "Controle verplaatst naar na de wachtlus, met retries. Opnieuw getest op Kafka én Redpanda."],
    ], widths=[0.7, 4.3, 6, 6])
    para(doc, "Resultaat: beide clusters starten gezond, topics worden aangemaakt en de leader wordt correct aan een "
              "container gekoppeld. Beide clusters zijn daarna weer gestopt. De Kafka-resultaten in results/ zijn "
              "niet gewijzigd.")
    doc.save(OUT)
    print("geschreven:", OUT)


if __name__ == "__main__":
    main()
