# Streaming Lab – Zero-Data-Loss & Backpressure (deelvraag 2, 3 en 4)

Reproduceerbare testopstelling voor het onderzoek *"Validatie van Zero-Data-Loss en
Backpressure Strategieën in een High-Throughput Event Streaming Pipeline"*.

## Opbouw

```
Project/
├─ docker-compose.yml          3-node Apache Kafka 3.9.1 cluster (KRaft), elke broker eigen CPU-cores
├─ docker-compose.redpanda.yml 3-node Redpanda v24.2.7 cluster (zelfde CPU-verdeling)
├─ tools/                      code die in containers draait (image "streambench")
│  ├─ producer.py              load generator: vast tempo, ack-latency meting, ack-log voor audit
│  ├─ consumer.py              consumer-architectuur: modes bounded / unbounded / sync
│  ├─ monitor.py               consumer lag + partition-leaderschap (failover-tijd)
│  ├─ verify.py                zero-data-loss audit (acks vs. message log vs. sink)
│  ├─ admin.py                 topic aanmaken / verwijderen / leader opvragen
│  └─ common.py                payload (financieel event + volgnummer + checksum), percentielen
└─ orchestrator/
   ├─ run_experiments.py       voert testmatrix uit (dv3 | bp | chaos | all)
   ├─ analyze.py               maakt <results>/summary.json + <results>/figures/*.png
   ├─ compare_engines.py       vergelijkt Kafka en Redpanda -> results_compare/
   ├─ system_info.py           legt hardware- en softwareversies vast
   └─ build_*.py, doc_*.py     genereren de Word-rapporten uit de meetdata
```

De meetdata (`results*/`) en logs staan niet in deze repository; ze worden lokaal
aangemaakt door `run_experiments.py`.

## Testsysteem

Alle metingen zijn gedaan op één desktop-pc:

| Onderdeel | Specificatie |
|---|---|
| CPU | Intel Core i7-13700KF – 16 cores (8P + 8E), 24 threads |
| RAM | 32 GB |
| Opslag | Kingston KC3000 2 TB NVMe SSD |
| Moederbord | Gigabyte Z790 GAMING X AX |
| OS | Windows 11 Pro 10.0.26200, WSL 3.0.3 (kernel 6.18.54.1) |
| Docker | Docker Desktop, Engine 28.5.1, VM: 24 vCPU / 16 GB |
| Kafka | apache/kafka:3.9.1 (OpenJDK 21.0.7), heap 1 GB per broker |
| Client | Python 3.12.16, confluent-kafka 2.6.1 / librdkafka 2.6.1 |

CPU-verdeling (cpuset binnen de Docker-VM): kafka1 0-3, kafka2 4-7, kafka3 8-11, tools 12-23.

## Uitvoeren

Vereist: Docker Desktop (≥ 16 GB RAM voor de VM), Python 3.10+ met `matplotlib`.

```bash
docker compose up -d                                   # cluster starten
python orchestrator/run_experiments.py all             # volledige matrix (~80 min)
python orchestrator/run_experiments.py all --quick     # smoke-test (~10 min) -> results_smoke/
python orchestrator/analyze.py                         # grafieken + samenvatting
docker compose down                                    # opruimen
```

Runs die al een resultaat hebben worden overgeslagen, dus een afgebroken run kan
eenvoudig hervat worden.

## Tweede engine: Redpanda

Dezelfde testmatrix kan op een 3-node Redpanda-cluster draaien (`docker-compose.redpanda.yml`,
Redpanda v24.2.7). Tools zijn identiek; alleen het cluster en de resultatenmap verschillen.
Beide clusters gebruiken dezelfde cores en hetzelfde netwerk: draai er altijd maar één tegelijk.

```bash
python orchestrator/run_experiments.py down --engine kafka       # Kafka stoppen
python orchestrator/run_experiments.py up   --engine redpanda    # Redpanda starten + healthcheck
python orchestrator/run_experiments.py all  --engine redpanda    # matrix (~90 min) -> results_redpanda/
RESULTS_DIR=results_redpanda python orchestrator/analyze.py
python orchestrator/compare_engines.py                           # -> results_compare/
python orchestrator/build_redpanda_doc.py                        # -> ../Onderzoek Redpanda.docx
python orchestrator/run_experiments.py down --engine redpanda
```

Aanpassingen t.o.v. het standaard Redpanda-image (gevonden bij de healthcheck):

1. `rpk redpanda mode production` vóór het starten: het image staat in developer_mode en start
   anders met `--unsafe-bypass-fsync=true` (geen fsync = geen eerlijke durability-vergelijking).
2. `--max-networking-io-control-blocks=1000`: anders past 3 × 4 Seastar-cores niet binnen
   `fs.aio-max-nr` van de Docker Desktop-VM.
3. `--memory=4G` per node: production mode eist 1 GB per core.
4. Redpanda accepteert `min.insync.replicas` maar negeert hem (Raft-quorum = meerderheid);
   `admin.py` meldt dit bij elk topic.

## Testmatrix

| Test   | DV | Producer                         | Consumer                    | Storing |
|--------|----|----------------------------------|-----------------------------|---------|
| BM-01  | 3  | acks=1, linger=0                 | bounded, geen delay         | – (1.000 / 5.000 / 20.000 ev/s + max) |
| BM-02  | 3  | acks=all, linger=0 (min.isr=2)   | idem                        | – |
| BM-03a | 3  | acks=all, linger=5 ms            | idem                        | – |
| BM-03b | 3  | acks=all, linger=10 ms           | idem                        | – |
| BP-00  | 2  | acks=all, linger=5, 6.000 ev/s, 1 KB | sync: 1 thread, inline  | Scenario A: +50 ms/batch |
| BP-01  | 2,4| idem                             | unbounded queue, continu poll | Scenario A |
| BP-02  | 2,4| idem                             | bounded queue + pause/resume | Scenario A |
| CH-01  | 4  | acks=1, min.isr=1                | bounded                     | Scenario B: SIGKILL partition leader (100 / 3.000 ev/s) |
| CH-02  | 4  | acks=all, min.isr=2, idempotent  | bounded                     | Scenario B |
| CH-03  | 2,4| acks=all, min.isr=2, idempotent  | bounded                     | SIGKILL consumer + herstart |
| CH-04  | 4  | acks=all, min.isr=2, idempotent  | unbounded, +50 ms/batch     | OOM-kill van de consumer + herstart |

Consumer-containers voor BP-tests draaien met `--memory 256m` zodat de Linux OOM-killer
daadwerkelijk ingrijpt bij onbegrensde buffers.
