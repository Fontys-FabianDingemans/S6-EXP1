# -*- coding: utf-8 -*-
"""Specificaties van het testsysteem (opgevraagd op 08-11-2026), gebruikt in beide documenten.

Opgevraagd met:
  PowerShell: Get-CimInstance Win32_Processor / Win32_PhysicalMemory / Win32_OperatingSystem /
              Win32_ComputerSystem, Get-PhysicalDisk, wsl --version
  Bash:       docker version, docker info, docker exec kafka1 java -version / df -h,
              docker run --rm streambench python -c "import confluent_kafka ..."
"""

HARDWARE = [
    ["Moederbord", "Gigabyte Z790 GAMING X AX (desktop-pc)"],
    ["Processor", "Intel Core i7-13700KF (13e generatie): 16 cores (8 performance + 8 efficiency), 24 threads"],
    ["Werkgeheugen", "32 GB (2 modules)"],
    ["Opslag", "Kingston KC3000 2 TB NVMe SSD (PCIe)"],
    ["Netwerk", "Niet gebruikt in het meetpad: alle verkeer loopt via het virtuele Docker-netwerk op dezelfde machine"],
]

SOFTWARE = [
    ["Besturingssysteem", "Windows 11 Pro 10.0.26200"],
    ["Virtualisatie", "WSL 3.0.3.0 met Linux-kernel 6.18.54.1-microsoft-standard-WSL2"],
    ["Container-runtime", "Docker Desktop, Docker Engine 28.5.1, Compose v2.40.2, storage driver overlay2"],
    ["Docker-VM resources", "24 vCPU, 16 GB RAM (standaard Docker Desktop-limiet: helft van het host-RAM)"],
    ["Kafka-brokers", "apache/kafka:3.9.1 (Alpine Linux, OpenJDK 21.0.7), heap 1 GB per broker, KRaft-modus"],
    ["Kafka-data", "Bestandssysteem binnen de Docker-VM (virtuele schijf op de NVMe SSD)"],
    ["Testtools", "python:3.12-slim (Python 3.12.16), confluent-kafka 2.6.1 / librdkafka 2.6.1"],
    ["Analyse (host)", "Python 3.10.6, matplotlib 3.10.9, python-docx"],
]

CPU_LAYOUT = [
    ["kafka1", "vCPU 0–3", "4"],
    ["kafka2", "vCPU 4–7", "4"],
    ["kafka3", "vCPU 8–11", "4"],
    ["producer, consumer, monitor, verify", "vCPU 12–23", "12"],
]

CAVEATS = [
    "Alle componenten (3 brokers, producer, consumer) draaien op één fysieke machine. Replicatie tussen "
    "brokers gaat over een virtueel netwerk met een latency van microseconden, in plaats van de 0,1–1 ms "
    "tussen echte servers in een datacenter. De gemeten meerkosten van acks=all zijn daardoor een "
    "ondergrens.",
    "De CPU-pinning (cpuset) verdeelt de vCPU's van de Docker-VM. Windows bepaalt zelf op welke fysieke "
    "core (P-core of E-core) een vCPU draait. Pinning voorkomt dat containers onderling om dezelfde vCPU "
    "concurreren, maar garandeert geen vaste fysieke cores.",
    "Tijdens de metingen draaiden geen andere zware processen. Windows-achtergrondprocessen kunnen wel "
    "incidentele haperingen veroorzaken; daarom is elke meting herhaald en wordt de mediaan gerapporteerd.",
]


def write_system_section(doc, H, heading_level=2, title="Testsysteem"):
    table, para, bullets = H["table"], H["para"], H["bullets"]
    doc.add_heading(title, heading_level)
    para(doc, "Alle tests zijn uitgevoerd op één desktop-pc, de eigen ontwikkelmachine van de onderzoeker. "
              "Dit past bij de schaal die binnen Fontys beschikbaar is (feedback Sander).")
    para(doc, "Hardware", bold_prefix="")
    table(doc, ["Onderdeel", "Specificatie"], HARDWARE, widths=[3.5, 13.5])
    para(doc, "Software", bold_prefix="")
    table(doc, ["Onderdeel", "Versie / instelling"], SOFTWARE, widths=[3.5, 13.5])
    para(doc, "Verdeling van de CPU's binnen de Docker-VM", bold_prefix="")
    table(doc, ["Container(s)", "cpuset", "Aantal vCPU"], CPU_LAYOUT, widths=[7, 5, 3])
    para(doc, "Gevolgen voor de interpretatie van de resultaten:", bold_prefix="")
    bullets(doc, CAVEATS)
