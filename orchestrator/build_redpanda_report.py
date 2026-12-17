# -*- coding: utf-8 -*-
"""Genereert 'Deelonderzoek Redpanda.docx' in exact dezelfde opmaak als 'Deelonderzoek Kafka.docx'.

Het Kafka-document dient als sjabloon: titelpagina, inhoudsopgave, stijlen en paginaopmaak worden
overgenomen, de inhoud vanaf hoofdstuk 1 wordt vervangen door de Redpanda-resultaten uit
results_redpanda/summary.json en de vergelijking uit results_compare/compare.json.

  python orchestrator/build_redpanda_report.py
"""
import copy
import json
import os
import statistics as st

from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor
from docx.text.paragraph import Paragraph

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXP = os.path.dirname(ROOT)
TEMPLATE = os.path.join(EXP, "Deelonderzoek Kafka.docx")
OUT = os.environ.get("RP_REPORT_OUT", os.path.join(EXP, "Deelonderzoek Redpanda.docx"))
RP = os.path.join(ROOT, "results_redpanda")
FIG = os.path.join(RP, "figures")
CFIG = os.path.join(ROOT, "results_compare", "figures")

S = json.load(open(os.path.join(RP, "summary.json")))
K = json.load(open(os.path.join(ROOT, "results", "summary.json")))
C = json.load(open(os.path.join(ROOT, "results_compare", "compare.json")))

HEAD_FILL = "00599D"
GREEN = "E2EFDA"
TABLE_W = 9466  # dxa, zelfde breedte als in het Kafka-document


# ----------------------------------------------------------------------------- getallen (NL-notatie)
def nl(v, d=2):
    if v is None:
        return "-"
    s = f"{v:,.{d}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


def n0(v):
    return nl(v, 0)


def pct(v):
    return f"{n0(v)} %"


# ----------------------------------------------------------------------------- opmaak-helpers
def sty(doc, sid):
    for s in doc.styles:
        if s.style_id == sid:
            return s
    raise KeyError(sid)


class W:
    def __init__(self, doc):
        self.doc = doc

    def p(self, text="", center=False):
        p = self.doc.add_paragraph(style="Normal")
        if text:
            p.add_run(text)
        if center:
            p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        return p

    def lab(self, label, text, br=True):
        """Vetgedrukt label + regeleinde + tekst (zoals 'Vraag:' in het Kafka-document)."""
        p = self.doc.add_paragraph(style="Normal")
        r = p.add_run(label if br else label + " ")
        r.bold = True
        if br:
            r.add_break()
        lines = text.split("\n")
        for i, line in enumerate(lines):
            rr = p.add_run(line)
            if i < len(lines) - 1:
                rr.add_break()
        return p

    def h1(self, text):
        p = self.doc.add_paragraph(style=sty(self.doc, "Heading1"))
        parts = text.split("\n")
        r = p.add_run(parts[0])
        for extra in parts[1:]:
            r.add_break()
            r.add_text(extra)
        sp = OxmlElement("w:spacing")
        sp.set(qn("w:before"), "0")
        sp.set(qn("w:after"), "80")
        p._p.get_or_add_pPr().append(sp)
        return p

    def h2(self, text):
        return self.doc.add_paragraph(text, style=sty(self.doc, "Heading2"))

    def fig(self, path, caption, width_cm=16):
        self.doc.add_picture(path, width=Cm(width_cm))
        self.doc.paragraphs[-1].style = self.doc.styles["Normal"]
        self.doc.paragraphs[-1].alignment = WD_ALIGN_PARAGRAPH.CENTER
        p = self.doc.add_paragraph(style="Normal")
        r = p.add_run(caption)
        r.italic = True
        r.font.size = Pt(9)
        r.font.color.rgb = RGBColor(0x55, 0x55, 0x55)
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER

    def table(self, header, rows, widths, green=None):
        t = self.doc.add_table(rows=1, cols=len(header))
        t.style = sty(self.doc, "TableGrid")
        t.alignment = WD_TABLE_ALIGNMENT.CENTER
        t.autofit = False
        tot = sum(widths)
        dxa = [int(TABLE_W * w / tot) for w in widths]

        def cell(c, text, w, head=False, fill=None):
            c.width = Cm(w * 16.7 / tot)
            tcPr = c._tc.get_or_add_tcPr()
            tcW = tcPr.find(qn("w:tcW"))
            if tcW is None:
                tcW = OxmlElement("w:tcW")
                tcPr.append(tcW)
            tcW.set(qn("w:w"), str(w))
            tcW.set(qn("w:type"), "dxa")
            if head or fill:
                shd = OxmlElement("w:shd")
                shd.set(qn("w:val"), "clear")
                shd.set(qn("w:color"), "auto")
                shd.set(qn("w:fill"), HEAD_FILL if head else fill)
                tcPr.append(shd)
            par = c.paragraphs[0]
            pPr = par._p.get_or_add_pPr()
            wc = OxmlElement("w:widowControl")
            wc.set(qn("w:val"), "false")
            pPr.append(wc)
            sp = OxmlElement("w:spacing")
            sp.set(qn("w:lineRule"), "auto")
            sp.set(qn("w:line"), "240")
            sp.set(qn("w:before"), "20")
            sp.set(qn("w:after"), "20")
            pPr.append(sp)
            r = par.add_run("" if text is None else str(text))
            if head:
                r.bold = True
                r.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF)
                r.font.size = Pt(8.5)
            else:
                r.font.size = Pt(8)

        for i, h in enumerate(header):
            cell(t.rows[0].cells[i], h, dxa[i], head=True)
        for ri, row in enumerate(rows):
            cells = t.add_row().cells
            for i, v in enumerate(row):
                fill = GREEN if green and green(ri, i, v) else None
                cell(cells[i], v, dxa[i], fill=fill)
        # vaste layout + tabelbreedte zoals in het sjabloon
        tblPr = t._tbl.tblPr
        lay = OxmlElement("w:tblLayout")
        lay.set(qn("w:type"), "fixed")
        tblPr.append(lay)
        tw = tblPr.find(qn("w:tblW"))
        if tw is None:
            tw = OxmlElement("w:tblW")
            tblPr.append(tw)
        tw.set(qn("w:w"), str(TABLE_W))
        tw.set(qn("w:type"), "dxa")
        grid = t._tbl.tblGrid
        for gc, w in zip(grid.findall(qn("w:gridCol")), dxa):
            gc.set(qn("w:w"), str(w))
        return t


# ----------------------------------------------------------------------------- data
T = S["dv3"]["tests"]
KT = K["dv3"]["tests"]
CFG = ["BM-01", "BM-02", "BM-03a", "BM-03b"]
LABEL = {"BM-01": "BM-01 (acks=1, linger=0)", "BM-02": "BM-02 (acks=all, linger=0)",
         "BM-03a": "BM-03a (acks=all, linger=5 ms)", "BM-03b": "BM-03b (acks=all, linger=10 ms)"}


def med(c, rate, k, src=T):
    return src[c][f"rate{rate}"][k]["median"]


def mmr(c, rate, k):
    x = T[c][f"rate{rate}"][k]
    return f"{nl(x['median'])} ({nl(x['min'])}-{nl(x['max'])})"


def runs(c, rate, k):
    return [r[k] for r in T[c][f"rate{rate}"]["runs"]]


CH = S["chaos"]
BP = S["bp"]


def ch(test, rate=None):
    return [r for r in CH[test] if rate is None or r["rate"] == rate]


def stall_s(test):
    return [r["max_ack_latency_ms"] / 1000 for r in CH[test]]


# ----------------------------------------------------------------------------- document opbouwen
def strip_template(doc):
    """Bewaar titelpagina + inhoudsopgave, verwijder de rest; geef het prototype-plaatje terug."""
    body = doc.element.body
    start = None
    proto = None
    for p in doc.paragraphs:
        if p.text.strip() == "1. Inleiding" and start is None:
            start = p._p
        if p.text.startswith("2.5. Prototype"):
            nxt = p._p.getnext()
            if nxt is not None and nxt.findall(".//" + qn("w:drawing")):
                proto = copy.deepcopy(nxt)
    kill = False
    for el in list(body.iterchildren()):
        if el is start:
            kill = True
        if kill and el.tag != qn("w:sectPr"):
            body.remove(el)
    return proto


def title_page(doc):
    for p in doc.paragraphs[:12]:
        if p.text.startswith("Deelonderzoek Kafka"):
            p.runs[0].text = "Deelonderzoek Redpanda: resultaten deelvraag 2 t/m 4"
            for r in p.runs[1:]:
                r.text = ""
        elif p.text.startswith("Datum:"):
            p.runs[0].text = "Datum: 07/12/2026"
            for r in p.runs[1:]:
                r.text = ""
    doc.core_properties.title = "Deelonderzoek Redpanda"
    # inhoudsopgave bij openen laten bijwerken (de opgeslagen entries zijn die van Kafka)
    settings = doc.settings.element
    uf = settings.find(qn("w:updateFields"))
    if uf is None:
        uf = OxmlElement("w:updateFields")
        settings.append(uf)
    uf.set(qn("w:val"), "true")


def ch1(w):
    w.h1("1. Inleiding")
    w.p("Dit document is het tweede deelonderzoek binnen het onderzoek 'Validatie van Zero-Data-Loss en "
        "Backpressure Strategieën in een High-Throughput Event Streaming Pipeline onder Gesimuleerde "
        "Verkeerspieken' (Onderzoek.docx, hierna: het hoofddocument). Hierin staan de meetresultaten van "
        "deelvraag 2, 3 en 4, uitgevoerd op Redpanda v24.2.7.")
    w.p("Het eerste deelonderzoek (Deelonderzoek Kafka.docx) voerde dezelfde testmatrix uit op Apache Kafka "
        "3.9.1. De tools (producer, consumer, monitor, verify), de testcomputer, de CPU-verdeling en de "
        "testparameters zijn identiek; alleen het cluster verschilt. Daardoor zijn de resultaten direct te "
        "vergelijken. Waar relevant staat bij elke paragraaf de Kafka-waarde ernaast. Vraagstellingen, "
        "hypotheses, meetmethode en begrippenlijst staan in het hoofddocument (hoofdstuk 3 en 4).")
    w.lab("Waarom Redpanda?",
          "Redpanda is Kafka-API-compatibel, maar intern anders gebouwd: C++ in plaats van de JVM, het "
          "Seastar thread-per-core model in plaats van een threadpool, en het Raft-protocol voor replicatie "
          "in plaats van Kafka's ISR-mechanisme. Bovendien schrijft Redpanda bij acks=all elke batch met "
          "fsync naar schijf voordat de ack volgt, terwijl Kafka de ack geeft zodra de replica's het bericht "
          "in het geheugen (page cache) hebben [15][16]. Dat verschil komt in hoofdstuk 3 en 4 steeds terug.")
    w.lab("Aanpassingen aan het Redpanda-image:",
          "1) production mode in plaats van developer mode (anders draait Redpanda met "
          "--unsafe-bypass-fsync en is een vergelijking op durability niet eerlijk), 2) "
          "--max-networking-io-control-blocks=1000 (Docker Desktop-VM limiet), 3) --memory=4G per node, 4) "
          "--smp 4 zodat elke broker net als bij Kafka 4 cores heeft. Redpanda accepteert "
          "min.insync.replicas, maar negeert hem: een schrijfactie met acks=all is bevestigd zodra een "
          "Raft-meerderheid (2 van 3) hem heeft.")
    w.p("Opbouw: hoofdstuk 2 behandelt deelvraag 2 (de opbouw van de consumer), hoofdstuk 3 deelvraag 3 "
        "(acks en micro-batching) en hoofdstuk 4 deelvraag 4 (gedrag bij storingen). Hoofdstuk 5 vat de "
        "conclusies samen en vergelijkt Redpanda met Kafka.")
    w.p()


def ch2(w, proto):
    w.h1("2. Resultaten deelvraag 2:\nPipeline design (consumer-architectuur)")
    w.lab("Vraag:", "Hoe moet de consumer-architectuur worden ingericht om een geserialiseerde payloadstroom "
                    "zonder buffer-overflows of consumer lag-explosies aan te kunnen?")
    w.lab("Hypothese:", "Een 1-op-1 mapping tussen partities en worker threads met begrensde queues en "
                        "dynamische poll-throttling voorkomt OOM-crashes en rebalance storms bij downstream "
                        "vertraging, ten koste van een gecontroleerde stijging in consumer lag.")
    w.p()
    w.h2("2.1. Aanpak (ICT Research Methods)")
    w.p("De aanpak is gelijk aan het Kafka-deelonderzoek: literatuur, decompositie, multi-criteria afweging "
        "en prototype zijn daar uitgewerkt (Deelonderzoek Kafka, §2.1-2.5) en gelden ongewijzigd, omdat de "
        "consumer via dezelfde Kafka-API met Redpanda praat. Nieuw in dit deelonderzoek is de herhaling van "
        "de component test op een andere broker.")
    w.table(["Strategie", "Methode", "Toepassing in dit onderzoek"], [
        ["Library", "Literature study / Available product analysis",
         "Redpanda-documentatie (Kafka-compatibiliteit, Raft, fsync), Seastar [15][16]."],
        ["Workshop", "Decomposition + Multi-criteria decision making",
         "Overgenomen uit het Kafka-deelonderzoek (§2.3-2.4): alternatief C (begrensd + pause/resume)."],
        ["Workshop", "Prototyping", "Zelfde consumer.py, ongewijzigd (§2.4)."],
        ["Lab", "Component test (BP-00/01/02)", "Varianten onder Scenario A gemeten op Redpanda (§2.5)."],
        ["Workshop", "Root cause analysis + Gap analysis", "Vergelijking met Kafka (§2.6) en gaten (§2.7)."],
    ], [1099, 3401, 4966])
    w.p()
    w.h2("2.2. Literatuur: wat verandert er met Redpanda?")
    w.lab("De consumer-kant is gelijk.",
          "Redpanda implementeert het Kafka-protocol, inclusief consumer groups, offsets, pause()/resume() en "
          "max.poll.interval.ms. De Python-client (confluent-kafka / librdkafka) weet niet met welke broker "
          "hij praat [15].")
    w.lab("Backpressure blijft in de broker.",
          "Net als bij Kafka blijft een gepauzeerde partitie veilig in de log van de broker staan. Het enige "
          "verschil is hoe die log is opgeslagen (Raft-log met fsync per batch bij acks=all).")
    w.lab("Verwachting:",
          "Omdat de consumer het knelpunt is (downstream-vertraging) en niet de broker, zouden BP-00, BP-01 en "
          "BP-02 op Redpanda vrijwel dezelfde uitkomst moeten geven als op Kafka.")
    w.h2("2.3. Decompositie en alternatieven")
    w.p("Ongewijzigd ten opzichte van het Kafka-deelonderzoek: één poll-thread, dispatch op partitienummer, "
        "per partitie een begrensde queue (high 2.000 / low 500) met pause()/resume(), een worker per "
        "partitie en handmatige commits van alleen volledig verwerkte offsets. Alternatief C scoorde in de "
        "multi-criteria afweging het hoogst (4,45) en is als prototype gebruikt.")
    w.p()
    w.h2("2.4. Prototype")
    w.p("Het prototype staat in Project/tools/consumer.py en is voor Redpanda niet aangepast; alleen het "
        "bootstrap-adres verschilt. Kern van de begrensde variant:")
    if proto is not None:
        w.doc.element.body.append(proto)
        sect = w.doc.element.body.find(qn("w:sectPr"))
        w.doc.element.body.remove(sect)
        w.doc.element.body.append(sect)
    w.h2("2.5. Resultaten (BP-00, BP-01, BP-02 - Scenario A)")
    w.lab("Opzet:",
          "Producer 6.000 events/s met 1 KB payload gedurende 120 s; downstream vertraging van +50 ms per batch "
          "van 20 berichten (= maximaal 400 ev/s per partitie-worker, 2.400 ev/s voor 6 partities).\n"
          "De consumer kan de stroom dus bewust níet bijhouden. Container-limiet 256 MB. Twee herhalingen per "
          "variant. Identiek aan het Kafka-deelonderzoek.")
    names = {"BP-00": "BP-00 (sync)", "BP-01": "BP-01 (unbounded)", "BP-02": "BP-02 (bounded + pause/resume)"}
    rows = []
    for t in ("BP-00", "BP-01", "BP-02"):
        for r in BP[t]:
            rows.append([names[t], r["rep"], "ja" if r["oom_killed"] else "nee", n0(r["survived_s"]),
                         n0(r["max_rss_mb"]), n0(r["max_queued"]), n0(r["processing_rate_eps"]),
                         n0(r["max_lag"]), "-" if r["rebalances"] is None else r["rebalances"],
                         "-" if r["pause_events"] is None else r["pause_events"]])
    w.table(["Test", "Run", "OOM-kill", "Overleefd (s)", "Max RSS (MB)", "Max in-memory berichten",
             "Verwerkt (ev/s)", "Max lag", "Rebalances", "Pause-events"], rows,
            [1500, 450, 700, 850, 850, 1050, 900, 950, 850, 850])
    w.p()
    w.fig(os.path.join(FIG, "bp_rss_lag.png"),
          "Figuur 2.1 - Geheugengebruik (links) en consumer lag (rechts) per consumer-architectuur onder "
          "Scenario A op Redpanda (run 1).")
    w.fig(os.path.join(FIG, "bp_queued.png"),
          "Figuur 2.2 - Aantal berichten dat in de consumer in het geheugen staat (symlog-schaal).", 13)
    b1 = BP["BP-01"]
    b2 = BP["BP-02"]
    b0 = BP["BP-00"]
    k1 = K["bp"]["BP-01"]
    k2 = K["bp"]["BP-02"]
    w.lab("Waarnemingen:", "", br=False)
    w.lab("BP-01 (onbegrensd):",
          f"In {sum(r['oom_killed'] for r in b1)} van {len(b1)} runs door de OOM-killer gestopt na "
          f"{n0(st.mean(r['survived_s'] for r in b1))} s, met {n0(max(r['max_queued'] for r in b1))} "
          f"berichten in het geheugen. Op Kafka was dat eveneens na 52 s, met "
          f"{n0(max(r['max_queued'] for r in k1))} berichten: vrijwel identiek. De broker maakt voor dit "
          "probleem dus niets uit; het geheugen groeit met het verschil tussen ophaal- en "
          "verwerkingssnelheid in de consumer.")
    w.lab("BP-02 (begrensd + pause/resume):",
          f"0 van 2 runs OOM; maximaal {n0(max(r['max_rss_mb'] for r in b2))} MB RSS en hoogstens "
          f"{n0(max(r['max_queued'] for r in b2))} berichten in het geheugen (Kafka: "
          f"{n0(max(r['max_rss_mb'] for r in k2))} MB). De partities worden "
          f"{min(r['pause_events'] for r in b2)}-{max(r['pause_events'] for r in b2)}× gepauzeerd: de "
          "achterstand blijft in de broker in plaats van in het RAM. Bij Redpanda staat die achterstand met "
          "fsync op schijf.")
    w.lab("Verwerkingssnelheid:",
          f"BP-02 verwerkt {n0(st.mean(r['processing_rate_eps'] for r in b2))} ev/s, vrijwel gelijk aan de "
          f"theoretische 2.400 ev/s; BP-00 haalt {n0(st.mean(r['processing_rate_eps'] for r in b0))} ev/s. "
          "Dezelfde factor ~6 als op Kafka.")
    w.lab("Consumer lag:",
          f"Groeit in alle varianten tot ~{n0(b2[0]['max_lag'] / 1000)}k (BP-02) en ~"
          f"{n0(b0[0]['max_lag'] / 1000)}k (BP-00) berichten, gelijk aan Kafka. BP-01 komt in beide runs op "
          f"~{n0(b1[0]['max_lag'] / 1000)}k. (In een eerste meting stopte de lag-monitor in BP-01 run 2 na 15 s: "
          "een admin-request zonder timeout bleef hangen. De monitor is aangepast (timeouts en een foutlog) en "
          "BP-01 is opnieuw gemeten.)")
    w.lab("Rebalances:",
          "Geen enkele rebalance in BP-00 en BP-02, net als op Kafka.")
    w.p()
    w.h2("2.6. Root cause analysis: verschilt de oorzaak van de OOM-kill?")
    w.table(["Waarom?", "Antwoord"], [
        ["1. Waarom is de consumer gestopt?",
         "De Linux OOM-killer stopte het proces (OOMKilled=true, exit 137) bij het bereiken van 256 MB."],
        ["2. Waarom liep het geheugen vol?", "De in-memory queue groeide zonder limiet tot ~165.000 berichten."],
        ["3. Waarom groeide de queue?",
         "De poll-loop haalde 6.000 ev/s op, de workers konden er maar 2.400 ev/s verwerken."],
        ["4. Waarom bleef de poll-loop ophalen?", "Er was geen terugkoppeling van buffer naar fetch: geen backpressure."],
        ["5. Speelt de broker een rol?",
         "Nee. Redpanda levert net zo snel als Kafka (beide ruim boven 6.000 ev/s); tijdstip en omvang van de "
         "OOM-kill zijn op beide brokers gelijk."],
    ], [3000, 6466])
    w.p()
    w.lab("Grondoorzaak:",
          "Ontkoppeling zonder flow control in de consumer, onafhankelijk van de broker. De oplossing "
          "(pause()/resume() per partitie) werkt op Redpanda zonder aanpassing.")
    w.p()
    w.h2("2.7. Gap analysis")
    w.table(["Aspect", "Huidige situatie (prototype)", "Gewenst / vervolgstap"], [
        ["Parallelisme", "Max. 1 worker per partitie", "Meer partities of key-based parallelisme (gelijk aan Kafka)."],
        ["Lag blijft groeien", "Backpressure beschermt de consumer, lost het capaciteitstekort niet op",
         "Autoscaling op basis van lag of upstream throttling."],
        ["Monitoring", "Lag alleen", "Ook queue-vulgraad en pause-status als metric/alert (lag verbergt geheugendruk)."],
        ["Broker-specifiek", "Geen verschil gemeten", "Niet nodig: de consumer-architectuur is broker-onafhankelijk."],
    ], [1900, 3800, 3766])
    w.p()
    w.h2("2.8. Conclusie deelvraag 2")
    w.p("De hypothese wordt ook op Redpanda grotendeels bevestigd, met vrijwel dezelfde cijfers als op Kafka. "
        f"De begrensde consumer met pause/resume bleef in alle runs onder {n0(max(r['max_rss_mb'] for r in b2))} MB, "
        "de onbegrensde werd in 2 van 2 runs na 52 s gekild en rebalances traden niet op. Dat de uitkomst "
        "per broker nauwelijks verschilt bevestigt dat het geheugenprobleem in de consumer zit en niet in "
        "de broker.")
    w.lab("Antwoord:",
          "De ontwerprichtlijn uit het Kafka-deelonderzoek geldt onveranderd: één poll-thread die nooit "
          "blokkeert, één worker per partitie, een begrensde buffer per partitie met pause()/resume(), en "
          "handmatige commits van uitsluitend volledig verwerkte offsets.")


def ch3(w):
    w.h1("3. Resultaten deelvraag 3:\nBenchmark & durability impact")
    w.lab("Vraag:", "Wat is de impact van verschillende acknowledgment-niveaus (acks=1, acks=all met "
                    "min.insync.replicas) en producer micro-batching configuraties op de end-to-end P99 "
                    "tail-latency en throughput onder pieklast?", br=False)
    w.lab("Hypothese:", "De configuratie acks=all verhoogt de P99-latency door synchrone replicatie ten "
                        "opzichte van acks=1, maar deze vertraging kan voor minimaal 30% worden opgevangen via "
                        "gerichte micro-batching met behoud van zero-data-loss.", br=False)
    w.h2("3.1. Methode (Lab: component test, system test, data analytics)")
    w.p("Vier producer-configuraties (BM-01, BM-02, BM-03a, BM-03b), topic met RF=3. min.insync.replicas=2 is "
        "ingesteld, maar wordt door Redpanda genegeerd (Raft-meerderheid = 2 van 3, dus in de praktijk gelijk).")
    w.p("Drie vaste belastingsniveaus: 1.000 ev/s (normaal), 5.000 ev/s (verhoogd) en 20.000 ev/s (piek); elk "
        "30 s, 3 herhalingen. Plus een onbegrensde run (20 s) voor de maximale throughput.")
    w.p("Metrics: ack-latency P50/P99/P99.9 (producer), end-to-end P99 (consumer, zonder downstream-vertraging), "
        "behaalde throughput, CPU van de brokers.")
    w.p("Afgeleide maat '% P99-herstel' = (P99_BM-02 − P99_BM-03) / (P99_BM-02 − P99_BM-01) × 100%, zoals in het "
        "Kafka-deelonderzoek.")
    w.lab("Kanttekening CPU:",
          "Redpanda (Seastar) pollt actief: elke core draait continu, ook zonder werk. De CPU-cijfers van "
          "docker stats zijn daardoor niet 1-op-1 te vergelijken met Kafka; ze zeggen vooral iets over de "
          "relatieve verschillen tussen configuraties op Redpanda zelf.", br=False)
    w.h2("3.2. Resultaten")
    for rate in (1000, 5000, 20000):
        w.p(f"Belasting {n0(rate)} events/s - mediaan van 3 runs (min-max), latency in ms")
        rows = [[LABEL[c], mmr(c, rate, "ack_p50"), mmr(c, rate, "ack_p99"), mmr(c, rate, "ack_p999"),
                 mmr(c, rate, "e2e_p99"), n0(med(c, rate, "throughput")), n0(med(c, rate, "broker_cpu_pct"))]
                for c in CFG]
        w.table(["Configuratie", "Ack P50", "Ack P99", "Ack P99.9", "E2E P99", "Throughput (ev/s)",
                 "CPU brokers (%)"], rows, [1343, 1342, 1344, 1342, 1343, 1376, 1376])
        w.p()
    w.fig(os.path.join(FIG, "dv3_ack_p99.png"), "Figuur 3.1 - P99 acknowledgment-latency per configuratie en belasting.")
    w.fig(os.path.join(FIG, "dv3_e2e_p99.png"), "Figuur 3.2 - P99 end-to-end latency (producer → consumer verwerkt).")
    w.fig(os.path.join(FIG, "dv3_broker_cpu.png"),
          "Figuur 3.3 - Gemiddelde CPU-belasting van de drie brokers samen (Seastar pollt actief, zie §3.1).")
    rows = []
    for c in CFG:
        m = T[c]["max"]["throughput"]
        rows.append([LABEL[c], n0(m["median"]), f"{n0(m['min'])} - {n0(m['max'])}",
                     n0(KT[c]["max"]["throughput"]["median"])])
    w.table(["Configuratie", "Max throughput (ev/s, mediaan)", "Spreiding", "Kafka (mediaan)"], rows,
            [3200, 2200, 2200, 1866])
    w.p()
    w.fig(os.path.join(FIG, "dv3_max_throughput.png"), "Figuur 3.4 - Maximale producer-throughput bij onbegrensd tempo.")
    w.p()
    w.h2("3.3. Micro-batching: % P99-herstel")
    R = S["dv3"]["recovery"]
    rows = []
    for rate in (1000, 5000, 20000):
        for c in ("BM-03a", "BM-03b"):
            x = R[f"rate{rate}"][c]
            rows.append([n0(rate), LABEL[c], nl(x["durability_overhead_ack_p99_ms"]),
                         nl(x["bm03_minus_bm02_ack_p99_ms"]), pct(x["ack_p99_recovery_pct"]),
                         pct(x["e2e_p99_recovery_pct"])])
    w.table(["Belasting (ev/s)", "Configuratie", "Meerkosten acks=all t.o.v. acks=1 (ack P99, ms)",
             "Verschil t.o.v. BM-02 (ack P99, ms)", "% herstel ack P99", "% herstel e2e P99"], rows,
            [1100, 2300, 1700, 1700, 1300, 1366],
            green=lambda ri, ci, v: ci in (4, 5) and float(v.split()[0].replace(".", "").replace(",", ".")) >= 30)
    w.p()
    w.lab("Groen", " = hypothesegrens van 30% gehaald.", br=False)
    w.p()
    w.h2("3.4. Analyse")
    o1 = med("BM-02", 1000, "ack_p99") - med("BM-01", 1000, "ack_p99")
    w.lab("Lage belasting (1.000 ev/s):",
          f"Hier zit het grootste verschil met Kafka. acks=all kost op Redpanda {nl(o1)} ms extra op de P99 "
          f"({nl(med('BM-01', 1000, 'ack_p99'))} → {nl(med('BM-02', 1000, 'ack_p99'))} ms); op Kafka was dat "
          f"0,65 ms. De oorzaak is fsync: Redpanda bevestigt een acks=all-schrijfactie pas als de batch op een "
          "meerderheid van de nodes op schijf staat. Elke batch kost dus een fsync, en fsync op het virtuele "
          "schijfbestand van de Docker Desktop-VM is traag en wisselvallig. Kafka schrijft naar de page cache "
          "en laat het flushen aan het besturingssysteem over. acks=1 is op beide brokers even snel "
          "(~0,4 ms): dan volgt de ack vóór replicatie en fsync. Micro-batching helpt op Redpanda al bij lage "
          f"belasting: met linger=5 ms daalt de P99 naar {nl(med('BM-03a', 1000, 'ack_p99'))} ms, omdat er "
          "minder batches en dus minder fsyncs zijn.")
    w.lab("Verhoogde belasting (5.000 ev/s):",
          f"BM-02 loopt op naar een P99 van {nl(med('BM-02', 5000, 'ack_p99'))} ms (Kafka: 5,09 ms). Met "
          f"micro-batching daalt dat naar {nl(med('BM-03a', 5000, 'ack_p99'))} ms (linger=5 ms) en "
          f"{nl(med('BM-03b', 5000, 'ack_p99'))} ms (linger=10 ms), een herstel van "
          f"{n0(R['rate5000']['BM-03a']['ack_p99_recovery_pct'])}% en "
          f"{n0(R['rate5000']['BM-03b']['ack_p99_recovery_pct'])}%.")
    w.lab("Pieklast (20.000 ev/s):",
          f"Hier keert het beeld om. Zonder batching raakte Kafka verzadigd (P99 665 ms bij acks=1 en "
          f"2.314 ms bij acks=all); Redpanda niet: {nl(med('BM-01', 20000, 'ack_p99'))} ms bij acks=1 en "
          f"{nl(med('BM-02', 20000, 'ack_p99'))} ms bij acks=all. Het thread-per-core model verwerkt "
          "tienduizenden kleine verzoeken per seconde zonder wachtrij. De P99 van BM-02 bij 20.000 ev/s is "
          "zelfs iets lager dan bij 5.000 ev/s: bij meer verkeer gaan er meer berichten per fsync mee. "
          f"Micro-batching vangt {n0(R['rate20000']['BM-03a']['ack_p99_recovery_pct'])}% (5 ms) tot "
          f"{n0(R['rate20000']['BM-03b']['ack_p99_recovery_pct'])}% (10 ms) van de meerkosten op.")
    w.lab("Throughput:",
          f"Bij alle vaste tempo's werd het doeltempo gehaald. Bij onbegrensd tempo haalt Redpanda "
          f"{n0(T['BM-01']['max']['throughput']['median'])} (BM-01) tot "
          f"{n0(T['BM-03b']['max']['throughput']['median'])} ev/s (BM-03b), 9-46% minder dan Kafka. Het "
          "grootste verschil zit bij BM-02 (acks=all zonder batching): elke kleine batch wacht op een fsync. "
          "Met batching is het verschil 9-11%. Ook hier is de Python-producer (één thread) mede de "
          "bottleneck, dus de absolute getallen zijn een ondergrens.")
    w.lab("CPU:",
          f"De brokers gebruiken samen {n0(med('BM-01', 1000, 'broker_cpu_pct'))}% CPU al bij 1.000 ev/s "
          f"(Kafka: 79%), oplopend tot {n0(med('BM-01', 20000, 'broker_cpu_pct'))}% bij 20.000 ev/s. Een "
          "groot deel daarvan is het actieve pollen van Seastar (zie §3.1). Binnen Redpanda geldt hetzelfde "
          f"patroon als bij Kafka: micro-batching verlaagt de CPU (bij 20.000 ev/s van "
          f"{n0(med('BM-02', 20000, 'broker_cpu_pct'))}% naar {n0(med('BM-03b', 20000, 'broker_cpu_pct'))}% "
          "met linger=10 ms).")
    w.lab("Zero-data-loss:",
          "In geen enkele DV3-run trad een fout of verlies op (alle berichten ge-ackt en geconsumeerd).")
    w.p()
    w.h2("3.5. Uitschieters en spreiding verklaard")
    w.p("Zoals in het Kafka-deelonderzoek is per run de vertraging per seconde bekeken (producer.json en "
        "consumer_ts.csv in results_redpanda/dv3/). De P99 over een run van 30 s wordt bepaald door de "
        "langzaamste 0,3 s, dus één hapering van een seconde verschuift de P99 van die run volledig; daarom "
        "wordt de mediaan van drie runs gerapporteerd.")
    a3 = runs("BM-03a", 1000, "ack_p99")
    w.lab("BM-02 bij 1.000 ev/s: P99 van 116 ms in run 2",
          f"De drie runs gaven {', '.join(nl(v) for v in runs('BM-02', 1000, 'ack_p99'))} ms. De extra "
          "vertraging in run 2 past waarschijnlijk bij een tragere fsync: de schrijftijd van de virtuele schijf van de "
          "Docker-VM wisselt, en bij acks=all wacht elk bericht op die schrijfactie. Dit is de belangrijkste "
          "bron van spreiding op Redpanda.")
    w.lab("BM-03a bij 1.000 en 5.000 ev/s: afwijkende run 1",
          f"Run 1 had een P99 van {nl(a3[0])} ms (1.000 ev/s) en {nl(runs('BM-03a', 5000, 'ack_p99')[0])} ms "
          "(5.000 ev/s), tegen ~14-15 ms in run 2 en 3. Dezelfde run had ook een hogere broker-CPU "
          f"({n0(runs('BM-03a', 1000, 'broker_cpu_pct')[0])}% tegen ~466%). "
          "De hogere broker-CPU in dezelfde run wijst op een verstoring aan de kant van de brokers (bijvoorbeeld "
          "achtergrondwerk of een verschuiving van leaderschap); de precieze oorzaak is niet gelogd.")
    w.lab("BM-03a bij 20.000 ev/s: e2e P99 van 1,2 s in run 3",
          f"De ack-latency was in deze run juist het laagst ({nl(runs('BM-03a', 20000, 'ack_p99')[2])} ms), maar "
          "de end-to-end P99 was 1.164 ms. De vertraging zat dus aan de consumerkant, net als de uitschieter "
          "bij BM-01 in het Kafka-deelonderzoek: waarschijnlijk kreeg het consumer-proces even geen "
          "processortijd van Windows/WSL.")
    w.lab("Maximale throughput BM-01: P99 van 423-541 ms in twee van drie runs",
          "Bij onbegrensd tempo zonder batching raakt ook Redpanda verzadigd (64.000 ev/s); daar ligt het "
          "kantelpunt van Redpanda, ruim boven de 20.000 ev/s van de piekbelasting.")
    w.lab("Wat betekent dit voor de conclusies?",
          "De uitschieters zijn korte verstoringen of wisselende fsync-tijden. Ze veranderen de conclusies niet. "
          "Wel laat de spreiding bij BM-02 zien dat Redpanda's acks=all gevoelig is voor de snelheid van de "
          "schijf. Op echte servers met een snelle NVMe-schijf (zonder virtualisatielaag) zal deze meerprijs "
          "kleiner zijn.")
    w.p()
    w.h2("3.6. Conclusie deelvraag 3")
    w.p("Het eerste deel van de hypothese is bevestigd: acks=all verhoogt de P99-latency ten opzichte van acks=1 "
        f"bij elke belasting, op Redpanda zelfs veel sterker dan op Kafka ({nl(o1)} ms tegen 0,65 ms bij "
        "1.000 ev/s), omdat Redpanda bij acks=all op fsync wacht. Het tweede deel is op Redpanda bij álle "
        f"belastingen bevestigd: micro-batching vangt {n0(min(R[r][c]['ack_p99_recovery_pct'] for r in R for c in R[r]))}"
        f"-{n0(max(R[r][c]['ack_p99_recovery_pct'] for r in R for c in R[r]))}% van de meerkosten op, ruim boven "
        "de 30%-grens, met behoud van zero-data-loss. Op Kafka gold dat alleen bij pieklast.")
    w.lab("Antwoord / richtlijn:",
          "Gebruik op Redpanda acks=all altijd in combinatie met micro-batching (linger.ms 5-10 ms). Anders "
          "kost elke kleine batch een fsync en is de P99 50-120 ms. Met batching is de P99 14-46 ms bij elke "
          "belasting, met data die bij een ack op schijf staat. Zonder batching is Redpanda bij pieklast "
          "stabieler dan Kafka (geen verzadiging bij 20.000 ev/s), maar Kafka haalt een hogere maximale "
          "throughput en een lagere latency bij acks=all.")
    w.p()


def ch4(w):
    w.h1("4. Resultaten deelvraag 4:\nResilience & chaos engineering")
    w.lab("Vraag:", "Hoe reageert het systeem wanneer consumers bewust worden vertraagd of nodes crashen: treedt "
                    "er silent data loss, consumer lag explosie of OOM-killing op?")
    w.lab("Hypothese:", "Vertraagde consumers zonder upstream-throttling leiden tot een exponentiële stijging "
                        "van consumer lag, waarbij onbegrensde in-memory buffers resulteren in Linux OOM-kills "
                        "zonder dat er silent data loss op de message log optreedt.")
    w.p()
    w.h2("4.1. Methode (Lab: system test, chaos engineering)")
    w.p("Zelfde opzet als het Kafka-deelonderzoek [9][10]: stabiele toestand definiëren (alle ge-ackte berichten "
        "staan in de log en worden verwerkt), storing injecteren tijdens belasting, meten of de stabiele "
        "toestand behouden blijft.")
    w.table(["Test", "Storing", "Configuratie", "Belasting", "Herhalingen"], [
        ["BP-01 / BP-02", "Scenario A: +50 ms downstream-vertraging per batch", "onbegrensd / begrensd, 256 MB", "6.000 ev/s", "2"],
        ["CH-01", "Scenario B: SIGKILL op de leader van partitie 0 (t=20 s), herstart t=40 s",
         "acks=1, min.insync.replicas=1", "100 en 3.000 ev/s", "3"],
        ["CH-02", "Scenario B", "acks=all, min.insync.replicas=2, idempotent", "100 en 3.000 ev/s", "3"],
        ["CH-03", "SIGKILL op de consumer (t=20 s), nieuwe consumer na 5 s", "acks=all, bounded consumer",
         "100 en 3.000 ev/s", "2"],
        ["CH-04", "OOM-kill van een onbegrensde consumer, daarna herstel-consumer", "acks=all, idempotent", "6.000 ev/s", "2"],
    ], [1300, 3100, 2400, 1500, 1166])
    w.p()
    w.lab("Aanpassingen aan de testopstelling:",
          "Bij een eerste uitvoering bleken drie gebreken in de testopstelling de resultaten te vertekenen. Ze zijn "
          "verholpen en CH-01, CH-02, CH-04 en BP-01 zijn daarna opnieuw gemeten op een vers cluster. "
          "1) Redpanda weigert na 5 opeenvolgende onverwachte crashes te starten (crash_loop_limit); elke SIGKILL "
          "telt mee. Na de 5e kill van dezelfde broker draaiden volgende runs met maar twee (soms één) brokers. "
          "De limiet is verhoogd en de orchestrator controleert nu na elke run dat alle drie brokers weer in het "
          "cluster staan. 2) De test-consumer stopte na 15 s zonder berichten, soms midden in een failover, "
          "waardoor bevestigde berichten wel in de log maar niet in de sink stonden. Hij leest nu door tot de "
          "producer klaar is en hij op elke partitie het einde van de log heeft bereikt. 3) De lag-monitor kon "
          "blijven hangen op een admin-request zonder timeout. De oorspronkelijke data staat in "
          "results_redpanda_old_20261207/.")
    w.h2("4.2. Scenario A - vertraagde consumer: lag en OOM")
    b1 = BP["BP-01"]
    w.p(f"De onbegrensde consumer (BP-01) werd in 2 van 2 runs na 52 s door de Linux OOM-killer gestopt (exit "
        f"code 137, RSS {n0(max(r['max_rss_mb'] for r in b1))} MB bij een limiet van 256 MB), met "
        f"{n0(max(r['max_queued'] for r in b1))} opgehaalde maar onverwerkte berichten in het geheugen. De "
        f"begrensde consumer (BP-02) bleef onder {n0(max(r['max_rss_mb'] for r in BP['BP-02']))} MB. Dit is "
        "gelijk aan Kafka.")
    w.p("De consumer lag stijgt lineair (niet exponentieel): instroom (6.000 ev/s) en verwerkingscapaciteit "
        "(~2.400 ev/s) zijn constant, dus de achterstand groeit met een vast verschil van ~3.600 ev/s.")
    w.p()
    w.fig(os.path.join(FIG, "bp_rss_lag.png"), "Figuur 4.1 - Scenario A: RSS en consumer lag (zelfde data als figuur 2.1).")
    w.p()
    w.h2("4.3. CH-04 - Gaat er data verloren bij een OOM-kill?")
    rows = [[r["run"], "ja" if r["oom_killed"] else "nee", n0(r["acked"]), r["silent_data_loss"], r["log_gaps"],
             r["sink_missing"], n0(r["sink_duplicates"])] for r in CH["CH-04"]]
    w.table(["Run", "OOM-kill", "Ge-ackt", "Silent data loss (log)", "Gaten in log", "Ontbreekt na herstel (sink)",
             "Dubbel verwerkt"], rows, [1500, 900, 1200, 1500, 1100, 1700, 1566])
    w.p()
    w.p("Na de OOM-kill nam een herstel-consumer het werk over vanaf de laatst gecommitte offset. Er ontbrak geen "
        "enkel ge-ackt bericht, niet in de log en niet in de doelopslag. Het aantal duplicaten "
        f"({n0(CH['CH-04'][0]['sink_duplicates'])}-{n0(CH['CH-04'][1]['sink_duplicates'])}) ligt iets lager dan "
        "op Kafka (840-1.080); dat hangt af van hoeveel berichten op het moment van de kill verwerkt maar nog "
        "niet gecommit waren, niet van de broker.")
    w.p()
    w.h2("4.4. Scenario B - broker-crash (CH-01, CH-02)")
    rows = []
    for t in ("CH-01", "CH-02"):
        for r in CH[t]:
            rows.append([t, n0(r["rate"]), r["rep"], f"acks={r['acks']}, isr={r['min_isr']}", n0(r["acked"]),
                         r["silent_data_loss"], r["log_gaps"], r["log_duplicates"], r["producer_errors"],
                         "-" if r["failover_s"] is None else nl(r["failover_s"], 1), n0(r["max_ack_latency_ms"]),
                         n0(r["sink_missing"])])
    w.table(["Test", "ev/s", "Run", "Config", "Ge-ackt", "Silent loss", "Gaten", "Dupl. (log)", "Producer-fouten",
             "Failover (s)", "Max ack-lat. (ms)", "Niet in sink*"], rows,
            [600, 550, 400, 1150, 800, 650, 550, 650, 750, 750, 900, 816])
    w.p()
    w.p("* Niet in sink = ge-ackt en aanwezig in de log, maar niet door de consumer van de test verwerkt, zie "
        "'Consumer sloeg berichten over' hieronder.")
    w.fig(os.path.join(FIG, "chaos_timeline_100.png"),
          "Figuur 4.2 - Acks per seconde en maximale ack-latency rond de SIGKILL bij 100 ev/s (run 1).")
    w.fig(os.path.join(FIG, "chaos_timeline_3000.png"),
          "Figuur 4.3 - Acks per seconde en maximale ack-latency rond de SIGKILL bij 3.000 ev/s (run 1).")
    fo = [r["failover_s"] for t in ("CH-01", "CH-02") for r in CH[t] if r["failover_s"] is not None]
    allr = CH["CH-01"] + CH["CH-02"]
    sl = sorted(stall_s("CH-01") + stall_s("CH-02"))
    normal = [x for x in sl if x < 20]
    slow = [r for r in allr if r["max_ack_latency_ms"] / 1000 >= 20]
    perr = [r for r in CH["CH-01"] if r["producer_errors"]]
    KC = K["chaos"]
    kfo = [r["failover_s"] for t in ("CH-01", "CH-02") for r in KC[t] if r["failover_s"] is not None]
    kst = [r["max_ack_latency_ms"] / 1000 for t in ("CH-01", "CH-02") for r in KC[t]]
    miss = [r for r in allr if r["sink_missing"]]
    w.lab("Failover-tijd:",
          f"Redpanda kiest via Raft sneller een nieuwe leader dan Kafka: via de metadata gemeten "
          f"{nl(min(fo), 1)}-{nl(max(fo), 1)} s (mediaan {nl(st.median(fo), 1)} s), tegen "
          f"{nl(min(kfo), 1)}-{nl(max(kfo), 1)} s op Kafka (mediaan {nl(st.median(kfo), 1)} s). In "
          f"{len(allr) - len(fo)} run(s) leverde de metadata geen bruikbare meting op ('-'). Raft detecteert een "
          "uitgevallen leader via gemiste heartbeats en start dan direct een verkiezing, zonder de 9 s session "
          "timeout die Kafka's controller hanteert. De producer merkt daar weinig van: de maximale stilstand "
          f"(hoogste ack-latency) was in {len(normal)} van {len(sl)} runs {nl(min(normal), 1)}-"
          f"{nl(max(normal), 1)} s, vergelijkbaar met Kafka ({nl(min(kst), 1)}-{nl(max(kst), 1)} s). De client moet eerst merken dat zijn "
          "verbinding met de gekilde broker dood is en nieuwe metadata ophalen; die tijd wordt door de "
          "client-instellingen bepaald, niet door de broker.")
    for r in slow:
        t = "CH-01" if r in CH["CH-01"] else "CH-02"
        w.lab(f"Uitschieter {t} {r['run'].replace('_', ' ')} ({n0(r['max_ack_latency_ms'] / 1000)} s):",
              "Dit is geen stilstand maar een capaciteitsdaling. Na de failover verwerkte het cluster nog maar "
              "~2.500 in plaats van 3.000 ev/s, ook nadat de gekilde broker na 20 s terug was. De producer liep "
              "daardoor steeds verder achter en de ack-latency liep op tot het einde van de run. Pas ~80 s na de "
              "herstart verplaatste Redpanda's automatische leader balancing het leaderschap van een aantal "
              "partities terug naar de herstarte broker (leaders.csv). Tot dan stonden de partitie-leaders op "
              "minder brokers, en met acks=all en een fsync per batch is de capaciteit per broker beperkt. Er ging "
              "niets verloren; het kwam in 1 van de 12 runs voor.")
    w.lab("CH-01 (acks=1):",
          "0 berichten silent data loss in 6 runs: elk bericht dat een ack kreeg staat in de log. Wel kreeg de "
          f"producer in {len(perr)} van de 6 runs voor een deel van de berichten een definitieve fout "
          f"({' en '.join(n0(r['producer_errors']) for r in perr)} berichten, na message.timeout.ms van 120 s). "
          "Berichten die tijdens de failover onderweg waren bereikten hun partitie niet meer; de applicatie wordt "
          "daarover geïnformeerd (geen stil verlies), maar moet ze zelf opnieuw versturen. Bij CH-02 (acks=all, "
          "idempotent) kwam dit in geen enkele run voor. Dat acks=1 geen silent loss liet zien betekent niet dat "
          "het veilig is: de ack volgt vóór replicatie én vóór fsync.")
    w.lab("CH-02 (acks=all, idempotent):",
          "0 berichten silent data loss, 0 producer-fouten en 0 duplicaten in de log in 6 runs. Een ack wordt pas "
          "gegeven als een Raft-meerderheid het bericht op schijf heeft; na het verlies van één broker heeft de "
          "nieuwe leader altijd alle bevestigde berichten.")
    for r in miss:
        t = "CH-01" if r in CH["CH-01"] else "CH-02"
        w.lab("Consumer sloeg berichten over:",
              f"In 1 van de 12 runs ({t}, {r['run'].replace('_', ' ')}) ontbreken {n0(r['sink_missing'])} "
              "bevestigde berichten in de sink, terwijl ze wel in de log staan en de consumer de log tot het einde "
              "heeft gelezen. Het gaat om aaneengesloten reeksen offsets op een paar partities, precies op het "
              "moment van de leaderwissel; in dezelfde run zijn op andere partities "
              f"{n0(r['sink_duplicates'])} berichten dubbel verwerkt. De consumer is in die run 13× gepauzeerd en "
              "hervat. De precieze oorzaak is met de verzamelde data niet vast te stellen; een waarschijnlijke "
              "kandidaat is de combinatie van pause/resume met een leaderwissel in de client (librdkafka). Het is "
              "geen verlies in de broker, maar laat zien dat ook de consumer bij een failover getest moet worden.")
    w.p()
    w.h2("4.5. Consumer-crash (CH-03)")
    rows = [[n0(r["rate"]), r["rep"], n0(r["acked"]), r["silent_data_loss"], r["sink_missing"],
             n0(r["sink_duplicates"])] for r in CH["CH-03"]]
    w.table(["ev/s", "Run", "Ge-ackt", "Silent loss (log)", "Ontbreekt in sink", "Dubbel verwerkt"], rows,
            [1300, 900, 1700, 1800, 1900, 1866])
    w.p()
    w.p("Een hard gestopte consumer leidt ook op Redpanda niet tot dataverlies: de nieuwe consumer gaat verder "
        "vanaf de laatst gecommitte offset. Het aantal duplicaten is begrensd tot de berichten die in het laatste "
        "commit-interval (1 s) verwerkt waren: ~30 bij 100 ev/s en ~1.100 bij 3.000 ev/s (Kafka: ~45 en ~1.700). "
        "Downstream systemen moeten dus ook hier idempotent zijn.")
    w.p()
    w.h2("4.6. Conclusie deelvraag 4")
    w.p("De hypothese wordt ook op Redpanda grotendeels bevestigd. Vertraagde consumers zonder flow control leiden "
        "tot een (lineair) stijgende lag en onbegrensde buffers tot een OOM-kill (2 van 2 runs, na 52 s), zonder "
        "silent data loss en zonder ontbrekende berichten na herstel (CH-04).")
    w.p("Bij een broker-crash ging in geen enkele run een bevestigd bericht verloren. Met acks=all verliep elke "
        "run zonder producer-fouten; met acks=1 kreeg de producer in twee runs voor een deel van de berichten een "
        "foutmelding (geen stil verlies, wel extra werk voor de applicatie). Redpanda kiest sneller een nieuwe "
        f"leader dan Kafka (mediaan {nl(st.median(fo), 1)} s tegen {nl(st.median(kfo), 1)} s), maar de producer ervaart een "
        f"vergelijkbare onderbreking van {nl(min(normal), 1)}-{nl(max(normal), 1)} s. In één run duurde het daarna "
        "~80 s voordat de oorspronkelijke capaciteit terug was.")
    w.lab("Antwoord / richtlijn:",
          "Dezelfde richtlijn als voor Kafka: acks=all + idempotente producer, handmatige commits van verwerkte "
          "offsets + idempotente verwerking, en begrensde buffers met pause/resume. Op Redpanda is "
          "min.insync.replicas niet nodig (Raft-meerderheid). Om de onderbreking te verkorten moet de client "
          "sneller een dode verbinding herkennen (lagere socket- en request-timeouts); de broker is hier niet de "
          "beperkende factor.")
    w.p()


def ch5(w):
    w.h1("5. Conclusie deelonderzoek Redpanda")
    b2 = BP["BP-02"]
    R = S["dv3"]["recovery"]
    w.lab("Deelvraag 2 (consumer-architectuur):",
          f"Vrijwel identiek aan Kafka. De begrensde consumer bleef onder {n0(max(r['max_rss_mb'] for r in b2))} MB "
          "zonder OOM-kill, de onbegrensde werd in 2 van 2 runs na 52 s gestopt, en de verwerkingscapaciteit "
          "is ~6× hoger dan met één thread. De consumer-architectuur is broker-onafhankelijk. De hypothese is "
          "grotendeels aangenomen.")
    w.lab("Deelvraag 3 (acks en micro-batching):",
          f"acks=all is op Redpanda veel duurder dan op Kafka ({nl(med('BM-02', 1000, 'ack_p99'))} tegen 1,06 ms "
          "P99 bij 1.000 ev/s), omdat Redpanda bij een ack de data met fsync op schijf heeft. Micro-batching "
          f"vangt daarvan bij elke belasting {n0(min(R[r][c]['ack_p99_recovery_pct'] for r in R for c in R[r]))}-"
          f"{n0(max(R[r][c]['ack_p99_recovery_pct'] for r in R for c in R[r]))}% op. De hypothese is op Redpanda "
          "bij alle belastingen aangenomen. Zonder batching blijft Redpanda bij 20.000 ev/s stabiel, waar Kafka "
          "verzadigd raakte; Kafka haalt wel een 10-85% hogere maximale throughput.")
    w.lab("Deelvraag 4 (storingen):",
          "Geen silent data loss in welke test dan ook; met acks=all + idempotence ook geen producer-fouten. "
          "Redpanda kiest sneller een nieuwe leader dan Kafka, maar de onderbreking voor de producer is "
          "vergelijkbaar (~7-13 s). De hypothese is grotendeels aangenomen (lag lineair, niet exponentieel).")
    w.lab("Vergelijking met Kafka:", "", br=False)
    ck = C["chaos"]
    w.table(["Aspect", "Kafka 3.9.1", "Redpanda v24.2.7"], [
        ["Ack P99, acks=all, 1.000 ev/s", f"{nl(med('BM-02', 1000, 'ack_p99', KT))} ms",
         f"{nl(med('BM-02', 1000, 'ack_p99'))} ms"],
        ["Ack P99, acks=all, 20.000 ev/s (zonder batching)", f"{n0(med('BM-02', 20000, 'ack_p99', KT))} ms",
         f"{nl(med('BM-02', 20000, 'ack_p99'))} ms"],
        ["Ack P99, acks=all + linger=5 ms, 20.000 ev/s", f"{nl(med('BM-03a', 20000, 'ack_p99', KT))} ms",
         f"{nl(med('BM-03a', 20000, 'ack_p99'))} ms"],
        ["Max throughput (BM-03b)", f"{n0(KT['BM-03b']['max']['throughput']['median'])} ev/s",
         f"{n0(T['BM-03b']['max']['throughput']['median'])} ev/s"],
        ["Durability bij een ack (acks=all)", "2 replica's in het geheugen", "meerderheid op schijf (fsync)"],
        ["Leader failover, CH-02 (mediaan)", f"{nl(ck['CH-02']['Kafka']['failover_s_median'], 1)} s",
         f"{nl(ck['CH-02']['Redpanda']['failover_s_median'], 1)} s"],
        ["Stilstand producer bij broker-crash, CH-02 (mediaan)", f"{nl(ck['CH-02']['Kafka']['stall_s_median'], 1)} s",
         f"{nl(ck['CH-02']['Redpanda']['stall_s_median'], 1)} s"],
        ["Silent data loss (alle chaos-runs)", "0", "0"],
        ["OOM-kill onbegrensde consumer", "2/2, na 52 s", "2/2, na 52 s"],
    ], [3800, 2833, 2833])
    w.p()
    w.fig(os.path.join(CFIG, "cmp_dv3_ack_p99.png"), "Figuur 5.1 - P99 ack-latency, Kafka tegenover Redpanda.")
    w.fig(os.path.join(CFIG, "cmp_dv3_max_throughput.png"), "Figuur 5.2 - Maximale throughput, Kafka tegenover Redpanda.")
    w.fig(os.path.join(CFIG, "cmp_chaos_stall.png"), "Figuur 5.3 - Stilstand van de producer bij een broker-crash.")
    w.lab("Advies voor de configuratie:",
          "Voor zero-data-loss op Redpanda: acks=all met een idempotente producer en altijd micro-batching "
          "(linger.ms 5-10 ms), een consumer met begrensde buffers en pause()/resume(), handmatige commits van "
          "alleen verwerkte berichten en idempotente verwerking achter de consumer. Redpanda is de betere keuze "
          "als data bij een ack echt op schijf moet staan en de latency bij pieken voorspelbaar moet blijven; "
          "Kafka als maximale throughput en de laagste latency bij acks=all belangrijker zijn.")
    w.lab("Beperkingen:",
          "Alle metingen zijn op één computer gedaan, binnen de Docker Desktop-VM. De fsync-kosten van Redpanda "
          "zijn daardoor waarschijnlijk hoger dan op echte servers, terwijl de replicatiekosten van Kafka juist "
          "lager zijn dan tussen echte servers. Het CPU-gebruik is door het actieve pollen van Seastar niet "
          "eerlijk te vergelijken. De chaos-tests zijn na het verhelpen van drie gebreken in de testopstelling "
          "(§4.1) opnieuw uitgevoerd, ook voor Kafka (CH-01 en CH-02). In de oorspronkelijke Kafka-meting "
          "ontbraken door de te vroeg stoppende test-consumer 126.358 berichten in de sink (niet in de log); met "
          "de aangepaste opstelling ontbreekt op Kafka niets meer. De overige Kafka-cijfers komen uit het "
          "Kafka-deelonderzoek; failover- en stilstandtijden zijn uit de nieuwe meting.")
    w.p()


def ch6(w):
    w.h1("6. Bronvermelding en Bijlagen")
    w.p("Git Code Repository en Configuratiebestanden")
    w.p()
    w.h2("6.1 Bronnen")
    for s in [
        "[1] Apache Software Foundation. (2025). Apache Kafka Documentation - Design, Consumer & Producer configs. https://kafka.apache.org/documentation/",
        "[4] Confluent. librdkafka - CONFIGURATION.md. https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md",
        "[7] Kleppmann, M. (2017). Designing Data-Intensive Applications, hfst. 5 'Replication' en 11 'Stream Processing'. O'Reilly.",
        "[9] Basiri, A. et al. (2016). Chaos Engineering. IEEE Software, 33(3), 35-41.",
        "[10] Principles of Chaos Engineering. https://principlesofchaos.org/",
        "[11] Docker. Resource constraints (memory, OOM). https://docs.docker.com/engine/containers/resource_constraints/",
        "[12] Tene, G. (2015). How NOT to Measure Latency (coordinated omission). Strange Loop / QCon.",
        "[13] HBO-i. ICT Research Methods. https://ictresearchmethods.nl/",
        "[15] Redpanda Data. Redpanda Documentation - Architecture, Kafka compatibility, producer acks. https://docs.redpanda.com/",
        "[16] ScyllaDB. Seastar - high-performance server application framework (thread-per-core). https://seastar.io/",
        "[17] Ongaro, D., & Ousterhout, J. (2014). In Search of an Understandable Consensus Algorithm (Raft). USENIX ATC.",
    ]:
        w.p(s)
    w.p("Nummering gelijk aan het Kafka-deelonderzoek; bronnen [15]-[17] zijn nieuw.")
    w.p()
    w.h2("6.2 Bijlage A - Reproduceren")
    w.p("Alle code, configuratie en ruwe meetdata staan in de map Project/ (zie ook Project/README.md). De "
        "Redpanda-metingen zijn als volgt uitgevoerd:")
    for line in ["python orchestrator/run_experiments.py down --engine kafka",
                 "python orchestrator/run_experiments.py up   --engine redpanda",
                 "python orchestrator/run_experiments.py all  --engine redpanda",
                 "RESULTS_DIR=results_redpanda python orchestrator/analyze.py",
                 "python orchestrator/compare_engines.py",
                 "python orchestrator/build_redpanda_report.py",
                 "python orchestrator/run_experiments.py down --engine redpanda"]:
        p = w.p(line)
        p.runs[0].font.name = "Consolas"
        p.runs[0].font.size = Pt(9)
    w.p()
    w.h2("6.3 Bijlage B - Mappenstructuur resultaten")
    for line in ["results_redpanda/", "  dv3/BM-xx/rateNNNN_repN/   producer.json, consumer.json, consumer_ts.csv, docker_stats.csv",
                 "  bp/BP-0x/repN/             consumer.json, consumer_ts.csv, lag_ts.csv",
                 "  chaos/CH-0x/rateNNNN_repN/ producer.json, consumer.json, verify.json, leaders.csv, acked.txt, sink.txt",
                 "  figures/                   grafieken uit analyze.py",
                 "  summary.json               samenvatting (mediaan, min, max per test)",
                 "results_compare/             compare.json + figures/ (Kafka tegenover Redpanda)"]:
        p = w.p(line)
        p.runs[0].font.name = "Consolas"
        p.runs[0].font.size = Pt(9)


def main():
    doc = Document(TEMPLATE)
    proto = strip_template(doc)
    title_page(doc)
    w = W(doc)
    ch1(w)
    ch2(w, proto)
    ch3(w)
    ch4(w)
    ch5(w)
    ch6(w)
    doc.save(OUT)
    print("geschreven:", OUT)


if __name__ == "__main__":
    main()
