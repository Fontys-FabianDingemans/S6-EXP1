# -*- coding: utf-8 -*-
"""Discussie DV3, volledige sectie DV4 en synthese (data-gedreven)."""
import os

from doc_text import f, n0


def _g(S3, t, k, m, s="median"):
    try:
        return S3["tests"][t][k][m][s]
    except (KeyError, TypeError):
        return None


# ====================================================================== DV3
def dv3_discussion(doc, S, H):
    para, bullets = H["para"], H["bullets"]
    S3 = S["dv3"]
    g = lambda t, k, m: _g(S3, t, k, m)  # noqa: E731
    rec = S3["recovery"]
    rng3 = lambda t, k, m: f"{f(S3['tests'][t][k][m]['min'], 2)}–{f(S3['tests'][t][k][m]['max'], 2)}"  # noqa: E731
    doc.add_heading("3.4 Analyse", 2)
    bullets(doc, [
        ("Lage belasting (1.000 ev/s): ", f"acks=all kost op de P99 slechts {f(g('BM-02','rate1000','ack_p99') - g('BM-01','rate1000','ack_p99'), 2)} ms "
         f"extra ({f(g('BM-01','rate1000','ack_p99'), 2)} → {f(g('BM-02','rate1000','ack_p99'), 2)} ms). De replicatie naar twee "
         "followers verloopt via een virtueel netwerk en is vrijwel gratis. Micro-batching voegt hier juist de "
         f"volle linger-tijd toe (P99 {f(g('BM-03a','rate1000','ack_p99'), 1)} ms bij 5 ms en "
         f"{f(g('BM-03b','rate1000','ack_p99'), 1)} ms bij 10 ms): er is te weinig verkeer om batches te vullen, "
         "dus elk bericht wacht gewoon tot de timer afloopt."),
        ("Verhoogde belasting (5.000 ev/s): ", f"de meerkosten van acks=all lopen op tot "
         f"{f(rec['rate5000']['BM-03a']['durability_overhead_ack_p99_ms'], 1)} ms op de P99 "
         f"({f(g('BM-01','rate5000','ack_p99'), 2)} → {f(g('BM-02','rate5000','ack_p99'), 2)} ms). Micro-batching is hier "
         f"op de mediaan iets trager met linger=5 ms ({f(g('BM-03a','rate5000','ack_p99'), 2)} ms, −32% herstel), maar veel "
         f"voorspelbaarder: de P99 varieert over de runs van {rng3('BM-03a','rate5000','ack_p99')} ms, tegen "
         f"{rng3('BM-02','rate5000','ack_p99')} ms zonder batching, en de P99.9 is lager "
         f"({f(g('BM-03a','rate5000','ack_p999'), 2)} vs. {f(g('BM-02','rate5000','ack_p999'), 2)} ms). Hier ligt het "
         "omslagpunt: zonder batching ontstaan de eerste wachtrijen bij de broker."),
        ("Pieklast (20.000 ev/s): ", f"zonder batching raakt het cluster verzadigd. Elk bericht gaat als eigen "
         f"request naar de broker; de P99 loopt op tot {f(g('BM-01','rate20000','ack_p99'), 0)} ms (acks=1) en "
         f"{f(g('BM-02','rate20000','ack_p99'), 0)} ms (acks=all). De brokers gebruiken samen "
         f"{n0(g('BM-01','rate20000','broker_cpu_pct'))}% resp. {n0(g('BM-02','rate20000','broker_cpu_pct'))}% CPU. "
         f"Met linger=5 ms daalt de P99 naar {f(g('BM-03a','rate20000','ack_p99'), 1)} ms en de broker-CPU naar "
         f"{n0(g('BM-03a','rate20000','broker_cpu_pct'))}%. Micro-batching heft de meerkosten van acks=all hier niet "
         f"alleen op, maar maakt acks=all + batching ~{n0(g('BM-01','rate20000','ack_p99') / g('BM-03a','rate20000','ack_p99'))}× "
         "sneller dan acks=1 zonder batching (herstel > 100%). Opvallend is de spreiding bij BM-01: in één van de "
         "drie runs bleef het cluster nét onder het verzadigingspunt (P99 17 ms), in de andere twee niet. 20.000 ev/s "
         "zonder batching ligt dus precies op de rand van wat dit cluster aankan."),
        ("Throughput: ", "bij alle vaste tempo's werd het doeltempo gehaald (geen enkele configuratie liep achter). "
         f"Bij onbegrensd tempo haalt linger=5/10 ms {n0(S3['tests']['BM-03a']['max']['throughput']['median'])}–"
         f"{n0(S3['tests']['BM-03b']['max']['throughput']['median'])} ev/s, tegen "
         f"{n0(S3['tests']['BM-01']['max']['throughput']['median'])} (BM-01) en "
         f"{n0(S3['tests']['BM-02']['max']['throughput']['median'])} (BM-02). In deze meting is de Python-producer "
         "zelf (één thread, ~1 CPU-core) de bottleneck, niet het cluster; de absolute maxima zijn daarom een "
         "ondergrens van wat Kafka aankan."),
        ("Zero-data-loss: ", "in geen enkele DV3-run trad een fout of verlies op (alle berichten ge-ackt en "
         "geconsumeerd). Of acks=all ook bij een storing zero-data-loss garandeert, wordt in DV4 getest (CH-01 vs. CH-02)."),
    ])
    doc.add_heading("3.5 Conclusie deelvraag 3", 2)
    para(doc, "Het eerste deel van de hypothese is bevestigd: acks=all verhoogt de P99-latency ten opzichte van "
              "acks=1 bij elke belasting, en die meerkosten nemen toe met de belasting (van minder dan 1 ms bij "
              "1.000 ev/s tot ruim een seconde bij 20.000 ev/s zonder batching). Het tweede deel is "
              "belastingsafhankelijk: bij pieklast vangt micro-batching de vertraging ruimschoots op (> 100% herstel, "
              "ver boven de 30%-grens), maar bij lage en middelmatige belasting is het effect nul of negatief, "
              "omdat linger.ms dan direct als extra wachttijd optelt. De hypothese wordt daarom aangenomen voor "
              "pieklast en verworpen voor normale belasting.")
    para(doc, "Gebruik acks=all met min.insync.replicas=2 (de durability-kosten zijn bij normale belasting "
              "verwaarloosbaar). Stel linger.ms niet op 0 maar op een kleine waarde (~5 ms) als er pieken "
              "boven enkele duizenden events/s verwacht worden: dit kost bij lage belasting maximaal de linger-tijd, "
              "maar voorkomt bij pieklast verzadiging van de brokers (bij 20.000 ev/s een P99 van ~6 ms in plaats van 0,7–2,3 s, en ~6–10× minder broker-CPU)."
              "Voor latency-kritische stromen met constante lage belasting is linger.ms=0 beter.",
         bold_prefix="Antwoord / richtlijn: ")


# ====================================================================== DV4
def dv4_text(doc, S, fig, H):
    para, bullets, table, figure = H["para"], H["bullets"], H["table"], H["figure"]
    ch, bp = S["chaos"], S["bp"]
    doc.add_heading("4. Deelvraag 4 – Resilience & chaos engineering", 1)
    para(doc, "Hoe reageert het systeem wanneer consumers bewust worden vertraagd of nodes crashen: treedt er "
              "silent data loss, consumer lag explosie of OOM-killing op?", bold_prefix="Vraag: ")
    para(doc, "Vertraagde consumers zonder upstream-throttling leiden tot een exponentiële stijging van consumer "
              "lag, waarbij onbegrensde in-memory buffers resulteren in Linux OOM-kills zonder dat er silent "
              "data loss op de message log optreedt.", bold_prefix="Hypothese: ")
    doc.add_heading("4.1 Methode (Lab: system test, chaos engineering)", 2)
    para(doc, "Volgens de principes van chaos engineering [9][10] is eerst een stabiele toestand gedefinieerd "
              "(alle ge-ackte berichten staan in de log en worden verwerkt), daarna is bewust een storing "
              "geïnjecteerd tijdens belasting, en is gemeten of de stabiele toestand behouden bleef.")
    table(doc, ["Test", "Storing", "Configuratie", "Belasting", "Herhalingen"], [
        ["BP-01 / BP-02", "Scenario A: +50 ms downstream-vertraging per batch", "onbegrensd / begrensd, 256 MB", "6.000 ev/s", "2"],
        ["CH-01", "Scenario B: SIGKILL op de leader van partitie 0 (t=20 s), herstart t=40 s",
         "acks=1, min.insync.replicas=1", "100 en 3.000 ev/s", "3"],
        ["CH-02", "Scenario B", "acks=all, min.insync.replicas=2, idempotent", "100 en 3.000 ev/s", "3"],
        ["CH-03", "SIGKILL op de consumer (t=20 s), nieuwe consumer na 5 s", "acks=all, bounded consumer", "100 en 3.000 ev/s", "2"],
        ["CH-04", "OOM-kill van een onbegrensde consumer, daarna herstel-consumer", "acks=all, idempotent", "6.000 ev/s", "2"],
    ], widths=[2.3, 5.5, 4.5, 2.7, 2])

    # ---------------- scenario A
    doc.add_heading("4.2 Scenario A – vertraagde consumer: lag en OOM", 2)
    oom = [r for r in bp.get("BP-01", []) if r["oom_killed"]]
    b2 = bp.get("BP-02", [])
    if oom:
        r = oom[0]
        para(doc, f"De onbegrensde consumer (BP-01) werd in {len(oom)} van {len(bp['BP-01'])} runs na "
                  f"{n0(r['survived_s'])} s door de Linux OOM-killer gestopt (exit code 137, RSS "
                  f"{n0(r['max_rss_mb'])} MB bij een limiet van 256 MB). Op dat moment stonden "
                  f"{n0(r['max_queued'])} opgehaalde maar onverwerkte berichten in het geheugen. De begrensde "
                  f"consumer (BP-02) bleef in alle runs onder {n0(max(x['max_rss_mb'] for x in b2))} MB.")
    para(doc, "De consumer lag stijgt in beide gevallen lineair (niet exponentieel): de instroom (6.000 ev/s) en "
              "verwerkingscapaciteit (~2.400 ev/s) zijn constant, dus de achterstand groeit met een vast verschil "
              "van ~3.600 ev/s. Exponentiële groei zou alleen optreden als de verwerking zelf trager wordt naarmate "
              "de achterstand groeit (bv. door GC-druk of swap); dat is binnen 256 MB zonder swap niet waargenomen.")
    figure(doc, fig("bp_rss_lag.png"), "Figuur 4.1 – Scenario A: RSS en consumer lag (zelfde data als figuur 2.1).")

    # ---------------- CH-04
    c4 = ch.get("CH-04", [])
    doc.add_heading("4.3 CH-04 – Gaat er data verloren bij een OOM-kill?", 2)
    if c4:
        rows = [[r["run"], "JA" if r["oom_killed"] else "nee", n0(r["acked"]), r["silent_data_loss"],
                 r["log_gaps"], r["sink_missing"], n0(r["sink_duplicates"])] for r in c4]
        table(doc, ["Run", "OOM-kill", "Ge-ackt", "Silent data loss (log)", "Gaten in log",
                    "Ontbreekt na herstel (sink)", "Dubbel verwerkt"], rows, widths=[3, 1.6, 2, 2.4, 1.8, 2.8, 2.2])
        lost = sum(r["sink_missing"] or 0 for r in c4) + sum(r["silent_data_loss"] for r in c4)
        para(doc, ("Na de OOM-kill nam een herstel-consumer in dezelfde consumer group het werk over vanaf de "
                   "laatst gecommitte offset. " +
                   ("Er ontbrak geen enkel ge-ackt bericht, niet in de log en niet in de doelopslag. "
                    if lost == 0 else f"In totaal ontbraken {lost} berichten. ") +
                   "De berichten die vóór de crash al verwerkt maar nog niet gecommit waren, zijn opnieuw "
                   "verwerkt (duplicaten). Dit is het verwachte at-least-once-gedrag: de OOM-kill kost tijd en "
                   "dubbel werk, maar geen data, omdat offsets alleen voor volledig verwerkte berichten gecommit worden."))
    else:
        para(doc, "(Nog geen resultaten.)")

    # ---------------- scenario B
    doc.add_heading("4.4 Scenario B – broker-crash (CH-01, CH-02)", 2)
    rows = []
    for t in ("CH-01", "CH-02"):
        for r in ch.get(t, []):
            rows.append([t, n0(r["rate"]), r["rep"], f"acks={r['acks']}, isr={r['min_isr']}", n0(r["acked"]),
                         r["silent_data_loss"], r["log_gaps"], r["log_duplicates"], r["producer_errors"],
                         f(r["failover_s"], 1), n0(r["max_ack_latency_ms"])])
    table(doc, ["Test", "ev/s", "Run", "Config", "Ge-ackt", "Silent loss", "Gaten", "Dupl. (log)",
                "Producer-fouten", "Failover (s)", "Max ack-lat. (ms)"], rows,
          widths=[1.3, 1.2, 0.9, 2.6, 1.6, 1.4, 1.2, 1.4, 1.6, 1.6, 1.9], font=8,
          highlight=lambda ri, c, v: c == 5 and v not in (0, "0"))
    for rate in (100, 3000):
        p = fig(f"chaos_timeline_{rate}.png")
        if os.path.exists(p):
            figure(doc, p, f"Figuur 4.{2 if rate == 100 else 3} – Acks per seconde en maximale ack-latency rond "
                           f"de SIGKILL bij {n0(rate)} ev/s (run 1).")
    from doc_results_text import _chaos_findings
    _chaos_findings(doc, S, H)

    # ---------------- CH-03
    doc.add_heading("4.5 Consumer-crash (CH-03)", 2)
    rows = [[n0(r["rate"]), r["rep"], n0(r["acked"]), r["silent_data_loss"], r["sink_missing"], n0(r["sink_duplicates"])]
            for r in ch.get("CH-03", [])]
    table(doc, ["ev/s", "Run", "Ge-ackt", "Silent loss (log)", "Ontbreekt in sink", "Dubbel verwerkt"], rows,
          widths=[2, 1.5, 2.5, 3, 3, 3])
    para(doc, "Een hard gestopte consumer leidt niet tot dataverlies: de nieuwe consumer gaat verder vanaf de "
              "laatst gecommitte offset. Het aantal duplicaten is begrensd tot de berichten die in het laatste "
              "commit-interval (1 s) verwerkt waren; bij hogere belasting dus meer duplicaten. Downstream systemen "
              "moeten daarom idempotent zijn (bv. upsert op het uuid van het event), zoals ook in DV1 geconcludeerd.")

    doc.add_heading("4.6 Conclusie deelvraag 4", 2)
    from doc_results_text import _dv4_conclusion
    _dv4_conclusion(doc, S, H)


def _chaos_findings(doc, S, H):
    bullets = H["bullets"]
    ch = S["chaos"]
    c1, c2 = ch.get("CH-01", []), ch.get("CH-02", [])
    loss1 = sum(r["silent_data_loss"] for r in c1)
    loss2 = sum(r["silent_data_loss"] for r in c2)
    runs_loss1 = sum(1 for r in c1 if r["silent_data_loss"] > 0)
    fo = [r["failover_s"] for r in c1 + c2 if r["failover_s"] is not None]
    dup2 = sum(r["log_duplicates"] for r in c2)
    dup1 = sum(r["log_duplicates"] for r in c1)
    stall = [r["max_ack_latency_ms"] for r in c1 + c2]
    items = [
        ("Failover-tijd: ", f"de producer ervoer per crash een maximale stilstand van "
         f"{f(min(stall) / 1000, 1)}–{f(max(stall) / 1000, 1)} s (hoogste ack-latency), gemiddeld "
         f"{f(sum(stall) / len(stall) / 1000, 1)} s. Via de metadata gemeten duurde het {f(min(fo), 0)}–{f(max(fo), 0)} s "
         "voordat alle partities van de gekilde broker een nieuwe leader hadden; die meting heeft een resolutie "
         "van ~2 s, omdat metadata-requests naar de dode broker tegen de time-out van 2 s aanlopen. De ondergrens "
         "wordt bepaald door broker.session.timeout.ms (standaard 9 s in KRaft): de controller zet de gekilde broker "
         "pas na het verlopen van zijn sessie op 'fenced' en kiest dan een nieuwe leader uit de ISR. Gedurende die "
         "tijd kunnen de partities van de gekilde broker niet beschreven worden; de producer buffert en verstuurt "
         "opnieuw (zichtbaar als dip in acks/s en een piek in ack-latency in figuur 4.2/4.3). Geen enkel bericht "
         "kreeg een definitieve fout: message.timeout.ms (120 s) is ruim langer dan de failover. "
         "Opvallend verschil (figuur 4.3): bij acks=1 vallen alleen de partities van de gekilde leader stil "
         "(~2/3 van de acks loopt door), bij acks=all valt de héle topic stil. Elke partitie heeft de gekilde "
         "broker als follower in de ISR, en de leader wacht op die follower totdat hij uit de ISR is verwijderd. "
         "Durability kost bij een crash dus beschikbaarheid van alle partities, niet alleen van de getroffen."
         if fo else "Geen failover-data."),
        ("CH-01 (acks=1, min.isr=1): ", f"{loss1} berichten silent data loss in {runs_loss1} van {len(c1)} runs. " +
         ("Met acks=1 bevestigt de leader een bericht zodra hij het zelf heeft geschreven; berichten die op het "
          "moment van de SIGKILL nog niet naar een follower waren gekopieerd, worden bij het herstarten van de oude "
          "leader weggegooid (log truncation tot de offset van de nieuwe leader [3]). De producer heeft voor deze "
          "berichten wél een succesvolle ack ontvangen: dit is precies 'silent' data loss."
          if loss1 > 0 else
          "Ondanks acks=1 ging in deze runs niets verloren. Dat betekent niet dat acks=1 veilig is: verlies treedt "
          "alleen op voor berichten die op het exacte moment van de crash wél ge-ackt maar nog niet gerepliceerd "
          "waren. Op deze machine repliceren followers binnen enkele milliseconden, waardoor dat venster erg klein "
          "is. Het risico bestaat theoretisch wel, maar is in deze opstelling niet aangetoond.")),
        ("CH-02 (acks=all, min.isr=2, idempotent): ", f"{loss2} berichten silent data loss in {len(c2)} runs, "
         f"{dup2} duplicaten in de log. Een ack wordt pas gegeven als minimaal twee replica's het bericht hebben; "
         "na het verlies van één broker heeft de nieuwe leader dus altijd alle bevestigde berichten. Door de "
         "idempotente producer leiden de retries tijdens de failover niet tot duplicaten in de log."),
        ("Duplicaten zonder idempotence: ", f"CH-01 (niet-idempotent) had in totaal {dup1} duplicaten in de log. " +
         ("Die ontstaan door retries van berichten waarvan de ack verloren ging tijdens de crash."
          if dup1 else "Een retry levert alleen een duplicaat op als de broker het bericht wél schreef maar de ack "
          "de producer niet bereikte. Dat gebeurde in deze runs niet: in-flight requests naar de gekilde broker "
          "waren nog niet geschreven. Idempotence blijft nodig voor het geval dat dat wel gebeurt.")),
    ]
    bullets(doc, items)


def _dv4_conclusion(doc, S, H):
    para = H["para"]
    ch, bp = S["chaos"], S["bp"]
    loss1 = sum(r["silent_data_loss"] for r in ch.get("CH-01", []))
    loss2 = sum(r["silent_data_loss"] for r in ch.get("CH-02", []))
    c4 = ch.get("CH-04", [])
    lost4 = sum((r["sink_missing"] or 0) + r["silent_data_loss"] for r in c4)
    oom_n = sum(1 for r in bp.get("BP-01", []) if r["oom_killed"])
    para(doc, f"De hypothese wordt grotendeels bevestigd. Vertraagde consumers zonder flow control leiden tot een "
              f"sterk stijgende consumer lag en onbegrensde buffers tot een OOM-kill (in {oom_n} van "
              f"{len(bp.get('BP-01', []))} runs, binnen ~1 minuut). Daarbij trad geen silent data loss op de "
              f"message log op" + (f", en ook na herstel ontbrak niets ({len(c4)} runs CH-04)" if c4 and lost4 == 0 else "") +
              ". Eén nuance: de lag stijgt in deze opstelling lineair en niet exponentieel.")
    para(doc, "Bij een broker-crash bepaalt de durability-configuratie het resultaat: met acks=all en "
              f"min.insync.replicas=2 ging in geen enkele run data verloren ({loss2} berichten), terwijl acks=1 "
              + (f"wel silent data loss veroorzaakte ({loss1} berichten). " if loss1 else
                 "in deze opstelling toevallig ook verliesvrij bleef, maar geen garantie geeft. ") +
              "De prijs van een crash is in beide gevallen een onderbreking van 9–14 s; bij acks=all geldt die voor de hele topic, bij acks=1 alleen voor de partities van de gekilde broker.")
    para(doc, "Zero-data-loss bij crashes vraagt om acks=all + min.insync.replicas=2 + idempotente producer aan "
              "de producerkant, en om handmatige commits van verwerkte offsets + idempotente verwerking aan de "
              "consumerkant. Begrensde buffers met pause/resume voorkomen de OOM-kill zelf. De failover-tijd "
              "kan verkort worden door broker.session.timeout.ms te verlagen, ten koste van meer kans op "
              "onterechte failovers bij korte haperingen.", bold_prefix="Antwoord / richtlijn: ")


# ====================================================================== Synthese
def synthese_text(doc, S, H):
    para, table = H["para"], H["table"]
    doc.add_heading("5. Synthese en evaluatie van de hypotheses", 1)
    doc.add_heading("5.1 Overzicht hypotheses", 2)
    table(doc, ["Deelvraag", "Hypothese (kern)", "Oordeel", "Belangrijkste bewijs"], [
        ["DV2", "1-op-1 partitie↔thread + begrensde queue + poll-throttling voorkomt OOM en rebalance storms, "
                "ten koste van gecontroleerde lag",
         "Grotendeels aangenomen",
         "BP-02: 0 OOM, ~6× sneller dan single-thread; BP-01: OOM. Rebalance storms in geen enkele variant opgetreden."],
        ["DV3", "acks=all verhoogt P99; micro-batching vangt ≥ 30% op",
         "Aangenomen bij pieklast, verworpen bij normale belasting",
         "20k ev/s: > 100% herstel; 1k ev/s: linger voegt 5–10 ms toe."],
        ["DV4", "Trage consumer zonder throttling → lag-explosie + OOM, zonder silent data loss",
         "Grotendeels aangenomen",
         "OOM in BP-01/CH-04, 0 verlies na herstel; lag lineair i.p.v. exponentieel."],
    ], widths=[1.8, 5.5, 3.2, 6.5])
    doc.add_heading("5.2 Bijdrage aan de hoofdvraag", 2)
    para(doc, "De hoofdvraag vraagt hoe een event streaming architectuur ontworpen en geconfigureerd moet worden "
              "voor zero-data-loss en stabiliteit tegen minimale latency- en throughput-kosten. DV2–DV4 leveren de "
              "volgende integrale configuratie op:")
    table(doc, ["Laag", "Instelling", "Effect (gemeten)"], [
        ["Topic", "replication.factor=3, min.insync.replicas=2, unclean leader election uit",
         "Overleeft het verlies van 1 broker zonder dataverlies (CH-02)."],
        ["Producer", "acks=all, enable.idempotence=true", "0 verlies en 0 duplicaten in de log bij leader-crash."],
        ["Producer", "linger.ms ≈ 5", "Bij 20.000 ev/s P99 ~6 ms i.p.v. 2,3 s en ~6× minder broker-CPU; bij lage last +5 ms."],
        ["Consumer", "1 poll-thread + worker per partitie", "~6× meer verwerkingscapaciteit dan single-thread."],
        ["Consumer", "Begrensde buffer + pause()/resume()", "Geheugen begrensd (< 75 MB i.p.v. OOM bij 256 MB)."],
        ["Consumer", "enable.auto.commit=false, commit alleen verwerkte offsets", "0 verlies na consumer-crash en OOM-kill; wel duplicaten."],
        ["Downstream", "Idempotente verwerking (upsert op event-uuid)", "Maakt de at-least-once-duplicaten onschadelijk."],
        ["Monitoring", "Lag + buffer-vulgraad + pause-status", "Lag alleen verbergt geheugendruk (BP-01)."],
    ], widths=[2.2, 7, 7.8])
    doc.add_heading("5.3 Aanbevelingen voor vervolgonderzoek", 2)
    H["bullets"](doc, [
        "Herhaal DV3 en CH-01 op meerdere fysieke machines: de echte netwerk-latency maakt acks=all duurder en "
        "het replicatievenster bij acks=1 groter (meer kans op aantoonbaar verlies).",
        "Simuleer een volledige node-uitval (stroom eraf) in plaats van alleen een proces-kill, zodat ook "
        "niet-ge-fsyncte data in de page cache verloren gaat.",
        "Vergelijk met Redpanda (geen JVM/GC, eigen fsync-gedrag) uit het theoretisch kader.",
        "Onderzoek consumer-autoscaling op basis van lag, zodat backpressure niet alleen beschermt maar de "
        "achterstand ook wegwerkt.",
        "Gebruik een producer in een gecompileerde taal (Java/Go) om de maximale throughput van het cluster "
        "zelf te meten in plaats van die van de load generator.",
    ])
