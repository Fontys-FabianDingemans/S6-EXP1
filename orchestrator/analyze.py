"""Analyse van alle testruns -> results/summary.json + results/figures/*.png"""
import csv
import glob
import json
import os
import statistics as st
from datetime import datetime, timezone

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.environ.get("RESULTS_DIR", os.path.join(ROOT, "results"))
FIG = os.path.join(RES, "figures")
os.makedirs(FIG, exist_ok=True)

COLORS = {"BM-01": "#2a78d6", "BM-02": "#d64a2a", "BM-03a": "#1e9e6a", "BM-03b": "#8a5ad6",
          "BP-00": "#888888", "BP-01": "#d64a2a", "BP-02": "#2a78d6",
          "CH-01": "#d64a2a", "CH-02": "#2a78d6", "CH-03": "#1e9e6a"}
LABELS = {"BM-01": "BM-01 acks=1, linger=0", "BM-02": "BM-02 acks=all, linger=0",
          "BM-03a": "BM-03a acks=all, linger=5ms", "BM-03b": "BM-03b acks=all, linger=10ms",
          "BP-00": "BP-00 sync (1 thread, inline)", "BP-01": "BP-01 unbounded queue",
          "BP-02": "BP-02 bounded + pause/resume"}


def load(p):
    with open(p) as f:
        return json.load(f)


def agg(vals):
    vals = [v for v in vals if v is not None]
    if not vals:
        return None
    return {"median": st.median(vals), "mean": st.mean(vals), "min": min(vals), "max": max(vals),
            "sd": st.stdev(vals) if len(vals) > 1 else 0.0, "n": len(vals)}


def broker_cpu(path, t_from=None, t_to=None):
    if not os.path.exists(path):
        return None
    per_t = {}
    with open(path) as f:
        for r in csv.DictReader(f):
            if r["name"].startswith(("kafka", "rp")):
                per_t.setdefault(r["t_epoch"], 0.0)
                per_t[r["t_epoch"]] += float(r["cpu_pct"])
    vals = list(per_t.values())[1:]  # eerste sample bevat opstart
    return st.mean(vals) if vals else None


# --------------------------------------------------------------------------- DV3
def analyze_dv3():
    out = {}
    tests = ["BM-01", "BM-02", "BM-03a", "BM-03b"]
    rates = set()
    for t in tests:
        for d in glob.glob(os.path.join(RES, "dv3", t, "*")):
            run = os.path.basename(d)
            key = run.rsplit("_rep", 1)[0]
            pj = os.path.join(d, "producer.json")
            if not os.path.exists(pj):
                continue
            p = load(pj)
            c = load(os.path.join(d, "consumer.json")) if os.path.exists(os.path.join(d, "consumer.json")) else None
            rec = out.setdefault(t, {}).setdefault(key, {"runs": []})
            rec["runs"].append({
                "ack_p50": p["ack_latency_ms"]["p50"], "ack_p99": p["ack_latency_ms"]["p99"],
                "ack_p999": p["ack_latency_ms"]["p99.9"],
                "throughput": p["throughput_eps"], "producer_cpu_ms_per_1k": p["cpu_ms_per_1k_msgs"],
                "e2e_p50": c["e2e_latency_ms"]["p50"] if c else None,
                "e2e_p99": c["e2e_latency_ms"]["p99"] if c else None,
                "consumed": c["processed"] if c else None, "acked": p["acked"], "errors": p["errors"],
                "broker_cpu_pct": broker_cpu(os.path.join(d, "docker_stats.csv")),
            })
            if key.startswith("rate"):
                rates.add(int(key[4:]))
    for t in out:
        for key, rec in out[t].items():
            for m in rec["runs"][0]:
                rec[m] = agg([r[m] for r in rec["runs"]])
    rates = sorted(rates)

    # % P99-herstel door micro-batching t.o.v. BM-02
    recovery = {}
    for r in rates:
        k = f"rate{r}"
        try:
            p1 = out["BM-01"][k]["ack_p99"]["median"]; p2 = out["BM-02"][k]["ack_p99"]["median"]
            e1 = out["BM-01"][k]["e2e_p99"]["median"]; e2 = out["BM-02"][k]["e2e_p99"]["median"]
        except (KeyError, TypeError):
            continue
        recovery[k] = {}
        for t3 in ("BM-03a", "BM-03b"):
            p3 = out[t3][k]["ack_p99"]["median"]; e3 = out[t3][k]["e2e_p99"]["median"]
            recovery[k][t3] = {
                "durability_overhead_ack_p99_ms": p2 - p1,
                # alleen zinvol als acks=all meetbare meerkosten heeft (> 0,25 ms)
                "ack_p99_recovery_pct": 100 * (p2 - p3) / (p2 - p1) if p2 - p1 > 0.25 else None,
                "e2e_p99_recovery_pct": 100 * (e2 - e3) / (e2 - e1) if e2 - e1 > 0.25 else None,
                "bm03_minus_bm02_ack_p99_ms": p3 - p2,
            }

    # figuren
    def grouped(metric, title, ylabel, fname, logy=False):
        fig, ax = plt.subplots(figsize=(8, 4.2))
        w = 0.2
        for i, t in enumerate(tests):
            xs, ys, lo, hi = [], [], [], []
            for j, r in enumerate(rates):
                a = out.get(t, {}).get(f"rate{r}", {}).get(metric)
                if a:
                    xs.append(j + (i - 1.5) * w); ys.append(a["median"])
                    lo.append(a["median"] - a["min"]); hi.append(a["max"] - a["median"])
            ax.bar(xs, ys, w, yerr=[lo, hi], capsize=3, color=COLORS[t], label=LABELS[t])
        ax.set_xticks(range(len(rates)))
        ax.set_xticklabels([f"{r:,} ev/s".replace(",", ".") for r in rates])
        ax.set_ylabel(ylabel); ax.set_title(title)
        if logy:
            ax.set_yscale("log")
        ax.grid(axis="y", alpha=.3); ax.legend(fontsize=8)
        fig.tight_layout(); fig.savefig(os.path.join(FIG, fname), dpi=150); plt.close(fig)

    grouped("ack_p99", "Producer acknowledgment-latency P99 (mediaan van 3 runs, foutbalk = min-max)", "ms (log-schaal)", "dv3_ack_p99.png", logy=True)
    grouped("ack_p50", "Producer acknowledgment-latency P50", "ms", "dv3_ack_p50.png")
    grouped("e2e_p99", "End-to-end latency P99 (producer -> verwerkt door consumer)", "ms (log-schaal)", "dv3_e2e_p99.png", logy=True)
    grouped("broker_cpu_pct", "Gemiddelde CPU-belasting brokers (som 3 brokers)", "% (100% = 1 core)", "dv3_broker_cpu.png")

    fig, ax = plt.subplots(figsize=(7, 3.8))
    for i, t in enumerate(tests):
        a = out.get(t, {}).get("max", {}).get("throughput")
        if a:
            ax.bar(i, a["mean"], yerr=[[a["mean"] - a["min"]], [a["max"] - a["mean"]]], capsize=4, color=COLORS[t])
            ax.text(i, a["mean"] * 1.02, f"{a['mean']:,.0f}".replace(",", "."), ha="center", fontsize=8)
    ax.set_xticks(range(len(tests))); ax.set_xticklabels([LABELS[t].replace(" ", "\n", 1) for t in tests], fontsize=8)
    ax.set_ylabel("events/s"); ax.set_title("Maximale producer-throughput (onbegrensd tempo, 20 s)")
    ax.grid(axis="y", alpha=.3)
    fig.tight_layout(); fig.savefig(os.path.join(FIG, "dv3_max_throughput.png"), dpi=150); plt.close(fig)
    return {"tests": out, "rates": rates, "recovery": recovery}


# --------------------------------------------------------------------------- BP
def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return list(csv.DictReader(f))


def analyze_bp():
    out = {}
    series = {}
    for t in ("BP-00", "BP-01", "BP-02"):
        for d in sorted(glob.glob(os.path.join(RES, "bp", t, "rep*"))):
            rj = os.path.join(d, "result.json")
            if not os.path.exists(rj):
                continue
            res = load(rj)
            m = load(os.path.join(d, "meta.json"))
            ts = read_csv(os.path.join(d, "consumer_ts.csv"))
            lag = read_csv(os.path.join(d, "lag_ts.csv"))
            p = load(os.path.join(d, "producer.json"))
            cj = os.path.join(d, "consumer.json")
            c = load(cj) if os.path.exists(cj) else None
            rss = [float(r["rss_mb"]) for r in ts]
            proc = [int(r["processed"]) for r in ts]
            t_end = float(ts[-1]["t"]) if ts else 0
            # verwerkingssnelheid in stabiele fase (laatste 60 s vóór einde/crash)
            rate = None
            if len(ts) > 10:
                tail = [r for r in ts if float(r["t"]) >= t_end - 60]
                dt = float(tail[-1]["t"]) - float(tail[0]["t"])
                rate = (int(tail[-1]["processed"]) - int(tail[0]["processed"])) / dt if dt else None
            lags = [int(r["lag_total"]) for r in lag]
            out.setdefault(t, []).append({
                "rep": m["rep"], "oom_killed": res["oom_killed"], "exit_code": res["exit_code"],
                "survived_s": t_end, "max_rss_mb": max(rss) if rss else None,
                "final_rss_mb": rss[-1] if rss else None,
                "max_queued": max(int(r["queued"]) for r in ts) if ts else None,
                "processed": proc[-1] if proc else 0, "processing_rate_eps": rate,
                "produced": p["acked"], "max_lag": max(lags) if lags else None,
                "final_lag": lags[-1] if lags else None,
                "rebalances": (c["counters"]["assign"] - 1) if c else None,
                "pause_events": c["counters"]["pause_events"] if c else None,
                "e2e_p99_ms": c["e2e_latency_ms"]["p99"] if c else None,
            })
            if m["rep"] == 1:
                t0 = lag[0]["t_epoch"] if lag else None
                series[t] = {"t": [float(r["t"]) for r in ts], "rss": rss,
                             "queued": [int(r["queued"]) for r in ts],
                             "lag_t": [float(r["t_epoch"]) - float(t0) for r in lag] if lag else [],
                             "lag": lags, "oom": res["oom_killed"], "limit": m["mem_limit"]}

    if series:
        fig, axs = plt.subplots(1, 2, figsize=(11, 4))
        for t, s in series.items():
            axs[0].plot(s["t"], s["rss"], color=COLORS[t], label=LABELS[t])
            if s["oom"]:
                axs[0].plot(s["t"][-1], s["rss"][-1], "x", color="black", ms=10, mew=2)
                axs[0].annotate("OOM-kill", (s["t"][-1], s["rss"][-1]), xytext=(-55, 8),
                                textcoords="offset points", fontsize=8)
            axs[1].plot(s["lag_t"], s["lag"], color=COLORS[t], label=LABELS[t])
        lim = int(next(iter(series.values()))["limit"].rstrip("m"))
        axs[0].axhline(lim, ls="--", color="black", lw=1)
        axs[0].text(1, lim + 4, f"container-limiet {lim} MB", fontsize=8)
        axs[0].set_title("Consumer geheugen (RSS)"); axs[0].set_xlabel("tijd (s)"); axs[0].set_ylabel("MB")
        axs[1].set_title("Consumer lag (log-end-offset - committed)"); axs[1].set_xlabel("tijd (s)")
        axs[1].set_ylabel("berichten")
        for ax in axs:
            ax.grid(alpha=.3); ax.legend(fontsize=8)
        fig.suptitle("Scenario A: +50 ms downstream delay per batch, producer 6.000 ev/s (1 KB payload)", fontsize=10)
        fig.tight_layout(); fig.savefig(os.path.join(FIG, "bp_rss_lag.png"), dpi=150); plt.close(fig)

        fig, ax = plt.subplots(figsize=(7, 3.6))
        for t, s in series.items():
            ax.plot(s["t"], s["queued"], color=COLORS[t], label=LABELS[t])
        ax.set_yscale("symlog"); ax.set_title("In-memory gebufferde berichten in de consumer")
        ax.set_xlabel("tijd (s)"); ax.set_ylabel("berichten (symlog)"); ax.grid(alpha=.3); ax.legend(fontsize=8)
        fig.tight_layout(); fig.savefig(os.path.join(FIG, "bp_queued.png"), dpi=150); plt.close(fig)
    return out


# --------------------------------------------------------------------------- Chaos
def iso_to_epoch(s):
    # 2026-11-08T17:58:37.558158309Z -> epoch (ns-precisie afgekapt naar µs)
    s = s.rstrip("Z")
    if "." in s:
        a, b = s.split(".")
        s = f"{a}.{b[:6]}"
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc).timestamp()


def analyze_chaos():
    out = {}
    timelines = {}
    for t in ("CH-01", "CH-02", "CH-03", "CH-04"):
        for d in sorted(glob.glob(os.path.join(RES, "chaos", t, "*"))):
            vj = os.path.join(d, "verify.json")
            if not os.path.exists(vj):
                continue
            v = load(vj); m = load(os.path.join(d, "meta.json")); p = load(os.path.join(d, "producer.json"))
            ev = load(os.path.join(d, "events.json"))
            failover = None
            if m["target"] == "leader":
                kill = iso_to_epoch(ev["killed_at"])
                victim = ev["victim_broker_id"]
                led, firsts = set(), []
                rows = read_csv(os.path.join(d, "leaders.csv"))
                for r in rows:
                    if float(r["t_epoch"]) < kill and int(r["leader"]) == victim:
                        led.add(r["partition"])
                    elif float(r["t_epoch"]) < kill:
                        led.discard(r["partition"])
                for part in led:
                    for r in rows:
                        if r["partition"] == part and float(r["t_epoch"]) > kill and int(r["leader"]) != victim:
                            firsts.append(float(r["t_epoch"]) - kill)
                            break
                failover = max(firsts) if firsts else None
            zero_secs = sum(1 for x in p["timeline"] if x["acked"] == 0)
            out.setdefault(t, []).append({
                "run": os.path.basename(d), "rate": m["rate"], "rep": m["rep"], "acks": m["acks"],
                "min_isr": m["min_isr"], "idempotence": m["idempotence"],
                "acked": v["acked"], "producer_errors": p["errors"],
                "silent_data_loss": v["silent_data_loss"], "log_gaps": v["log_seq_gaps"],
                "log_duplicates": v["log_duplicates"], "sink_missing": v["sink_missing_acked"],
                "sink_duplicates": v["sink_duplicates"], "failover_s": failover,
                "max_ack_latency_ms": p["ack_latency_ms"]["max"], "ack_p99_ms": p["ack_latency_ms"]["p99"],
                "oom_killed": ev.get("oom_killed"), "recovery_oom_killed": ev.get("recovery_oom_killed"),
            })
            if m["rep"] == 1 and m["target"] != "oom":
                # ontbrekende seconden (geen enkele ack) expliciet als 0 opnemen
                bysec = {x["sec"]: x for x in p["timeline"]}
                full = [bysec.get(s, {"sec": s, "acked": 0, "errors": 0, "max": None})
                        for s in range(0, max(bysec) + 1)]
                timelines[(t, m["rate"])] = (full, m["kill_at"], m["restart_at"])

    for rate in sorted({k[1] for k in timelines}):
        fig, axs = plt.subplots(2, 1, figsize=(9, 5.5), sharex=True)
        for t in ("CH-01", "CH-02", "CH-03"):
            if (t, rate) not in timelines:
                continue
            tl, ka, ra = timelines[(t, rate)]
            lbl = {"CH-01": "CH-01 acks=1, min.isr=1 (leader kill)",
                   "CH-02": "CH-02 acks=all, min.isr=2, idempotent (leader kill)",
                   "CH-03": "CH-03 acks=all (consumer kill)"}[t]
            axs[0].plot([x["sec"] for x in tl], [x["acked"] for x in tl], color=COLORS[t], label=lbl)
            axs[1].plot([x["sec"] for x in tl], [x["max"] if x["max"] else float("nan") for x in tl],
                        color=COLORS[t], marker=".", label=lbl)
        for ax in axs:
            ax.axvline(ka, color="black", ls="--", lw=1); ax.axvline(ra, color="grey", ls=":", lw=1)
            ax.grid(alpha=.3)
        axs[0].text(ka + 0.5, axs[0].get_ylim()[1] * 0.9, "SIGKILL", fontsize=8)
        axs[0].text(ra + 0.5, axs[0].get_ylim()[1] * 0.9, "herstart", fontsize=8)
        axs[0].set_ylabel("acks / s"); axs[1].set_ylabel("max ack-latency (ms)")
        axs[1].set_yscale("log"); axs[1].set_xlabel("tijd (s) — tijdstip van bevestiging")
        axs[0].legend(fontsize=7); axs[0].set_title(f"Scenario B bij {rate:,} ev/s".replace(",", "."))
        fig.tight_layout(); fig.savefig(os.path.join(FIG, f"chaos_timeline_{rate}.png"), dpi=150); plt.close(fig)
    return out


def main():
    summary = {"dv3": analyze_dv3(), "bp": analyze_bp(), "chaos": analyze_chaos()}
    with open(os.path.join(RES, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2)
    print(json.dumps(summary, indent=1)[:6000])


if __name__ == "__main__":
    main()
