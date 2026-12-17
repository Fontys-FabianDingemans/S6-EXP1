"""Vergelijking Kafka vs. Redpanda.

Leest results/summary.json (Kafka) en results_redpanda/summary.json (Redpanda), beide gemaakt
met analyze.py, en schrijft results_compare/compare.json + results_compare/figures/*.png.

  python orchestrator/analyze.py                                   # Kafka
  RESULTS_DIR=results_redpanda python orchestrator/analyze.py      # Redpanda
  python orchestrator/compare_engines.py
"""
import json
import os
import statistics as st
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = {"Kafka": os.environ.get("KAFKA_RESULTS", os.path.join(ROOT, "results")),
       "Redpanda": os.environ.get("REDPANDA_RESULTS", os.path.join(ROOT, "results_redpanda"))}
OUT = os.environ.get("COMPARE_DIR", os.path.join(ROOT, "results_compare"))
FIG = os.path.join(OUT, "figures")
COL = {"Kafka": "#2a78d6", "Redpanda": "#d64a2a"}
CONFIGS = ["BM-01", "BM-02", "BM-03a", "BM-03b"]
LBL = {"BM-01": "acks=1\nlinger=0", "BM-02": "acks=all\nlinger=0",
       "BM-03a": "acks=all\nlinger=5", "BM-03b": "acks=all\nlinger=10"}


def load():
    S = {}
    for eng, d in SRC.items():
        p = os.path.join(d, "summary.json")
        if not os.path.exists(p):
            sys.exit(f"{p} ontbreekt: draai eerst de tests en analyze.py voor {eng}.")
        with open(p) as f:
            S[eng] = json.load(f)
    return S


def med(S, eng, t, key, m):
    try:
        return S[eng]["dv3"]["tests"][t][key][m]["median"]
    except (KeyError, TypeError):
        return None


def dv3(S):
    rates = sorted(set(S["Kafka"]["dv3"]["rates"]) & set(S["Redpanda"]["dv3"]["rates"]))
    out = {}
    for metric, ylabel, fname, logy in (("ack_p99", "ack-latency P99 (ms, log)", "cmp_dv3_ack_p99.png", True),
                                       ("e2e_p99", "end-to-end P99 (ms, log)", "cmp_dv3_e2e_p99.png", True),
                                       ("broker_cpu_pct", "CPU brokers (%)", "cmp_dv3_cpu.png", False)):
        fig, axs = plt.subplots(1, len(rates), figsize=(4.2 * len(rates), 3.8), sharey=logy)
        axs = [axs] if len(rates) == 1 else axs
        for ax, r in zip(axs, rates):
            key = f"rate{r}"
            for i, eng in enumerate(("Kafka", "Redpanda")):
                ys = [med(S, eng, t, key, metric) or 0 for t in CONFIGS]
                ax.bar([j + (i - 0.5) * 0.38 for j in range(len(CONFIGS))], ys, 0.38, color=COL[eng], label=eng)
                for t, y in zip(CONFIGS, ys):
                    out.setdefault(metric, {}).setdefault(key, {}).setdefault(t, {})[eng] = y
            ax.set_xticks(range(len(CONFIGS))); ax.set_xticklabels([LBL[t] for t in CONFIGS], fontsize=7)
            ax.set_title(f"{r:,} ev/s".replace(",", "."), fontsize=10)
            if logy:
                ax.set_yscale("log")
            ax.grid(axis="y", alpha=.3)
        axs[0].set_ylabel(ylabel); axs[0].legend(fontsize=8)
        fig.tight_layout(); fig.savefig(os.path.join(FIG, fname), dpi=150); plt.close(fig)

    fig, ax = plt.subplots(figsize=(7, 3.6))
    for i, eng in enumerate(("Kafka", "Redpanda")):
        ys = []
        for t in CONFIGS:
            a = S[eng]["dv3"]["tests"].get(t, {}).get("max", {}).get("throughput")
            ys.append(a["median"] if a else 0)
            out.setdefault("max_throughput", {}).setdefault(t, {})[eng] = ys[-1]
        ax.bar([j + (i - 0.5) * 0.38 for j in range(len(CONFIGS))], ys, 0.38, color=COL[eng], label=eng)
    ax.set_xticks(range(len(CONFIGS))); ax.set_xticklabels([LBL[t] for t in CONFIGS], fontsize=8)
    ax.set_ylabel("events/s"); ax.set_title("Maximale producer-throughput"); ax.legend(fontsize=8)
    ax.grid(axis="y", alpha=.3)
    fig.tight_layout(); fig.savefig(os.path.join(FIG, "cmp_dv3_max_throughput.png"), dpi=150); plt.close(fig)
    out["rates"] = rates
    return out


def chaos(S):
    out = {}
    for eng in ("Kafka", "Redpanda"):
        ch = S[eng]["chaos"]
        for t in ("CH-01", "CH-02", "CH-03", "CH-04"):
            runs = ch.get(t, [])
            if not runs:
                continue
            fo = [r["failover_s"] for r in runs if r.get("failover_s") is not None]
            stall = [r["max_ack_latency_ms"] / 1000 for r in runs if t in ("CH-01", "CH-02")]
            out.setdefault(t, {})[eng] = {
                "runs": len(runs),
                "silent_data_loss": sum(r["silent_data_loss"] for r in runs),
                "log_duplicates": sum(r["log_duplicates"] for r in runs),
                "sink_missing": sum(r["sink_missing"] or 0 for r in runs),
                "sink_duplicates": sum(r["sink_duplicates"] or 0 for r in runs),
                "failover_s_median": st.median(fo) if fo else None,
                "stall_s_median": st.median(stall) if stall else None,
                "stall_s_max": max(stall) if stall else None,
            }
    fig, ax = plt.subplots(figsize=(6.5, 3.6))
    for i, eng in enumerate(("Kafka", "Redpanda")):
        ys = [(out.get(t, {}).get(eng) or {}).get("stall_s_median") or 0 for t in ("CH-01", "CH-02")]
        ax.bar([j + (i - 0.5) * 0.38 for j in range(2)], ys, 0.38, color=COL[eng], label=eng)
        for j, y in enumerate(ys):
            ax.text(j + (i - 0.5) * 0.38, y + 0.2, f"{y:.1f}".replace(".", ","), ha="center", fontsize=8)
    ax.set_xticks(range(2)); ax.set_xticklabels(["CH-01 acks=1", "CH-02 acks=all"])
    ax.set_ylabel("seconden"); ax.set_title("Producer-stilstand bij SIGKILL op de leader (mediaan)")
    ax.legend(fontsize=8); ax.grid(axis="y", alpha=.3)
    fig.tight_layout(); fig.savefig(os.path.join(FIG, "cmp_chaos_stall.png"), dpi=150); plt.close(fig)
    return out


def bp(S):
    out = {}
    for eng in ("Kafka", "Redpanda"):
        for t, runs in S[eng]["bp"].items():
            out.setdefault(t, {})[eng] = {
                "oom": sum(1 for r in runs if r["oom_killed"]), "runs": len(runs),
                "max_rss_mb": max(r["max_rss_mb"] for r in runs if r["max_rss_mb"] is not None),
                "processing_rate_eps": st.median([r["processing_rate_eps"] for r in runs
                                                  if r["processing_rate_eps"] is not None] or [0]),
            }
    return out


def main():
    os.makedirs(FIG, exist_ok=True)
    S = load()
    res = {"dv3": dv3(S), "chaos": chaos(S), "bp": bp(S)}
    with open(os.path.join(OUT, "compare.json"), "w") as f:
        json.dump(res, f, indent=2)
    print(f"geschreven: {os.path.join(OUT, 'compare.json')} + {FIG}")


if __name__ == "__main__":
    main()
