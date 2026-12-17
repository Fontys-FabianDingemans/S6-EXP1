"""Orchestrator: voert de testmatrix uit (draait op de host, stuurt Docker aan).

  python orchestrator/run_experiments.py dv3      # BM-01..BM-03 (+ max throughput)
  python orchestrator/run_experiments.py bp       # BP-00, BP-01, BP-02 (scenario A)
  python orchestrator/run_experiments.py chaos    # CH-01, CH-02, CH-03 (scenario B + consumer kill)
  python orchestrator/run_experiments.py all
  python orchestrator/run_experiments.py up|down   # cluster starten/stoppen

Engine kiezen met --engine kafka (standaard) of --engine redpanda:
  python orchestrator/run_experiments.py up  --engine redpanda
  python orchestrator/run_experiments.py all --engine redpanda

Resultaten: Kafka -> Project/results/..., Redpanda -> Project/results_redpanda/...
"""
import argparse
import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = os.path.join(ROOT, "results")
IMAGE = "streambench"
NET = "streamnet"
TOOL_CPUS = "12-23"   # load generator / consumers op andere cores dan de brokers

# Storage engines. Beide spreken het Kafka-protocol; alleen cluster, containernamen en
# resultatenmap verschillen. De tools zelf zijn identiek.
ENGINES = {
    "kafka": {"compose": "docker-compose.yml", "brokers": ["kafka1", "kafka2", "kafka3"],
              "results": "results", "smoke": "results_smoke"},
    "redpanda": {"compose": "docker-compose.redpanda.yml", "brokers": ["rp1", "rp2", "rp3"],
                 "results": "results_redpanda", "smoke": "results_smoke_redpanda"},
}
ENGINE = "kafka"
BROKERS = ENGINES[ENGINE]["brokers"]


def bootstrap():
    return ",".join(f"{b}:19092" for b in BROKERS)


def sh(cmd, check=True, capture=True):
    r = subprocess.run(cmd, capture_output=capture, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)}\n{r.stdout}\n{r.stderr}")
    return r.stdout.strip() if capture else ""


def docker_tool(args, name=None, detach=False, mem=None, cpus=TOOL_CPUS, rm=True):
    cmd = ["docker", "run", "--network", NET, "--cpuset-cpus", cpus,
           "-e", f"BOOTSTRAP={bootstrap()}", "-v", f"{RESULTS}:/results"]
    if rm and not detach:
        cmd.append("--rm")
    if detach:
        cmd.append("-d")
    if name:
        cmd += ["--name", name]
    if mem:
        cmd += ["--memory", mem, "--memory-swap", mem]
    cmd += [IMAGE, "python"] + args
    return sh(cmd)


def cpath(host_dir):
    """host results-pad -> pad in container."""
    rel = os.path.relpath(host_dir, RESULTS).replace("\\", "/")
    return f"/results/{rel}"


def wait_container(name, timeout=600):
    sh(["docker", "wait", name], check=False)
    st = json.loads(sh(["docker", "inspect", name]))[0]["State"]
    logs = sh(["docker", "logs", name], check=False)
    return st, logs


def rm_container(name):
    sh(["docker", "rm", "-f", name], check=False)


def cluster_brokers():
    """Aantal brokers dat in de cluster-metadata staat (0 bij een fout)."""
    r = subprocess.run(["docker", "run", "--rm", "--network", NET, "-e", f"BOOTSTRAP={bootstrap()}",
                        IMAGE, "python", "admin.py", "brokers"], capture_output=True, text=True)
    return len(r.stdout.strip().splitlines()) if r.returncode == 0 else 0


def ensure_cluster(timeout=120):
    """Start gestopte brokers en wacht tot ze écht draaien én in de metadata staan.

    Alleen 'docker start' was niet genoeg: een broker die direct weer stopt (bv. Redpanda's
    crash-loop-beveiliging) bleef onopgemerkt en volgende runs draaiden met minder brokers."""
    for b in BROKERS:
        st = json.loads(sh(["docker", "inspect", b]))[0]["State"]
        if not st["Running"]:
            sh(["docker", "start", b])
    t0 = time.time()
    while time.time() - t0 < timeout:
        running = all(json.loads(sh(["docker", "inspect", b]))[0]["State"]["Running"] for b in BROKERS)
        if running and cluster_brokers() == len(BROKERS):
            return
        time.sleep(2)
    down = [b for b in BROKERS if not json.loads(sh(["docker", "inspect", b]))[0]["State"]["Running"]]
    tail = "\n".join(sh(["docker", "logs", "--tail", "5", b], check=False) for b in down)
    raise RuntimeError(f"cluster niet gezond na {timeout} s, gestopt: {down}\n{tail}")


class StatsSampler(threading.Thread):
    """Sample CPU/geheugen van brokers (en optioneel extra containers) via docker stats."""
    def __init__(self, path, names):
        super().__init__(daemon=True)
        self.path, self.names = path, names
        self.stop_evt = threading.Event()

    def run(self):
        with open(self.path, "w") as f:
            f.write("t_epoch,name,cpu_pct,mem_mb\n")
            while not self.stop_evt.is_set():
                out = subprocess.run(
                    ["docker", "stats", "--no-stream", "--format",
                     "{{.Name}};{{.CPUPerc}};{{.MemUsage}}"] + self.names,
                    capture_output=True, text=True).stdout
                ts = time.time()
                for line in out.strip().splitlines():
                    try:
                        n, cpu, mem = line.split(";")
                        used = mem.split("/")[0].strip()
                        v = float(used[:-3]) * (1024 if used.endswith("GiB") else
                                                1 / 1024 if used.endswith("KiB") else 1)
                        f.write(f"{ts:.2f},{n},{cpu.strip('%')},{v:.1f}\n")
                    except Exception:
                        pass
                f.flush()


_topics = []


def create_topic(prefix, partitions=6, rf=3, min_isr=2):
    """Maakt per run een uniek topic aan (voorkomt metadata-races bij delete/recreate)
    en ruimt het topic van de vorige run op."""
    for old in list(_topics):
        sh(["docker", "run", "--rm", "--network", NET, "-e", f"BOOTSTRAP={bootstrap()}", IMAGE,
            "python", "admin.py", "delete", old], check=False)
        _topics.remove(old)
    topic = f"{prefix}-{time.time_ns() // 1_000_000}"
    docker_tool(["admin.py", "create", topic, str(partitions), str(rf), str(min_isr)])
    _topics.append(topic)
    return topic


def meta(d, **kw):
    os.makedirs(d, exist_ok=True)
    kw["timestamp"] = datetime.now().isoformat()
    kw["engine"] = ENGINE
    with open(os.path.join(d, "meta.json"), "w") as f:
        json.dump(kw, f, indent=2)


# --------------------------------------------------------------------------- DV3
DV3_CONFIGS = [
    ("BM-01", "1", 0),
    ("BM-02", "all", 0),
    ("BM-03a", "all", 5),
    ("BM-03b", "all", 10),
]


def run_dv3(reps=3, rates=(1000, 5000, 20000), duration=30):
    base = os.path.join(RESULTS, "dv3")
    for rep in range(1, reps + 1):
        for rate in rates:
            for test, acks, linger in DV3_CONFIGS:
                d = os.path.join(base, test, f"rate{rate}_rep{rep}")
                if os.path.exists(os.path.join(d, "consumer.json")):
                    continue
                print(f"[dv3] {test} acks={acks} linger={linger} rate={rate} rep={rep}", flush=True)
                ensure_cluster()
                topic = create_topic("bench", 6, 3, 2)
                meta(d, topic=topic, test=test, acks=acks, linger=linger, rate=rate, rep=rep, duration=duration)
                group = f"g-{test}-{rate}-{rep}-{time.time_ns()}"
                cname = "cons-dv3"
                rm_container(cname)
                docker_tool(["consumer.py", "--topic", topic, "--group", group, "--mode", "bounded",
                             "--batch", "200", "--high", "20000", "--low", "5000",
                             "--idle-exit", "5", "--max-duration", str(duration + 90),
                             "--out", cpath(d)], name=cname, detach=True)
                time.sleep(6)
                sampler = StatsSampler(os.path.join(d, "docker_stats.csv"), list(BROKERS))
                sampler.start()
                docker_tool(["producer.py", "--topic", topic, "--rate", str(rate),
                             "--duration", str(duration), "--acks", acks, "--linger", str(linger),
                             "--out", cpath(d)])
                sampler.stop_evt.set()
                wait_container(cname)
                rm_container(cname)
    # maximale throughput (onbegrensd tempo), alleen producer
    for rep in range(1, reps + 1):
        for test, acks, linger in DV3_CONFIGS:
            d = os.path.join(base, test, f"max_rep{rep}")
            if os.path.exists(os.path.join(d, "producer.json")):
                continue
            print(f"[dv3-max] {test} rep={rep}", flush=True)
            ensure_cluster()
            topic = create_topic("bench", 6, 3, 2)
            meta(d, topic=topic, test=test, acks=acks, linger=linger, rate=0, rep=rep, duration=20)
            sampler = StatsSampler(os.path.join(d, "docker_stats.csv"), list(BROKERS))
            sampler.start()
            docker_tool(["producer.py", "--topic", topic, "--rate", "0", "--duration", "20",
                         "--acks", acks, "--linger", str(linger), "--out", cpath(d)])
            sampler.stop_evt.set()


# --------------------------------------------------------------------------- BP (scenario A)
BP_TESTS = [
    ("BP-00", "sync"),
    ("BP-01", "unbounded"),
    ("BP-02", "bounded"),
]


def run_bp(reps=2, rate=6000, duration=120, mem="256m"):
    base = os.path.join(RESULTS, "bp")
    for rep in range(1, reps + 1):
        for test, mode in BP_TESTS:
            d = os.path.join(base, test, f"rep{rep}")
            if os.path.exists(os.path.join(d, "result.json")):
                continue
            print(f"[bp] {test} mode={mode} rep={rep}", flush=True)
            ensure_cluster()
            topic = create_topic("bp", 6, 3, 2)
            meta(d, topic=topic, test=test, mode=mode, rate=rate, duration=duration, mem_limit=mem,
                 delay_ms=50, batch=20, pad=1024, rep=rep)
            group = f"g-{test}-{rep}-{time.time_ns()}"
            cname, mname = "cons-bp", "mon-bp"
            rm_container(cname); rm_container(mname)
            docker_tool(["consumer.py", "--topic", topic, "--group", group, "--mode", mode,
                         "--delay-ms", "50", "--batch", "20", "--high", "2000", "--low", "500",
                         "--max-duration", str(duration + 10), "--out", cpath(d)],
                        name=cname, detach=True, mem=mem, rm=False)
            docker_tool(["monitor.py", "--topic", topic, "--group", group,
                         "--duration", str(duration + 15), "--out", cpath(d)], name=mname, detach=True)
            time.sleep(6)
            sampler = StatsSampler(os.path.join(d, "docker_stats.csv"), list(BROKERS) + [cname])
            sampler.start()
            t_start = time.time()
            docker_tool(["producer.py", "--topic", topic, "--rate", str(rate), "--duration", str(duration),
                         "--acks", "all", "--linger", "5", "--pad", "1024", "--out", cpath(d)])
            st, logs = wait_container(cname)
            sampler.stop_evt.set()
            wait_container(mname)
            with open(os.path.join(d, "consumer_stdout.txt"), "w") as f:
                f.write(logs)
            res = {"oom_killed": st["OOMKilled"], "exit_code": st["ExitCode"],
                   "started_at": st["StartedAt"], "finished_at": st["FinishedAt"], "t_start_host": t_start}
            with open(os.path.join(d, "result.json"), "w") as f:
                json.dump(res, f, indent=2)
            print(f"   -> {res}", flush=True)
            rm_container(cname); rm_container(mname)


# --------------------------------------------------------------------------- Chaos (scenario B)
CH_TESTS = [
    # test, acks, min_isr, idempotence, kill target
    ("CH-01", "1", 1, False, "leader"),
    ("CH-02", "all", 2, True, "leader"),
    ("CH-03", "all", 2, True, "consumer"),
]


# De chaos-consumer leest leeg tot het einde van de log (--done-file): hij stopt pas als de producer
# klaar is en hij op elke partitie de log-end-offset bereikt heeft. Een vaste idle-timeout stopte te
# vroeg tijdens failovers, waardoor ge-ackte berichten wel in de log maar niet in de sink stonden.
# max-duration is alleen nog een vangnet.
CHAOS_IDLE_EXIT = 20  # s zonder berichten, nadat de producer klaar is


def run_chaos(reps=3, rates=(100, 3000), duration=60, kill_at=20, restart_at=40):
    base = os.path.join(RESULTS, "chaos")
    for rep in range(1, reps + 1):
        for rate in rates:
            for test, acks, isr, idem, target in CH_TESTS:
                if test == "CH-03" and rep > 2:
                    continue
                d = os.path.join(base, test, f"rate{rate}_rep{rep}")
                if os.path.exists(os.path.join(d, "verify.json")):
                    continue
                print(f"[chaos] {test} acks={acks} isr={isr} rate={rate} rep={rep}", flush=True)
                ensure_cluster()
                topic = create_topic("chaos", 6, 3, isr)
                meta(d, topic=topic, test=test, acks=acks, min_isr=isr, idempotence=idem, rate=rate, rep=rep,
                     duration=duration, kill_at=kill_at, restart_at=restart_at, target=target)
                group = f"g-{test}-{rate}-{rep}-{time.time_ns()}"
                cname, mname, pname = "cons-ch", "mon-ch", "prod-ch"
                for n in (cname, mname, pname, cname + "2"):
                    rm_container(n)
                docker_tool(["consumer.py", "--topic", topic, "--group", group, "--mode", "bounded",
                             "--batch", "100", "--idle-exit", str(CHAOS_IDLE_EXIT), "--max-duration", str(duration + 300),
                             "--done-file", cpath(os.path.join(d, "producer.done")),
                             "--sink", "--out", cpath(d)], name=cname, detach=True, rm=False)
                docker_tool(["monitor.py", "--topic", topic, "--group", group, "--interval", "0.25",
                             "--duration", str(duration + 60), "--out", cpath(d)], name=mname, detach=True)
                time.sleep(6)
                pargs = ["producer.py", "--topic", topic, "--rate", str(rate), "--duration", str(duration),
                         "--acks", acks, "--linger", "5", "--ack-log", "--out", cpath(d)]
                if idem:
                    pargs.append("--idempotence")
                docker_tool(pargs, name=pname, detach=True)
                t0 = time.time()
                time.sleep(kill_at)
                ev = {}
                if target == "leader":
                    lid, victim = docker_tool(["admin.py", "leaderhost", topic, "0"]).split()[-2:]
                    leader = int(lid)
                    if victim not in BROKERS:
                        raise RuntimeError(f"leader-host {victim} is geen bekende container ({BROKERS})")
                    sh(["docker", "kill", "--signal", "SIGKILL", victim])
                    ev["victim"] = victim
                    ev["victim_broker_id"] = leader
                    ev["killed_at"] = json.loads(sh(["docker", "inspect", victim]))[0]["State"]["FinishedAt"]
                    time.sleep(max(0, restart_at - (time.time() - t0)))
                    sh(["docker", "start", victim])
                    ev["restarted_at_host"] = time.time()
                else:
                    sh(["docker", "kill", "--signal", "SIGKILL", cname])
                    ev["victim"] = cname
                    ev["killed_at"] = json.loads(sh(["docker", "inspect", cname]))[0]["State"]["FinishedAt"]
                    time.sleep(5)
                    os.makedirs(os.path.join(d, "consumer2"), exist_ok=True)
                    docker_tool(["consumer.py", "--topic", topic, "--group", group, "--mode", "bounded",
                                 "--batch", "100", "--idle-exit", str(CHAOS_IDLE_EXIT), "--max-duration", str(duration + 300),
                                 "--done-file", cpath(os.path.join(d, "producer.done")),
                                 "--sink", "--out", cpath(os.path.join(d, "consumer2"))],
                                name=cname + "2", detach=True, rm=False)
                wait_container(pname)
                open(os.path.join(d, "producer.done"), "w").close()
                if target == "leader":
                    wait_container(cname)
                else:
                    wait_container(cname + "2")
                wait_container(mname)
                with open(os.path.join(d, "events.json"), "w") as f:
                    json.dump(ev, f, indent=2)
                ensure_cluster()
                time.sleep(15)  # herstelde broker laten bijlopen (log truncation / ISR)
                sinks = [cpath(os.path.join(d, "sink.txt"))]
                if target == "consumer":
                    sinks.append(cpath(os.path.join(d, "consumer2", "sink.txt")))
                out = docker_tool(["verify.py", "--topic", topic, "--dir", cpath(d), "--sinks"] + sinks)
                print("   -> " + out.splitlines()[-1], flush=True)
                for n in (cname, mname, pname, cname + "2"):
                    rm_container(n)


def run_oom_recovery(reps=2, rate=6000, duration=90, mem="256m"):
    """CH-04 (DV4): consumer zonder flow control wordt door de OOM-killer gestopt;
    daarna start een herstel-consumer (zelfde group) die de achterstand wegwerkt.
    Audit: is er ondanks de OOM-kill iets verloren gegaan (acked vs. sink)?"""
    base = os.path.join(RESULTS, "chaos", "CH-04")
    for rep in range(1, reps + 1):
        d = os.path.join(base, f"rate{rate}_rep{rep}")
        if os.path.exists(os.path.join(d, "verify.json")):
            continue
        print(f"[oom] CH-04 rep={rep}", flush=True)
        ensure_cluster()
        topic = create_topic("oom", 6, 3, 2)
        meta(d, topic=topic, test="CH-04", acks="all", min_isr=2, idempotence=True, rate=rate, rep=rep,
             duration=duration, mem_limit=mem, target="oom", delay_ms=50, pad=1024)
        group = f"g-oom-{rep}-{time.time_ns()}"
        cname, mname = "cons-oom", "mon-oom"
        for n in (cname, mname, cname + "2"):
            rm_container(n)
        docker_tool(["consumer.py", "--topic", topic, "--group", group, "--mode", "unbounded",
                     "--delay-ms", "50", "--batch", "20", "--sink", "--max-duration", str(duration + 30),
                     "--out", cpath(d)], name=cname, detach=True, mem=mem, rm=False)
        docker_tool(["monitor.py", "--topic", topic, "--group", group, "--duration", str(duration + 200),
                     "--out", cpath(d)], name=mname, detach=True)
        time.sleep(6)
        docker_tool(["producer.py", "--topic", topic, "--rate", str(rate), "--duration", str(duration),
                     "--acks", "all", "--idempotence", "--linger", "5", "--pad", "1024", "--ack-log",
                     "--out", cpath(d)])
        st, _ = wait_container(cname)
        ev = {"oom_killed": st["OOMKilled"], "exit_code": st["ExitCode"], "killed_at": st["FinishedAt"]}
        # herstel-consumer: begrensd ontwerp, zonder downstream delay, werkt achterstand weg
        os.makedirs(os.path.join(d, "consumer2"), exist_ok=True)
        docker_tool(["consumer.py", "--topic", topic, "--group", group, "--mode", "bounded",
                     "--batch", "200", "--high", "20000", "--low", "5000", "--idle-exit", "10",
                     "--max-duration", "180", "--sink", "--out", cpath(os.path.join(d, "consumer2"))],
                    name=cname + "2", detach=True, mem=mem, rm=False)
        st2, _ = wait_container(cname + "2")
        ev["recovery_oom_killed"] = st2["OOMKilled"]
        with open(os.path.join(d, "events.json"), "w") as f:
            json.dump(ev, f, indent=2)
        sh(["docker", "kill", mname], check=False)
        out = docker_tool(["verify.py", "--topic", topic, "--dir", cpath(d), "--sinks",
                           cpath(os.path.join(d, "sink.txt")), cpath(os.path.join(d, "consumer2", "sink.txt"))])
        print("   -> " + json.dumps(ev) + " " + out.splitlines()[-1], flush=True)
        for n in (cname, mname, cname + "2"):
            rm_container(n)


def running_containers():
    out = sh(["docker", "ps", "--format", "{{.Names}}"], check=False)
    return set(out.split())


def cluster(action):
    cfg = ENGINES[ENGINE]
    compose = ["docker", "compose", "-f", os.path.join(ROOT, cfg["compose"])]
    if action == "up":
        other = [b for e, c in ENGINES.items() if e != ENGINE for b in c["brokers"]]
        clash = running_containers() & set(other)
        if clash:
            raise SystemExit(f"Stop eerst het andere cluster ({', '.join(sorted(clash))}): beide gebruiken "
                             f"dezelfde CPU-cores en hetzelfde netwerk.")
        sh(compose + ["up", "-d"], capture=False)
        for _ in range(90):  # wachten tot alle brokers in de metadata staan
            r = subprocess.run(["docker", "run", "--rm", "--network", NET, "-e", f"BOOTSTRAP={bootstrap()}",
                                IMAGE, "python", "admin.py", "brokers"], capture_output=True, text=True)
            if r.returncode == 0 and len(r.stdout.strip().splitlines()) == len(BROKERS):
                print(r.stdout.strip())
                print(f"{ENGINE}-cluster klaar")
                return
            time.sleep(2)
        raise SystemExit(f"{ENGINE}-cluster niet binnen 3 minuten gezond")
    sh(compose + ["down"], capture=False)


def main():
    global RESULTS, ENGINE, BROKERS
    ap = argparse.ArgumentParser()
    ap.add_argument("suite", choices=["dv3", "bp", "chaos", "oom", "all", "build", "up", "down"])
    ap.add_argument("--engine", choices=sorted(ENGINES), default="kafka")
    ap.add_argument("--quick", action="store_true", help="korte smoke-test")
    a = ap.parse_args()
    ENGINE = a.engine
    BROKERS = ENGINES[ENGINE]["brokers"]
    sh(["docker", "build", "-q", "-t", IMAGE, os.path.join(ROOT, "tools")])
    if a.suite == "build":
        return
    if a.suite in ("up", "down"):
        cluster(a.suite)
        return
    missing = [b for b in BROKERS if b not in running_containers()]
    if missing and len(missing) == len(BROKERS):
        raise SystemExit(f"{ENGINE}-cluster draait niet; start met: "
                         f"python orchestrator/run_experiments.py up --engine {ENGINE}")
    RESULTS = os.path.join(ROOT, ENGINES[ENGINE]["smoke" if a.quick else "results"])
    os.makedirs(RESULTS, exist_ok=True)
    print(f"engine={ENGINE} brokers={BROKERS} resultaten={RESULTS}", flush=True)
    if a.suite in ("dv3", "all"):
        run_dv3(**({"reps": 1, "rates": (1000,), "duration": 8} if a.quick else {}))
    if a.suite in ("bp", "all"):
        run_bp(**({"reps": 1, "duration": 30} if a.quick else {}))
    if a.suite in ("chaos", "all"):
        run_chaos(**({"reps": 1, "rates": (1000,), "duration": 30, "kill_at": 10, "restart_at": 20}
                     if a.quick else {}))
    if a.suite in ("oom", "all"):
        run_oom_recovery(**({"reps": 1, "duration": 60} if a.quick else {}))


if __name__ == "__main__":
    sys.exit(main())
