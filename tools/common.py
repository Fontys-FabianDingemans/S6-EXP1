"""Gedeelde helpers: payload (financieel event), percentielen, resource-metingen."""
import json
import os
import random
import time
import uuid
import zlib

BOOTSTRAP = os.environ.get("BOOTSTRAP", "kafka1:19092,kafka2:19092,kafka3:19092")


def now_ns() -> int:
    return time.time_ns()


def make_event(seq: int, stream: str, pad_bytes: int = 0) -> bytes:
    """Gestandaardiseerd financieel event (UUID, timestamp, customer_id, amount, checksum)
    + strikt oplopend volgnummer per stream voor de zero-data-loss audit."""
    cust = f"C{random.randint(1, 50_000):06d}"
    amount = f"{random.randint(1, 1_000_000) / 100:.2f}"
    ev_id = str(uuid.uuid4())
    ts = now_ns()
    body = f"{stream}|{seq}|{ev_id}|{cust}|{amount}"
    ev = {
        "stream": stream,
        "seq": seq,
        "uuid": ev_id,
        "ts": ts,
        "customer_id": cust,
        "amount": amount,
        "checksum": format(zlib.crc32(body.encode()), "08x"),
    }
    if pad_bytes:
        ev["pad"] = "x" * pad_bytes
    return json.dumps(ev, separators=(",", ":")).encode()


def parse_event(raw: bytes) -> dict:
    ev = json.loads(raw)
    body = f"{ev['stream']}|{ev['seq']}|{ev['uuid']}|{ev['customer_id']}|{ev['amount']}"
    ev["checksum_ok"] = format(zlib.crc32(body.encode()), "08x") == ev["checksum"]
    return ev


def percentiles(values, ps=(50, 90, 95, 99, 99.9)):
    if not values:
        return {f"p{p}": None for p in ps}
    s = sorted(values)
    n = len(s)
    out = {}
    for p in ps:
        idx = min(n - 1, max(0, int(round(p / 100 * n + 0.5)) - 1))
        out[f"p{p}"] = s[idx]
    out["mean"] = sum(s) / n
    out["max"] = s[-1]
    out["count"] = n
    return out


def rss_mb() -> float:
    """Resident Set Size van het eigen proces (Linux /proc)."""
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024
    except OSError:
        pass
    return -1.0


def cpu_seconds() -> float:
    t = os.times()
    return t.user + t.system


def write_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=2)
    os.replace(tmp, path)
