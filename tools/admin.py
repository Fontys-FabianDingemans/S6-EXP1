"""Topic-beheer en leader-lookup (werkt voor Kafka en Redpanda).
  python admin.py create <topic> <partitions> <rf> <min_isr>
  python admin.py delete <topic>
  python admin.py leader <topic> <partition>        -> broker-id
  python admin.py leaderhost <topic> <partition>    -> "<broker-id> <host>"  (host = containernaam)
  python admin.py brokers                            -> één regel "<id> <host>" per broker
"""
import sys
import time

from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from common import BOOTSTRAP


def create(admin, topic, parts, rf, isr):
    try:
        nt = NewTopic(topic, num_partitions=parts, replication_factor=rf,
                      config={"min.insync.replicas": isr})
        admin.create_topics([nt])[topic].result()
        return True
    except Exception as e:  # noqa: BLE001
        # Als een engine min.insync.replicas expliciet weigert, topic zonder die setting maken.
        if "min.insync.replicas" not in str(e) and "INVALID_CONFIG" not in str(e)                 and "configuration" not in str(e).lower():
            raise
        nt = NewTopic(topic, num_partitions=parts, replication_factor=rf)
        admin.create_topics([nt])[topic].result()
        return False


def verify_min_isr(admin, topic, isr):
    """Controleert of de engine min.insync.replicas echt heeft opgeslagen. Redpanda accepteert de
    instelling zonder fout maar negeert hem (Raft-quorum is altijd de meerderheid)."""
    res = ConfigResource(ConfigResource.Type.TOPIC, topic)
    for _ in range(20):
        try:
            cfg = admin.describe_configs([res])[res].result()
            entry = cfg.get("min.insync.replicas")
            if entry is None:
                return f"min.insync.replicas={isr} GENEGEERD door engine (niet opgeslagen)"
            return f"min.insync.replicas={entry.value}"
        except Exception:  # noqa: BLE001  (topic nog niet bekend bij alle brokers)
            time.sleep(0.5)
    return "min.insync.replicas niet te verifiëren"


def main():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    cmd = sys.argv[1]
    if cmd == "create":
        topic, parts, rf, isr = sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
        accepted = create(admin, topic, parts, rf, isr)
        # wacht tot alle partities een leader en een volledige ISR hebben
        for _ in range(60):
            md = admin.list_topics(topic, timeout=5).topics[topic]
            if md.partitions and all(p.leader >= 0 and len(p.isrs) == rf for p in md.partitions.values()):
                break
            time.sleep(0.5)
        note = verify_min_isr(admin, topic, isr) if accepted else "min.insync.replicas geweigerd door engine"
        print(f"created {topic} ({note})")
    elif cmd == "delete":
        admin.delete_topics([sys.argv[2]])[sys.argv[2]].result()
    elif cmd == "leader":
        md = admin.list_topics(sys.argv[2], timeout=10).topics[sys.argv[2]]
        print(md.partitions[int(sys.argv[3])].leader)
    elif cmd == "leaderhost":
        md = admin.list_topics(sys.argv[2], timeout=10)
        leader = md.topics[sys.argv[2]].partitions[int(sys.argv[3])].leader
        print(leader, md.brokers[leader].host)
    elif cmd == "brokers":
        md = admin.list_topics(timeout=10)
        for bid, b in sorted(md.brokers.items()):
            print(bid, b.host)


if __name__ == "__main__":
    main()
