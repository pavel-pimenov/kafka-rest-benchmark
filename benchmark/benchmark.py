import os
import time
import json
import uuid
import random
import base64

import requests
from confluent_kafka import Producer

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka:9092")
REDPANDA_BROKER = os.environ.get("REDPANDA_BROKER", "redpanda:9093")
REST_PROXY_KAFKA = os.environ.get("REST_PROXY_KAFKA", "http://rest-proxy:8082")
REST_PROXY_REDPANDA = os.environ.get("REST_PROXY_REDPANDA", "http://redpanda:8082")

TOPIC = os.environ.get("TOPIC", "benchmark-topic")
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "5000"))
ITERATIONS = int(os.environ.get("ITERATIONS", "5"))
WARMUP = int(os.environ.get("WARMUP", "1"))

CONFLUENT_CT = "application/vnd.kafka.binary.v2+json"
CONFLUENT_ACCEPT = "application/vnd.kafka.v2+json"


def make_message(i):
    return {
        "ts": "2022-04-28T13:10:12.405+03:00",
        "op": random.choice(["U", "I", "D"]),
        "pk": {
            "systemCode": str(random.randint(1, 99)),
            "id": f"{i:024d}",
            "calcDate": "2026-07-06",
            "trendCode": random.randint(1, 100),
        },
        "sys": {
            "seqID": i,
            "traceID": str(uuid.uuid4()),
        },
        "metadata": {
            "kafkaKeySchemaID": None,
            "kafkaValueSchemaID": None,
            "kafkaKey": None,
            "kafkaPartition": None,
            "kafkaOffset": None,
            "kafkaTimestamp": None,
            "kafkaTopic": None,
            "kafkaHeaders": None,
        },
        "data": {
            "points": [
                {
                    "offset": round(random.uniform(0, 500), 2),
                    "valueAvg": random.randint(-10, 10),
                    "valueDev": None,
                    "valueMin": None,
                    "valueMax": None,
                },
                {
                    "offset": round(random.uniform(0, 500), 2),
                    "valueAvg": random.randint(-10, 10),
                    "valueDev": None,
                    "valueMin": None,
                    "valueMax": None,
                },
            ]
        },
    }


def gen_batch(n):
    return [make_message(i) for i in range(n)]


def run_binary(broker, batch, compression=None):
    conf = {"bootstrap.servers": broker, "acks": "1", "linger.ms": 5}
    if compression:
        conf["compression.type"] = compression
    producer = Producer(conf)

    def _cb(err, msg):
        if err:
            raise err

    start = time.perf_counter()
    for msg in batch:
        producer.produce(
            TOPIC,
            key=msg["pk"]["id"],
            value=json.dumps(msg).encode("utf-8"),
            on_delivery=_cb,
        )
    producer.flush()
    elapsed = time.perf_counter() - start
    return elapsed


def run_rest_confluent(rest_url, batch):
    records = []
    for msg in batch:
        key = base64.b64encode(msg["pk"]["id"].encode("utf-8")).decode("ascii")
        value = base64.b64encode(json.dumps(msg).encode("utf-8")).decode("ascii")
        records.append({"key": key, "value": value})
    body = {"records": records}
    headers = {"Content-Type": CONFLUENT_CT, "Accept": CONFLUENT_ACCEPT}
    start = time.perf_counter()
    resp = requests.post(f"{rest_url}/topics/{TOPIC}", json=body, headers=headers)
    resp.raise_for_status()
    return time.perf_counter() - start


def run_rest_redpanda(rest_url, batch):
    records = []
    for msg in batch:
        key = base64.b64encode(msg["pk"]["id"].encode("utf-8")).decode("ascii")
        value = base64.b64encode(json.dumps(msg).encode("utf-8")).decode("ascii")
        records.append({"key": key, "value": value})
    body = {"records": records}
    headers = {"Content-Type": CONFLUENT_CT, "Accept": CONFLUENT_ACCEPT}
    start = time.perf_counter()
    resp = requests.post(f"{rest_url}/topics/{TOPIC}", json=body, headers=headers)
    resp.raise_for_status()
    return time.perf_counter() - start


def measure(fn, batch):
    for _ in range(WARMUP):
        fn(batch)
    durations = [fn(batch) for _ in range(ITERATIONS)]
    avg = sum(durations) / len(durations)
    return avg, BATCH_SIZE / avg


COMPRESSIONS = [None, "gzip", "snappy", "lz4", "zstd"]


def _binary_modes(broker, prefix):
    modes = []
    for comp in COMPRESSIONS:
        label = f"{prefix} binary" if comp is None else f"{prefix} {comp}"
        modes.append((label, lambda b, br=broker, c=comp: run_binary(br, b, c)))
    return modes


MODES = (
    _binary_modes(KAFKA_BROKER, "Kafka")
    + _binary_modes(REDPANDA_BROKER, "Redpanda")
    + [
        ("Kafka REST", lambda b: run_rest_confluent(REST_PROXY_KAFKA, b)),
        ("Redpanda REST", lambda b: run_rest_redpanda(REST_PROXY_REDPANDA, b)),
    ]
)


def main():
    batch = gen_batch(BATCH_SIZE)

    print(f"Topic        : {TOPIC}")
    print(f"Batch size   : {BATCH_SIZE} messages/send")
    print(f"Iterations   : {ITERATIONS} (+{WARMUP} warmup)")
    print(f"Kafka        : {KAFKA_BROKER} (REST {REST_PROXY_KAFKA})")
    print(f"Redpanda     : {REDPANDA_BROKER} (REST {REST_PROXY_REDPANDA})")
    print("=" * 64)

    results = []
    for label, fn in MODES:
        try:
            avg, rps = measure(fn, batch)
            results.append((label, avg, rps))
            print(f"  -> {label:<16} avg {avg:8.4f}s   {rps:>14,.0f} msg/s", flush=True)
        except Exception as e:
            print(f"  -> {label:<16} FAILED: {e}", flush=True)

    print("=" * 64)
    results.sort(key=lambda r: r[2], reverse=True)
    best = results[0]
    print(f"{'Rank':<6}{'Protocol':<16}{'avg sec':>12}{'msg/s':>16}")
    for i, (label, avg, rps) in enumerate(results, 1):
        print(f"{i:<6}{label:<16}{avg:>12.4f}{rps:>16,.0f}")
    print("=" * 64)
    print(f"Fastest: {best[0]} at {best[2]:,.0f} msg/s")
    slowest = results[-1]
    if best[2] > 0:
        print(f"{best[0]} is {best[2] / slowest[2]:,.2f}x faster than {slowest[0]}")


if __name__ == "__main__":
    main()
