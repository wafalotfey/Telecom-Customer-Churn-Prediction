
import json
import subprocess
import time

from pathlib import Path


BRONZE_PATH = Path("/workspace/lakehouse/data/bronze")
CHECKPOINT_PATH = Path("/workspace/lakehouse/data/_checkpoints")

KAFKA_CONTAINER = "telecom-kafka"
STREAM_CONTAINER = "telecom-ingestion-stream"

TOPICS = ["clients", "cdr"]

TIMEOUT = 600
INTERVAL = 10


# Recuperer les derniers offsets Kafka
def get_kafka_offsets(topic):

    command = [
        "docker", "exec", KAFKA_CONTAINER,
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server", "localhost:9092",
        "--topic", topic,
        "--time", "-1"
    ]

    result = subprocess.check_output(
        command,
        text=True,
        timeout=30
    )

    offsets = {}

    for line in result.splitlines():

        parts = line.strip().split(":")

        if len(parts) == 3 and parts[0] == topic:

            partition = parts[1]
            offset = int(parts[2])

            offsets[partition] = offset

    if not offsets:
        raise RuntimeError(
            f"No Kafka offsets found for {topic}"
        )

    return offsets


# Recuperer les offsets effectivement valides par Spark
def get_committed_offsets(topic):

    checkpoint = CHECKPOINT_PATH / topic

    commits_dir = checkpoint / "commits"
    offsets_dir = checkpoint / "offsets"

    if not commits_dir.exists():
        return {}

    committed_batches = [
        int(file.name)
        for file in commits_dir.iterdir()
        if file.is_file() and file.name.isdigit()
    ]

    if not committed_batches:
        return {}

    latest_batch = max(committed_batches)

    offset_file = offsets_dir / str(latest_batch)

    if not offset_file.exists():
        return {}

    lines = offset_file.read_text(
        encoding="utf-8"
    ).splitlines()

    for line in lines[2:]:

        try:
            data = json.loads(line)

        except json.JSONDecodeError:
            continue

        if isinstance(data, dict) and topic in data:

            return {
                str(partition): int(offset)
                for partition, offset in data[topic].items()
            }

    return {}


# Verifier les fichiers Parquet
def parquet_exists(topic):

    directory = BRONZE_PATH / topic

    return (
        directory.exists()
        and any(directory.rglob("*.parquet"))
    )


# Verifier que Spark Streaming fonctionne
def streaming_is_running():

    result = subprocess.check_output(
        [
            "docker", "inspect",
            "--format", "{{.State.Running}}",
            STREAM_CONTAINER
        ],
        text=True,
        timeout=30
    )

    return result.strip() == "true"


# Comparer les offsets Kafka et Spark
def topic_is_ready(topic, expected):

    committed = get_committed_offsets(topic)

    print(
        f"{topic}: Kafka={expected}, Spark={committed}",
        flush=True
    )

    offsets_valid = all(
        committed.get(partition, -1) >= offset
        for partition, offset in expected.items()
    )

    return offsets_valid and parquet_exists(topic)


def main():

    print("Starting Bronze validation", flush=True)

    # Les Producers ont termine avant cette tache.
    # On memorise les offsets attendus.
    expected_offsets = {
        topic: get_kafka_offsets(topic)
        for topic in TOPICS
    }

    deadline = time.monotonic() + TIMEOUT

    while time.monotonic() < deadline:

        if not streaming_is_running():
            raise RuntimeError(
                "Spark Streaming is not running"
            )

        results = {
            topic: topic_is_ready(
                topic,
                expected_offsets[topic]
            )
            for topic in TOPICS
        }

        if all(results.values()):

            print(
                "ALL BRONZE VALIDATION CHECKS PASSED",
                flush=True
            )

            return

        print(
            "Waiting for Spark Streaming...",
            flush=True
        )

        time.sleep(INTERVAL)

    raise TimeoutError(
        "Bronze validation failed: "
        "Spark did not reach the expected Kafka offsets"
    )


if __name__ == "__main__":
    main()
