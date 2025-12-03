import sys
import os
import json

from kafka import KafkaConsumer, TopicPartition
import report_pb2

BROKER = "localhost:9092"
TOPIC = "temperatures"

# Use an absolute base dir inside the container for partition files
BASE_DIR = "/src"


def partition_path(partition: int) -> str:
    """
    Build the absolute path for a given partition's JSON file.
    Example: /src/partition-0.json
    """
    return os.path.join(BASE_DIR, f"partition-{partition}.json")


def load_state_for_partition(partition: int):
    """
    Load existing JSON (if any) for this partition.

    Returns:
        offset (int)       - next offset to read from
        stations (dict)    - station_id -> {count, sum, avg, start, end}
    """
    path = partition_path(partition)
    if not os.path.exists(path):
        # No file: fresh start, offset 0
        return 0, {}

    with open(path, "r") as f:
        data = json.load(f)

    offset = data.get("offset", 0)
    stations = {k: v for k, v in data.items() if k != "offset"}
    return offset, stations


def save_state_for_partition(partition: int, offset: int, stations: dict):
    """
    Save offset + stations to partition-N.json atomically using a .tmp file.

    JSON structure:
    {
      "offset": <int>,
      "StationA": { "count": ..., "sum": ..., "avg": ..., "start": "...", "end": "..." },
      "StationB": { ... }
    }
    """
    path = partition_path(partition)
    tmp_path = path + ".tmp"

    out = {"offset": offset}
    out.update(stations)

    with open(tmp_path, "w") as f:
        json.dump(out, f)

    # Atomic replace (old file or new file, never half-written)
    os.replace(tmp_path, path)


def main():
    # --- Parse partitions from command line ---
    if len(sys.argv) < 2:
        print("Usage: consumer.py <partition> [<partition> ...]")
        sys.exit(1)

    partitions = [int(arg) for arg in sys.argv[1:]]
    print("Starting consumer for partitions:", partitions)

    # --- Create KafkaConsumer (we'll assign partitions manually) ---
    consumer = KafkaConsumer(
        bootstrap_servers=[BROKER],
        enable_auto_commit=False,    # we manage offsets via JSON, not Kafka commits
        auto_offset_reset="earliest" # used only if we seek to offset 0 on a brand new partition
    )

    # Create TopicPartition objects and assign
    tps = [TopicPartition(TOPIC, p) for p in partitions]
    consumer.assign(tps)

    # --- Load previous state + seek to offsets ---
    # partition_states maps partition -> {"offset": int, "stations": dict}
    partition_states = {}

    for p in partitions:
        offset, stations = load_state_for_partition(p)
        tp = TopicPartition(TOPIC, p)

        # Seek to saved offset (or 0 if no file yet)
        consumer.seek(tp, offset)

        partition_states[p] = {
            "offset": offset,
            "stations": stations,
        }
        print(
            f"Partition {p}: starting at offset {offset}, "
            f"{len(stations)} station(s) loaded"
        )

    print("Consumer initialized; reading messages...")

    # --- Consume messages forever ---
    for msg in consumer:
        partition = msg.partition
        tp = TopicPartition(TOPIC, partition)

        # Decode the protobuf value
        report = report_pb2.Report.FromString(msg.value)
        station_id = report.station_id
        date = report.date
        degrees = report.degrees

        state = partition_states[partition]
        stations = state["stations"]

        # Get or initialize stats for this station
        st = stations.get(station_id)
        if st is None:
            # First time seeing this station in this partition
            st = {
                "count": 0,
                "sum": 0.0,
                "avg": 0.0,
                "start": date,  # date of first measurement
                "end": date,    # date of last measurement (so far)
            }

        # Update stats
        st["count"] += 1
        st["sum"] += degrees
        st["avg"] = st["sum"] / st["count"]
        # start stays as first date; end is always last seen date
        st["end"] = date

        stations[station_id] = st

        # Update offset as "next position to read"
        next_offset = consumer.position(tp)
        state["offset"] = next_offset

        # Save to JSON atomically after each message
        save_state_for_partition(partition, state["offset"], stations)

        # Optional debug print
        print(
            f"Partition {partition} | offset {next_offset} | "
            f"{station_id}: count={st['count']} avg={st['avg']:.2f}"
        )


if __name__ == "__main__":
    main()
import sys
import os
import json

from kafka import KafkaConsumer, TopicPartition
import report_pb2

BROKER = "localhost:9092"
TOPIC = "temperatures"

# We'll store files like /src/partition-0.json, /src/partition-1.json, etc.
BASE_DIR = "/src"


def partition_path(partition: int) -> str:
    return os.path.join(BASE_DIR, f"partition-{partition}.json")


def load_state_for_partition(partition: int):
    """
    Load existing JSON (if any) for this partition.
    Returns (offset, stations_dict)
    stations_dict maps station_id -> {count, sum, avg, start, end}
    """
    path = partition_path(partition)
    if not os.path.exists(path):
        # No file: fresh start
        return 0, {}

    with open(path, "r") as f:
        data = json.load(f)

    offset = data.get("offset", 0)
    stations = {k: v for k, v in data.items() if k != "offset"}
    return offset, stations


def save_state_for_partition(partition: int, offset: int, stations: dict):
    """
    Save offset + stations to partition-N.json atomically using a .tmp file.
    """
    path = partition_path(partition)
    tmp_path = path + ".tmp"

    # Build JSON structure
    out = {"offset": offset}
    out.update(stations)

    with open(tmp_path, "w") as f:
        json.dump(out, f)

    # Atomic replace
    os.replace(tmp_path, path)


def main():
    # --- Parse partitions from command line ---
    if len(sys.argv) < 2:
        print("Usage: consumer.py <partition> [<partition> ...]")
        sys.exit(1)

    partitions = [int(arg) for arg in sys.argv[1:]]
    print("Starting consumer for partitions:", partitions)

    # --- Create KafkaConsumer (no topic here because we'll assign manually) ---
    consumer = KafkaConsumer(
        bootstrap_servers=[BROKER],
        enable_auto_commit=False,    # we manage offsets via JSON, not Kafka commits
        auto_offset_reset="earliest" # if we ever seek to 0 on a new partition
    )

    # Create TopicPartition objects and assign
    tps = [TopicPartition(TOPIC, p) for p in partitions]
    consumer.assign(tps)

    # --- Load previous state + seek to offsets ---
    # For each partition:
    #   - If JSON exists: load offset, stations, seek(offset)
    #   - Else: start at 0
    partition_states = {}  # partition -> {"offset": int, "stations": dict}

    for p in partitions:
        offset, stations = load_state_for_partition(p)
        tp = TopicPartition(TOPIC, p)

        # Seek to saved offset (or 0 if fresh)
        consumer.seek(tp, offset)
        partition_states[p] = {
            "offset": offset,
            "stations": stations,
        }
        print(f"Partition {p}: starting at offset {offset}, {len(stations)} station(s) loaded")

    print("Consumer initialized; reading messages...")

    # --- Consume messages forever ---
    for msg in consumer:
        partition = msg.partition
        tp = TopicPartition(TOPIC, partition)

        # Decode the protobuf value
        report = report_pb2.Report.FromString(msg.value)
        station_id = report.station_id
        date = report.date
        degrees = report.degrees

        state = partition_states[partition]
        stations = state["stations"]

        # Get or initialize stats for this station
        st = stations.get(station_id)
        if st is None:
            # First time seeing this station in this partition
            st = {
                "count": 0,
                "sum": 0.0,
                "avg": 0.0,
                "start": date,  # first measurement date
                "end": date,    # last measurement date (so far)
            }

        # Update stats
        st["count"] += 1
        st["sum"] += degrees
        st["avg"] = st["sum"] / st["count"]
        # start: first measurement date stays as-is
        # end: always latest measurement we've seen
        st["end"] = date

        stations[station_id] = st

        # Update offset as "next position to read"
        # This is what we'll seek to on restart.
        next_offset = consumer.position(tp)
        state["offset"] = next_offset

        # Save to JSON atomically after each message
        save_state_for_partition(partition, state["offset"], stations)

        # Optional debug print
        print(
            f"Partition {partition} | offset {next_offset} | "
            f"{station_id}: count={st['count']} avg={st['avg']:.2f}"
        )


if __name__ == "__main__":
    main()
