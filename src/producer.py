import time

from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import UnknownTopicOrPartitionError, TopicAlreadyExistsError

import weather
import report_pb2


BROKER = "localhost:9092"
TOPIC = "temperatures"


def create_topic():
    admin_client = KafkaAdminClient(bootstrap_servers=[BROKER])

    # Try to delete existing topic first
    try:
        admin_client.delete_topics([TOPIC])
        print(f"Deleted topic '{TOPIC}' (if it existed)")
    except UnknownTopicOrPartitionError:
        print(f"Topic '{TOPIC}' did not exist; nothing to delete")

    # Give Kafka a moment to process the deletion
    time.sleep(3)

    # Create the topic with 4 partitions and replication factor 1
    topic = NewTopic(
        name=TOPIC,
        num_partitions=4,
        replication_factor=1,
    )

    try:
        admin_client.create_topics(new_topics=[topic], validate_only=False)
        print(f"Created topic '{TOPIC}'")
    except TopicAlreadyExistsError:
        print(f"Topic '{TOPIC}' already exists")

    print("Topics now:", admin_client.list_topics())


def create_producer():
    """
    Create a KafkaProducer with:
    - retries up to 10 times
    - acks = 'all' so send waits for all in-sync replicas
    - key serialized as UTF-8 bytes
    - value passed as raw bytes (protobuf SerializeToString output)
    """
    producer = KafkaProducer(
        bootstrap_servers=[BROKER],
        acks="all",       # wait for all in-sync replicas
        retries=10,       # up to 10 retries on send failure
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v,  # v is already bytes
    )
    return producer


def main():
    # Step 1: (Re)create topic
    create_topic()

    # Step 2: Create producer
    producer = create_producer()

    # Step 3: Send weather data forever
    for date, degrees, station_id in weather.get_next_weather(delay_sec=0.1):
        # Build protobuf message
        report = report_pb2.Report(
            date=date,
            degrees=degrees,
            station_id=station_id,
        )

        value_bytes = report.SerializeToString()

        # send to Kafka with station_id as key
        producer.send(
            TOPIC,
            key=station_id,      # will be encoded via key_serializer
            value=value_bytes,   # already bytes
        )

        # Optional debug print
        print(f"Sent: {station_id} {date} {degrees}")


if __name__ == "__main__":
    main()
