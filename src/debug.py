from kafka import KafkaConsumer
import report_pb2

BROKER = "localhost:9092"
TOPIC = "temperatures"


def main():
    # Create a KafkaConsumer in group "debug"
    consumer = KafkaConsumer(
        TOPIC,                         # subscribe to 'temperatures' (auto-assign partitions)
        bootstrap_servers=[BROKER],
        group_id="debug",
        enable_auto_commit=True,       # let Kafka commit offsets
        auto_offset_reset="latest",    # if no offset yet, start at end (do NOT seek to beginning)
        key_deserializer=lambda k: k.decode("utf-8") if k is not None else None,
        value_deserializer=lambda v: report_pb2.Report.FromString(v),
    )

    print("Debug consumer started; listening for messages on topic 'temperatures'...")

    # Loop forever over incoming messages
    for msg in consumer:
        report = msg.value        # this is a Report protobuf object
        station_id = report.station_id
        date = report.date
        degrees = report.degrees
        partition = msg.partition

        out = {
            "station_id": station_id,
            "date": date,
            "degrees": degrees,
            "partition": partition,
        }
        print(out)


if __name__ == "__main__":
    main()
