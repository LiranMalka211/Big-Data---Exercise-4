import csv
import json
from kafka import KafkaProducer
from kafka.serializer import Serializer

BOOTSTRAP_SERVERS = 'localhost:9092'
TOPIC_NAME = 'electric_vehicle_population'
CSV = 'input/Electric_Vehicle_Population_Data.csv'

class JsonSerializer(Serializer):
    def serialize(self,topic, data):
        if data is None:
            return None
        return json.dumps(data, ensure_ascii=False).encode('utf-8')


def main():
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP_SERVERS,
                            value_serializer=JsonSerializer())

    futures = []
    try:
        with open(CSV, newline='', encoding='utf-8-sig') as csv_file:
            for row in csv.DictReader(csv_file):
                future = producer.send(TOPIC_NAME, row)
                futures.append(future)

        producer.flush()
        for future in futures:
            future.get(timeout=10)
    finally:
        producer.close()
    print(f"Sent {len(futures)} rows to Kafka topic '{TOPIC_NAME}'.")

if __name__ == '__main__':
    main()