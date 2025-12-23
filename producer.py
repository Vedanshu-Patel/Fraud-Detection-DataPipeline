import csv
import json
import time
from kafka import KafkaProducer

# Kafka configuration
KAFKA_TOPIC = "fraud-det"
KAFKA_BROKER = "Your IPV4:9092"

# Set up Kafka producer with JSON encoding
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)
# Load the CSV file
with open("synthetic_fraud_data.csv", mode="r", encoding="utf-8") as file:
    reader = csv.DictReader(file)
    for row in reader:
        # Convert strings to appropriate types (especially numeric fields)
        row["latitude"] = float(row["latitude"])
        row["longitude"] = float(row["longitude"])
        row["amount"] = float(row["amount"])
        row["timestamp"] = int(row["timestamp"])
        
        # Send to Kafka
        producer.send(KAFKA_TOPIC, value=row)
        print(f"Sent: {row}")
        
        # Wait 1 second before sending next
        time.sleep(1)

producer.flush()
producer.close()
