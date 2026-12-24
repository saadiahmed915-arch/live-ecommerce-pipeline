import json
import boto3
from kafka import KafkaConsumer

BUCKET = "live-ecommerce-pipeline-ahmed-2026"
BATCH_SIZE = 10000

s3 = boto3.client("s3", region_name="ap-south-1")

consumer = KafkaConsumer(
    "orders-stream",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    group_id="s3-consumer-group",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    consumer_timeout_ms=30000,
)

batch = []
file_number = 1
total = 0

for message in consumer:
    batch.append(message.value)
    total += 1

    if len(batch) >= BATCH_SIZE:
        key = f"bronze/orders/batch_{file_number:04d}.json"
        body = "\n".join(json.dumps(order) for order in batch)
        s3.put_object(Bucket=BUCKET, Key=key, Body=body)
        consumer.commit()
        print(f"Saved {key} with {len(batch)} orders. Total so far: {total}")
        batch = []
        file_number += 1

# Save the remaining orders, if any
if batch:
    key = f"bronze/orders/batch_{file_number:04d}.json"
    body = "\n".join(json.dumps(order) for order in batch)
    s3.put_object(Bucket=BUCKET, Key=key, Body=body)
    consumer.commit()
    print(f"Saved {key} with {len(batch)} orders. Total so far: {total}")

print(f"Done! {total} orders saved to S3 bucket {BUCKET}.")