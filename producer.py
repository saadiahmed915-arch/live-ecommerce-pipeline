import json
import random
import time
from datetime import datetime, timedelta
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

cities = ["Hyderabad", "hyderabad", "HYDERABAD ", "Hyderbad",
          "Delhi", "delhi", "Mumbai", "MUMBAI", "Bengaluru", "Chennai"]
products = ["Phone", "Laptop", "Shoes", "Watch", "Headphones",
            "TV", "Fridge", "Book", "Bag", "Jacket"]
statuses = ["DELIVERED", "DELIVERED", "DELIVERED", "SHIPPED", "CANCELLED", "FAILED"]

TOTAL = 300000
start_time = time.time()

for i in range(1, TOTAL + 1):
    order = {
        "order_id": i,
        "customer_id": random.randint(1, 50000),
        "city": random.choice(cities),
        "product": random.choice(products),
        "amount": round(random.uniform(199, 49999), 2),
        "status": random.choice(statuses),
        "order_time": (datetime.now() - timedelta(days=random.randint(0, 30))).isoformat(),
    }
    # kuch ganda data jaan-boojh kar, cleaning practice ke liye
    if i % 1000 == 0:
        order["city"] = None
    if i % 5000 == 0:
        order["amount"] = -abs(order["amount"])

    producer.send("orders-stream", value=order)

    # duplicate order bhejna, dedup practice ke liye
    if i % 2000 == 0:
        producer.send("orders-stream", value=order)

    if i % 10000 == 0:
        print(f"{i} orders bheje...")

producer.flush()
print(f"Ho gaya! {TOTAL} orders Kafka me bhej diye.")
print(f"Time laga: {round(time.time() - start_time, 1)} seconds")