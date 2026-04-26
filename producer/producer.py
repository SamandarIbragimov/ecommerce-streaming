import json, time, random
from kafka import KafkaProducer
from faker import Faker

fake = Faker()

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

PRODUCTS = ["Laptop", "Phone", "Headphones", "Keyboard", "Monitor"]

def generate_order():
    return {
        "order_id":   fake.uuid4(),
        "customer":   fake.name(),
        "product":    random.choice(PRODUCTS),
        "quantity":   random.randint(1, 5),
        "price":      round(random.uniform(10, 1500), 2),
        "created_at": fake.iso8601(),
    }

print("Producer started. Sending orders every second...")

while True:
    order = generate_order()
    producer.send("orders", value=order)
    print(f"  → Sent: {order['product']} for ${order['price']}")
    time.sleep(1)