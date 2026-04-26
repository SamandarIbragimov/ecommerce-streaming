import json
import psycopg2
from kafka import KafkaConsumer

# Connect to Postgres
conn = psycopg2.connect(
    host="127.0.0.1", port=5432,
    dbname="ecommerce", user="pipeline", password="pipeline"
)
cursor = conn.cursor()

# Create the raw table if it doesn't exist
cursor.execute("""
    CREATE TABLE IF NOT EXISTS raw_orders (
        order_id   TEXT PRIMARY KEY,
        customer   TEXT,
        product    TEXT,
        quantity   INT,
        price      NUMERIC,
        created_at TIMESTAMP
    );
""")
conn.commit()

# Connect to Kafka
consumer = KafkaConsumer(
    "orders",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    auto_offset_reset="earliest",
    group_id="ecommerce-consumer-group"
)

print("Consumer listening on topic 'orders'...")

for message in consumer:
    order = message.value
    try:
        cursor.execute("""
            INSERT INTO raw_orders
                (order_id, customer, product, quantity, price, created_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (order_id) DO NOTHING;
        """, (
            order["order_id"], order["customer"], order["product"],
            order["quantity"], order["price"], order["created_at"]
        ))
        conn.commit()
        print(f"  ✓ Saved: {order['product']} by {order['customer']}")
    except Exception as e:
        print(f"  ✗ Error: {e}")
        conn.rollback()