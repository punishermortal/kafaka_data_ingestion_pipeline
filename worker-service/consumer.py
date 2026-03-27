import asyncio
import json
from aiokafka import AIOKafkaConsumer
from db import SessionLocal, Sale, init_db

async def consume():

    consumer = None
    retries = 10

    for i in range(retries):
        try:
            consumer = AIOKafkaConsumer(
                "sales-topic",
                bootstrap_servers="kafka:9092",
                group_id="sales-group",
                auto_offset_reset="earliest"
            )

            await consumer.start()
            print("Kafka consumer connected")
            break

        except Exception as e:
            print(f"Retry {i+1}/{retries} - Kafka not ready")
            await asyncio.sleep(5)

    else:
        raise Exception("Kafka not available after retries")

    init_db()

    try:
        async for msg in consumer:
            data = json.loads(msg.value.decode())
            print("Received:", data)

            db = SessionLocal()
            sale = Sale(
                order_id=data["order_id"],
                user_id=data["user_id"],
                amount=data["amount"]
            )
            db.add(sale)
            db.commit()
            db.close()

    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(consume())