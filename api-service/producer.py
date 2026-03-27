import asyncio
from aiokafka import AIOKafkaProducer
import json

producer = None

async def start_producer():
    global producer
    retries = 10
    for i in range(retries):
        try:
            producer = AIOKafkaProducer(
                bootstrap_servers="kafka:9092"
            )
            await producer.start()
            print("Kafka producer connected")
            return
        except Exception as e:
            print(f"Retry {i+1}/{retries} - Kafka not ready")
            await asyncio.sleep(5)

    raise Exception("Kafka not available after retries")

async def stop_producer():
    await producer.stop()

async def publish_sale_event(data: dict):
    await producer.send_and_wait(
        "sales-topic",
        json.dumps(data).encode("utf-8")
    )