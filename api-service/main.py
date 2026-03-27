from fastapi import FastAPI
from pydantic import BaseModel
from producer import start_producer, stop_producer, publish_sale_event
from redis_cache import get_cache, set_cache
import pymysql

def get_db_connection():
    return pymysql.connect(
        host="mysql",
        user="root",
        password="root",
        database="salesdb"
    )

app = FastAPI()

class Sale(BaseModel):
    order_id: str
    amount: float
    user_id: str

@app.on_event("startup")
async def startup():
    await start_producer()

@app.on_event("shutdown")
async def shutdown():
    await stop_producer()

@app.post("/sales")
async def create_sale(sale: Sale):
    await publish_sale_event(sale.dict())
    return {"message": "Sale event published to Kafka"}


@app.get("/sales/{order_id}")
async def get_sale(order_id: str):

    cache_key = f"sale:{order_id}"

    cached = await get_cache(cache_key)
    if cached:
        return {"source": "cache", "data": cached}

    conn = get_db_connection()
    cursor = conn.cursor(pymysql.cursors.DictCursor)

    cursor.execute(
        "SELECT * FROM sales WHERE order_id=%s",
        (order_id,)
    )
    result = cursor.fetchone()

    conn.close()

    if result:
        await set_cache(cache_key, result)
        return {"source": "db", "data": result}

    return {"message": "Not found"}