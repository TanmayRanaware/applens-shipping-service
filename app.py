"""
Shipping Service - Handles shipping and delivery
Interacts with: Order Service
Publishes to Kafka: shipment.created, shipment.shipped, shipment.delivered
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, List
from enum import Enum
import json
from kafka import KafkaProducer
import os
import logging
from datetime import datetime
import random

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Shipping Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# In-memory shipment store
shipments_db = {}


class ShippingStatus(str, Enum):
    PENDING = "pending"
    PROCESSING = "processing"
    SHIPPED = "shipped"
    IN_TRANSIT = "in_transit"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"


class ShipmentItem(BaseModel):
    product_id: str
    quantity: int


class Shipment(BaseModel):
    id: str
    order_id: str
    user_id: str
    items: List[ShipmentItem]
    address: str
    status: ShippingStatus
    tracking_number: Optional[str] = None
    carrier: Optional[str] = None
    created_at: str
    estimated_delivery: Optional[str] = None


class ShipmentCreate(BaseModel):
    order_id: str
    user_id: str
    address: str
    items: List[ShipmentItem]


@app.get("/")
def health_check():
    return {"service": "shipping-service", "status": "healthy"}


@app.post("/shipments", response_model=Shipment)
def create_shipment(shipment_data: ShipmentCreate):
    """Create a new shipment"""
    shipment_id = str(len(shipments_db) + 1)
    tracking_number = f"TRK{random.randint(100000000, 999999999)}"
    carriers = ["FedEx", "UPS", "DHL", "USPS"]
    carrier = random.choice(carriers)
    
    # Estimate delivery (3-7 days)
    from datetime import timedelta
    delivery_date = datetime.now() + timedelta(days=random.randint(3, 7))
    
    shipment = {
        "id": shipment_id,
        "order_id": shipment_data.order_id,
        "user_id": shipment_data.user_id,
        "items": [item.dict() for item in shipment_data.items],
        "address": shipment_data.address,
        "status": ShippingStatus.PROCESSING.value,
        "tracking_number": tracking_number,
        "carrier": carrier,
        "created_at": datetime.now().isoformat(),
        "estimated_delivery": delivery_date.isoformat()
    }
    shipments_db[shipment_id] = shipment
    
    # Publish shipment created event
    producer.send("shipping-events", {
        "event_type": "shipment.created",
        "shipment_id": shipment_id,
        "order_id": shipment_data.order_id,
        "user_id": shipment_data.user_id,
        "tracking_number": tracking_number
    })
    
    logger.info(f"Shipment created: {shipment_id} for order {shipment_data.order_id}")
    return shipment


@app.get("/shipments/{shipment_id}", response_model=Shipment)
def get_shipment(shipment_id: str):
    """Get shipment by ID"""
    if shipment_id not in shipments_db:
        raise HTTPException(status_code=404, detail="Shipment not found")
    return shipments_db[shipment_id]


@app.get("/shipments/order/{order_id}", response_model=Shipment)
def get_shipment_by_order(order_id: str):
    """Get shipment by order ID"""
    for shipment in shipments_db.values():
        if shipment["order_id"] == order_id:
            return shipment
    raise HTTPException(status_code=404, detail="Shipment not found")


@app.post("/shipments/{shipment_id}/ship")
def ship_order(shipment_id: str):
    """Mark shipment as shipped"""
    if shipment_id not in shipments_db:
        raise HTTPException(status_code=404, detail="Shipment not found")
    
    shipment = shipments_db[shipment_id]
    shipment["status"] = ShippingStatus.SHIPPED.value
    
    # Publish shipment shipped event
    producer.send("shipping-events", {
        "event_type": "shipment.shipped",
        "shipment_id": shipment_id,
        "order_id": shipment["order_id"],
        "tracking_number": shipment["tracking_number"]
    })
    
    logger.info(f"Shipment shipped: {shipment_id}")
    return {"status": "shipped", "shipment": shipment}


@app.post("/shipments/{shipment_id}/deliver")
def deliver_shipment(shipment_id: str):
    """Mark shipment as delivered"""
    if shipment_id not in shipments_db:
        raise HTTPException(status_code=404, detail="Shipment not found")
    
    shipment = shipments_db[shipment_id]
    shipment["status"] = ShippingStatus.DELIVERED.value
    
    # Publish shipment delivered event
    producer.send("shipping-events", {
        "event_type": "shipment.delivered",
        "shipment_id": shipment_id,
        "order_id": shipment["order_id"],
        "user_id": shipment["user_id"]
    })
    
    logger.info(f"Shipment delivered: {shipment_id}")
    return {"status": "delivered", "shipment": shipment}


@app.get("/shipments/user/{user_id}", response_model=List[Shipment])
def get_user_shipments(user_id: str):
    """Get all shipments for a user"""
    user_shipments = [s for s in shipments_db.values() if s["user_id"] == user_id]
    return user_shipments


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8006)

