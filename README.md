# Shipping Service

Microservice for shipping and delivery management in the e-commerce platform.

## Features
- Shipment creation and tracking
- Delivery status management
- Tracking number generation
- Publishes shipping events to Kafka (shipment.created, shipment.shipped, shipment.delivered)

## Endpoints
- `GET /` - Health check
- `POST /shipments` - Create a new shipment
- `GET /shipments/{shipment_id}` - Get shipment by ID
- `GET /shipments/order/{order_id}` - Get shipment by order ID
- `POST /shipments/{shipment_id}/ship` - Mark shipment as shipped
- `POST /shipments/{shipment_id}/deliver` - Mark shipment as delivered
- `GET /shipments/user/{user_id}` - Get all shipments for a user

## Environment Variables
- `KAFKA_BOOTSTRAP_SERVERS` - Kafka broker address (default: localhost:9092)

## Running
```bash
pip install -r requirements.txt
python app.py
```

Service runs on port 8006

