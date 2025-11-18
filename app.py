"""
Content Delivery Network management
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, List
import httpx
import json
from kafka import KafkaProducer
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Cdn Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)



# Service URLs
CONTENT_DELIVERY_SERVICE_URL = os.getenv("CONTENT_DELIVERY_SERVICE_URL", "http://localhost:9025")
ENCODING_SERVICE_URL = os.getenv("ENCODING_SERVICE_URL", "http://localhost:9014")

# In-memory data store (for demo purposes)
data_db = {}


@app.get("/")
def health_check():
    return {"service": "applens-netflix-cdn-service", "status": "healthy", "port": 9013}


@app.get("/health")
def detailed_health():
    return {
        "service": "applens-netflix-cdn-service",
        "status": "healthy",
        "port": 9013,
        "version": "1.0.0"
    }



@app.get("/api/optimize")
def call_optimize():
    """Call applens-netflix-content-delivery-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{CONTENT_DELIVERY_SERVICE_URL}/delivery/optimize")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-content-delivery-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-content-delivery-service unavailable")


@app.get("/api/status/{content_id}")
def call_status(content_id: str = "default"):
    """Call applens-netflix-encoding-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{ENCODING_SERVICE_URL}/encoding/status/{content_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-encoding-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-encoding-service unavailable")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9013)
