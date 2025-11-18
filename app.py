"""
Live streaming events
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

app = FastAPI(title="Live Streaming Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)



# Service URLs
CDN_SERVICE_URL = os.getenv("CDN_SERVICE_URL", "http://localhost:9013")
CONTENT_CATALOG_SERVICE_URL = os.getenv("CONTENT_CATALOG_SERVICE_URL", "http://localhost:9005")

# In-memory data store (for demo purposes)
data_db = {}


@app.get("/")
def health_check():
    return {"service": "applens-netflix-live-streaming-service", "status": "healthy", "port": 9038}


@app.get("/health")
def detailed_health():
    return {
        "service": "applens-netflix-live-streaming-service",
        "status": "healthy",
        "port": 9038,
        "version": "1.0.0"
    }



@app.get("/api/content/{content_id}")
def call_content(content_id: str = "default"):
    """Call applens-netflix-content-catalog-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{CONTENT_CATALOG_SERVICE_URL}/content/{content_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-content-catalog-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-content-catalog-service unavailable")


@app.get("/api/live/{stream_id}")
def call_live(stream_id: str = "default"):
    """Call applens-netflix-cdn-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{CDN_SERVICE_URL}/cdn/live/{stream_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-cdn-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-cdn-service unavailable")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9038)
