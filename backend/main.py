import os
import hmac
import hashlib
import json
import time

from fastapi import FastAPI, HTTPException, Depends, status, Header, Request
from pydantic import BaseModel, HttpUrl
from sqlalchemy.orm import Session
from models import Event
from database import get_db, Base, engine

app = FastAPI(title="Reliable Webhook Delivery Engine")

Base.metadata.create_all(bind=engine)

WEBHOOK_SECRET = "whsec_my_super_secret_key_79"

@app.get('/')
def get_msg():
    return{
        "Hello Aravind"
    }

class CreateEventRequest(BaseModel):
    destination_url: HttpUrl
    payload: dict

@app.post("/events", status_code=status.HTTP_202_ACCEPTED)
def create_event(request: CreateEventRequest, db: Session = Depends(get_db)):
    new_event = Event(
        destination_url = str(request.destination_url),
        payload = request.payload,
        status = "pending"
    )

    db.add(new_event)
    db.commit()
    db.refresh(new_event)

    return {
        "id": new_event.id,
        "status": new_event.status,
        "message": "Event queued for delivery"
    }

@app.get("/events/{event_id}")
def get_events(event_id: str, db: Session = Depends(get_db)):
    event = db.query(Event).filter(Event.id == event_id).first()
    
    if not event:
        raise HTTPException(status_code=404, detail="Event not found")

    attempts_history = []
    for a in event.delivery_attempts:
        attempts_history.append({
            "attempt_number": a.attempt_number,
            "status_code": a.status_code,
            "outcome": a.attempt_outcome,
            "duration_ms": a.duration_ms,
            "error_message": a.error_message,
            "response_body": a.response_body,
            "created_at": a.created_at
        })

    return {
        "id": event.id,
        "destination_url": event.destination_url,
        "payload": event.payload,
        "status": event.status,
        "attempts": event.attempts,
        "max_attempts": event.max_attempts,
        "next_retry_at": event.next_retry_at,
        "created_at": event.created_at,
        "delivery_attempts": attempts_history
    }

@app.post("/mock-receiver")
async def mock_receiver(request: Request, x_signature_256: str = Header(None), x_timestamp: str = Header(None), x_event_id: str = Header(None)):
    if not x_signature_256 or not x_timestamp:
        raise HTTPException(status_code=401, detail="Missing X-Signature-256 or X-Timestamp header")

    current_time = int(time.time())
    if abs(current_time - int(x_timestamp)) > 300:
        raise HTTPException(status_code=401, detail="Webhook timestamp expired (replay attack)")

    body_bytes = await request.body()
    body_json = json.loads(body_bytes)
    payload_json = json.dumps(body_json, separators=(',', ':'))
    
    expected_message = f"{x_timestamp}.{payload_json}".encode("utf-8")
    expected_sig = hmac.new(WEBHOOK_SECRET.encode("utf-8"), expected_message, hashlib.sha256).hexdigest()

    if not hmac.compare_digest(expected_sig, x_signature_256):
        print(f"[Mock Receiver] INVALID SIGNATURE! Expected: {expected_sig}, Got: {x_signature_256}")
        raise HTTPException(status_code=401, detail="Invalid HMAC-SHA256 signature")

    print(f"[Mock Receiver] Verified Event {x_event_id} successfully with HMAC-SHA256!")
    return {
        "status": "success",
        "verified": True,
        "event_id": x_event_id
    }