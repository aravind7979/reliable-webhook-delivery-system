import os

from fastapi import FastAPI, HTTPException, Depends, status
from pydantic import BaseModel, HttpUrl
from sqlalchemy.orm import Session
from models import Event
from database import get_db, Base, engine

app = FastAPI(title="Reliable Webhook Delivery Engine")

Base.metadata.create_all(bind=engine)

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