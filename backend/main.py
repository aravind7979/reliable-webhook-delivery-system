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