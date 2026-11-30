from sqlalchemy.sql.functions import current_timestamp
import time
import httpx
import hmac
import hashlib
import json

from datetime import datetime, timezone, timedelta
from database import SessionLocal
from models import Event, DeliveryAttempt

RETRY_DELAYS = {
    1: 20,
    2: 300,
    3: 1800
}

WEBHOOK_SECRET = "whsec_my_super_secret_key_79"

def delivery_event(event, db):
    print(f"[Worker] Delivering Event {event.id} to {event.destination_url} (Attempt {event.attempts}/{event.max_attempts})...")

    start_time = time.time()
    status_code = None
    response_body = None
    error_message = None
    outcome = "failure"

    current_timestamp = int(time.time())
    signature = generate_signature(event.payload, current_timestamp)

    print(f"[Worker] 🔐 Generated HMAC-SHA256 Signature: {signature}")
    
    headers = {
        "Content-Type": "application/json",
        "X-Signature-256": signature,
        "X-Timestamp": str(current_timestamp),
        "X-Event-ID": event.id
    }

    try:
        with httpx.Client(timeout=10.0) as client:
            response = client.post(
                event.destination_url,
                json=event.payload,
                headers=headers
            )
            status_code = response.status_code
            response_body = response.text[:500]

        if 200 <= status_code < 300:
            outcome = "success"
            event.status = "delivered"
            print(f"[Worker] SUCESS: Event {event.id} delivered with HTTP {status_code}!")
        
        else:
            outcome = "failure"
            error_message = f"Received non-2xx status code: {status_code}"
            print(f"[Worker] FAILED: Event {event.id} returned HTTP {status_code}")

    except Exception as e:
        outcome = "failure"
        error_message = str(e)
        print(f"[Worker] ERROR: Event {event.id} network failure: {error_message}")

    duration_ms = int((time.time() - start_time) * 1000)

    if outcome == "failure":
        if event.attempts >= event.max_attempts:
            event.status = "dead"
            print(f"[Worker] DEAD: Event {event.id} exceeded {event.max_attempts} attempts. Moved to 'dead'.")
        else:
            event.status = "failed"
            delay = RETRY_DELAYS.get(event.attempts, 1800)
            event.next_retry_at = datetime.now(timezone.utc) + timedelta(seconds=delay)
            print(f"[Worker] RETRY: Event {event.id} will retry in {delay}s (at {event.next_retry_at})")

    attempt = DeliveryAttempt(
        event_id = event.id,
        attempt_number = event.attempts,
        status_code = status_code,
        response_body = response_body,
        error_message = error_message,
        duration_ms = duration_ms,
        attempt_outcome = outcome
    )
    db.add(attempt)
    db.commit()

def claim_next_event(db):
    now = datetime.now(timezone.utc)
    
    event = (
        db.query(Event).filter(Event.status.in_(["pending", "failed"]))
        .filter(Event.next_retry_at <= now)
        .order_by(Event.created_at.asc())
        .with_for_update(skip_locked=True).first()
    )

    if not event:
        return None

    event.status = "processing"
    event.attempts += 1
    db.commit()
    db.refresh(event)

    return event

def run_worker():
    print("=" * 50)
    print("🚀 Background Webhook Worker is running...")
    print("Polling database for pending events. Press Ctrl+C to stop.")
    print("=" * 50)

    while True:
        db = SessionLocal()
        try:
            event = claim_next_event(db)
            if event:
                delivery_event(event, db)
            else:
                time.sleep(2)

        except Exception as err:
            print(f"[Worker] Unexcepted error in worker lopp: {err}")
            time.sleep(2)

        finally:
            db.close()

def generate_signature(payload: dict, timestamp: int, secret: str = WEBHOOK_SECRET) -> str:
    payload_json = json.dumps(payload, separators=(',', ':'))

    message = f"{timestamp}.{payload_json}".encode("utf-8")

    signature = hmac.new(secret.encode("utf-8"), message, hashlib.sha256).hexdigest()
    
    return signature

if __name__ == "__main__":
    run_worker()